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
//! final key in the directory of the snapshot that was current when it began.
//! A compaction rewrite keeps that snapshot's rows, and every snapshot's files
//! share the table's one directory, so an append still writing when a rewrite
//! commits commits into the rewrite's snapshot. These tests begin a real append
//! inside a compaction's encode, hold its file upload until the compaction has
//! had time to commit, and require the compaction to commit and the append to
//! succeed with every row visible once, for the full rewrite and the subset
//! rewrite of a table with a primary key. A CDC append that staged its files
//! and publishes later holds no lock in between, so it is covered on its own.
//!
//! An append pinned to its snapshot, such as a staged append a cross-partition
//! append's log names, blocks compaction of that snapshot while its write at
//! final keys is open, and every open write keeps its files from the orphan
//! sweep, so an append that stops before it commits must end that write: the
//! cancellation tests cancel appends mid-upload, and drop a staged append, and
//! then require the write to end and the compaction to commit.
//!
//! A stream that always keeps an append open therefore cannot hold compaction
//! off, with or without a primary key: the keyless tests compact while such an
//! append is open and require the compaction to commit and the append's rows to
//! join its snapshot.
//!
//! A publish, or a compaction, can be cancelled after the catalog accepted its
//! commit, while the commit's checkpoint uploads, and before this process
//! published the commit in memory. The cancelled-commit tests hold that upload
//! and cancel there, and require the table to refuse queries, writes and
//! compaction until it reloads from its catalog, and once reopened to serve
//! every row the catalog accepted, once.
//!
//! A commit's response can be lost, and the read-back of whether it landed can
//! fail too: the lost-response test requires the same refusal, and once the
//! location answers again, a reopen that serves the commit's rows.
//!
//! A write that defers its commit to an acknowledgement point buffers its
//! changes, and any commit to the same table made outside it carries them. When
//! that commit does not land, the catalog reads its state back without them.
//! The lost-record tests make such a commit between a checkpoint's or an inline
//! flush's buffering and its commit, and require the write to fail rather than
//! commit or acknowledge the rest without the changes it lost, and the table to
//! refuse queries until it reloads.
//!
//! An append staged before such a cancelled compaction must not then commit
//! against the table's state from before the compaction, whether the catalog
//! replaced the snapshot or changed its files in place, and an inline flush
//! cancelled after its commit was accepted, in its commit or before it lists
//! its files, must not leave scans missing the rows it moved.
//!
//! A checkpoint of the in-memory tier stages its record, publishes its snapshot
//! in memory and clears the tier, and only then commits the record with the
//! source position it acknowledges. The checkpoint tests cancel one between its
//! staging and its publish, lose the response to that commit, or to the
//! record's own commit where the catalog commits each change on its own, and
//! fail the commit, and require the table to refuse checkpoints until it
//! reloads: a later checkpoint must neither commit the tier's rows a second
//! time nor acknowledge the source past rows the catalog does not hold.
//!
//! Each table holds off the compaction its writes schedule, and the tests that
//! hold catalog uploads first finish the maintenance their seed writes queued,
//! so the upload held is the one the test means.

use super::*;
use crate::metadata::{CdcDurability, DeletionMode, ObjectStoreConfig};
use crate::metastore::object_native::{
    NativeCatalogConfig, ObjectNativeCatalog, new_dataset_folder,
};
use arrow::array::Int64Array;
use datafusion_table_providers::util::column_reference::ColumnReference;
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

/// A store that, while armed, holds each upload `holds` selects until it is
/// disarmed, so the write making it stays open. Every other request passes
/// through.
#[derive(Debug)]
struct HeldUploads {
    inner: Arc<dyn ObjectStore>,
    /// Which uploads an armed store holds, by location.
    holds: fn(&ObjectStorePath) -> bool,
    armed: tokio::sync::watch::Sender<bool>,
    /// How many uploads have been held, ever.
    held: tokio::sync::watch::Sender<usize>,
}

impl HeldUploads {
    async fn wait_if_held(&self, location: &ObjectStorePath) {
        if !(self.holds)(location) {
            return;
        }
        let mut armed = self.armed.subscribe();
        if !*armed.borrow_and_update() {
            return;
        }
        self.held.send_modify(|held| *held += 1);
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
    table_in(
        name,
        primary_key,
        vortex_config,
        Arc::clone(&bucket),
        bucket,
        NativeCatalogConfig::default(),
    )
    .await
}

/// A table in `bucket` whose catalog keeps its logs through `catalog_store`
/// (the bucket, or a store over it) with `catalog_config`, and the table's
/// data store, which holds data-file uploads while armed.
async fn table_in(
    name: &str,
    primary_key: Vec<String>,
    vortex_config: VortexConfig,
    bucket: Arc<dyn ObjectStore>,
    catalog_store: Arc<dyn ObjectStore>,
    catalog_config: NativeCatalogConfig,
) -> (CayenneTableProvider, Arc<HeldUploads>) {
    let (provider, uploads, _) = table_and_catalog_in(
        name,
        primary_key,
        vortex_config,
        bucket,
        catalog_store,
        catalog_config,
        None,
        |location| location.as_ref().ends_with(".vortex"),
    )
    .await;
    (provider, uploads)
}

/// [`table_in`] for a table with `on_conflict`, whose data store holds the
/// uploads `holds` selects while armed, and the object-native catalog the
/// table is in.
#[expect(
    clippy::too_many_arguments,
    reason = "each argument is one part of the table a test builds"
)]
async fn table_and_catalog_in(
    name: &str,
    primary_key: Vec<String>,
    vortex_config: VortexConfig,
    bucket: Arc<dyn ObjectStore>,
    catalog_store: Arc<dyn ObjectStore>,
    catalog_config: NativeCatalogConfig,
    on_conflict: Option<OnConflict>,
    holds: fn(&ObjectStorePath) -> bool,
) -> (
    CayenneTableProvider,
    Arc<HeldUploads>,
    Arc<ObjectNativeCatalog>,
) {
    table_and_catalog_with_deletion_vectors_in(
        name,
        primary_key,
        vortex_config,
        bucket,
        catalog_store,
        catalog_config,
        on_conflict,
        holds,
        InlineDeletionVectors::default(),
    )
    .await
}

/// [`table_and_catalog_in`], with the table's deletion vectors as
/// `deletion_vectors` says.
#[expect(
    clippy::too_many_arguments,
    reason = "each argument is one part of the table a test builds"
)]
async fn table_and_catalog_with_deletion_vectors_in(
    name: &str,
    primary_key: Vec<String>,
    vortex_config: VortexConfig,
    bucket: Arc<dyn ObjectStore>,
    catalog_store: Arc<dyn ObjectStore>,
    catalog_config: NativeCatalogConfig,
    on_conflict: Option<OnConflict>,
    holds: fn(&ObjectStorePath) -> bool,
    deletion_vectors: InlineDeletionVectors,
) -> (
    CayenneTableProvider,
    Arc<HeldUploads>,
    Arc<ObjectNativeCatalog>,
) {
    let uploads = Arc::new(HeldUploads {
        inner: bucket,
        holds,
        armed: tokio::sync::watch::Sender::new(false),
        held: tokio::sync::watch::Sender::new(0),
    });
    let native = ObjectNativeCatalog::open_or_create_at_with_config(
        catalog_store,
        ObjectStorePath::from(CATALOG_PREFIX),
        LOCATION,
        catalog_config,
    )
    .await
    .expect("open the object-native catalog");
    native.init().await.expect("init the catalog");
    let data_url = format!(
        "s3://bucket/{}/{}/data",
        native.datasets_prefix(),
        new_dataset_folder(name)
    );
    let native = Arc::new(native);
    let catalog: Arc<dyn MetadataCatalog> = Arc::<ObjectNativeCatalog>::clone(&native);
    let ctx = SessionContext::new();
    let provider = CayenneTableProviderBuilder::new(Arc::clone(&catalog), ctx.runtime_env())
        .with_object_store(ObjectStoreConfig {
            url: url::Url::parse(&data_url).expect("data url"),
            store: Arc::clone(&uploads) as Arc<dyn ObjectStore>,
        })
        .with_inline_deletion_vectors(deletion_vectors)
        .create(CreateTableOptions {
            table_name: name.to_string(),
            schema: schema(),
            primary_key,
            on_conflict,
            base_path: data_url.clone(),
            partition_column: None,
            vortex_config,
        })
        .await
        .expect("create the table");
    (provider, uploads, native)
}

/// Holds off the compaction `provider`'s writes schedule, so the passes a test
/// runs are the only ones.
fn hold_off_scheduled_compaction(provider: &CayenneTableProvider) {
    provider
        .post_write_compaction_state
        .store(super::super::COALESCED_TASK_RUNNING, Ordering::Release);
}

/// Inserts ids 0..200 in four appends, one file each, and finishes the
/// maintenance they queued (statistics among it), so nothing of theirs
/// commits later.
async fn seed(provider: &CayenneTableProvider) {
    for i in 0..4 {
        insert_batch(provider, rows(i * 50..(i + 1) * 50)).await;
    }
    provider
        .flush_pending_maintenance()
        .await
        .expect("finish the seed writes' maintenance");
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
                if writer.uncommitted_files.has_final_key_write_into(&snapshot) {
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
    assert!(
        compacted,
        "a rewrite keeps the rows an append to a table with a primary key was written against, so the compaction commits while the append is open and the append joins its snapshot"
    );
    // Expected rows come from the generated ids, never from the table.
    let expected: Vec<i64> = written.chain(appended).collect();
    assert_eq!(scan_sorted_ids(provider).await, expected, "every row once");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_full_rewrite_commits_while_an_append_writes_into_its_snapshot() {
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
async fn a_subset_rewrite_commits_while_an_append_writes_into_its_snapshot() {
    let (provider, uploads) = keyed_table("subset_rewrite_open_append").await;
    for i in 0..4 {
        insert_batch(&provider, rows(i * 50..(i + 1) * 50)).await;
    }
    let snapshot_id = provider.get_current_snapshot_id();
    let generation = provider.current_dir_generation.load(Ordering::Acquire);
    let credits = provider
        .new_files_since_last_compaction
        .load(Ordering::Acquire);
    let files = provider
        .list_snapshot_files_with_sizes(&snapshot_id)
        .await
        .expect("list the current snapshot");
    assert_eq!(files.len(), 4, "premise: one file per append");
    let before = provider
        .snapshot_rows_by_name(&snapshot_id)
        .await
        .expect("input manifest");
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
            credits,
        ),
        0..200,
        1_000..1_050,
    )
    .await;
    let after = provider
        .snapshot_rows_by_name(&provider.get_current_snapshot_id())
        .await
        .expect("compacted manifest");
    for (name, _) in &files[2..] {
        let tag = before[name].e_tag.as_ref().expect("append ETag");
        assert_eq!(after[name].e_tag.as_ref(), Some(tag));
    }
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
                writer.uncommitted_files.has_final_key_write_into(&snapshot)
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
    assert!(
        compacted,
        "a rewrite keeps the rows an append to a table with a primary key was written against, so the compaction commits while the append is open and the append joins its snapshot"
    );
    // Expected rows come from the generated ids, never from the table.
    let expected: Vec<i64> = written.chain(appended).collect();
    assert_eq!(scan_sorted_ids(provider).await, expected, "every row once");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_full_rewrite_commits_while_a_staged_append_waits_to_publish_into_its_snapshot() {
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
async fn a_subset_rewrite_commits_while_a_staged_append_waits_to_publish_into_its_snapshot() {
    let (provider, _uploads) = keyed_table("subset_rewrite_staged_append").await;
    for i in 0..4 {
        insert_batch(&provider, rows(i * 50..(i + 1) * 50)).await;
    }
    let snapshot_id = provider.get_current_snapshot_id();
    let generation = provider.current_dir_generation.load(Ordering::Acquire);
    let credits = provider
        .new_files_since_last_compaction
        .load(Ordering::Acquire);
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
            credits,
        ),
        0..200,
        1_000..1_050,
    )
    .await;
}

/// An append reads the snapshot it writes into and begins its write at final
/// keys under the listing fence, which a compaction holds from its check for
/// such writes through its flip. A compaction run between the append's read
/// and its begin therefore cannot replace the snapshot the append chose before
/// the write begins: it waits for the begin, and the append, which may follow
/// a rewrite, then commits into whichever of the two snapshots is current. The
/// subset rewrite of a table with a primary key takes no `write_lock`, which
/// the append holds, so only the fence holds it off.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_compaction_cannot_replace_the_snapshot_an_append_chose_before_it_begins_writing() {
    let (provider, _uploads) = keyed_table("compaction_between_choice_and_begin").await;
    for i in 0..4 {
        insert_batch(&provider, rows(i * 50..(i + 1) * 50)).await;
    }
    let snapshot_id = provider.get_current_snapshot_id();
    let generation = provider.current_dir_generation.load(Ordering::Acquire);
    let credits = provider
        .new_files_since_last_compaction
        .load(Ordering::Acquire);
    let files = provider
        .list_snapshot_files_with_sizes(&snapshot_id)
        .await
        .expect("list the current snapshot");
    assert_eq!(files.len(), 4, "premise: one file per append");
    let compactor = provider.clone_for_write();
    // Signals once the compaction has encoded its output and is about to take
    // the fence, so the window below starts at its commit, not its encode.
    let (at_commit_tx, at_commit_rx) = tokio::sync::oneshot::channel::<()>();
    *provider.test_pre_rewrite_commit_hook.lock() = Some(Box::new(move || {
        Box::pin(async move {
            let _ = at_commit_tx.send(());
        })
    }));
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
                        credits,
                    )
                    .await
            });
            assert!(
                tokio::time::timeout(std::time::Duration::from_secs(30), at_commit_rx)
                    .await
                    .is_ok_and(|reached| reached.is_ok()),
                "premise: the compaction encoded its output and reached its commit"
            );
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

/// A pinned append reads the snapshot it writes into and begins its write at
/// final keys under the listing fence, which a compaction holds from its check
/// for pinned writes through its flip. A compaction run between the append's
/// read and its begin therefore cannot finish before the write begins. Once the
/// write is open the subset rewrite commits in place, which leaves the snapshot
/// the append chose current. On a table with a primary key it takes no
/// `write_lock`, so only the fence holds it off.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_compaction_keeps_the_snapshot_a_pinned_append_chose_before_it_began_writing() {
    let (provider, _uploads) = keyed_table("pinned_choice_and_begin").await;
    for i in 0..4 {
        insert_batch(&provider, rows(i * 50..(i + 1) * 50)).await;
    }
    let snapshot_id = provider.get_current_snapshot_id();
    let generation = provider.current_dir_generation.load(Ordering::Acquire);
    let credits = provider
        .new_files_since_last_compaction
        .load(Ordering::Acquire);
    let files = provider
        .list_snapshot_files_with_sizes(&snapshot_id)
        .await
        .expect("list the current snapshot");
    assert_eq!(files.len(), 4, "premise: one file per append");
    let compactor = provider.clone_for_write();
    let source = snapshot_id.clone();
    // Signals once the compaction has encoded its output and is about to take
    // the fence, so the window below starts at its commit, not its encode.
    let (at_commit_tx, at_commit_rx) = tokio::sync::oneshot::channel::<()>();
    *provider.test_pre_rewrite_commit_hook.lock() = Some(Box::new(move || {
        Box::pin(async move {
            let _ = at_commit_tx.send(());
        })
    }));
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
                        &candidate, &files, &source, generation, credits,
                    )
                    .await
            });
            let reached_commit =
                tokio::time::timeout(std::time::Duration::from_secs(30), at_commit_rx)
                    .await
                    .is_ok_and(|reached| reached.is_ok());
            // A compaction the fence does not hold off commits well within the
            // window; one it holds off is still waiting when the window ends.
            let finished_inside = tokio::time::timeout(COMMIT_WINDOW, &mut compaction)
                .await
                .ok();
            let _ = compaction_tx.send((reached_commit, finished_inside, compaction));
        })
    }));
    let (target, write) = provider
        .begin_append_into_current_snapshot(
            "_staging/pinned_choice",
            crate::provider::uncommitted_files::FinalKeyTarget::Pinned,
        )
        .await;
    let write = write.expect("premise: the table writes at final keys");
    let (reached_commit, finished_inside, compaction) = compaction_rx
        .await
        .expect("the append chose its snapshot and the hook started a compaction");
    let finished_before_the_write_began = finished_inside.is_some();
    let compacted = match finished_inside {
        Some(result) => result,
        None => compaction.await,
    }
    .expect("the compaction task ran")
    .expect("the compaction pass runs");
    let current = provider.get_current_snapshot_id();
    let held_off = provider.pinned_final_key_append_open_into(&target);
    drop(write);
    assert_eq!(
        (
            target == snapshot_id,
            reached_commit,
            finished_before_the_write_began,
            compacted,
            current == snapshot_id,
            held_off,
        ),
        (true, true, false, true, true, true),
        "(chose the current snapshot, compaction reached its commit, finished before the write \
         began, committed, snapshot unchanged, the pinned write holds it off)"
    );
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
    let held_before = *uploads.held.borrow();
    uploads.armed.send_replace(true);
    let task = tokio::spawn(write);
    assert!(
        holds_soon(|| provider
            .uncommitted_files
            .has_final_key_write_into(&snapshot))
        .await,
        "premise: the write is writing at final keys into the current snapshot"
    );
    assert!(
        holds_soon(|| *uploads.held.borrow() > held_before).await,
        "premise: the write is uploading a data file, which the store holds"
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
    // Polled within a bound, so the check does not depend on which task drops
    // the stopped write's guard, or when.
    assert!(
        holds_soon(|| !provider
            .uncommitted_files
            .has_final_key_write_into(snapshot))
        .await,
        "an append that stopped before it committed ends its write at final keys, or its files \
         are kept from the orphan sweep, and a pinned one aborts every compaction of its \
         snapshot, for the life of the process"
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
        provider.pinned_final_key_append_open_into(&snapshot),
        "premise: the staged append writes at final keys into the current snapshot"
    );
    drop(staged);
    assert_the_compaction_commits_after_the_stopped_write(&provider, &snapshot, 0..200).await;
}

/// A table on position deletes (no primary key) holding four small files, and
/// a staged append, as a dual write begins one, open on it: it writes at final
/// keys into the current snapshot and stays pinned to it until it commits.
async fn staged_append_open_over_four_files(
    name: &str,
) -> (
    CayenneTableProvider,
    String,
    crate::provider::CayenneStagedAppend,
) {
    // `begin_staged_append` takes tables on position deletes: no primary key.
    let (provider, _uploads) = table_with(
        name,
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
        provider.pinned_final_key_append_open_into(&snapshot),
        "premise: the staged append is pinned to the current snapshot"
    );
    (provider, snapshot, staged)
}

/// Signals once a rewrite on `provider` has encoded its output and reached its
/// commit point.
fn signal_at_the_rewrite_commit_point(
    provider: &CayenneTableProvider,
) -> tokio::sync::oneshot::Receiver<()> {
    let (at_commit_tx, at_commit_rx) = tokio::sync::oneshot::channel::<()>();
    *provider.test_pre_rewrite_commit_hook.lock() = Some(Box::new(move || {
        Box::pin(async move {
            let _ = at_commit_tx.send(());
        })
    }));
    at_commit_rx
}

/// Every row once, now and after a reopen. Expected rows come from the
/// generated ids, never from the table.
async fn assert_every_staged_row_once(provider: &CayenneTableProvider, name: &str) {
    let expected: Vec<i64> = (0..200).chain(1_000..1_050).collect();
    assert_eq!(
        (
            scan_sorted_ids(provider).await,
            ids_after_reopen(provider, name).await
        ),
        (expected.clone(), expected),
        "every row once (now, after a reopen)"
    );
}

/// The full rewrite of a table on position deletes takes `write_lock`, which
/// a staged append holds while it writes. Its commit lets the lock go between
/// recording its intent (`prepare`) and publishing (`apply_under_barrier`),
/// with the append still pinned to the snapshot: a full rewrite run there
/// reaches its commit point and declines, and the append then publishes.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_full_rewrite_leaves_a_staged_append_its_snapshot() {
    let name = "full_rewrite_pinned_staged";
    let (provider, snapshot, staged) = staged_append_open_over_four_files(name).await;
    let mut at_commit_rx = signal_at_the_rewrite_commit_point(&provider);
    let prepared = staged.prepare().await.expect("record the append's intent");
    let pinned_once_prepared = provider.pinned_final_key_append_open_into(&snapshot);
    let compacted = tokio::time::timeout(
        std::time::Duration::from_secs(30),
        provider.rewrite_current_snapshot_for_compaction_tracked(None),
    )
    .await
    .expect("the full rewrite does not wait on the prepared append")
    .expect("the full rewrite runs");
    let reached_commit = at_commit_rx.try_recv().is_ok();
    let kept = provider.get_current_snapshot_id() == snapshot;
    let applied = prepared.apply_under_barrier().await;
    let finished = prepared.finish().await;
    assert!(
        applied.is_ok() && finished.is_ok(),
        "the staged append publishes after the full rewrite: {applied:?}, {finished:?}"
    );
    assert_eq!(
        (pinned_once_prepared, reached_commit, compacted, kept),
        (true, true, false, true),
        "(the prepared append is still pinned, the full rewrite reached its commit point, it \
         committed, the snapshot stayed current)"
    );
    assert_every_staged_row_once(&provider, name).await;
}

/// The subset rewrite reaches its commit point while a staged append is open,
/// then waits for it. It does not commit while the append is open, so the
/// append keeps its snapshot.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_subset_rewrite_leaves_a_staged_append_its_snapshot() {
    let name = "subset_rewrite_pinned_staged";
    let (provider, snapshot, staged) = staged_append_open_over_four_files(name).await;
    let mut at_commit_rx = signal_at_the_rewrite_commit_point(&provider);
    let compactor = provider.clone_for_write();
    let mut compaction = tokio::spawn(async move { rewrite_the_first_two_files(&compactor).await });
    // The window below starts at the commit point, so a slow encode is not
    // taken for a rewrite held off.
    let reached_commit_while_open =
        tokio::time::timeout(std::time::Duration::from_secs(30), &mut at_commit_rx)
            .await
            .is_ok_and(|reached| reached.is_ok());
    // A rewrite the open append does not hold off commits well within the
    // window; one it holds off has declined, or is still waiting, by its end.
    let finished_while_open = tokio::time::timeout(COMMIT_WINDOW, &mut compaction)
        .await
        .ok()
        .map(|joined| {
            joined
                .expect("the compaction task ran")
                .expect("the compaction pass runs")
        });
    let kept_while_open = provider.get_current_snapshot_id() == snapshot;
    let committed = staged.commit().await;
    let (compacted_while_open, compacted_late) = match finished_while_open {
        Some(compacted) => (compacted, None),
        None => (
            false,
            Some(
                compaction
                    .await
                    .expect("the compaction task ran")
                    .expect("the compaction pass runs"),
            ),
        ),
    };
    assert!(
        committed.is_ok(),
        "the staged append commits after the subset rewrite (which committed after the append \
         did: {compacted_late:?}): {committed:?}"
    );
    assert_eq!(
        (
            reached_commit_while_open,
            kept_while_open,
            compacted_while_open
        ),
        (true, true, false),
        "(the subset rewrite reached its commit point while the staged append was open, the \
         snapshot stayed current, the rewrite committed while the append was open)"
    );
    assert_every_staged_row_once(&provider, name).await;
}

/// A table without a primary key, whose streamed appends follow rewrites. Four
/// small files qualify a small-file pass.
async fn keyless_table(name: &str) -> (CayenneTableProvider, Arc<HeldUploads>) {
    let (provider, uploads) = table_with(
        name,
        vec![],
        VortexConfig {
            // The staged write, whose publish follows its staging.
            cdc_durability: CdcDurability::File,
            inline_max_rows: 0,
            inline_max_bytes: 0,
            inline_max_buffer_bytes: 0,
            compaction_background_interval_ms: 3_600_000,
            compaction_trigger_files: 4,
            compaction_max_files_per_pick: 4,
            ..VortexConfig::default()
        },
    )
    .await;
    assert!(
        provider.appends_follow_rewrites(),
        "premise: the table's appends follow rewrites"
    );
    hold_off_scheduled_compaction(&provider);
    (provider, uploads)
}

/// Stages a streamed (CDC) append of `appended` on `provider` and returns it
/// unpublished, writing at final keys.
async fn stage_streamed_append(
    provider: &CayenneTableProvider,
    appended: std::ops::Range<i64>,
) -> CayenneCdcWrite {
    let ctx = SessionContext::new();
    let staged = provider
        .write_cdc_append_stream(single_batch_stream(rows(appended)), &ctx.task_ctx())
        .await
        .expect("stage the streamed append");
    assert!(
        provider.has_inflight_staging_appends(),
        "premise: the streamed append is staged and not yet published"
    );
    staged
}

/// The ids the table holds once reopened from its catalog, as after a restart.
async fn ids_after_reopen(provider: &CayenneTableProvider, name: &str) -> Vec<i64> {
    let ctx = SessionContext::new();
    let mut builder =
        CayenneTableProviderBuilder::new(Arc::clone(provider.catalog()), ctx.runtime_env());
    // A table with local data has no store; it reopens from its catalog alone.
    if let Ok(store) = provider.require_object_store() {
        builder = builder.with_object_store(store.clone());
    }
    let reopened = builder
        .open(name)
        .await
        .expect("reopen the table from its catalog");
    scan_sorted_ids(&reopened).await
}

/// The files the table's current snapshot names, by path.
async fn current_files(provider: &CayenneTableProvider) -> std::collections::BTreeSet<String> {
    provider
        .list_snapshot_files_with_sizes(&provider.get_current_snapshot_id())
        .await
        .expect("list the current snapshot")
        .into_iter()
        .map(|(path, _)| path)
        .collect()
}

/// Requires `compacted` (a pass run while `staged` was open) to have committed:
/// it replaced `snapshot`, or, committed in place, kept it and changed its
/// files from `files_before`. Then publishes `staged` and requires every row
/// once, now and after a reopen.
async fn assert_the_streamed_append_joins_the_compaction(
    provider: &CayenneTableProvider,
    name: &str,
    snapshot: &str,
    files_before: &std::collections::BTreeSet<String>,
    compacted: bool,
    staged: CayenneCdcWrite,
) {
    let replaced = provider.get_current_snapshot_id() != snapshot;
    let changed_in_place = !replaced && current_files(provider).await != *files_before;
    assert!(
        compacted && (replaced || changed_in_place),
        "the compaction commits while the streamed append is open (committed: {compacted}, \
         snapshot replaced: {replaced}, its files changed in place: {changed_in_place})"
    );
    staged
        .finish()
        .await
        .expect("the streamed append publishes into the compaction's snapshot");
    // Expected rows come from the generated ids, never from the table.
    let expected: Vec<i64> = (0..200).chain(1_000..1_050).collect();
    assert_eq!(scan_sorted_ids(provider).await, expected, "every row once");
    assert_eq!(
        ids_after_reopen(provider, name).await,
        expected,
        "every row once after a reopen"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_subset_rewrite_of_a_keyless_table_commits_while_a_streamed_append_is_open() {
    const NAME: &str = "keyless_subset_open_stream";
    let (provider, _uploads) = keyless_table(NAME).await;
    for i in 0..4 {
        insert_batch(&provider, rows(i * 50..(i + 1) * 50)).await;
    }
    let snapshot_id = provider.get_current_snapshot_id();
    let generation = provider.current_dir_generation.load(Ordering::Acquire);
    let credits = provider
        .new_files_since_last_compaction
        .load(Ordering::Acquire);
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
    let files_before = current_files(&provider).await;
    let staged = stage_streamed_append(&provider, 1_000..1_050).await;
    let compacted = provider
        .rewrite_current_snapshot_small_file_subset(
            &candidate,
            &files,
            &snapshot_id,
            generation,
            credits,
        )
        .await
        .expect("the compaction pass runs");
    assert_the_streamed_append_joins_the_compaction(
        &provider,
        NAME,
        &snapshot_id,
        &files_before,
        compacted,
        staged,
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_full_rewrite_of_a_keyless_table_commits_while_a_streamed_append_is_open() {
    const NAME: &str = "keyless_full_open_stream";
    let (provider, _uploads) = keyless_table(NAME).await;
    for i in 0..4 {
        insert_batch(&provider, rows(i * 50..(i + 1) * 50)).await;
    }
    let snapshot_id = provider.get_current_snapshot_id();
    let files_before = current_files(&provider).await;
    let staged = stage_streamed_append(&provider, 1_000..1_050).await;
    let compacted = provider
        .rewrite_current_snapshot_for_compaction_tracked(None)
        .await
        .expect("the compaction pass runs");
    assert_the_streamed_append_joins_the_compaction(
        &provider,
        NAME,
        &snapshot_id,
        &files_before,
        compacted,
        staged,
    )
    .await;
}

/// The small-file pass a write schedules declines while an append that
/// commits into the snapshot it began in is staged; one that follows the
/// current snapshot does not hold it off.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_small_file_pass_on_a_keyless_table_runs_while_a_streamed_append_is_open() {
    const NAME: &str = "keyless_pass_open_stream";
    let (provider, _uploads) = keyless_table(NAME).await;
    for i in 0..4 {
        insert_batch(&provider, rows(i * 50..(i + 1) * 50)).await;
    }
    let snapshot_id = provider.get_current_snapshot_id();
    let files_before = current_files(&provider).await;
    let staged = stage_streamed_append(&provider, 1_000..1_050).await;
    let trigger = provider.context.compaction_picker_config().trigger_files;
    provider
        .new_files_since_last_compaction
        .store(trigger, Ordering::Release);
    let compacted = provider
        .compact_current_snapshot_small_files()
        .await
        .expect("the compaction pass runs");
    assert_the_streamed_append_joins_the_compaction(
        &provider,
        NAME,
        &snapshot_id,
        &files_before,
        compacted,
        staged,
    )
    .await;
}

/// A table with a primary key whose catalog checkpoints after every commit, and
/// the catalog's store: armed, it holds each checkpoint upload until it is
/// disarmed. The catalog's head lists one batch above its floor while a
/// checkpoint uploads, so each commit uploads its checkpoint before it returns,
/// as any commit does once uploads fall that far behind. The checkpoint is then
/// the last step of a commit the catalog has already accepted, so a writer held
/// there has made its commit durable and has not yet returned.
async fn keyed_table_checkpointing_each_commit(
    name: &str,
) -> (CayenneTableProvider, Arc<HeldUploads>) {
    table_checkpointing_each_commit(
        name,
        vec!["id".to_string()],
        VortexConfig {
            deletion_mode: DeletionMode::Key,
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

/// [`keyed_table_checkpointing_each_commit`] for a table with `primary_key`
/// and `vortex_config`, which holds off the compaction its writes schedule.
async fn table_checkpointing_each_commit(
    name: &str,
    primary_key: Vec<String>,
    vortex_config: VortexConfig,
) -> (CayenneTableProvider, Arc<HeldUploads>) {
    let bucket: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let checkpoints = Arc::new(HeldUploads {
        inner: Arc::clone(&bucket),
        holds: |location| location.as_ref().contains("/checkpoints/"),
        armed: tokio::sync::watch::Sender::new(false),
        held: tokio::sync::watch::Sender::new(0),
    });
    let (provider, _uploads) = table_in(
        name,
        primary_key,
        vortex_config,
        bucket,
        Arc::clone(&checkpoints) as Arc<dyn ObjectStore>,
        NativeCatalogConfig {
            log: object_store_occ::headlog::HeadLogConfig {
                batch_max_records: 1,
                // Half of it, one batch, may wait above the floor on an upload.
                max_listed_batches: 2,
                ..object_store_occ::headlog::HeadLogConfig::default()
            },
            checkpoint_after_batches: 1,
            ..NativeCatalogConfig::default()
        },
    )
    .await;
    hold_off_scheduled_compaction(&provider);
    (provider, checkpoints)
}

/// Publishes `staged`, an append to `provider`'s current snapshot, and cancels
/// its publish once the catalog has accepted its commit, while the commit's
/// checkpoint uploads.
async fn cancel_after_the_commit_is_accepted(
    provider: &CayenneTableProvider,
    checkpoints: &HeldUploads,
    staged: CayenneCdcWrite,
) {
    let snapshot = provider.get_current_snapshot_id();
    let manifest = async || {
        provider
            .catalog()
            .get_snapshot_files(provider.table_id(), &snapshot)
            .await
            .expect("read the snapshot's manifest from the catalog")
            .len()
    };
    let files_before = manifest().await;
    let held_before = *checkpoints.held.borrow();
    let mut held = checkpoints.held.subscribe();
    checkpoints.armed.send_replace(true);
    let publish = tokio::spawn(async move { staged.finish().await.map(|_| ()) });
    let reached = matches!(
        tokio::time::timeout(
            std::time::Duration::from_secs(30),
            held.wait_for(|held| *held > held_before),
        )
        .await,
        Ok(Ok(_))
    );
    assert!(
        reached,
        "premise: the append's commit was accepted and its checkpoint is uploading"
    );
    publish.abort();
    let outcome = publish.await;
    checkpoints.armed.send_replace(false);
    assert!(
        outcome
            .as_ref()
            .is_err_and(tokio::task::JoinError::is_cancelled),
        "premise: the publish was cancelled while its checkpoint uploaded: {outcome:?}"
    );
    let files_after = manifest().await;
    assert!(
        files_after > files_before,
        "premise: the catalog holds the cancelled publish's files in snapshot '{snapshot}' ({files_before} before, {files_after} after)"
    );
}

/// The sorted ids a full scan of `provider` serves, or the error it refuses
/// the scan with.
async fn ids_served(provider: &CayenneTableProvider) -> std::result::Result<Vec<i64>, String> {
    let ctx = SessionContext::new();
    let plan = provider
        .scan(&ctx.state(), Some(&vec![0]), &[], None)
        .await
        .map_err(|error| error.to_string())?;
    let batches = collect(plan, ctx.task_ctx())
        .await
        .map_err(|error| error.to_string())?;
    let mut ids: Vec<i64> = batches
        .iter()
        .flat_map(|batch| {
            batch
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("an id column")
                .values()
                .to_vec()
        })
        .collect();
    ids.sort_unstable();
    Ok(ids)
}

/// The refusal a table gives its queries and writes, until it reloads from
/// its catalog, once it could not learn whether a commit landed.
const REFUSED_UNTIL_RELOAD: &str = "could not confirm whether it committed";

/// Requires `provider` to refuse queries until it reloads from its catalog,
/// rather than serve rows that may miss a commit its catalog holds.
async fn assert_queries_are_refused_until_reload(provider: &CayenneTableProvider, when: &str) {
    let served = ids_served(provider).await;
    assert!(
        served
            .as_ref()
            .is_err_and(|refusal| refusal.contains(REFUSED_UNTIL_RELOAD)),
        "{when}, the table refuses queries until it reloads from its catalog: {served:?}"
    );
}

/// Requires a commit whose publish was cancelled after the catalog accepted it
/// to be kept through `compacted`, a compaction that ran meanwhile or after:
/// the compaction does not commit, the table refuses queries until it reloads
/// from its catalog, and reopened it serves every row once.
async fn assert_the_accepted_commit_is_kept(
    provider: &CayenneTableProvider,
    name: &str,
    compacted: &Result<bool>,
) {
    assert!(
        matches!(compacted, Ok(false)),
        "a compaction does not commit while an earlier commit's outcome is unknown: {compacted:?}"
    );
    assert_queries_are_refused_until_reload(provider, "after the compaction").await;
    // Expected rows come from the generated ids, never from the table.
    let expected: Vec<i64> = (0..200).chain(1_000..1_050).collect();
    assert_eq!(
        ids_after_reopen(provider, name).await,
        expected,
        "every row of the accepted commit once after a reopen"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_publish_cancelled_after_its_commit_is_accepted_refuses_queries_until_reload() {
    const NAME: &str = "cancelled_after_accept";
    let (provider, checkpoints) = keyed_table_checkpointing_each_commit(NAME).await;
    seed(&provider).await;
    let staged = stage_streamed_append(&provider, 1_000..1_050).await;
    cancel_after_the_commit_is_accepted(&provider, &checkpoints, staged).await;
    assert_queries_are_refused_until_reload(&provider, "once the publish is cancelled").await;
    let compacted = provider
        .rewrite_current_snapshot_for_compaction_tracked(None)
        .await;
    assert_the_accepted_commit_is_kept(&provider, NAME, &compacted).await;
}

/// The compaction reads the snapshot's files, then the append commits into it
/// and its publish is cancelled after the catalog accepted it, and then the
/// compaction reaches its commit.
async fn assert_a_compaction_keeps_a_commit_accepted_after_its_read(
    name: &str,
    compaction: impl AsyncFnOnce(&CayenneTableProvider) -> Result<bool>,
) {
    let (provider, checkpoints) = keyed_table_checkpointing_each_commit(name).await;
    seed(&provider).await;
    let writer = provider.clone_for_write();
    let checkpoints_in_hook = Arc::clone(&checkpoints);
    let (ran_tx, ran_rx) = tokio::sync::oneshot::channel();
    *provider.test_pre_rewrite_commit_hook.lock() = Some(Box::new(move || {
        Box::pin(async move {
            let staged = stage_streamed_append(&writer, 1_000..1_050).await;
            cancel_after_the_commit_is_accepted(&writer, &checkpoints_in_hook, staged).await;
            let _ = ran_tx.send(());
        })
    }));
    let compacted = compaction(&provider).await;
    drop(provider.test_pre_rewrite_commit_hook.lock().take());
    assert!(
        ran_rx.await.is_ok(),
        "premise: the append committed between the compaction's read and its commit"
    );
    assert_the_accepted_commit_is_kept(&provider, name, &compacted).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_full_rewrite_keeps_a_commit_accepted_after_it_read_the_snapshot() {
    assert_a_compaction_keeps_a_commit_accepted_after_its_read(
        "full_rewrite_cancelled_after_accept",
        async |provider| {
            provider
                .rewrite_current_snapshot_for_compaction_tracked(None)
                .await
        },
    )
    .await;
}

/// A subset rewrite of the current snapshot's first two files.
async fn rewrite_the_first_two_files(provider: &CayenneTableProvider) -> Result<bool> {
    let snapshot_id = provider.get_current_snapshot_id();
    let generation = provider.current_dir_generation.load(Ordering::Acquire);
    let credits = provider
        .new_files_since_last_compaction
        .load(Ordering::Acquire);
    let files = provider
        .list_snapshot_files_with_sizes(&snapshot_id)
        .await
        .expect("list the current snapshot");
    let candidate = CompactionCandidate {
        tier: crate::provider::compaction::Tier::Small,
        paths: files[..2].iter().map(|(path, _)| path.as_str()).collect(),
        total_bytes: files[..2].iter().map(|(_, size)| *size).sum(),
    };
    provider
        .rewrite_current_snapshot_small_file_subset(
            &candidate,
            &files,
            &snapshot_id,
            generation,
            credits,
        )
        .await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_subset_rewrite_keeps_a_commit_accepted_after_it_read_the_snapshot() {
    assert_a_compaction_keeps_a_commit_accepted_after_its_read(
        "subset_rewrite_cancelled_after_accept",
        async |provider| rewrite_the_first_two_files(provider).await,
    )
    .await;
}

/// Which pass compacts the current snapshot: a full rewrite replaces it; a
/// subset pass replaces it, or, on a table in the object-native location,
/// changes its files in place.
#[derive(Clone, Copy, Debug)]
enum Rewrite {
    Full,
    Subset,
}

/// Runs `rewrite` on `provider`, whose catalog store is `checkpoints`, and
/// cancels it once the catalog has accepted the commit that makes its snapshot
/// current, while that commit's checkpoint uploads.
async fn cancel_a_compaction_after_its_commit_is_accepted(
    provider: &CayenneTableProvider,
    checkpoints: &Arc<HeldUploads>,
    name: &str,
    rewrite: Rewrite,
) {
    let snapshot = provider.get_current_snapshot_id();
    let catalog_files = async |snapshot: &str| -> std::collections::BTreeSet<String> {
        provider
            .catalog()
            .get_snapshot_files(provider.table_id(), snapshot)
            .await
            .expect("read the snapshot's files from the catalog")
            .into_iter()
            .map(|file| file.file_path)
            .collect()
    };
    let files_before = catalog_files(&snapshot).await;
    let held_before = *checkpoints.held.borrow();
    let mut held = checkpoints.held.subscribe();
    // Armed once the rewrite is about to commit, so the upload it holds is the
    // checkpoint of the commit that makes the rewrite's snapshot current.
    let arm = Arc::clone(checkpoints);
    *provider.test_pre_rewrite_commit_hook.lock() = Some(Box::new(move || {
        Box::pin(async move {
            arm.armed.send_replace(true);
        })
    }));
    let compactor = provider.clone_for_write();
    let compaction = tokio::spawn(async move {
        match rewrite {
            Rewrite::Full => {
                compactor
                    .rewrite_current_snapshot_for_compaction_tracked(None)
                    .await
            }
            Rewrite::Subset => rewrite_the_first_two_files(&compactor).await,
        }
        .map(|_| ())
    });
    let reached = matches!(
        tokio::time::timeout(
            std::time::Duration::from_secs(30),
            held.wait_for(|held| *held > held_before),
        )
        .await,
        Ok(Ok(_))
    );
    assert!(
        reached,
        "premise: the {rewrite:?} compaction's commit was accepted and its checkpoint is uploading"
    );
    compaction.abort();
    let outcome = compaction.await;
    checkpoints.armed.send_replace(false);
    assert!(
        outcome
            .as_ref()
            .is_err_and(tokio::task::JoinError::is_cancelled),
        "premise: the {rewrite:?} compaction was cancelled while its checkpoint uploaded: {outcome:?}"
    );
    // Accepted: the catalog's current snapshot is the compaction's, or, for one
    // committed in place, the same snapshot with the compaction's files. A read
    // does not wait for a commit whose checkpoint is still finishing, so the
    // commit may take a moment to show.
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(30);
    let (replaced, changed_in_place) = loop {
        let in_catalog = provider
            .catalog()
            .get_table(name)
            .await
            .expect("read the table from its catalog")
            .current_snapshot_id;
        let replaced = in_catalog != snapshot;
        let changed_in_place = !replaced && catalog_files(&snapshot).await != files_before;
        if replaced || changed_in_place || tokio::time::Instant::now() >= deadline {
            break (replaced, changed_in_place);
        }
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    };
    assert!(
        replaced || changed_in_place,
        "premise: the catalog holds the {rewrite:?} compaction's commit (snapshot replaced: \
         {replaced}, its files changed in place: {changed_in_place})"
    );
}

/// Cancels `rewrite` once the catalog has accepted its commit, while the
/// commit's checkpoint uploads, then requires the table to refuse queries and
/// an append until it reloads from its catalog, and reopened to serve every
/// row once.
async fn assert_an_append_after_a_cancelled_compaction_is_refused(name: &str, rewrite: Rewrite) {
    let (provider, checkpoints) = keyed_table_checkpointing_each_commit(name).await;
    seed(&provider).await;
    cancel_a_compaction_after_its_commit_is_accepted(&provider, &checkpoints, name, rewrite).await;
    assert_queries_are_refused_until_reload(&provider, "once the compaction is cancelled").await;
    let appended = append(provider.clone_for_write(), rows(1_000..1_050)).await;
    assert!(
        appended
            .as_ref()
            .is_err_and(|error| error.to_string().contains(REFUSED_UNTIL_RELOAD)),
        "an append is refused until the table reloads from its catalog, rather than committed to the snapshot the catalog replaced: {appended:?}"
    );
    // Expected rows come from the generated ids, never from the table.
    let expected: Vec<i64> = (0..200).collect();
    assert_eq!(
        ids_after_reopen(&provider, name).await,
        expected,
        "every row once after a reopen"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_append_after_a_full_rewrite_cancelled_once_its_commit_is_accepted_is_refused() {
    assert_an_append_after_a_cancelled_compaction_is_refused(
        "full_rewrite_cancelled_on_commit",
        Rewrite::Full,
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_append_after_a_subset_rewrite_cancelled_once_its_commit_is_accepted_is_refused() {
    assert_an_append_after_a_cancelled_compaction_is_refused(
        "subset_rewrite_cancelled_on_commit",
        Rewrite::Subset,
    )
    .await;
}

/// The catalog's store: armed, it fails the next head write, after letting it
/// land when `lands` (as when a commit's response is lost) or before, and
/// fails every request after it until it is disarmed: a state location that
/// stops answering just as it accepts, or refuses, a commit. With `hangs`, a
/// head write that landed never answers instead, and single-request reads and
/// writes after it wait until the store is disarmed, so its caller can be
/// cancelled once its commit has landed.
#[derive(Debug)]
struct LostCommitResponse {
    inner: Arc<dyn ObjectStore>,
    lands: bool,
    hangs: bool,
    armed: std::sync::atomic::AtomicBool,
    /// Whether a head write landed while armed.
    tripped: std::sync::atomic::AtomicBool,
}

impl LostCommitResponse {
    /// Wait, with `hangs`, until the location answers again; without it, refuse
    /// what the location does not answer.
    async fn answered(&self) -> object_store::Result<()> {
        while self.hangs && self.unanswered().is_err() {
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
        self.unanswered()
    }

    fn unanswered(&self) -> object_store::Result<()> {
        if self.armed.load(Ordering::Acquire) && self.tripped.load(Ordering::Acquire) {
            return Err(object_store::Error::Generic {
                store: "LostCommitResponse",
                source: "the state location does not answer".into(),
            });
        }
        Ok(())
    }
}

impl std::fmt::Display for LostCommitResponse {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("LostCommitResponse")
    }
}

#[async_trait::async_trait]
impl ObjectStore for LostCommitResponse {
    async fn put_opts(
        &self,
        location: &ObjectStorePath,
        payload: object_store::PutPayload,
        opts: object_store::PutOptions,
    ) -> object_store::Result<object_store::PutResult> {
        self.answered().await?;
        let commits = self.armed.load(Ordering::Acquire) && location.filename() == Some("head");
        if commits && !self.lands {
            self.tripped.store(true, Ordering::Release);
            return Err(object_store::Error::Generic {
                store: "LostCommitResponse",
                source: "the head write did not reach the state location".into(),
            });
        }
        let put = self.inner.put_opts(location, payload, opts).await?;
        if commits {
            self.tripped.store(true, Ordering::Release);
            if self.hangs {
                return std::future::pending().await;
            }
            return Err(object_store::Error::Generic {
                store: "LostCommitResponse",
                source: "the response to the head write was lost".into(),
            });
        }
        Ok(put)
    }

    async fn put_multipart_opts(
        &self,
        location: &ObjectStorePath,
        opts: object_store::PutMultipartOptions,
    ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
        self.unanswered()?;
        self.inner.put_multipart_opts(location, opts).await
    }

    async fn get_opts(
        &self,
        location: &ObjectStorePath,
        options: object_store::GetOptions,
    ) -> object_store::Result<object_store::GetResult> {
        self.answered().await?;
        self.inner.get_opts(location, options).await
    }

    fn delete_stream(
        &self,
        locations: futures::stream::BoxStream<'static, object_store::Result<ObjectStorePath>>,
    ) -> futures::stream::BoxStream<'static, object_store::Result<ObjectStorePath>> {
        match self.unanswered() {
            Ok(()) => self.inner.delete_stream(locations),
            Err(error) => futures::StreamExt::boxed(futures::stream::once(async { Err(error) })),
        }
    }

    fn list(
        &self,
        prefix: Option<&ObjectStorePath>,
    ) -> futures::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>> {
        match self.unanswered() {
            Ok(()) => self.inner.list(prefix),
            Err(error) => futures::StreamExt::boxed(futures::stream::once(async { Err(error) })),
        }
    }

    async fn list_with_delimiter(
        &self,
        prefix: Option<&ObjectStorePath>,
    ) -> object_store::Result<object_store::ListResult> {
        self.unanswered()?;
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(
        &self,
        from: &ObjectStorePath,
        to: &ObjectStorePath,
        options: object_store::CopyOptions,
    ) -> object_store::Result<()> {
        self.unanswered()?;
        self.inner.copy_opts(from, to, options).await
    }
}

/// A state location that, while `armed`, fails its first read of a dataset's
/// head, and its first read of the head after a head write, once each, as
/// reads that time out do.
#[derive(Debug)]
struct FailsHeadReadAfterHeadWrite {
    inner: Arc<dyn ObjectStore>,
    armed: std::sync::atomic::AtomicBool,
    /// Whether a head write landed while armed.
    written: std::sync::atomic::AtomicBool,
    /// Whether the first head read while armed failed.
    failed_first: std::sync::atomic::AtomicBool,
    /// Whether the first head read after a head write failed.
    failed: std::sync::atomic::AtomicBool,
}

impl FailsHeadReadAfterHeadWrite {
    fn new(inner: Arc<dyn ObjectStore>) -> Self {
        Self {
            inner,
            armed: std::sync::atomic::AtomicBool::new(false),
            written: std::sync::atomic::AtomicBool::new(false),
            failed_first: std::sync::atomic::AtomicBool::new(false),
            failed: std::sync::atomic::AtomicBool::new(false),
        }
    }
}

impl std::fmt::Display for FailsHeadReadAfterHeadWrite {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("FailsHeadReadAfterHeadWrite")
    }
}

#[async_trait::async_trait]
impl ObjectStore for FailsHeadReadAfterHeadWrite {
    async fn put_opts(
        &self,
        location: &ObjectStorePath,
        payload: object_store::PutPayload,
        opts: object_store::PutOptions,
    ) -> object_store::Result<object_store::PutResult> {
        let put = self.inner.put_opts(location, payload, opts).await?;
        if self.armed.load(Ordering::Acquire) && location.filename() == Some("head") {
            self.written.store(true, Ordering::Release);
        }
        Ok(put)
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
        let fails = self.armed.load(Ordering::Acquire)
            && location.filename() == Some("head")
            && if self.written.load(Ordering::Acquire) {
                !self.failed.swap(true, Ordering::AcqRel)
            } else {
                !self.failed_first.swap(true, Ordering::AcqRel)
            };
        if fails {
            return Err(object_store::Error::Generic {
                store: "FailsHeadReadAfterHeadWrite",
                source: "the read of the head timed out".into(),
            });
        }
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

/// A state location that holds a dataset's head write, while `armed`, in
/// flight past its caller's cancellation, as a request already sent is, and
/// answers neither a copy its caller sends of it nor a read of the head. The
/// held write lands just after the next read of the head once `lands_on_read`
/// is set: between a reopen's first read of the head and its takeover.
#[derive(Debug)]
struct LandsWhileReopened {
    inner: Arc<dyn ObjectStore>,
    armed: std::sync::atomic::AtomicBool,
    lands_on_read: std::sync::atomic::AtomicBool,
    held: std::sync::Mutex<
        Option<(
            ObjectStorePath,
            object_store::PutPayload,
            object_store::PutOptions,
        )>,
    >,
    /// Whether a head write is held.
    holding: std::sync::atomic::AtomicBool,
    /// Whether the held write landed.
    landed: std::sync::atomic::AtomicBool,
}

impl LandsWhileReopened {
    fn new(inner: Arc<dyn ObjectStore>) -> Self {
        Self {
            inner,
            armed: std::sync::atomic::AtomicBool::new(false),
            lands_on_read: std::sync::atomic::AtomicBool::new(false),
            held: std::sync::Mutex::new(None),
            holding: std::sync::atomic::AtomicBool::new(false),
            landed: std::sync::atomic::AtomicBool::new(false),
        }
    }
}

impl std::fmt::Display for LandsWhileReopened {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("LandsWhileReopened")
    }
}

#[async_trait::async_trait]
impl ObjectStore for LandsWhileReopened {
    async fn put_opts(
        &self,
        location: &ObjectStorePath,
        payload: object_store::PutPayload,
        opts: object_store::PutOptions,
    ) -> object_store::Result<object_store::PutResult> {
        if self.armed.load(Ordering::Acquire) && location.filename() == Some("head") {
            {
                let mut held = self.held.lock().expect("the held write");
                if !self.holding.load(Ordering::Acquire) {
                    *held = Some((location.clone(), payload, opts));
                    self.holding.store(true, Ordering::Release);
                }
            }
            return std::future::pending().await;
        }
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
        while location.filename() == Some("head")
            && self.armed.load(Ordering::Acquire)
            && self.holding.load(Ordering::Acquire)
        {
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
        let read = self.inner.get_opts(location, options).await;
        if location.filename() == Some("head") && self.lands_on_read.swap(false, Ordering::AcqRel) {
            let held = self.held.lock().expect("the held write").take();
            if let Some((path, payload, opts)) = held {
                let landed = self.inner.put_opts(&path, payload, opts).await.is_ok();
                self.landed.store(landed, Ordering::Release);
            }
        }
        read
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

/// On the current-thread runtime, so virtual time can stand in for the minute
/// the append waits to read back whether its commit landed.
#[tokio::test]
async fn an_append_that_cannot_read_back_whether_it_committed_refuses_queries_until_reload() {
    const NAME: &str = "lost_commit_response";
    let bucket: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let catalog_store = Arc::new(LostCommitResponse {
        inner: Arc::clone(&bucket),
        lands: true,
        hangs: false,
        armed: std::sync::atomic::AtomicBool::new(false),
        tripped: std::sync::atomic::AtomicBool::new(false),
    });
    let (provider, _uploads) = table_in(
        NAME,
        vec![],
        VortexConfig {
            cdc_durability: CdcDurability::File,
            inline_max_rows: 0,
            inline_max_bytes: 0,
            inline_max_buffer_bytes: 0,
            compaction_background_interval_ms: 3_600_000,
            ..VortexConfig::default()
        },
        bucket,
        Arc::clone(&catalog_store) as Arc<dyn ObjectStore>,
        NativeCatalogConfig::default(),
    )
    .await;
    for i in 0..4 {
        insert_batch(&provider, rows(i * 50..(i + 1) * 50)).await;
    }
    let staged = stage_streamed_append(&provider, 1_000..1_050).await;
    // Each wait for the location to answer ends as soon as nothing else can run.
    tokio::time::pause();
    catalog_store.armed.store(true, Ordering::Release);
    let published = staged.finish().await;
    assert!(
        catalog_store.tripped.load(Ordering::Acquire),
        "premise: the append's commit landed and its response was lost"
    );
    assert!(
        published.as_ref().is_err_and(|error| error
            .to_string()
            .contains("reading back whether it committed failed too")),
        "the append fails with its unknown outcome: {published:?}"
    );
    assert_queries_are_refused_until_reload(&provider, "once the append's outcome is unknown")
        .await;
    let appended = append(provider.clone_for_write(), rows(2_000..2_010)).await;
    assert!(
        appended
            .as_ref()
            .is_err_and(|error| error.to_string().contains(REFUSED_UNTIL_RELOAD)),
        "an append is refused until the table reloads from its catalog: {appended:?}"
    );
    catalog_store.armed.store(false, Ordering::Release);
    // Expected rows come from the generated ids, never from the table.
    let expected: Vec<i64> = (0..200).chain(1_000..1_050).collect();
    assert_eq!(
        ids_after_reopen(&provider, NAME).await,
        expected,
        "every row of the landed append once after a reopen"
    );
}

/// A table without a primary key, whose streamed appends follow the current
/// snapshot, checkpointing its catalog after every commit.
async fn keyless_table_checkpointing_each_commit(
    name: &str,
) -> (CayenneTableProvider, Arc<HeldUploads>) {
    let (provider, checkpoints) = table_checkpointing_each_commit(
        name,
        vec![],
        VortexConfig {
            cdc_durability: CdcDurability::File,
            inline_max_rows: 0,
            inline_max_bytes: 0,
            inline_max_buffer_bytes: 0,
            compaction_background_interval_ms: 3_600_000,
            ..VortexConfig::default()
        },
    )
    .await;
    assert!(
        provider.appends_follow_rewrites(),
        "premise: the table's appends follow rewrites"
    );
    (provider, checkpoints)
}

/// A streamed append staged before a compaction that is cancelled once its
/// commit is accepted publishes afterwards: it is refused until the table
/// reloads. The table no longer knows what its catalog holds: the snapshot the
/// catalog replaced, where a reopen would not serve rows the append reported
/// written, or, for a compaction in place, the same snapshot with files and
/// deletes the table has not loaded.
async fn assert_an_append_staged_before_a_cancelled_compaction_is_refused(
    name: &str,
    rewrite: Rewrite,
) {
    let (provider, checkpoints) = keyless_table_checkpointing_each_commit(name).await;
    seed(&provider).await;
    let staged = stage_streamed_append(&provider, 1_000..1_050).await;
    cancel_a_compaction_after_its_commit_is_accepted(&provider, &checkpoints, name, rewrite).await;
    let published = staged.finish().await;
    let ids = ids_after_reopen(&provider, name).await;
    assert!(
        published
            .as_ref()
            .is_err_and(|error| error.to_string().contains(REFUSED_UNTIL_RELOAD)),
        "the append staged before the cancelled {rewrite:?} compaction is refused until the table reloads, \
         not committed against the state its catalog changed: {published:?}; a reopen serves {} rows, \
         {} of them the append's",
        ids.len(),
        ids.iter().filter(|id| **id >= 1_000).count()
    );
    // Expected rows come from the generated ids, never from the table.
    let expected: Vec<i64> = (0..200).collect();
    assert_eq!(ids, expected, "every row once after a reopen");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_append_staged_before_a_full_rewrite_cancelled_on_commit_is_refused() {
    assert_an_append_staged_before_a_cancelled_compaction_is_refused(
        "staged_before_full_rewrite_cancelled",
        Rewrite::Full,
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_append_staged_before_a_subset_rewrite_cancelled_on_commit_is_refused() {
    assert_an_append_staged_before_a_cancelled_compaction_is_refused(
        "staged_before_subset_rewrite_cancelled",
        Rewrite::Subset,
    )
    .await;
}

/// Where a test cancels an inline flush, once its commit was accepted.
#[derive(Clone, Copy, Debug)]
enum InlineFlushCancel {
    /// While the commit's checkpoint uploads.
    CommitCheckpoint,
    /// After the commit returns and before the flushed files are listed.
    ListingRefresh,
}

/// An inline flush moves the table's inline rows into data files and clears
/// the inline rows in one commit, then lists the files for scans. Without a
/// primary key the commit records the files in the current snapshot's manifest;
/// with one (`primary_key`) it makes a new protected snapshot that holds them
/// live. Cancelled at `cancel` once that commit was accepted, it leaves the
/// table refusing queries until it reloads, rather than serving the inline rows
/// its catalog no longer holds, or neither copy.
async fn assert_a_cancelled_inline_flush_refuses_queries_until_reload(
    name: &str,
    primary_key: &[&str],
    cancel: InlineFlushCancel,
) {
    let (provider, checkpoints) = table_checkpointing_each_commit(
        name,
        primary_key.iter().map(ToString::to_string).collect(),
        VortexConfig {
            deletion_mode: if primary_key.is_empty() {
                VortexConfig::default().deletion_mode
            } else {
                DeletionMode::Key
            },
            inline_max_rows: 100_000,
            inline_max_bytes: 64 * 1024 * 1024,
            inline_max_buffer_bytes: 64 * 1024 * 1024,
            compaction_background_interval_ms: 3_600_000,
            ..VortexConfig::default()
        },
    )
    .await;
    seed(&provider).await;
    assert_eq!(
        provider.cached_inlined_row_count(),
        200,
        "premise: the seed rows are inline"
    );
    // Expected rows come from the generated ids, never from the table.
    let expected: Vec<i64> = (0..200).collect();
    assert_eq!(
        ids_served(&provider).await,
        Ok(expected.clone()),
        "premise: the table serves its inline rows, and its listing is warm"
    );
    let held_before = *checkpoints.held.borrow();
    let mut held = checkpoints.held.subscribe();
    let (reached_tx, reached_rx) = tokio::sync::oneshot::channel::<()>();
    match cancel {
        InlineFlushCancel::CommitCheckpoint => {
            checkpoints.armed.send_replace(true);
        }
        InlineFlushCancel::ListingRefresh => {
            *provider.test_inline_flush_pre_listing_hook.lock() = Some(Box::new(move || {
                Box::pin(async move {
                    let _ = reached_tx.send(());
                    std::future::pending::<()>().await;
                })
            }));
        }
    }
    let flusher = provider.clone_for_write();
    let flush = tokio::spawn(async move { flusher.checkpoint_inlined_data().await.map(|_| ()) });
    let reached = match cancel {
        InlineFlushCancel::CommitCheckpoint => matches!(
            tokio::time::timeout(
                std::time::Duration::from_secs(30),
                held.wait_for(|held| *held > held_before),
            )
            .await,
            Ok(Ok(_))
        ),
        InlineFlushCancel::ListingRefresh => matches!(
            tokio::time::timeout(std::time::Duration::from_secs(30), reached_rx).await,
            Ok(Ok(()))
        ),
    };
    assert!(
        reached,
        "premise: the flush's commit was accepted and the flush is at {cancel:?}"
    );
    flush.abort();
    let outcome = flush.await;
    checkpoints.armed.send_replace(false);
    assert!(
        outcome
            .as_ref()
            .is_err_and(tokio::task::JoinError::is_cancelled),
        "premise: the flush was cancelled at {cancel:?}: {outcome:?}"
    );
    assert_queries_are_refused_until_reload(&provider, "once the flush is cancelled").await;
    assert_eq!(
        ids_after_reopen(&provider, name).await,
        expected,
        "every row once after a reopen"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_inline_flush_cancelled_after_its_commit_is_accepted_refuses_queries_until_reload() {
    assert_a_cancelled_inline_flush_refuses_queries_until_reload(
        "inline_flush_cancelled_after_accept",
        &[],
        InlineFlushCancel::CommitCheckpoint,
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_inline_flush_cancelled_before_it_lists_its_files_refuses_queries_until_reload() {
    assert_a_cancelled_inline_flush_refuses_queries_until_reload(
        "inline_flush_cancelled_before_listing",
        &[],
        InlineFlushCancel::ListingRefresh,
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_keyed_inline_flush_cancelled_after_its_commit_is_accepted_refuses_queries_until_reload()
{
    assert_a_cancelled_inline_flush_refuses_queries_until_reload(
        "keyed_inline_flush_cancelled_after_accept",
        &["id"],
        InlineFlushCancel::CommitCheckpoint,
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_keyed_inline_flush_cancelled_before_it_lists_its_files_refuses_queries_until_reload() {
    assert_a_cancelled_inline_flush_refuses_queries_until_reload(
        "keyed_inline_flush_cancelled_before_listing",
        &["id"],
        InlineFlushCancel::ListingRefresh,
    )
    .await;
}

/// A checkpoint of the in-memory tier commits the tier's rows as a new
/// protected snapshot in one record, then publishes that snapshot and clears
/// the tier. Cancelled in between, it leaves the table refusing queries and
/// checkpoints until it reloads, rather than letting the next checkpoint commit
/// the tier's rows a second time, and once reopened the table serves every row
/// once.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_mem_tier_checkpoint_cancelled_before_its_publish_refuses_queries_until_reload() {
    const NAME: &str = "mem_tier_checkpoint_cancelled_after_accept";
    let (provider, _checkpoints) = table_checkpointing_each_commit(
        NAME,
        vec!["id".to_string()],
        VortexConfig {
            deletion_mode: DeletionMode::Key,
            cdc_durability: CdcDurability::Memory,
            inline_max_rows: 0,
            inline_max_bytes: 0,
            inline_max_buffer_bytes: 0,
            compaction_background_interval_ms: 3_600_000,
            ..VortexConfig::default()
        },
    )
    .await;
    provider.install_slot_advancer(Arc::new(NoopSlotAdvancer));
    let ctx = SessionContext::new();
    let write = provider
        .write_cdc_append_stream(single_batch_stream(rows(0..200)), &ctx.task_ctx())
        .await
        .expect("write into the in-memory tier");
    assert!(
        write.in_memory_epoch().is_some(),
        "premise: the rows are in the in-memory tier"
    );
    write.finish().await.expect("the in-memory write publishes");
    provider
        .flush_pending_maintenance()
        .await
        .expect("finish the write's maintenance");
    // Expected rows come from the generated ids, never from the table.
    let expected: Vec<i64> = (0..200).collect();
    assert_eq!(
        ids_served(&provider).await,
        Ok(expected.clone()),
        "premise: the table serves the tier's rows"
    );
    let (reached_tx, reached_rx) = tokio::sync::oneshot::channel::<()>();
    let reached_tx = std::sync::Mutex::new(Some(reached_tx));
    *provider.test_mem_tier_step_hook.lock() = Some(Arc::new(move |step| {
        let reached = if step == "CkStage" {
            reached_tx.lock().expect("the step hook's sender").take()
        } else {
            None
        };
        Box::pin(async move {
            if let Some(reached) = reached {
                let _ = reached.send(());
                std::future::pending::<()>().await;
            }
        })
    }));
    let checkpointer = provider.clone_for_write();
    let checkpoint =
        tokio::spawn(async move { checkpointer.checkpoint_mem_tier().await.map(|_| ()) });
    let reached = matches!(
        tokio::time::timeout(std::time::Duration::from_secs(30), reached_rx).await,
        Ok(Ok(()))
    );
    assert!(
        reached,
        "premise: the checkpoint committed and has not published its snapshot"
    );
    checkpoint.abort();
    let outcome = checkpoint.await;
    *provider.test_mem_tier_step_hook.lock() = None;
    assert!(
        outcome
            .as_ref()
            .is_err_and(tokio::task::JoinError::is_cancelled),
        "premise: the checkpoint was cancelled between its commit and its publish: {outcome:?}"
    );
    assert_queries_are_refused_until_reload(&provider, "once the checkpoint is cancelled").await;
    let again = provider.checkpoint_mem_tier().await;
    assert!(
        again
            .as_ref()
            .is_err_and(|refusal| refusal.to_string().contains(REFUSED_UNTIL_RELOAD)),
        "a following checkpoint is refused rather than commit the tier's rows again: {again:?}"
    );
    assert_eq!(
        ids_after_reopen(&provider, NAME).await,
        expected,
        "every row once after a reopen"
    );
}

/// Where a checkpoint of the in-memory tier loses the response to a head
/// write it made.
#[derive(Clone, Copy, Debug)]
enum LostAt {
    /// The commit of the checkpoint's record with the source position it
    /// acknowledges, made before the checkpoint publishes its snapshot, since
    /// readers see only what committed.
    SourcePosition,
    /// The checkpoint's own record, before it publishes its snapshot. Its
    /// commit writes the head itself only when the catalog commits each change
    /// on its own; inside the checkpoint's deferred scope it buffers.
    Record,
}

/// A checkpoint of the in-memory tier buffers its record, commits it with the
/// source position it acknowledges, then publishes the snapshot it names.
/// When the head write at `lost_at` lands but its response is
/// lost, the table refuses queries and checkpoints until it reloads, and
/// acknowledges nothing; reopened, it serves every row once, and its catalog
/// holds the position exactly when the commit that saved it landed. On the
/// current-thread runtime, so virtual time, paused once the checkpoint has
/// encoded, can stand in for the wait to read the outcome back.
async fn assert_a_mem_tier_checkpoint_whose_response_is_lost_refuses_queries_until_reload(
    name: &str,
    lost_at: LostAt,
) {
    let bucket: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let catalog_store = Arc::new(LostCommitResponse {
        inner: Arc::clone(&bucket),
        lands: true,
        hangs: false,
        armed: std::sync::atomic::AtomicBool::new(false),
        tripped: std::sync::atomic::AtomicBool::new(false),
    });
    let (provider, _uploads, native) = table_and_catalog_in(
        name,
        vec!["id".to_string()],
        VortexConfig {
            deletion_mode: DeletionMode::Key,
            cdc_durability: CdcDurability::Memory,
            inline_max_rows: 0,
            inline_max_bytes: 0,
            inline_max_buffer_bytes: 0,
            compaction_background_interval_ms: 3_600_000,
            ..VortexConfig::default()
        },
        bucket,
        Arc::clone(&catalog_store) as Arc<dyn ObjectStore>,
        // One record per batch, so a commit publishes the head before it
        // returns.
        NativeCatalogConfig {
            log: object_store_occ::headlog::HeadLogConfig {
                batch_max_records: 1,
                ..object_store_occ::headlog::HeadLogConfig::default()
            },
            commit_each_change: matches!(lost_at, LostAt::Record),
            ..NativeCatalogConfig::default()
        },
        None,
        |location| location.as_ref().ends_with(".vortex"),
    )
    .await;
    hold_off_scheduled_compaction(&provider);
    let advancer = Arc::new(PositionSavingAdvancer::new(&native, name));
    provider.install_slot_advancer(Arc::clone(&advancer) as _);
    let epoch = write_into_the_mem_tier(&provider, 0..200).await;
    // Armed once the checkpoint has encoded, so the head write that lands is
    // one of its commits. Each later step is recorded with whether the store
    // had tripped when the checkpoint reached it: `CkStage` follows the
    // record's commit, `CkPublish` the snapshot's publish.
    let store = Arc::clone(&catalog_store);
    let steps = Arc::new(std::sync::Mutex::new(Vec::<(&'static str, bool)>::new()));
    let reached = Arc::clone(&steps);
    *provider.test_mem_tier_step_hook.lock() = Some(Arc::new(move |step| {
        if step == "CkPrecompute" {
            tokio::time::pause();
            store.armed.store(true, Ordering::Release);
        } else if store.armed.load(Ordering::Acquire) {
            reached
                .lock()
                .expect("the steps reached")
                .push((step, store.tripped.load(Ordering::Acquire)));
        }
        Box::pin(async {})
    }));
    let checkpointed = provider.checkpoint_mem_tier().await;
    *provider.test_mem_tier_step_hook.lock() = None;
    let steps = steps.lock().expect("the steps reached").clone();
    // Either commit comes before the checkpoint publishes its snapshot, so a
    // lost response stops it before `CkStage`.
    let lost_where_intended = !steps.iter().any(|(step, _)| *step == "CkStage");
    assert!(
        catalog_store.tripped.load(Ordering::Acquire) && lost_where_intended,
        "premise: the response lost is the {lost_at:?} commit's (steps reached after arming, with whether the store had tripped: {steps:?})"
    );
    let Err(error) = checkpointed else {
        panic!("premise: the checkpoint reports its commit failed: {checkpointed:?}");
    };
    eprintln!("the checkpoint failed: {error}");
    assert_queries_are_refused_until_reload(&provider, "once the checkpoint's outcome is unknown")
        .await;
    catalog_store.armed.store(false, Ordering::Release);
    let again = provider.checkpoint_mem_tier().await;
    assert!(
        again
            .as_ref()
            .is_err_and(|refusal| refusal.to_string().contains(REFUSED_UNTIL_RELOAD)),
        "a following checkpoint is refused rather than commit the tier's rows again: {again:?}"
    );
    // Expected rows come from the generated ids, never from the table.
    let expected: Vec<i64> = (0..200).collect();
    assert_eq!(
        ids_after_reopen(&provider, name).await,
        expected,
        "every row of the landed checkpoint once after a reopen"
    );
    // The position commits with the record only when the record waits for
    // it; a record committed on its own lands before any position is saved.
    let saved = match lost_at {
        LostAt::SourcePosition => Some(epoch),
        LostAt::Record => None,
    };
    assert_eq!(
        (advancer.acknowledged(), advancer.saved().await),
        (Vec::new(), saved),
        "the checkpoint acknowledges nothing, and its catalog holds the position exactly when it landed"
    );
}

#[tokio::test]
async fn a_mem_tier_checkpoint_whose_source_position_response_is_lost_refuses_queries_until_reload()
{
    assert_a_mem_tier_checkpoint_whose_response_is_lost_refuses_queries_until_reload(
        "mem_tier_lost_source_position_response",
        LostAt::SourcePosition,
    )
    .await;
}

#[tokio::test]
async fn a_mem_tier_checkpoint_whose_record_response_is_lost_refuses_queries_until_reload() {
    assert_a_mem_tier_checkpoint_whose_response_is_lost_refuses_queries_until_reload(
        "mem_tier_lost_record_response",
        LostAt::Record,
    )
    .await;
}

/// Records the epochs a table acknowledges to its source.
#[derive(Default)]
struct RecordingAdvancer(std::sync::Mutex<Vec<u64>>);

#[async_trait::async_trait]
impl crate::provider::mem_tier::SlotAdvancer for RecordingAdvancer {
    async fn on_checkpoint_durable(&self, durable_epoch: u64) {
        self.0
            .lock()
            .expect("the recorded epochs")
            .push(durable_epoch);
    }
}

/// A checkpoint of the in-memory tier publishes its snapshot in memory, then
/// commits the record that holds it. When that commit does not land, the
/// catalog reads back a state without the snapshot. The table must not go on
/// serving it and let a later checkpoint acknowledge the source past its rows,
/// which a restart then never replays: every row of an acknowledged epoch is in
/// the reopened table, and the next checkpoint is refused until the table
/// reloads.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_mem_tier_checkpoint_whose_commit_does_not_land_acknowledges_no_row_its_catalog_lacks() {
    const NAME: &str = "mem_tier_commit_not_landed";
    let bucket: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let catalog_store = Arc::new(LostCommitResponse {
        inner: Arc::clone(&bucket),
        lands: false,
        hangs: false,
        armed: std::sync::atomic::AtomicBool::new(false),
        tripped: std::sync::atomic::AtomicBool::new(false),
    });
    let (provider, _uploads) = table_in(
        NAME,
        vec!["id".to_string()],
        VortexConfig {
            deletion_mode: DeletionMode::Key,
            cdc_durability: CdcDurability::Memory,
            inline_max_rows: 0,
            inline_max_bytes: 0,
            inline_max_buffer_bytes: 0,
            compaction_background_interval_ms: 3_600_000,
            ..VortexConfig::default()
        },
        bucket,
        Arc::clone(&catalog_store) as Arc<dyn ObjectStore>,
        NativeCatalogConfig {
            log: object_store_occ::headlog::HeadLogConfig {
                batch_max_records: 1,
                ..object_store_occ::headlog::HeadLogConfig::default()
            },
            // The catalog reads its state back soon after the location answers.
            retry_delay: std::time::Duration::from_millis(10),
            ..NativeCatalogConfig::default()
        },
    )
    .await;
    hold_off_scheduled_compaction(&provider);
    let acknowledged = Arc::new(RecordingAdvancer::default());
    provider.install_slot_advancer(Arc::clone(&acknowledged) as _);
    let ctx = SessionContext::new();
    let mut written: Vec<(u64, std::ops::Range<i64>)> = Vec::new();
    let first = provider
        .write_cdc_append_stream(single_batch_stream(rows(0..200)), &ctx.task_ctx())
        .await
        .expect("write into the in-memory tier");
    written.push((
        first
            .in_memory_epoch()
            .expect("premise: the rows are in the in-memory tier"),
        0..200,
    ));
    first.finish().await.expect("the in-memory write publishes");
    provider
        .flush_pending_maintenance()
        .await
        .expect("finish the write's maintenance");
    // Armed once the checkpoint has encoded, so the head write that fails is
    // its record's.
    let store = Arc::clone(&catalog_store);
    *provider.test_mem_tier_step_hook.lock() = Some(Arc::new(move |step| {
        if step == "CkPrecompute" {
            store.armed.store(true, Ordering::Release);
        }
        Box::pin(async {})
    }));
    let checkpointed = provider.checkpoint_mem_tier().await;
    *provider.test_mem_tier_step_hook.lock() = None;
    assert!(
        catalog_store.tripped.load(Ordering::Acquire),
        "premise: the checkpoint's record did not land (checkpoint: {checkpointed:?})"
    );
    catalog_store.armed.store(false, Ordering::Release);
    // The source goes on: more rows, and the next checkpoint.
    let second = provider
        .write_cdc_append_stream(single_batch_stream(rows(200..250)), &ctx.task_ctx())
        .await;
    if let Ok(second) = second {
        if let Some(epoch) = second.in_memory_epoch() {
            written.push((epoch, 200..250));
        }
        let _ = second.finish().await;
    }
    let again = provider.checkpoint_mem_tier().await;
    let reopened = ids_after_reopen(&provider, NAME).await;
    let acked = acknowledged
        .0
        .lock()
        .expect("the recorded epochs")
        .iter()
        .copied()
        .max();
    // Expected rows come from the generated ids of the epochs acknowledged,
    // never from the table.
    let acknowledged_rows: Vec<i64> = written
        .iter()
        .filter(|(epoch, _)| acked.is_some_and(|acked| *epoch <= acked))
        .flat_map(|(_, ids)| ids.clone())
        .collect();
    let missing: Vec<i64> = acknowledged_rows
        .iter()
        .copied()
        .filter(|id| reopened.binary_search(id).is_err())
        .collect();
    assert!(
        missing.is_empty(),
        "the source was acknowledged through epoch {acked:?}, but a reopen lacks {} of those rows (first checkpoint: {checkpointed:?}; next: {again:?})",
        missing.len()
    );
    assert!(
        again
            .as_ref()
            .is_err_and(|refusal| refusal.to_string().contains(REFUSED_UNTIL_RELOAD)),
        "the next checkpoint is refused until the table reloads: {again:?}"
    );
}

/// Saves the source position a checkpoint covers in the table's catalog, as a
/// source's position store does, and records the epochs it acknowledges.
struct PositionSavingAdvancer {
    catalog: Arc<ObjectNativeCatalog>,
    /// `<store>/<dataset>`, as a source's position store names it.
    key: String,
    acknowledged: std::sync::Mutex<Vec<u64>>,
    /// What happens to the next position it records.
    fault: std::sync::Mutex<Option<PositionFault>>,
    /// Whether the next acknowledgement waits forever, as one waiting on a
    /// source that does not answer.
    blocks_acknowledgement: std::sync::atomic::AtomicBool,
    /// Whether an acknowledgement is waiting.
    acknowledgement_waiting: std::sync::atomic::AtomicBool,
    /// How many positions it was asked to record, refused ones included.
    records_asked: std::sync::atomic::AtomicUsize,
    /// Set by [`Self::hold_next_record`].
    held_record: std::sync::Mutex<Option<HeldRecord>>,
}

/// Signalled once a held record has begun, and the notification that lets it
/// write.
type HeldRecord = (tokio::sync::oneshot::Sender<()>, Arc<tokio::sync::Notify>);

/// What happens to the next position a [`PositionSavingAdvancer`] records.
enum PositionFault {
    /// The position store refuses it.
    Fails,
    /// It is buffered, and then a commit to the same table made outside the
    /// scope that recorded it carries it while the location drops head writes
    /// ([`commit_lost_by_the_location`]); what that commit returned is kept in
    /// `outcome`.
    LostByAnotherCommit {
        catalog: Arc<dyn MetadataCatalog>,
        table_id: String,
        name: &'static str,
        store: Arc<LostCommitResponse>,
        outcome: Arc<std::sync::Mutex<Option<String>>>,
    },
}

impl PositionSavingAdvancer {
    fn new(catalog: &Arc<ObjectNativeCatalog>, dataset: &str) -> Self {
        Self {
            catalog: Arc::clone(catalog),
            key: format!("spice_sys_applied_lsn/{dataset}"),
            acknowledged: std::sync::Mutex::new(Vec::new()),
            fault: std::sync::Mutex::new(None),
            blocks_acknowledgement: std::sync::atomic::AtomicBool::new(false),
            acknowledgement_waiting: std::sync::atomic::AtomicBool::new(false),
            records_asked: std::sync::atomic::AtomicUsize::new(0),
            held_record: std::sync::Mutex::new(None),
        }
    }

    /// The next position it records waits, once it has begun, until the
    /// returned notification: the receiver hears when it has begun.
    fn hold_next_record(&self) -> (tokio::sync::oneshot::Receiver<()>, Arc<tokio::sync::Notify>) {
        let (begun, beginning) = tokio::sync::oneshot::channel();
        let release = Arc::new(tokio::sync::Notify::new());
        *self.held_record.lock().expect("the held record") = Some((begun, Arc::clone(&release)));
        (beginning, release)
    }

    fn records_asked(&self) -> usize {
        self.records_asked.load(Ordering::Acquire)
    }

    fn with_fault(self, fault: PositionFault) -> Self {
        *self.fault.lock().expect("the position fault") = Some(fault);
        self
    }

    /// Its next acknowledgement waits forever.
    fn with_blocked_acknowledgement(self) -> Self {
        self.blocks_acknowledgement.store(true, Ordering::Release);
        self
    }

    fn acknowledgement_waiting(&self) -> bool {
        self.acknowledgement_waiting.load(Ordering::Acquire)
    }

    fn acknowledged(&self) -> Vec<u64> {
        self.acknowledged
            .lock()
            .expect("the acknowledged epochs")
            .clone()
    }

    /// The position the catalog holds, as a restart reads it.
    async fn saved(&self) -> Option<u64> {
        self.catalog
            .sidecar_value(&self.key)
            .await
            .expect("read the saved position")
            .map(|bytes| {
                u64::from_be_bytes(
                    bytes
                        .as_slice()
                        .try_into()
                        .expect("a saved position is 8 bytes"),
                )
            })
    }
}

#[async_trait::async_trait]
impl crate::provider::mem_tier::SlotAdvancer for PositionSavingAdvancer {
    async fn on_checkpoint_durable(&self, durable_epoch: u64) {
        if self.blocks_acknowledgement.swap(false, Ordering::AcqRel) {
            self.acknowledgement_waiting.store(true, Ordering::Release);
            std::future::pending::<()>().await;
        }
        self.acknowledged
            .lock()
            .expect("the acknowledged epochs")
            .push(durable_epoch);
    }

    async fn record_position(&self, durable_epoch: u64) -> std::result::Result<(), String> {
        self.records_asked.fetch_add(1, Ordering::AcqRel);
        let held = self.held_record.lock().expect("the held record").take();
        if let Some((begun, release)) = held {
            let _ = begun.send(());
            release.notified().await;
        }
        let fault = self.fault.lock().expect("the position fault").take();
        if matches!(fault, Some(PositionFault::Fails)) {
            return Err("the position store refused the write".to_string());
        }
        self.catalog
            .set_sidecar_value(&self.key, Some(durable_epoch.to_be_bytes().to_vec()))
            .await
            .map_err(|error| error.to_string())?;
        if let Some(PositionFault::LostByAnotherCommit {
            catalog,
            table_id,
            name,
            store,
            outcome,
        }) = fault
        {
            let lost = tokio::spawn(commit_lost_by_the_location(catalog, table_id, name, store))
                .await
                .expect("the competing commit's task");
            *outcome.lock().expect("the competing commit's result") = Some(lost);
        }
        Ok(())
    }
}

/// The source position the catalog in `store` holds for `dataset`, read by a
/// catalog opened anew from the store, as a restart reads it.
async fn saved_after_reopen(store: Arc<dyn ObjectStore>, dataset: &str) -> Option<u64> {
    let reopened = ObjectNativeCatalog::open_or_create_at(
        store,
        ObjectStorePath::from(CATALOG_PREFIX),
        LOCATION,
    )
    .await
    .expect("reopen the catalog");
    reopened
        .sidecar_value(&format!("spice_sys_applied_lsn/{dataset}"))
        .await
        .expect("read the saved position")
        .map(|bytes| {
            u64::from_be_bytes(
                bytes
                    .as_slice()
                    .try_into()
                    .expect("a saved position is 8 bytes"),
            )
        })
}

/// Commit to `table_id` from a task of its own, outside any write's scope,
/// while `store` drops head writes, then wait for the catalog to read its state
/// back: what the commit returned, and whether the read-back finished.
async fn commit_lost_by_the_location(
    catalog: Arc<dyn MetadataCatalog>,
    table_id: String,
    name: &'static str,
    store: Arc<LostCommitResponse>,
) -> String {
    store.armed.store(true, Ordering::Release);
    let committed = catalog.clear_table_statistics(&table_id).await;
    store.armed.store(false, Ordering::Release);
    let read_back = catalog_read_back(catalog.as_ref(), name).await;
    format!("{committed:?}; read back: {read_back}")
}

/// Whether the catalog serves `name` again within 30 s, as it does once it
/// has read its state back.
async fn catalog_read_back(catalog: &dyn MetadataCatalog, name: &str) -> bool {
    tokio::time::timeout(std::time::Duration::from_secs(30), async {
        while catalog.get_table(name).await.is_err() {
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    })
    .await
    .is_ok()
}

/// A keyed table in the object-native location whose change-stream writes stay
/// in its in-memory tier until a checkpoint or a seal, with its catalog's log
/// in `catalog_store`, which reads its state back soon after it answers.
async fn memory_cdc_table_in(
    name: &str,
    bucket: Arc<dyn ObjectStore>,
    catalog_store: Arc<dyn ObjectStore>,
) -> (CayenneTableProvider, Arc<ObjectNativeCatalog>) {
    let shards = VortexConfig::default().cdc_mem_tier_shards;
    memory_cdc_table_with_shards_in(name, bucket, catalog_store, shards).await
}

/// [`memory_cdc_table_in`], with its in-memory tier split into `shards`.
async fn memory_cdc_table_with_shards_in(
    name: &str,
    bucket: Arc<dyn ObjectStore>,
    catalog_store: Arc<dyn ObjectStore>,
    shards: usize,
) -> (CayenneTableProvider, Arc<ObjectNativeCatalog>) {
    let seal_age_ms = VortexConfig::default().cdc_mem_tier_seal_age_ms;
    memory_cdc_table_with_config_in(name, bucket, catalog_store, shards, seal_age_ms).await
}

/// [`memory_cdc_table_with_shards_in`], sealing its tier every `seal_age_ms`.
async fn memory_cdc_table_with_config_in(
    name: &str,
    bucket: Arc<dyn ObjectStore>,
    catalog_store: Arc<dyn ObjectStore>,
    shards: usize,
    seal_age_ms: u64,
) -> (CayenneTableProvider, Arc<ObjectNativeCatalog>) {
    let (provider, _uploads, native) = table_and_catalog_in(
        name,
        vec!["id".to_string()],
        VortexConfig {
            deletion_mode: DeletionMode::Key,
            cdc_durability: CdcDurability::Memory,
            cdc_mem_tier_shards: shards,
            cdc_mem_tier_seal_age_ms: seal_age_ms,
            inline_max_rows: 0,
            inline_max_bytes: 0,
            inline_max_buffer_bytes: 0,
            compaction_background_interval_ms: 3_600_000,
            ..VortexConfig::default()
        },
        bucket,
        catalog_store,
        NativeCatalogConfig {
            log: object_store_occ::headlog::HeadLogConfig {
                batch_max_records: 1,
                ..object_store_occ::headlog::HeadLogConfig::default()
            },
            retry_delay: std::time::Duration::from_millis(10),
            ..NativeCatalogConfig::default()
        },
        None,
        |_| false,
    )
    .await;
    hold_off_scheduled_compaction(&provider);
    (provider, native)
}

/// A checkpoint of the in-memory tier buffers its record, commits it, and only
/// then publishes the snapshot it names in memory and acknowledges its source.
/// A commit to the same table made between the buffering and the checkpoint's
/// commit, outside the checkpoint, publishes the buffered record with its own
/// change; when that publish does not land, the catalog reads its state back
/// without the record.
/// The checkpoint must not then commit its position alone and acknowledge its
/// source past rows its catalog lacks, which a restart never replays: it
/// acknowledges nothing and saves no position. Its rows never left the
/// in-memory tier, so the table goes on serving them, and a later checkpoint
/// commits them.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_mem_tier_checkpoint_whose_record_another_commit_lost_acknowledges_nothing() {
    const NAME: &str = "mem_tier_record_lost_by_another_commit";
    let bucket: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let catalog_store = Arc::new(LostCommitResponse {
        inner: Arc::clone(&bucket),
        lands: false,
        hangs: false,
        armed: std::sync::atomic::AtomicBool::new(false),
        tripped: std::sync::atomic::AtomicBool::new(false),
    });
    let (provider, _uploads, native) = table_and_catalog_in(
        NAME,
        vec!["id".to_string()],
        VortexConfig {
            deletion_mode: DeletionMode::Key,
            cdc_durability: CdcDurability::Memory,
            inline_max_rows: 0,
            inline_max_bytes: 0,
            inline_max_buffer_bytes: 0,
            compaction_background_interval_ms: 3_600_000,
            ..VortexConfig::default()
        },
        bucket,
        Arc::clone(&catalog_store) as Arc<dyn ObjectStore>,
        NativeCatalogConfig {
            log: object_store_occ::headlog::HeadLogConfig {
                batch_max_records: 1,
                ..object_store_occ::headlog::HeadLogConfig::default()
            },
            // The catalog reads its state back soon after the location answers.
            retry_delay: std::time::Duration::from_millis(10),
            ..NativeCatalogConfig::default()
        },
        None,
        |location| location.as_ref().ends_with(".vortex"),
    )
    .await;
    hold_off_scheduled_compaction(&provider);
    let advancer = Arc::new(PositionSavingAdvancer::new(&native, NAME));
    provider.install_slot_advancer(Arc::clone(&advancer) as _);
    let ctx = SessionContext::new();
    let write = provider
        .write_cdc_append_stream(single_batch_stream(rows(0..200)), &ctx.task_ctx())
        .await
        .expect("write into the in-memory tier");
    let epoch = write
        .in_memory_epoch()
        .expect("premise: the rows are in the in-memory tier");
    write.finish().await.expect("the in-memory write publishes");
    provider
        .flush_pending_maintenance()
        .await
        .expect("finish the write's maintenance");
    // Once the checkpoint has buffered its record, and before it commits:
    // another task, outside the checkpoint's deferred scope, commits
    // to the same table while the location drops head writes, and the catalog
    // reads its state back before the checkpoint goes on.
    let catalog = Arc::clone(provider.catalog());
    let table_id = provider.table_id().to_string();
    let store = Arc::clone(&catalog_store);
    let other = Arc::new(std::sync::Mutex::new(None::<String>));
    let other_result = Arc::clone(&other);
    *provider.test_checkpoint_buffered_hook.lock() = Some(Box::new(move || {
        Box::pin(async move {
            let competing = tokio::spawn(async move {
                store.armed.store(true, Ordering::Release);
                let committed = catalog.clear_table_statistics(&table_id).await;
                store.armed.store(false, Ordering::Release);
                let read_back = tokio::time::timeout(std::time::Duration::from_secs(30), async {
                    while catalog.get_table(NAME).await.is_err() {
                        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
                    }
                })
                .await
                .is_ok();
                format!("{committed:?}; read back: {read_back}")
            });
            let outcome = competing.await.expect("the competing commit's task");
            *other_result.lock().expect("the competing commit's result") = Some(outcome);
        })
    }));
    let checkpointed = provider.checkpoint_mem_tier().await;
    assert!(
        provider
            .test_checkpoint_buffered_hook
            .lock()
            .take()
            .is_none(),
        "premise: the checkpoint reached the window between buffering and committing its record"
    );
    let other = other.lock().expect("the competing commit's result").clone();
    assert!(
        catalog_store.tripped.load(Ordering::Acquire)
            && other.as_deref().is_some_and(
                |other| other.starts_with("Err(") && other.ends_with("read back: true")
            ),
        "premise: the competing commit carried the checkpoint's record and did not land, and the catalog read its state back (competing commit: {other:?})"
    );
    let reopened = ids_after_reopen(&provider, NAME).await;
    let acknowledged = advancer.acknowledged();
    // Expected rows come from the generated ids, never from the table.
    let acknowledged_rows: Vec<i64> = if acknowledged.iter().any(|acked| *acked >= epoch) {
        (0..200).collect()
    } else {
        Vec::new()
    };
    let missing: Vec<i64> = acknowledged_rows
        .iter()
        .copied()
        .filter(|id| reopened.binary_search(id).is_err())
        .collect();
    assert!(
        missing.is_empty(),
        "the source was acknowledged through {acknowledged:?} (the rows' epoch is {epoch}), but a reopen lacks {} of those rows (checkpoint: {checkpointed:?})",
        missing.len()
    );
    assert_eq!(
        (acknowledged, advancer.saved().await),
        (Vec::new(), None),
        "the checkpoint acknowledges nothing and saves no position (checkpoint: {checkpointed:?})"
    );
    assert!(
        checkpointed.is_err(),
        "the checkpoint reports that it did not commit: {checkpointed:?}"
    );
    // The checkpoint commits its record before its rows leave the in-memory
    // tier, so the lost record took no row from the table: it goes on serving
    // every row from the tier, and a following checkpoint commits them.
    // Expected rows come from the generated ids, never from the table.
    let expected: Vec<i64> = (0..200).collect();
    assert_eq!(
        ids_served(&provider).await,
        Ok(expected.clone()),
        "once the checkpoint's record is lost, the table serves its rows from the in-memory tier"
    );
    let again = provider.checkpoint_mem_tier().await;
    assert!(
        again.is_ok(),
        "a following checkpoint commits the rows: {again:?}"
    );
    assert_eq!(
        ids_after_reopen(&provider, NAME).await,
        expected,
        "a reopen after the following checkpoint holds every row"
    );
}

/// Writes `ids` into `provider`'s in-memory tier and finishes the write's
/// maintenance, returning the write's epoch.
async fn write_into_the_mem_tier(
    provider: &CayenneTableProvider,
    ids: std::ops::Range<i64>,
) -> u64 {
    let ctx = SessionContext::new();
    let write = provider
        .write_cdc_append_stream(single_batch_stream(rows(ids)), &ctx.task_ctx())
        .await
        .expect("write into the in-memory tier");
    let epoch = write
        .in_memory_epoch()
        .expect("premise: the rows are in the in-memory tier");
    write.finish().await.expect("the in-memory write publishes");
    provider
        .flush_pending_maintenance()
        .await
        .expect("finish the write's maintenance");
    epoch
}

/// An upserting table whose in-memory tier, after a first checkpoint made ids
/// 0..200 durable, deletes the durable ids 0..50, rewrites the durable ids
/// 100..150 and adds ids 200..250: its next checkpoint writes delete vectors,
/// nets 50 superseded rows out of its row count, and writes a snapshot. Its
/// catalog holds back the uploads `holds` names while `uploads.armed` is set.
/// Its delete vectors are objects, so an upload of one can be held.
async fn table_whose_next_checkpoint_writes_delete_vectors(
    name: &str,
    holds: fn(&ObjectStorePath) -> bool,
) -> (CayenneTableProvider, Arc<HeldUploads>) {
    let bucket: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let (provider, uploads, _) = table_and_catalog_with_deletion_vectors_in(
        name,
        vec!["id".to_string()],
        VortexConfig {
            deletion_mode: DeletionMode::Key,
            cdc_durability: CdcDurability::Memory,
            inline_max_rows: 0,
            inline_max_bytes: 0,
            inline_max_buffer_bytes: 0,
            compaction_background_interval_ms: 3_600_000,
            ..VortexConfig::default()
        },
        Arc::clone(&bucket),
        bucket,
        NativeCatalogConfig::default(),
        // In-memory deletes need an upserting table.
        Some(OnConflict::Upsert(ColumnReference::new(vec!["id".into()]))),
        holds,
        InlineDeletionVectors::Never,
    )
    .await;
    hold_off_scheduled_compaction(&provider);
    provider.install_slot_advancer(Arc::new(NoopSlotAdvancer));
    write_into_the_mem_tier(&provider, 0..200).await;
    provider
        .checkpoint_mem_tier()
        .await
        .expect("the first checkpoint makes the rows durable");
    let keys = RecordBatch::try_new(
        Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)])),
        vec![Arc::new(Int64Array::from((0..50).collect::<Vec<i64>>()))],
    )
    .expect("the deleted keys");
    let deleted = provider
        .write_cdc_delete_keys_in_memory(&keys)
        .await
        .expect("delete in the in-memory tier");
    assert!(
        deleted.is_some(),
        "premise: the deletes are in the in-memory tier"
    );
    write_into_the_mem_tier(&provider, 100..150).await;
    write_into_the_mem_tier(&provider, 200..250).await;
    (provider, uploads)
}

/// The row count the table's catalog maintains.
async fn maintained_row_count(provider: &CayenneTableProvider) -> Option<i64> {
    provider
        .catalog()
        .get_table_statistics(provider.table_id())
        .await
        .expect("read the table's statistics")
        .map(|statistics| statistics.num_rows)
}

/// A checkpoint of the in-memory tier writes the delete vectors of the keys the
/// tier deleted before it commits its record. Cancelled while it writes them,
/// it has committed nothing, so the table goes on serving queries and taking
/// checkpoints rather than refusing them until it reloads, its next checkpoint
/// still nets the rows the tier superseded out of the table's row count, and it
/// serves every row once after a reopen.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_mem_tier_checkpoint_cancelled_before_its_commit_keeps_serving_queries() {
    const NAME: &str = "mem_tier_checkpoint_cancelled_before_commit";
    let (provider, uploads) = table_whose_next_checkpoint_writes_delete_vectors(NAME, |location| {
        location
            .filename()
            .is_some_and(|name| name.starts_with("delete_"))
    })
    .await;
    let held_before = *uploads.held.borrow();
    let mut held = uploads.held.subscribe();
    uploads.armed.send_replace(true);
    let checkpointer = provider.clone_for_write();
    let checkpoint =
        tokio::spawn(async move { checkpointer.checkpoint_mem_tier().await.map(|_| ()) });
    let reached = matches!(
        tokio::time::timeout(
            std::time::Duration::from_secs(30),
            held.wait_for(|held| *held > held_before),
        )
        .await,
        Ok(Ok(_))
    );
    assert!(
        reached,
        "premise: the checkpoint is writing a delete vector"
    );
    checkpoint.abort();
    let outcome = checkpoint.await;
    uploads.armed.send_replace(false);
    assert!(
        outcome
            .as_ref()
            .is_err_and(tokio::task::JoinError::is_cancelled),
        "premise: the checkpoint was cancelled while it wrote a delete vector: {outcome:?}"
    );
    // Expected rows come from the generated ids, never from the table.
    let expected: Vec<i64> = (50..250).collect();
    assert_eq!(
        ids_served(&provider).await,
        Ok(expected.clone()),
        "the table serves its rows once the checkpoint is cancelled before its commit"
    );
    let again = provider.checkpoint_mem_tier().await;
    assert!(
        again.is_ok(),
        "a following checkpoint commits the tier: {again:?}"
    );
    // The same writes and one checkpoint, never cancelled, are the oracle for
    // the row count the catalog maintains.
    let (uncancelled, _) = table_whose_next_checkpoint_writes_delete_vectors(
        "mem_tier_checkpoint_not_cancelled",
        |_| false,
    )
    .await;
    uncancelled
        .checkpoint_mem_tier()
        .await
        .expect("the uncancelled table's checkpoint commits the tier");
    let counts = (
        maintained_row_count(&provider).await,
        maintained_row_count(&uncancelled).await,
    );
    assert!(
        counts.1.is_some(),
        "premise: the uncancelled table maintains a row count"
    );
    assert_eq!(
        counts.0, counts.1,
        "a checkpoint cancelled before its commit leaves the supersedes it took owed to the next one"
    );
    assert_eq!(
        ids_after_reopen(&provider, NAME).await,
        expected,
        "every row once after a reopen"
    );
}

/// An inline flush of a table without a primary key buffers the record that
/// lists its files in the current snapshot and clears the inline rows, then
/// commits it. A commit to the same table made meanwhile, outside the flush,
/// publishes that record with its own change; when that publish does not land,
/// the catalog reads its state back without it. The flush must not then go on
/// as if it had committed, serving files its catalog does not list in place of
/// inline rows its catalog still holds: it fails and keeps serving the inline
/// rows, which it clears in memory only once its record commits. A later flush
/// of the same table writes those rows again and records only its own files,
/// so it serves every row once, and so does a reopen.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_inline_flush_whose_record_another_commit_lost_keeps_serving_its_inline_rows_and_a_later_flush_serves_them_once()
 {
    const NAME: &str = "inline_flush_record_lost_by_another_commit";
    let bucket: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let catalog_store = Arc::new(LostCommitResponse {
        inner: Arc::clone(&bucket),
        lands: false,
        hangs: false,
        armed: std::sync::atomic::AtomicBool::new(false),
        tripped: std::sync::atomic::AtomicBool::new(false),
    });
    let (provider, _uploads) = table_in(
        NAME,
        vec![],
        VortexConfig {
            inline_max_rows: 100_000,
            inline_max_bytes: 64 * 1024 * 1024,
            inline_max_buffer_bytes: 64 * 1024 * 1024,
            compaction_background_interval_ms: 3_600_000,
            ..VortexConfig::default()
        },
        bucket,
        Arc::clone(&catalog_store) as Arc<dyn ObjectStore>,
        NativeCatalogConfig {
            log: object_store_occ::headlog::HeadLogConfig {
                batch_max_records: 1,
                ..object_store_occ::headlog::HeadLogConfig::default()
            },
            // The catalog reads its state back soon after the location answers.
            retry_delay: std::time::Duration::from_millis(10),
            ..NativeCatalogConfig::default()
        },
    )
    .await;
    hold_off_scheduled_compaction(&provider);
    seed(&provider).await;
    assert_eq!(
        provider.cached_inlined_row_count(),
        200,
        "premise: the seed rows are inline"
    );
    // Expected rows come from the generated ids, never from the table.
    let expected: Vec<i64> = (0..200).collect();
    let catalog = Arc::clone(provider.catalog());
    let table_id = provider.table_id().to_string();
    let store = Arc::clone(&catalog_store);
    let competing = Arc::new(std::sync::Mutex::new(None::<String>));
    let competing_result = Arc::clone(&competing);
    *provider.test_inline_flush_pre_commit_hook.lock() = Some(Box::new(move || {
        Box::pin(async move {
            let outcome = tokio::spawn(async move {
                store.armed.store(true, Ordering::Release);
                let committed = catalog.clear_table_statistics(&table_id).await;
                store.armed.store(false, Ordering::Release);
                let read_back = tokio::time::timeout(std::time::Duration::from_secs(30), async {
                    while catalog.get_table(NAME).await.is_err() {
                        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
                    }
                })
                .await
                .is_ok();
                format!("{committed:?}; read back: {read_back}")
            })
            .await
            .expect("the competing commit's task");
            *competing_result
                .lock()
                .expect("the competing commit's result") = Some(outcome);
        })
    }));
    let flushed = provider.checkpoint_inlined_data().await;
    let competing = competing
        .lock()
        .expect("the competing commit's result")
        .clone();
    assert!(
        catalog_store.tripped.load(Ordering::Acquire)
            && competing.as_deref().is_some_and(
                |outcome| outcome.starts_with("Err(") && outcome.ends_with("read back: true")
            ),
        "premise: the competing commit carried the flush's record and did not land, and the catalog read its state back (competing commit: {competing:?})"
    );
    assert!(
        flushed.is_err(),
        "the flush reports that it did not commit: {flushed:?}"
    );
    assert_eq!(
        ids_served(&provider).await,
        Ok(expected.clone()),
        "the table keeps serving the inline rows its catalog still holds"
    );
    *provider.test_inline_flush_pre_commit_hook.lock() = None;
    let flushed_again = provider.checkpoint_inlined_data().await;
    assert!(
        flushed_again.is_ok(),
        "a later flush commits: {flushed_again:?}"
    );
    assert_eq!(
        (
            provider.cached_inlined_row_count(),
            ids_served(&provider).await
        ),
        (0, Ok(expected.clone())),
        "the later flush serves every row once, from its own files"
    );
    assert_eq!(
        ids_after_reopen(&provider, NAME).await,
        expected,
        "every row once after a reopen"
    );
}

/// A commit to the same table made outside a checkpoint's scope can carry the
/// checkpoint's buffered record and land it, and its caller can be cancelled
/// before it learns so. The catalog reads its state back with the record in
/// it, so the checkpoint saves its source position and acknowledges its
/// source: refused, it would leave its source to replay rows its catalog
/// already holds, which a table without a primary key appends twice.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_mem_tier_checkpoint_whose_record_a_cancelled_commit_landed_acknowledges_its_source() {
    a_checkpoint_whose_record_a_cancelled_commit_landed(
        "mem_tier_record_landed_by_a_cancelled_commit",
        false,
    )
    .await;
}

/// The same, with reads of the dataset's head failing once each while the
/// catalog reads its state back, as reads that time out do: its first read of
/// the head, and its first after the log took itself over. A recovery whose
/// read fails tries again, and the writes the carrying commit carried wait for
/// the history a successful one replays, which tells whether it landed: a read
/// that failed must not tell the checkpoint its record was dropped, which
/// would leave its source to resend rows its catalog holds.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_mem_tier_checkpoint_whose_record_a_cancelled_commit_landed_acknowledges_its_source_when_a_later_head_read_fails()
 {
    a_checkpoint_whose_record_a_cancelled_commit_landed(
        "mem_tier_record_landed_head_read_fails",
        true,
    )
    .await;
}

/// The body of the two tests above; with `fail_head_read`, the catalog's
/// first head read while it reads its state back fails, and so does its first
/// after the log's takeover.
async fn a_checkpoint_whose_record_a_cancelled_commit_landed(
    name: &'static str,
    fail_head_read: bool,
) {
    let bucket: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let head_reads = Arc::new(FailsHeadReadAfterHeadWrite::new(Arc::clone(&bucket)));
    let catalog_store = Arc::new(LostCommitResponse {
        inner: Arc::clone(&head_reads) as Arc<dyn ObjectStore>,
        lands: true,
        hangs: true,
        armed: std::sync::atomic::AtomicBool::new(false),
        tripped: std::sync::atomic::AtomicBool::new(false),
    });
    let (provider, native) = memory_cdc_table_in(
        name,
        bucket,
        Arc::clone(&catalog_store) as Arc<dyn ObjectStore>,
    )
    .await;
    let advancer = Arc::new(PositionSavingAdvancer::new(&native, name));
    provider.install_slot_advancer(Arc::clone(&advancer) as _);
    let epoch = write_into_the_mem_tier(&provider, 0..200).await;
    // Once the checkpoint has published its snapshot in memory, and before it
    // commits: another task commits to the same table, its head write lands
    // and never answers, it is cancelled, and the catalog reads its state back.
    let catalog = Arc::clone(provider.catalog());
    let table_id = provider.table_id().to_string();
    let store = Arc::clone(&catalog_store);
    let reads = Arc::clone(&head_reads);
    let other = Arc::new(std::sync::Mutex::new(None::<String>));
    let other_result = Arc::clone(&other);
    *provider.test_mem_tier_step_hook.lock() = Some(Arc::new(move |step| {
        let competing = (step == "CkPublish").then(|| {
            let catalog = Arc::clone(&catalog);
            let table_id = table_id.clone();
            let store = Arc::clone(&store);
            let reads = Arc::clone(&reads);
            tokio::spawn(async move {
                store.armed.store(true, Ordering::Release);
                let committing = {
                    let catalog = Arc::clone(&catalog);
                    tokio::spawn(async move { catalog.clear_table_statistics(&table_id).await })
                };
                let landed = tokio::time::timeout(std::time::Duration::from_secs(30), async {
                    while !store.tripped.load(Ordering::Acquire) {
                        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
                    }
                })
                .await
                .is_ok();
                // The head write that landed passed before this: the next one
                // is the takeover's, and the next head read is the read-back's.
                reads.armed.store(fail_head_read, Ordering::Release);
                committing.abort();
                let cancelled = committing.await.is_err_and(|error| error.is_cancelled());
                store.armed.store(false, Ordering::Release);
                let read_back = catalog_read_back(catalog.as_ref(), name).await;
                reads.armed.store(false, Ordering::Release);
                format!(
                    "landed: {landed}; cancelled: {cancelled}; read back: {read_back}; took over: {}; head read failed: {}",
                    reads.written.load(Ordering::Acquire),
                    reads.failed_first.load(Ordering::Acquire)
                )
            })
        });
        let other_result = Arc::clone(&other_result);
        Box::pin(async move {
            if let Some(competing) = competing {
                let outcome = competing.await.expect("the competing commit's task");
                *other_result.lock().expect("the competing commit's result") = Some(outcome);
            }
        })
    }));
    let checkpointed = provider.checkpoint_mem_tier().await;
    *provider.test_mem_tier_step_hook.lock() = None;
    let other = other.lock().expect("the competing commit's result").clone();
    assert_eq!(
        other.as_deref(),
        Some(
            format!("landed: true; cancelled: true; read back: true; took over: {fail_head_read}; head read failed: {fail_head_read}")
                .as_str()
        ),
        "premise: the competing commit carried the checkpoint's record and landed it, its caller was cancelled, and the catalog read its state back, taking its log over, with a head read failing when one is injected"
    );
    assert!(
        checkpointed.is_ok(),
        "the checkpoint commits its source position: {checkpointed:?}"
    );
    assert_eq!(
        (advancer.acknowledged(), advancer.saved().await),
        (vec![epoch], Some(epoch)),
        "the checkpoint saves its position and acknowledges its source"
    );
    // Expected rows come from the generated ids, never from the table.
    let expected: Vec<i64> = (0..200).collect();
    assert_eq!(
        ids_served(&provider).await,
        Ok(expected.clone()),
        "the table keeps serving its rows"
    );
    assert_eq!(
        ids_after_reopen(&provider, name).await,
        expected,
        "every row once after a reopen"
    );
}

/// A checkpoint whose source position its position store refuses still
/// commits its record: the table keeps serving the rows its catalog holds,
/// and acknowledges nothing until a later checkpoint saves a position.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_mem_tier_checkpoint_whose_position_is_refused_keeps_serving_and_acknowledges_nothing() {
    const NAME: &str = "mem_tier_position_refused";
    let bucket: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let (provider, native) = memory_cdc_table_in(NAME, Arc::clone(&bucket), bucket).await;
    let advancer =
        Arc::new(PositionSavingAdvancer::new(&native, NAME).with_fault(PositionFault::Fails));
    provider.install_slot_advancer(Arc::clone(&advancer) as _);
    write_into_the_mem_tier(&provider, 0..200).await;
    let first = provider.checkpoint_mem_tier().await;
    assert!(
        first.is_ok(),
        "the checkpoint commits its record: {first:?}"
    );
    assert_eq!(
        (advancer.acknowledged(), advancer.saved().await),
        (Vec::new(), None),
        "no position was written, so nothing is acknowledged"
    );
    assert_eq!(
        ids_served(&provider).await,
        Ok((0..200).collect()),
        "the table keeps serving the rows its catalog holds"
    );
    let epoch = write_into_the_mem_tier(&provider, 200..250).await;
    let second = provider.checkpoint_mem_tier().await;
    assert!(second.is_ok(), "the next checkpoint commits: {second:?}");
    assert_eq!(
        (advancer.acknowledged(), advancer.saved().await),
        (vec![epoch], Some(epoch)),
        "the next checkpoint saves its position and acknowledges its source"
    );
    assert_eq!(
        ids_after_reopen(&provider, NAME).await,
        (0..250).collect::<Vec<i64>>(),
        "every row once after a reopen"
    );
}

/// A commit to the same table made outside a checkpoint's scope can carry the
/// checkpoint's buffered record while its head write is still in flight when
/// its caller is cancelled, and land only once the catalog has begun to read
/// its state back: after the reopen first read the head and before it took
/// the log over. The reopen then reads the log again from the head it took
/// over, which holds the record, and the checkpoint must learn from that read
/// that its record landed: it saves its position and acknowledges its source.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_mem_tier_checkpoint_whose_record_landed_while_the_log_was_reopened_acknowledges_its_source()
 {
    const NAME: &str = "mem_tier_record_landed_while_reopened";
    let bucket: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let catalog_store = Arc::new(LandsWhileReopened::new(Arc::clone(&bucket)));
    let (provider, native) = memory_cdc_table_in(
        NAME,
        bucket,
        Arc::clone(&catalog_store) as Arc<dyn ObjectStore>,
    )
    .await;
    let advancer = Arc::new(PositionSavingAdvancer::new(&native, NAME));
    provider.install_slot_advancer(Arc::clone(&advancer) as _);
    let epoch = write_into_the_mem_tier(&provider, 0..200).await;
    let catalog = Arc::clone(provider.catalog());
    let table_id = provider.table_id().to_string();
    let store = Arc::clone(&catalog_store);
    let other = Arc::new(std::sync::Mutex::new(None::<String>));
    let other_result = Arc::clone(&other);
    *provider.test_mem_tier_step_hook.lock() = Some(Arc::new(move |step| {
        let competing = (step == "CkPublish").then(|| {
            let catalog = Arc::clone(&catalog);
            let table_id = table_id.clone();
            let store = Arc::clone(&store);
            tokio::spawn(async move {
                store.armed.store(true, Ordering::Release);
                let committing = {
                    let catalog = Arc::clone(&catalog);
                    tokio::spawn(async move { catalog.clear_table_statistics(&table_id).await })
                };
                let held = tokio::time::timeout(std::time::Duration::from_secs(30), async {
                    while !store.holding.load(Ordering::Acquire) {
                        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
                    }
                })
                .await
                .is_ok();
                committing.abort();
                let cancelled = committing.await.is_err_and(|error| error.is_cancelled());
                store.lands_on_read.store(true, Ordering::Release);
                store.armed.store(false, Ordering::Release);
                let read_back = catalog_read_back(catalog.as_ref(), NAME).await;
                format!(
                    "held: {held}; cancelled: {cancelled}; read back: {read_back}; landed while reopened: {}",
                    store.landed.load(Ordering::Acquire)
                )
            })
        });
        let other_result = Arc::clone(&other_result);
        Box::pin(async move {
            if let Some(competing) = competing {
                let outcome = competing.await.expect("the competing commit's task");
                *other_result.lock().expect("the competing commit's result") = Some(outcome);
            }
        })
    }));
    let checkpointed = provider.checkpoint_mem_tier().await;
    *provider.test_mem_tier_step_hook.lock() = None;
    let other = other.lock().expect("the competing commit's result").clone();
    assert_eq!(
        other.as_deref(),
        Some("held: true; cancelled: true; read back: true; landed while reopened: true"),
        "premise: the competing commit carried the checkpoint's record, its caller was cancelled with its head write in flight, and the write landed while the catalog reopened its log"
    );
    assert!(
        checkpointed.is_ok(),
        "the checkpoint commits its source position: {checkpointed:?}"
    );
    assert_eq!(
        (advancer.acknowledged(), advancer.saved().await),
        (vec![epoch], Some(epoch)),
        "the checkpoint saves its position and acknowledges its source"
    );
    // Expected rows come from the generated ids, never from the table.
    let expected: Vec<i64> = (0..200).collect();
    assert_eq!(
        ids_served(&provider).await,
        Ok(expected.clone()),
        "the table keeps serving its rows"
    );
    assert_eq!(
        ids_after_reopen(&provider, NAME).await,
        expected,
        "every row once after a reopen"
    );
}

/// A checkpoint whose changes committed and whose source position the
/// position store refused leaves its source unacknowledged. A later
/// checkpoint must save that position even when the source has sent nothing
/// since and the tier is empty: the source commits waiting on those rows are
/// released only then, and an idle source sends no rows that would make a
/// checkpoint save a later one.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_refused_source_position_is_saved_by_a_later_checkpoint_of_an_empty_tier() {
    const NAME: &str = "mem_tier_position_owed";
    let bucket: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let (provider, native) = memory_cdc_table_in(NAME, Arc::clone(&bucket), bucket).await;
    let advancer =
        Arc::new(PositionSavingAdvancer::new(&native, NAME).with_fault(PositionFault::Fails));
    provider.install_slot_advancer(Arc::clone(&advancer) as _);
    let epoch = write_into_the_mem_tier(&provider, 0..200).await;
    let first = provider.checkpoint_mem_tier().await;
    assert!(
        first.is_ok(),
        "the checkpoint commits its record: {first:?}"
    );
    assert_eq!(
        (advancer.acknowledged(), advancer.saved().await),
        (Vec::new(), None),
        "premise: the position store refused the checkpoint's position"
    );
    let again = provider.checkpoint_mem_tier().await;
    assert!(
        matches!(again, Ok(0)),
        "premise: the next checkpoint finds the tier empty: {again:?}"
    );
    assert_eq!(
        (advancer.acknowledged(), advancer.saved().await),
        (vec![epoch], Some(epoch)),
        "the checkpoint of the empty tier saves the refused position and acknowledges its source"
    );
    assert_eq!(
        ids_after_reopen(&provider, NAME).await,
        (0..200).collect::<Vec<i64>>(),
        "every row once after a reopen"
    );
}

/// A truncate or an overwrite that discards the in-memory tier releases the
/// source commits waiting on its rows outside any checkpoint: it records the
/// source position and then commits it. A commit to the same table made in
/// between can carry the position and not land, and the position must not
/// then be acknowledged, since its catalog does not hold it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_source_position_another_commit_lost_outside_a_checkpoint_is_not_acknowledged() {
    const NAME: &str = "position_lost_outside_a_checkpoint";
    let bucket: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let catalog_store = Arc::new(LostCommitResponse {
        inner: Arc::clone(&bucket),
        lands: false,
        hangs: false,
        armed: std::sync::atomic::AtomicBool::new(false),
        tripped: std::sync::atomic::AtomicBool::new(false),
    });
    let (provider, native) = memory_cdc_table_in(
        NAME,
        bucket,
        Arc::clone(&catalog_store) as Arc<dyn ObjectStore>,
    )
    .await;
    let outcome = Arc::new(std::sync::Mutex::new(None::<String>));
    let advancer = Arc::new(PositionSavingAdvancer::new(&native, NAME).with_fault(
        PositionFault::LostByAnotherCommit {
            catalog: Arc::clone(provider.catalog()),
            table_id: provider.table_id().to_string(),
            name: NAME,
            store: Arc::clone(&catalog_store),
            outcome: Arc::clone(&outcome),
        },
    ));
    provider.install_slot_advancer(Arc::clone(&advancer) as _);
    let epoch = write_into_the_mem_tier(&provider, 0..200).await;
    // As a discard releases the source commits waiting on the rows it dropped.
    provider.fire_slot_advancer(epoch).await;
    let other = outcome
        .lock()
        .expect("the competing commit's result")
        .clone();
    assert!(
        catalog_store.tripped.load(Ordering::Acquire)
            && other.as_deref().is_some_and(
                |other| other.starts_with("Err(") && other.ends_with("read back: true")
            ),
        "premise: the competing commit carried the position and did not land, and the catalog read its state back (competing commit: {other:?})"
    );
    assert_eq!(
        (advancer.acknowledged(), advancer.saved().await),
        (Vec::new(), None),
        "a position its catalog lost is not acknowledged"
    );
}

/// A seal of the in-memory tier buffers the shadow of the rows it captured,
/// marks them sealed and commits the shadow with its source position. A
/// commit to the same table made in between can carry the shadow and not land:
/// the seal fails and the table's outcome is unknown. A later seal on the same
/// table must not then shadow only the rows that arrived after the first
/// seal's capture and acknowledge its source past the rows whose shadow was
/// lost.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_seal_after_one_whose_shadow_another_commit_lost_acknowledges_nothing() {
    const NAME: &str = "seal_after_a_lost_shadow";
    let bucket: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let catalog_store = Arc::new(LostCommitResponse {
        inner: Arc::clone(&bucket),
        lands: false,
        hangs: false,
        armed: std::sync::atomic::AtomicBool::new(false),
        tripped: std::sync::atomic::AtomicBool::new(false),
    });
    let (provider, native) = memory_cdc_table_in(
        NAME,
        bucket,
        Arc::clone(&catalog_store) as Arc<dyn ObjectStore>,
    )
    .await;
    let advancer = Arc::new(PositionSavingAdvancer::new(&native, NAME));
    provider.install_slot_advancer(Arc::clone(&advancer) as _);
    write_into_the_mem_tier(&provider, 0..200).await;
    // After the first seal's capture, rows 200..250 arrive; once it has
    // buffered its shadow, another commit carries the shadow and does not land.
    let writer = provider.clone_for_write();
    let catalog = Arc::clone(provider.catalog());
    let table_id = provider.table_id().to_string();
    let store = Arc::clone(&catalog_store);
    let steps = Arc::new(std::sync::Mutex::new(Vec::<String>::new()));
    let step_results = Arc::clone(&steps);
    *provider.test_mem_tier_step_hook.lock() = Some(Arc::new(move |step| {
        let work = match step {
            "SealCapture" => {
                let writer = writer.clone_for_write();
                Some(tokio::spawn(async move {
                    let ctx = SessionContext::new();
                    let written = match writer
                        .write_cdc_append_stream(
                            single_batch_stream(rows(200..250)),
                            &ctx.task_ctx(),
                        )
                        .await
                    {
                        Ok(write) => {
                            let in_memory = write.in_memory_epoch().is_some();
                            write.finish().await.map(|_rows| in_memory)
                        }
                        Err(error) => Err(error),
                    };
                    format!("later rows in memory: {written:?}")
                }))
            }
            "SealStage" => Some(tokio::spawn(commit_lost_by_the_location(
                Arc::clone(&catalog),
                table_id.clone(),
                NAME,
                Arc::clone(&store),
            ))),
            _ => None,
        };
        let step_results = Arc::clone(&step_results);
        Box::pin(async move {
            if let Some(work) = work {
                let outcome = work.await.expect("the step's task");
                step_results.lock().expect("the steps").push(outcome);
            }
        })
    }));
    let sealed = provider.seal_mem_tier_durable().await;
    *provider.test_mem_tier_step_hook.lock() = None;
    let steps = steps.lock().expect("the steps").clone();
    assert!(
        catalog_store.tripped.load(Ordering::Acquire)
            && steps.len() == 2
            && steps[0] == "later rows in memory: Ok(true)"
            && steps[1].starts_with("Err(")
            && steps[1].ends_with("read back: true"),
        "premise: later rows arrived after the capture, and the competing commit carried the shadow and did not land (steps: {steps:?})"
    );
    assert!(
        sealed.is_err(),
        "the seal whose shadow was lost fails: {sealed:?}"
    );
    let again = provider.seal_mem_tier_durable().await;
    let reopened = ids_after_reopen(&provider, NAME).await;
    assert_eq!(
        (advancer.acknowledged(), advancer.saved().await),
        (Vec::new(), None),
        "no seal acknowledges its source past rows whose shadow its catalog lost (the next seal: {again:?}; a reopen serves {} rows)",
        reopened.len()
    );
    assert!(
        again
            .as_ref()
            .is_err_and(|refusal| refusal.to_string().contains(REFUSED_UNTIL_RELOAD)),
        "the table refuses a seal until it reloads: {again:?}"
    );
}

/// A seal of a sharded in-memory tier buffers the shadow of the rows it
/// captured, marks each shard's rows sealed in turn, and then commits the
/// shadow with its source position. Stopped between two shards, after a commit
/// to the same table carried its shadow and did not land, it leaves the first
/// shard's rows marked sealed with no shadow its catalog holds. A later seal,
/// which shadows only the rows no seal marked, must not then acknowledge its
/// source through the whole tier: the table refuses seals until it reloads.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_seal_stopped_between_shards_after_another_commit_lost_its_shadow_acknowledges_nothing() {
    const NAME: &str = "seal_stopped_between_shards";
    let bucket: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let catalog_store = Arc::new(LostCommitResponse {
        inner: Arc::clone(&bucket),
        lands: false,
        hangs: false,
        armed: std::sync::atomic::AtomicBool::new(false),
        tripped: std::sync::atomic::AtomicBool::new(false),
    });
    let (provider, native) = memory_cdc_table_with_shards_in(
        NAME,
        bucket,
        Arc::clone(&catalog_store) as Arc<dyn ObjectStore>,
        2,
    )
    .await;
    let advancer = Arc::new(PositionSavingAdvancer::new(&native, NAME));
    provider.install_slot_advancer(Arc::clone(&advancer) as _);
    write_into_the_mem_tier(&provider, 0..200).await;
    let unsealed = |provider: &CayenneTableProvider| -> Vec<bool> {
        (0..2)
            .map(|shard| {
                provider
                    .mem_tier
                    .shard(shard)
                    .load()
                    .has_unsealed_segments()
            })
            .collect()
    };
    assert_eq!(
        unsealed(&provider),
        vec![true, true],
        "premise: both shards hold rows no seal marked"
    );
    // Once the seal has buffered its shadow, another commit carries it and
    // does not land; the seal then marks shard 0 sealed and waits for shard
    // 1's publish lock, which a task holds until released.
    let catalog = Arc::clone(provider.catalog());
    let table_id = provider.table_id().to_string();
    let store = Arc::clone(&catalog_store);
    let locks = Arc::clone(&provider.mem_tier_publish_locks);
    let (release, released) = tokio::sync::oneshot::channel::<()>();
    let released = Arc::new(std::sync::Mutex::new(Some(released)));
    let competing = Arc::new(std::sync::Mutex::new(None::<String>));
    let competing_result = Arc::clone(&competing);
    *provider.test_mem_tier_step_hook.lock() = Some(Arc::new(move |step| {
        let staged = (step == "SealStage").then(|| {
            let lost = tokio::spawn(commit_lost_by_the_location(
                Arc::clone(&catalog),
                table_id.clone(),
                NAME,
                Arc::clone(&store),
            ));
            let locks = Arc::clone(&locks);
            let released = released.lock().expect("the release").take();
            let (held, holding) = tokio::sync::oneshot::channel::<()>();
            tokio::spawn(async move {
                let _held = locks[1].lock().await;
                let _ = held.send(());
                if let Some(released) = released {
                    let _ = released.await;
                }
            });
            (lost, holding)
        });
        let competing_result = Arc::clone(&competing_result);
        Box::pin(async move {
            if let Some((lost, holding)) = staged {
                let outcome = lost.await.expect("the competing commit's task");
                *competing_result
                    .lock()
                    .expect("the competing commit's result") = Some(outcome);
                let _ = holding.await;
            }
        })
    }));
    let sealing = {
        let provider = provider.clone_for_write();
        tokio::spawn(async move {
            provider
                .seal_mem_tier_durable()
                .await
                .map_err(|error| error.to_string())
        })
    };
    let marked = tokio::time::timeout(std::time::Duration::from_secs(30), async {
        while unsealed(&provider) != vec![false, true] {
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
    })
    .await
    .is_ok();
    sealing.abort();
    let stopped = sealing.await.is_err_and(|error| error.is_cancelled());
    let _ = release.send(());
    *provider.test_mem_tier_step_hook.lock() = None;
    let competing = competing
        .lock()
        .expect("the competing commit's result")
        .clone();
    assert!(
        marked
            && stopped
            && catalog_store.tripped.load(Ordering::Acquire)
            && competing.as_deref().is_some_and(
                |outcome| outcome.starts_with("Err(") && outcome.ends_with("read back: true")
            ),
        "premise: the competing commit carried the shadow and did not land, and the seal stopped after marking shard 0 sealed (marked: {marked}; stopped: {stopped}; competing commit: {competing:?})"
    );
    let again = provider.seal_mem_tier_durable().await;
    let reopened = ids_after_reopen(&provider, NAME).await;
    assert_eq!(
        (advancer.acknowledged(), advancer.saved().await),
        (Vec::new(), None),
        "no seal acknowledges its source past rows whose shadow its catalog lost (the next seal: {again:?}; a reopen serves {} rows)",
        reopened.len()
    );
    assert!(
        again
            .as_ref()
            .is_err_and(|refusal| refusal.to_string().contains(REFUSED_UNTIL_RELOAD)),
        "the table refuses a seal until it reloads: {again:?}"
    );
}

/// An inline flush of a table without a primary key records its files in the
/// current snapshot and clears the inline rows they hold, which must land
/// together. A commit to the same table made while the flush has its files'
/// manifest rows and has not yet recorded the clear must not land one without
/// the other: when the flush then stops, as a process that stops does, a
/// reopen serves every row once, not once from the files and again inline.
/// Until then the table refuses queries: its catalog no longer holds the
/// inline rows it would serve, and holds files it does not list.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_inline_flush_stopped_after_another_commit_serves_every_row_once_after_a_reopen() {
    const NAME: &str = "inline_flush_split_by_another_commit";
    let bucket: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let (provider, _uploads) = table_in(
        NAME,
        vec![],
        VortexConfig {
            inline_max_rows: 100_000,
            inline_max_bytes: 64 * 1024 * 1024,
            inline_max_buffer_bytes: 64 * 1024 * 1024,
            compaction_background_interval_ms: 3_600_000,
            ..VortexConfig::default()
        },
        Arc::clone(&bucket),
        bucket,
        NativeCatalogConfig::default(),
    )
    .await;
    hold_off_scheduled_compaction(&provider);
    seed(&provider).await;
    assert_eq!(
        provider.cached_inlined_row_count(),
        200,
        "premise: the seed rows are inline"
    );
    let catalog = Arc::clone(provider.catalog());
    let table_id = provider.table_id().to_string();
    let (reached, competing) = tokio::sync::oneshot::channel::<String>();
    *provider.test_inline_flush_before_clear_hook.lock() = Some(Box::new(move || {
        Box::pin(async move {
            let committed =
                tokio::spawn(async move { catalog.clear_table_statistics(&table_id).await })
                    .await
                    .expect("the competing commit's task");
            let _ = reached.send(format!("{committed:?}"));
            std::future::pending::<()>().await;
        })
    }));
    let flusher = provider.clone_for_write();
    let flush = tokio::spawn(async move { flusher.checkpoint_inlined_data().await.map(|_| ()) });
    let competing = tokio::time::timeout(std::time::Duration::from_secs(30), competing).await;
    flush.abort();
    let stopped = flush.await;
    assert!(
        matches!(&competing, Ok(Ok(committed)) if committed == "Ok(())"),
        "premise: another commit to the table landed while the flush was there: {competing:?}"
    );
    assert!(
        stopped
            .as_ref()
            .is_err_and(tokio::task::JoinError::is_cancelled),
        "premise: the flush stopped there: {stopped:?}"
    );
    assert_queries_are_refused_until_reload(
        &provider,
        "once the flush stops after another commit landed its change",
    )
    .await;
    // Expected rows come from the generated ids, never from the table.
    assert_eq!(
        ids_after_reopen(&provider, NAME).await,
        (0..200).collect::<Vec<i64>>(),
        "every row once after a reopen"
    );
}

/// An inline flush of a table without a primary key whose own commit lands
/// while its response is lost cannot tell from that commit whether it landed;
/// it reads its manifest back, finds its files there, and refuses queries
/// until the table reloads, rather than serve inline rows its catalog no
/// longer holds. Reopened, the table serves every row once, from the files.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_inline_flush_whose_commit_response_is_lost_refuses_queries_until_reload() {
    const NAME: &str = "inline_flush_commit_response_lost";
    let bucket: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let catalog_store = Arc::new(LostCommitResponse {
        inner: Arc::clone(&bucket),
        lands: true,
        hangs: false,
        armed: std::sync::atomic::AtomicBool::new(false),
        tripped: std::sync::atomic::AtomicBool::new(false),
    });
    let (provider, _uploads) = table_in(
        NAME,
        vec![],
        VortexConfig {
            inline_max_rows: 100_000,
            inline_max_bytes: 64 * 1024 * 1024,
            inline_max_buffer_bytes: 64 * 1024 * 1024,
            compaction_background_interval_ms: 3_600_000,
            ..VortexConfig::default()
        },
        bucket,
        Arc::clone(&catalog_store) as Arc<dyn ObjectStore>,
        NativeCatalogConfig {
            log: object_store_occ::headlog::HeadLogConfig {
                batch_max_records: 1,
                ..object_store_occ::headlog::HeadLogConfig::default()
            },
            // A commit whose response is lost reports its outcome unknown at
            // once, rather than retry until the location answers.
            publish_attempts: 0,
            // The catalog reads its state back soon after the location answers.
            retry_delay: std::time::Duration::from_millis(10),
            ..NativeCatalogConfig::default()
        },
    )
    .await;
    hold_off_scheduled_compaction(&provider);
    seed(&provider).await;
    assert_eq!(
        provider.cached_inlined_row_count(),
        200,
        "premise: the seed rows are inline"
    );
    // Armed just before the flush commits, so the head write that lands is
    // the flush's. The location answers again once the catalog is reading
    // its state back, which it starts only after the flush's commit failed.
    let store = Arc::clone(&catalog_store);
    let catalog = Arc::clone(provider.catalog());
    *provider.test_inline_flush_pre_commit_hook.lock() = Some(Box::new(move || {
        Box::pin(async move {
            store.armed.store(true, Ordering::Release);
            tokio::spawn(async move {
                let native = catalog
                    .as_any()
                    .downcast_ref::<ObjectNativeCatalog>()
                    .expect("an object-native catalog");
                let _ = tokio::time::timeout(std::time::Duration::from_secs(30), async {
                    while !native.is_reading_back(NAME) {
                        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
                    }
                })
                .await;
                store.armed.store(false, Ordering::Release);
            });
        })
    }));
    let flushed = provider.checkpoint_inlined_data().await;
    assert!(
        catalog_store.tripped.load(Ordering::Acquire),
        "premise: the flush's head write landed and its response was lost"
    );
    assert!(
        flushed.is_err(),
        "the flush reports that it could not confirm its commit: {flushed:?}"
    );
    assert_queries_are_refused_until_reload(
        &provider,
        "once the flush's commit landed unconfirmed",
    )
    .await;
    // Expected rows come from the generated ids, never from the table.
    assert_eq!(
        ids_after_reopen(&provider, NAME).await,
        (0..200).collect::<Vec<i64>>(),
        "every row once after a reopen"
    );
}

/// An inline flush of a table without a primary key writes the inline rows'
/// files into the current snapshot before it commits the record that lists
/// them. Cancelled after that write and before any commit, it leaves the rows
/// inline and its files listed nowhere. A later flush writes those rows again
/// and must record only its own files, so it serves every row once, and so
/// does a reopen.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_inline_flush_cancelled_after_writing_its_files_leaves_them_out_of_a_later_flush() {
    const NAME: &str = "inline_flush_cancelled_after_write";
    let bucket: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let (provider, _uploads) = table_in(
        NAME,
        vec![],
        VortexConfig {
            inline_max_rows: 100_000,
            inline_max_bytes: 64 * 1024 * 1024,
            inline_max_buffer_bytes: 64 * 1024 * 1024,
            compaction_background_interval_ms: 3_600_000,
            ..VortexConfig::default()
        },
        Arc::clone(&bucket),
        bucket,
        NativeCatalogConfig::default(),
    )
    .await;
    hold_off_scheduled_compaction(&provider);
    seed(&provider).await;
    assert_eq!(
        provider.cached_inlined_row_count(),
        200,
        "premise: the seed rows are inline"
    );
    // Expected rows come from the generated ids, never from the table.
    let expected: Vec<i64> = (0..200).collect();
    let (wrote, writing) = tokio::sync::oneshot::channel::<()>();
    *provider.test_inline_flush_post_write_hook.lock() = Some(Box::new(move || {
        Box::pin(async move {
            let _ = wrote.send(());
            std::future::pending::<()>().await;
        })
    }));
    let flushing = {
        let provider = provider.clone_for_write();
        tokio::spawn(async move {
            provider
                .checkpoint_inlined_data()
                .await
                .map_err(|error| error.to_string())
        })
    };
    let wrote = tokio::time::timeout(std::time::Duration::from_secs(30), writing)
        .await
        .is_ok_and(|signal| signal.is_ok());
    flushing.abort();
    let stopped = flushing.await.is_err_and(|error| error.is_cancelled());
    assert!(
        wrote && stopped,
        "premise: the flush was cancelled after writing its files (wrote: {wrote}; stopped: {stopped})"
    );
    assert_eq!(
        provider.uncommitted_files.held(),
        HashSet::new(),
        "the cancelled flush holds none of its files"
    );
    assert_eq!(
        ids_served(&provider).await,
        Ok(expected.clone()),
        "the cancelled flush leaves the inline rows served"
    );
    let flushed = provider
        .checkpoint_inlined_data()
        .await
        .map_err(|error| error.to_string());
    assert_eq!(flushed, Ok(200), "a later flush commits every inline row");
    assert_eq!(
        (
            provider.cached_inlined_row_count(),
            ids_served(&provider).await
        ),
        (0, Ok(expected.clone())),
        "the later flush serves every row once, from its own files"
    );
    assert_eq!(
        ids_after_reopen(&provider, NAME).await,
        expected,
        "every row once after a reopen"
    );
}

/// A seal commits its shadow with its source position and only then tells its
/// source, which may wait for the source to answer. Cancelled while it waits,
/// the seal has committed everything it marked sealed, so the table keeps
/// serving and checkpointing: nothing it serves is missing from its catalog.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_seal_cancelled_while_its_source_is_told_keeps_the_table_serving() {
    const NAME: &str = "seal_cancelled_while_source_told";
    let bucket: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let (provider, native) = memory_cdc_table_in(NAME, Arc::clone(&bucket), bucket).await;
    let advancer =
        Arc::new(PositionSavingAdvancer::new(&native, NAME).with_blocked_acknowledgement());
    provider.install_slot_advancer(Arc::clone(&advancer) as _);
    let epoch = write_into_the_mem_tier(&provider, 0..200).await;
    let sealing = {
        let provider = provider.clone_for_write();
        tokio::spawn(async move {
            provider
                .seal_mem_tier_durable()
                .await
                .map_err(|error| error.to_string())
        })
    };
    let told = tokio::time::timeout(std::time::Duration::from_secs(30), async {
        while !advancer.acknowledgement_waiting() {
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
    })
    .await
    .is_ok();
    sealing.abort();
    let stopped = sealing.await.is_err_and(|error| error.is_cancelled());
    assert!(
        told && stopped,
        "premise: the seal was cancelled while its source was being told (told: {told}; stopped: {stopped})"
    );
    assert_eq!(
        advancer.saved().await,
        Some(epoch),
        "premise: the seal committed its shadow with its source position"
    );
    // Expected rows come from the generated ids, never from the table.
    let expected: Vec<i64> = (0..200).collect();
    assert_eq!(
        ids_served(&provider).await,
        Ok(expected.clone()),
        "the table keeps serving its rows"
    );
    assert_eq!(
        ids_after_reopen(&provider, NAME).await,
        expected,
        "every row once after a reopen, from the seal's shadow"
    );
    let checkpointed = provider
        .checkpoint_mem_tier()
        .await
        .map_err(|error| error.to_string());
    assert_eq!(
        checkpointed,
        Ok(200),
        "a later checkpoint is not refused and makes every sealed row durable"
    );
    assert_eq!(
        ids_after_reopen(&provider, NAME).await,
        expected,
        "every row once after a reopen"
    );
}

/// A keyless table's inline flush writes its files into the current snapshot
/// and lists them in its own commit. Those files count toward the snapshot's
/// small-file compaction trigger as an append's do, so a table whose rows
/// arrive only through inline flushes is compacted once they reach it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn inline_flushes_of_a_keyless_table_alone_reach_the_compaction_trigger() {
    const NAME: &str = "inline_flushes_reach_the_trigger";
    let bucket: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let (provider, _uploads) = table_in(
        NAME,
        vec![],
        VortexConfig {
            inline_max_rows: 100_000,
            inline_max_bytes: 64 * 1024 * 1024,
            inline_max_buffer_bytes: 64 * 1024 * 1024,
            compaction_background_interval_ms: 3_600_000,
            compaction_trigger_files: 4,
            compaction_max_files_per_pick: 4,
            ..VortexConfig::default()
        },
        Arc::clone(&bucket),
        bucket,
        NativeCatalogConfig::default(),
    )
    .await;
    hold_off_scheduled_compaction(&provider);
    for i in 0..4 {
        insert_batch(&provider, rows(i * 50..(i + 1) * 50)).await;
        assert_eq!(
            provider.cached_inlined_row_count(),
            50,
            "premise: the append's rows are inline"
        );
        let flushed = provider
            .checkpoint_inlined_data()
            .await
            .map_err(|error| error.to_string());
        assert_eq!(
            flushed,
            Ok(50),
            "premise: the flush moves the rows to a file"
        );
    }
    let snapshot_id = provider.get_current_snapshot_id();
    let before = provider
        .list_snapshot_files_with_sizes(&snapshot_id)
        .await
        .expect("list the current snapshot")
        .len();
    assert_eq!(before, 4, "premise: one file per flush");
    let compacted = provider
        .compact_current_snapshot_small_files()
        .await
        .map_err(|error| error.to_string());
    let after = provider
        .list_snapshot_files_with_sizes(&provider.get_current_snapshot_id())
        .await
        .expect("list the compacted snapshot")
        .len();
    assert_eq!(
        (compacted, after),
        (Ok(true), 1),
        "the flushed files reach the trigger, and the pass rewrites them into one"
    );
    // Expected rows come from the generated ids, never from the table.
    let expected: Vec<i64> = (0..200).collect();
    assert_eq!(
        ids_served(&provider).await,
        Ok(expected.clone()),
        "every row once"
    );
    assert_eq!(
        ids_after_reopen(&provider, NAME).await,
        expected,
        "every row once after a reopen"
    );
}

/// An inline flush's task, which ends with the flush's outcome as
/// `(rows, removed)`.
type OpenInlineFlush = tokio::task::JoinHandle<std::result::Result<(u64, bool), String>>;

/// A keyless table whose appends follow rewrites, holding ids 0..200 in four
/// files and ids 200..250 inline, with a flush of the inline rows begun as a
/// write over the flush thresholds begins one: without writers held while the
/// file encodes. Returns the table, the snapshot the flush wrote its file
/// into, the flush's task, stopped where its file is written and not yet
/// published, and the sender that lets it go on to publish.
async fn inline_flush_open_over_four_files(
    name: &str,
) -> (
    CayenneTableProvider,
    String,
    OpenInlineFlush,
    tokio::sync::oneshot::Sender<()>,
) {
    let bucket: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let (provider, _uploads) = table_in(
        name,
        vec![],
        VortexConfig {
            inline_max_rows: 100_000,
            inline_max_bytes: 64 * 1024 * 1024,
            inline_max_buffer_bytes: 64 * 1024 * 1024,
            compaction_background_interval_ms: 3_600_000,
            compaction_trigger_files: 4,
            compaction_max_files_per_pick: 4,
            ..VortexConfig::default()
        },
        Arc::clone(&bucket),
        bucket,
        NativeCatalogConfig::default(),
    )
    .await;
    assert!(
        provider.appends_follow_rewrites(),
        "premise: the table's appends follow rewrites"
    );
    hold_off_scheduled_compaction(&provider);
    for i in 0..4 {
        insert_batch(&provider, rows(i * 50..(i + 1) * 50)).await;
        let flushed = provider
            .checkpoint_inlined_data()
            .await
            .map_err(|error| error.to_string());
        assert_eq!(
            flushed,
            Ok(50),
            "premise: each flush moves its rows to a file"
        );
    }
    insert_batch(&provider, rows(200..250)).await;
    let source = provider.get_current_snapshot_id();
    let files_before = provider
        .list_snapshot_files_with_sizes(&source)
        .await
        .expect("list the current snapshot")
        .len();
    assert_eq!(
        (provider.cached_inlined_row_count(), files_before),
        (50, 4),
        "premise: (rows inline, files the snapshot names)"
    );

    let (wrote, writing) = tokio::sync::oneshot::channel::<()>();
    let (resume, resumed) = tokio::sync::oneshot::channel::<()>();
    *provider.test_inline_flush_post_write_hook.lock() = Some(Box::new(move || {
        Box::pin(async move {
            let _ = wrote.send(());
            let _ = resumed.await;
        })
    }));
    let flushing = {
        let provider = provider.clone_for_write();
        tokio::spawn(async move {
            let guard = provider.write_lock_arc().lock_owned().await;
            let permit = provider.admit_write().map_err(|error| error.to_string())?;
            permit
                .within(
                    provider.flush_inline_corpus(super::super::InlineFlushLocking::Owned(guard)),
                )
                .await
                .map(|outcome| (outcome.rows, outcome.removed))
                .map_err(|error| error.to_string())
        })
    };
    let wrote = tokio::time::timeout(std::time::Duration::from_secs(30), writing)
        .await
        .is_ok_and(|signal| signal.is_ok());
    assert!(
        wrote,
        "premise: the flush wrote its file and waits to publish it"
    );
    (provider, source, flushing, resume)
}

/// Runs `rewrite` on `provider` while the flush of
/// [`inline_flush_open_over_four_files`] is open, and requires the pass to
/// commit rather than yield to the flush. Returns the pass's snapshot.
///
/// The table has no primary key and is in the object-native location, so a
/// subset rewrite commits in place: its snapshot is the one the flush wrote
/// into, with the picked files replaced by the output. A full rewrite publishes
/// a new snapshot.
async fn assert_the_rewrite_commits_over_the_open_flush(
    provider: &CayenneTableProvider,
    source: &str,
    rewrite: Rewrite,
) -> String {
    let compacted = match rewrite {
        Rewrite::Full => {
            provider
                .rewrite_current_snapshot_for_compaction_tracked(None)
                .await
        }
        Rewrite::Subset => rewrite_the_first_two_files(provider).await,
    }
    .map_err(|error| error.to_string());
    let replacement = provider.get_current_snapshot_id();
    let replaces_the_snapshot = matches!(rewrite, Rewrite::Full);
    assert_eq!(
        (compacted, replacement != source),
        (Ok(true), replaces_the_snapshot),
        "(the pass commits while the flush's file is unpublished, it replaced the snapshot)"
    );
    replacement
}

/// A pass over the snapshot an inline flush wrote its file into commits rather
/// than yield to the flush, and the flush ends as the pass leaves it: a subset
/// rewrite, committed in place, leaves the inline rows alone, so the flush
/// commits its file into the pass's snapshot without encoding the rows again;
/// a full rewrite flushes the inline rows itself before it reads the snapshot,
/// so the flush finds its rows already in a file, discards its own, and has
/// nothing left to write. Every row is served once, now and after a reopen.
async fn assert_a_rewrite_commits_while_an_inline_flush_is_open(
    name: &'static str,
    rewrite: Rewrite,
) {
    let (provider, source, flushing, resume) = inline_flush_open_over_four_files(name).await;
    let replacement =
        assert_the_rewrite_commits_over_the_open_flush(&provider, &source, rewrite).await;

    let _ = resume.send(());
    let flushed = flushing.await.expect("the flush's task ends");
    let files_after = provider
        .list_snapshot_files_with_sizes(&replacement)
        .await
        .expect("list the pass's snapshot")
        .len();
    let (flush_expected, restarts_expected) = match rewrite {
        Rewrite::Full => (Ok((0, false)), 1),
        Rewrite::Subset => (Ok((50, true)), 0),
    };
    assert_eq!(
        (
            flushed,
            provider.get_current_snapshot_id() == replacement,
            provider.cached_inlined_row_count(),
            provider.inline_flush_gates.restarts(),
        ),
        (flush_expected, true, 0, restarts_expected),
        "(the flush's outcome as (rows, removed), the pass's snapshot is still current, rows \
         left inline, flushes that discarded their file)"
    );
    if matches!(rewrite, Rewrite::Subset) {
        assert_eq!(
            files_after, 4,
            "the pass's snapshot names its output, the two files it left and the flush's file"
        );
    }
    // Expected rows come from the generated ids, never from the table.
    let expected: Vec<i64> = (0..250).collect();
    assert_eq!(
        ids_served(&provider).await,
        Ok(expected.clone()),
        "every row once"
    );
    assert_eq!(
        ids_after_reopen(&provider, name).await,
        expected,
        "every row once after a reopen"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_subset_rewrite_commits_while_an_inline_flush_is_open_and_the_flush_joins_it() {
    assert_a_rewrite_commits_while_an_inline_flush_is_open(
        "subset_rewrite_during_inline_flush",
        Rewrite::Subset,
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_full_rewrite_commits_while_an_inline_flush_is_open() {
    assert_a_rewrite_commits_while_an_inline_flush_is_open(
        "full_rewrite_during_inline_flush",
        Rewrite::Full,
    )
    .await;
}

/// A query that arrives while a change batch is partly visible reads the table
/// as it was captured before the batch, until a compaction committed in place
/// changes the table's files under the same snapshot id. From then on the
/// capture names files the commit replaced, so a query waits for the batch to
/// be wholly visible instead of reading it, and then reads every row once from
/// the files the commit left.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_compaction_committed_in_place_stops_queries_reading_a_capture_from_before_a_batch() {
    const NAME: &str = "in_place_commit_beside_a_batch_capture";
    let bucket: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let (provider, _uploads) = table_in(
        NAME,
        vec![],
        VortexConfig {
            inline_max_rows: 0,
            inline_max_bytes: 0,
            inline_max_buffer_bytes: 0,
            compaction_background_interval_ms: 3_600_000,
            ..VortexConfig::default()
        },
        Arc::clone(&bucket),
        bucket,
        NativeCatalogConfig::default(),
    )
    .await;
    hold_off_scheduled_compaction(&provider);
    for i in 0..4 {
        insert_batch(&provider, rows(i * 50..(i + 1) * 50)).await;
    }
    let source = provider.get_current_snapshot_id();
    let files_before = provider
        .list_snapshot_files_with_sizes(&source)
        .await
        .expect("list the current snapshot")
        .len();
    // Expected rows come from the generated ids, never from the table.
    let expected: Vec<i64> = (0..200).collect();
    assert_eq!(
        (files_before, ids_served(&provider).await),
        (4, Ok(expected.clone())),
        "premise: (files the snapshot names, rows served before the batch)"
    );

    // What the change sink does before the first part of a batch with several
    // parts becomes visible.
    let before = provider.capture_before_batch().await;
    assert!(
        before.is_some(),
        "premise: the table was queried, so it is captured before the batch"
    );
    let batch = provider.show_batch_whole(before).await;
    let read = tokio::time::timeout(std::time::Duration::from_secs(10), ids_served(&provider))
        .await
        .map_err(|_| "waited for the batch".to_string());
    assert_eq!(
        read,
        Ok(Ok(expected.clone())),
        "premise: while the batch is partly visible, a query reads the capture at once"
    );

    let compacted = tokio::time::timeout(
        std::time::Duration::from_secs(60),
        rewrite_the_first_two_files(&provider),
    )
    .await
    .expect("the pass does not wait for the batch")
    .map_err(|error| error.to_string());
    let files_after = provider
        .list_snapshot_files_with_sizes(&source)
        .await
        .expect("list the current snapshot")
        .len();
    assert_eq!(
        (
            compacted,
            provider.get_current_snapshot_id() == source,
            files_after
        ),
        (Ok(true), true, 3),
        "premise: (the pass committed, in place, files the snapshot names: its output and the \
         two it left)"
    );

    let mut querying = tokio::spawn({
        let provider = provider.clone_for_write();
        async move { ids_served(&provider).await }
    });
    let read_the_capture =
        tokio::time::timeout(std::time::Duration::from_millis(500), &mut querying).await;
    assert!(
        read_the_capture.is_err(),
        "a query after the in-place commit read the capture from before it: {read_the_capture:?}"
    );
    drop(batch);
    let after = tokio::time::timeout(std::time::Duration::from_secs(30), querying)
        .await
        .expect("the query ends once the batch is wholly visible")
        .expect("the query's task");
    assert_eq!(
        after,
        Ok(expected),
        "every row once, from the files the in-place commit left"
    );
}

/// What follows an inline flush that stops with its file written and
/// unpublished, after a subset rewrite committed in place in the snapshot it
/// wrote into.
#[derive(Clone, Copy)]
enum AfterTheStoppedFlush {
    /// The table is opened again from its catalog, as after the process ends.
    Reopen,
    /// The same table flushes its inline rows again.
    FlushAgain,
}

/// A subset rewrite that commits while an inline flush's file is written and
/// unpublished leaves that file named by no commit. A flush that stops there,
/// as it does when the process ends, changes nothing: its rows are still
/// inline and its file is in no snapshot. Every row is served once, by the
/// table, by a table opened again from the catalog, and once a later flush
/// has written the rows to a file of its own.
async fn assert_a_flush_stopped_after_a_rewrite_keeps_its_rows(
    name: &'static str,
    then: AfterTheStoppedFlush,
) {
    let (provider, source, flushing, _resume) = inline_flush_open_over_four_files(name).await;
    let replacement =
        assert_the_rewrite_commits_over_the_open_flush(&provider, &source, Rewrite::Subset).await;

    flushing.abort();
    let stopped = flushing.await.is_err_and(|error| error.is_cancelled());
    let files_named = |provider: &CayenneTableProvider| {
        let provider = provider.clone_for_write();
        let replacement = replacement.clone();
        async move {
            provider
                .list_snapshot_files_with_sizes(&replacement)
                .await
                .expect("list the pass's snapshot")
                .len()
        }
    };
    // Expected rows come from the generated ids, never from the table.
    let expected: Vec<i64> = (0..250).collect();
    assert_eq!(
        (
            stopped,
            provider.uncommitted_files.held(),
            provider.cached_inlined_row_count(),
            files_named(&provider).await,
            ids_served(&provider).await,
        ),
        (true, HashSet::new(), 50, 3, Ok(expected.clone())),
        "(the flush was stopped, files it still holds, rows inline, files the pass's snapshot \
         names: its output and the two it left, rows served)"
    );
    match then {
        AfterTheStoppedFlush::Reopen => {}
        AfterTheStoppedFlush::FlushAgain => {
            let flushed = provider
                .checkpoint_inlined_data()
                .await
                .map_err(|error| error.to_string());
            assert_eq!(
                (
                    flushed,
                    provider.cached_inlined_row_count(),
                    files_named(&provider).await,
                    ids_served(&provider).await,
                ),
                (Ok(50), 0, 4, Ok(expected.clone())),
                "(a later flush's rows, rows inline, files the pass's snapshot names, rows served)"
            );
        }
    }
    assert_eq!(
        ids_after_reopen(&provider, name).await,
        expected,
        "every row once after a reopen"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_reopen_after_an_inline_flush_stopped_behind_a_subset_rewrite_serves_every_row_once() {
    assert_a_flush_stopped_after_a_rewrite_keeps_its_rows(
        "reopen_after_flush_stopped_behind_rewrite",
        AfterTheStoppedFlush::Reopen,
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_flush_after_one_stopped_behind_a_subset_rewrite_writes_its_rows_once() {
    assert_a_flush_stopped_after_a_rewrite_keeps_its_rows(
        "flush_after_flush_stopped_behind_rewrite",
        AfterTheStoppedFlush::FlushAgain,
    )
    .await;
}

/// A seal commits its shadow with its source position; a position store that
/// refuses it leaves the position owed while the sealed rows stay in the tier.
/// The periodic tick records the owed position without a checkpoint of the
/// tier, which the churn gate holds back.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_source_position_refused_at_a_seal_is_saved_by_the_periodic_tick() {
    const NAME: &str = "seal_position_owed_to_the_tick";
    let bucket: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let (provider, native) = memory_cdc_table_in(NAME, Arc::clone(&bucket), bucket).await;
    let advancer =
        Arc::new(PositionSavingAdvancer::new(&native, NAME).with_fault(PositionFault::Fails));
    provider.install_slot_advancer(Arc::clone(&advancer) as _);
    let epoch = write_into_the_mem_tier(&provider, 0..200).await;
    let sealed = provider
        .seal_mem_tier_durable()
        .await
        .map_err(|error| error.to_string());
    assert!(sealed.is_ok(), "the seal commits its shadow: {sealed:?}");
    assert_eq!(
        (
            advancer.acknowledged(),
            advancer.saved().await,
            provider.mem_tier.total_rows()
        ),
        (Vec::new(), None, 200),
        "premise: the position store refused the seal's position, and the sealed rows stay in the tier"
    );
    provider.run_mem_tier_checkpoint_tick_now().await;
    assert_eq!(
        (
            advancer.acknowledged(),
            advancer.saved().await,
            provider.mem_tier.total_rows()
        ),
        (vec![epoch], Some(epoch), 200),
        "the periodic tick saves the refused position and acknowledges its source, without a checkpoint of the tier"
    );
    assert_eq!(
        ids_after_reopen(&provider, NAME).await,
        (0..200).collect::<Vec<i64>>(),
        "every row once after a reopen"
    );
}

/// What the inline flushes of
/// [`assert_the_inline_flush_that_makes_compaction_due_schedules_it`] make due.
#[derive(Clone, Copy)]
enum FlushTrigger {
    /// Each flush adds a file to the current snapshot: the small-file trigger.
    SmallFiles,
    /// Each flush folds the rows into a protected snapshot of their own: the
    /// protected-snapshot trigger.
    ProtectedSnapshots,
}

/// Without a scheduled background pass, the inline flush that makes a
/// compaction pass due schedules it itself, so a table that receives no write
/// after it is still compacted. `provider` keeps rows inline, and compacts at
/// four files or four protected snapshots, whichever `trigger` names.
async fn assert_the_inline_flush_that_makes_compaction_due_schedules_it(
    provider: &CayenneTableProvider,
    name: &str,
    trigger: FlushTrigger,
) {
    let files = |provider: CayenneTableProvider| async move {
        provider
            .list_snapshot_files_with_sizes(&provider.get_current_snapshot_id())
            .await
            .map(|files| files.len())
            .map_err(|error| error.to_string())
    };
    let compacted = |provider: CayenneTableProvider| async move {
        match trigger {
            FlushTrigger::SmallFiles => files(provider).await == Ok(1),
            FlushTrigger::ProtectedSnapshots => provider.protected_snapshot_ids().len() < 4,
        }
    };
    for i in 0..4 {
        if i == 3 {
            let made = match trigger {
                FlushTrigger::SmallFiles => files(provider.clone_for_write()).await == Ok(3),
                FlushTrigger::ProtectedSnapshots => provider.protected_snapshot_ids().len() == 3,
            };
            assert!(
                made,
                "premise: three flushes left three files or protected snapshots"
            );
        }
        insert_batch(provider, rows(i * 50..(i + 1) * 50)).await;
        provider
            .flush_pending_maintenance()
            .await
            .expect("finish the append's maintenance");
        let flushed = provider
            .checkpoint_inlined_data()
            .await
            .map_err(|error| error.to_string());
        assert_eq!(
            flushed,
            Ok(50),
            "premise: the flush moves the rows out of the inline tier"
        );
    }
    // Nothing writes after the fourth flush: only a pass that flush scheduled
    // can compact what the flushes left.
    let done = tokio::time::timeout(std::time::Duration::from_secs(30), async {
        while !compacted(provider.clone_for_write()).await {
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    })
    .await
    .is_ok();
    assert!(
        done,
        "a scheduled pass compacts what the four flushes left (files: {:?}, protected snapshots: {})",
        files(provider.clone_for_write()).await,
        provider.protected_snapshot_ids().len()
    );
    // Expected rows come from the generated ids, never from the table.
    let expected: Vec<i64> = (0..200).collect();
    assert_eq!(
        ids_served(provider).await,
        Ok(expected.clone()),
        "every row once"
    );
    assert_eq!(
        ids_after_reopen(provider, name).await,
        expected,
        "every row once after a reopen"
    );
}

/// The inline configuration of the scheduling tests: rows stay inline until a
/// flush, nothing compacts on a timer, and a pass is due at four small files or
/// four protected snapshots.
fn inline_config_compacting_at_four() -> VortexConfig {
    VortexConfig {
        inline_max_rows: 100_000,
        inline_max_bytes: 64 * 1024 * 1024,
        inline_max_buffer_bytes: 64 * 1024 * 1024,
        compaction_background_interval_ms: 3_600_000,
        compaction_trigger_files: 4,
        compaction_max_files_per_pick: 4,
        compaction_trigger_protected_snapshots: 4,
        compaction_trigger_snapshot_age_ms: 0,
        ..VortexConfig::default()
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_inline_flush_that_reaches_the_compaction_trigger_schedules_a_pass() {
    const NAME: &str = "inline_flush_schedules_compaction";
    let bucket: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let (provider, _uploads) = table_in(
        NAME,
        vec![],
        inline_config_compacting_at_four(),
        Arc::clone(&bucket),
        bucket,
        NativeCatalogConfig::default(),
    )
    .await;
    assert_the_inline_flush_that_makes_compaction_due_schedules_it(
        &provider,
        NAME,
        FlushTrigger::SmallFiles,
    )
    .await;
}

/// On the SQLite metastore a flush of a table without a primary key writes its
/// files into the current snapshot directly.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_inline_flush_that_reaches_the_compaction_trigger_on_sqlite_schedules_a_pass() {
    const NAME: &str = "inline_flush_schedules_compaction_on_sqlite";
    let (provider, _dir) = sqlite_table(NAME, vec![], inline_config_compacting_at_four()).await;
    assert_the_inline_flush_that_makes_compaction_due_schedules_it(
        &provider,
        NAME,
        FlushTrigger::SmallFiles,
    )
    .await;
}

/// A flush of a table with a primary key folds its rows into a protected
/// snapshot of their own.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_inline_flush_that_reaches_the_protected_snapshot_trigger_schedules_a_pass() {
    const NAME: &str = "inline_fold_schedules_compaction";
    let bucket: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let (provider, _uploads) = table_in(
        NAME,
        vec!["id".to_string()],
        inline_config_compacting_at_four(),
        Arc::clone(&bucket),
        bucket,
        NativeCatalogConfig::default(),
    )
    .await;
    assert_the_inline_flush_that_makes_compaction_due_schedules_it(
        &provider,
        NAME,
        FlushTrigger::ProtectedSnapshots,
    )
    .await;
}

/// A table with a primary key and `deletion_mode: position`, holding three
/// protected snapshots from three flushes and 50 inline rows whose flush makes a
/// fourth: the protected-snapshot merge is then due, and it excludes writers.
async fn keyed_position_table_one_flush_from_a_merge(
    name: &str,
) -> (CayenneTableProvider, Arc<HeldUploads>) {
    let bucket: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let (provider, uploads) = table_in(
        name,
        vec!["id".to_string()],
        VortexConfig {
            deletion_mode: DeletionMode::Position,
            ..inline_config_compacting_at_four()
        },
        Arc::clone(&bucket),
        bucket,
        NativeCatalogConfig::default(),
    )
    .await;
    for i in 0..3 {
        insert_batch(&provider, rows(i * 50..(i + 1) * 50)).await;
        provider
            .checkpoint_inlined_data()
            .await
            .expect("flush the inline tier");
    }
    insert_batch(&provider, rows(150..200)).await;
    // The writes' own maintenance finishes first, so nothing but the writers a
    // test adds holds `write_lock` while the merge waits.
    let settled = tokio::time::timeout(std::time::Duration::from_secs(30), async {
        while provider
            .post_write_maintenance
            .scheduled
            .load(Ordering::Acquire)
            || !provider.post_write_maintenance.state.lock().is_empty()
            || provider.post_write_compaction_state.load(Ordering::Acquire)
                != super::super::COALESCED_TASK_IDLE
        {
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
    })
    .await
    .is_ok();
    assert_eq!(
        (
            settled,
            provider.position_rewrites_exclude_writers(),
            provider.protected_snapshot_ids().len()
        ),
        (true, true, 3),
        "premise: the writes' maintenance finished, the table's merges exclude writers, and three flushes left three protected snapshots"
    );
    (provider, uploads)
}

/// A writer that waits for `write_lock`, holds it for `hold` once granted, and
/// reports when it has it.
fn writer_holding_the_lock_for(
    lock: impl std::future::Future<Output = tokio::sync::OwnedMutexGuard<()>> + Send + 'static,
    hold: std::time::Duration,
    holding: Arc<std::sync::atomic::AtomicBool>,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let guard = lock.await;
        holding.store(true, Ordering::Release);
        tokio::time::sleep(hold).await;
        drop(guard);
    })
}

/// Counts of the write-driven compaction task's steps around a merge that
/// declined for a writer, by step name.
#[derive(Default)]
struct WriterWaitSteps {
    declined: std::sync::atomic::AtomicUsize,
    waits: std::sync::atomic::AtomicUsize,
    queued: std::sync::atomic::AtomicUsize,
}

impl WriterWaitSteps {
    /// Counts `step`, and returns how many times it ran before.
    fn count(&self, step: &str) -> Option<usize> {
        let counter = match step {
            "CompactionDeclinedForWriter" => &self.declined,
            "CompactionWaitsForWriter" => &self.waits,
            "CompactionQueuedForWriter" => &self.queued,
            _ => return None,
        };
        Some(counter.fetch_add(1, Ordering::AcqRel))
    }

    fn counts(&self) -> (usize, usize, usize) {
        (
            self.declined.load(Ordering::Acquire),
            self.waits.load(Ordering::Acquire),
            self.queued.load(Ordering::Acquire),
        )
    }
}

/// Awaits `writer`, a task the test spawned, for at most ten seconds: `Some`
/// once it finished without a panic.
async fn writer_finished(writer: Option<tokio::task::JoinHandle<()>>) -> Option<()> {
    let writer = writer?;
    tokio::time::timeout(std::time::Duration::from_secs(10), writer)
        .await
        .ok()?
        .ok()
}

/// The protected-snapshot merge of a table with a primary key and
/// `deletion_mode: position` excludes writers, so the merge a flush makes due while its caller
/// holds `write_lock` (the automatic inline flush, a delete that checkpoints the
/// tier first) declines. It waits for that writer and for a writer queued before
/// it, then runs holding the lock it was granted until it has published, ahead
/// of a writer queued after it, though nothing writes after.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_merge_that_declines_for_a_writer_runs_holding_the_lock_once_granted() {
    const NAME: &str = "merge_declined_for_a_writer_runs_holding_the_lock";
    let (provider, _uploads) = keyed_position_table_one_flush_from_a_merge(NAME).await;

    // Where the merge is about to wait, a writer queues for `write_lock` ahead of
    // it: its lock request is polled once before the merge makes its own. Once
    // the merge's request is in the queue, a second writer queues behind it, and
    // records the protected snapshots it finds when it is granted the lock. The
    // merge, between its commit and its publication, notes whether that writer
    // was granted the lock while it ran.
    let steps = Arc::new(WriterWaitSteps::default());
    let protected_at_first_wait = Arc::new(std::sync::Mutex::new(None::<usize>));
    let ahead = Arc::new(std::sync::Mutex::new(None::<tokio::task::JoinHandle<()>>));
    let ahead_holding = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let behind = Arc::new(std::sync::Mutex::new(None::<tokio::task::JoinHandle<()>>));
    let behind_granted = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let protected_when_behind_granted = Arc::new(std::sync::Mutex::new(None::<usize>));
    let behind_granted_before_publish = Arc::new(std::sync::Mutex::new(None::<bool>));
    {
        let table = provider.clone_for_write();
        let steps = Arc::clone(&steps);
        let protected_at_first_wait = Arc::clone(&protected_at_first_wait);
        let ahead = Arc::clone(&ahead);
        let ahead_holding = Arc::clone(&ahead_holding);
        let behind = Arc::clone(&behind);
        let behind_granted = Arc::clone(&behind_granted);
        let protected_when_behind_granted = Arc::clone(&protected_when_behind_granted);
        let behind_granted_before_publish = Arc::clone(&behind_granted_before_publish);
        *provider.test_mem_tier_step_hook.lock() = Some(Arc::new(move |step| {
            let table = table.clone_for_write();
            let first = steps.count(step) == Some(0);
            let ahead = Arc::clone(&ahead);
            let ahead_holding = Arc::clone(&ahead_holding);
            let protected_at_first_wait = Arc::clone(&protected_at_first_wait);
            let behind = Arc::clone(&behind);
            let behind_granted = Arc::clone(&behind_granted);
            let protected_when_behind_granted = Arc::clone(&protected_when_behind_granted);
            let behind_granted_before_publish = Arc::clone(&behind_granted_before_publish);
            Box::pin(async move {
                if !first {
                    return;
                }
                match step {
                    "CompactionWaitsForWriter" => {
                        *protected_at_first_wait
                            .lock()
                            .expect("the first wait's record") =
                            Some(table.protected_snapshot_ids().len());
                        let mut lock = Box::pin(table.write_lock_arc().lock_owned());
                        if futures::poll!(lock.as_mut()).is_ready() {
                            // The flush's caller holds the lock until the test
                            // releases it; a lock granted here leaves the writer
                            // ahead unset.
                            return;
                        }
                        *ahead.lock().expect("the writer ahead") =
                            Some(writer_holding_the_lock_for(
                                lock,
                                std::time::Duration::from_millis(200),
                                ahead_holding,
                            ));
                    }
                    "CompactionQueuedForWriter" => {
                        let mut lock = Box::pin(table.write_lock_arc().lock_owned());
                        if futures::poll!(lock.as_mut()).is_ready() {
                            return;
                        }
                        let recorder = table.clone_for_write();
                        let granted = Arc::clone(&behind_granted);
                        *behind.lock().expect("the writer behind") =
                            Some(tokio::spawn(async move {
                                let guard = lock.await;
                                *protected_when_behind_granted
                                    .lock()
                                    .expect("the writer behind's record") =
                                    Some(recorder.protected_snapshot_ids().len());
                                granted.store(true, Ordering::Release);
                                drop(guard);
                            }));
                        // The next commit is the merge this task runs.
                        let behind_granted = Arc::clone(&behind_granted);
                        *table.test_pre_publish_hook.lock() = Some(Box::new(move || {
                            Box::pin(async move {
                                let granted = tokio::time::timeout(
                                    std::time::Duration::from_millis(300),
                                    async {
                                        while !behind_granted.load(Ordering::Acquire) {
                                            tokio::time::sleep(std::time::Duration::from_millis(1))
                                                .await;
                                        }
                                    },
                                )
                                .await
                                .is_ok();
                                *behind_granted_before_publish
                                    .lock()
                                    .expect("the merge's record") = Some(granted);
                            })
                        }));
                    }
                    _ => {}
                }
            })
        }));
    }

    // The flush's caller holds `write_lock`, as the automatic flush does.
    let caller = provider.write_lock_arc().lock_owned().await;
    let flushed = provider.checkpoint_inlined_data().await;
    let queued = tokio::time::timeout(std::time::Duration::from_secs(10), async {
        while ahead.lock().expect("the writer ahead").is_none()
            || behind.lock().expect("the writer behind").is_none()
        {
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
    })
    .await
    .is_ok();
    assert_eq!(
        (
            flushed.ok(),
            queued,
            *protected_at_first_wait
                .lock()
                .expect("the first wait's record"),
        ),
        (Some(50), true, Some(4)),
        "the flush folds a fourth protected snapshot, and the merge it makes due declines while the caller holds the lock and queues for it between a writer ahead and a writer behind"
    );
    drop(caller);

    // Nothing writes after: only the merge that waited can compact what the
    // flushes left.
    let done = tokio::time::timeout(std::time::Duration::from_secs(20), async {
        while provider.protected_snapshot_ids().len() >= 4 {
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    })
    .await
    .is_ok();
    let writer_ahead = ahead.lock().expect("the writer ahead").take();
    let writer_behind = behind.lock().expect("the writer behind").take();
    let writers_finished = (
        writer_finished(writer_ahead).await,
        writer_finished(writer_behind).await,
    );
    *provider.test_mem_tier_step_hook.lock() = None;
    *provider.test_pre_publish_hook.lock() = None;
    assert_eq!(
        (
            done,
            writers_finished,
            ahead_holding.load(Ordering::Acquire),
            *behind_granted_before_publish
                .lock()
                .expect("the merge's record"),
            *protected_when_behind_granted
                .lock()
                .expect("the writer behind's record"),
            steps.counts(),
        ),
        (
            true,
            (Some(()), Some(())),
            true,
            Some(false),
            Some(1),
            (1, 1, 1)
        ),
        "the merge waits once, behind the writer ahead, and holds the lock through its publication: the writer queued behind it is granted the lock only once the four protected snapshots are one"
    );
    // Expected rows come from the generated ids, never from the table.
    let expected: Vec<i64> = (0..200).collect();
    assert_eq!(
        ids_served(&provider).await,
        Ok(expected.clone()),
        "every row once"
    );
    assert_eq!(
        ids_after_reopen(&provider, NAME).await,
        expected,
        "every row once after a reopen"
    );
}

/// A merge that declines for a writer while no merge could choose inputs, here
/// because a running merge holds the lowest size tier, makes no writer wait: the
/// write-driven compaction task finishes while the writer still holds the lock.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_merge_with_nothing_to_choose_makes_no_writer_wait() {
    const NAME: &str = "merge_with_nothing_to_choose_does_not_wait";
    let (provider, _uploads) = keyed_position_table_one_flush_from_a_merge(NAME).await;
    let steps = Arc::new(WriterWaitSteps::default());
    {
        let steps = Arc::clone(&steps);
        *provider.test_mem_tier_step_hook.lock() = Some(Arc::new(move |step| {
            let _ = steps.count(step);
            Box::pin(async {})
        }));
    }
    // A running merge holds two of the protected snapshots at the lowest tier,
    // so no other merge may choose inputs.
    let mut held_runs: Vec<String> = provider.protected_snapshot_ids().into_iter().collect();
    held_runs.sort();
    held_runs.truncate(2);
    let running_merge = ProtectedMergeClaimGuard::try_claim(
        &provider.protected_merge_claims,
        held_runs,
        Some(0),
        0,
        None,
        |_| true,
    );

    let caller = provider.write_lock_arc().lock_owned().await;
    let flushed = provider.checkpoint_inlined_data().await;
    // The writer still holds the lock while the task finishes.
    let finished = tokio::time::timeout(std::time::Duration::from_secs(10), async {
        while steps.declined.load(Ordering::Acquire) == 0
            || provider.post_write_compaction_state.load(Ordering::Acquire)
                != super::super::COALESCED_TASK_IDLE
        {
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
    })
    .await
    .is_ok();
    let protected_while_held = provider.protected_snapshot_ids().len();
    drop(caller);
    drop(running_merge);
    *provider.test_mem_tier_step_hook.lock() = None;
    assert_eq!(
        (flushed.ok(), finished, protected_while_held, steps.counts()),
        (Some(50), true, 4, (1, 0, 0)),
        "the merge the flush made due declines for the writer, and the task finishes without queueing for the lock"
    );
    let expected: Vec<i64> = (0..200).collect();
    assert_eq!(ids_served(&provider).await, Ok(expected), "every row once");
}

/// A protected-snapshot merge pass that chooses no inputs records why, as the
/// compaction outcome of its kind: too few runs for a tier, runs a running merge
/// claims, a running merge at the lowest tier, a writer holding the lock, and
/// fewer than two protected snapshots.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_protected_merge_that_chooses_no_inputs_records_why() {
    use super::super::maintenance_metrics::{
        CompactionKind, CompactionOutcome, recorded_compactions,
    };
    const NAME: &str = "protected_merge_declines_record_why";
    let (provider, _uploads) = keyed_position_table_one_flush_from_a_merge(NAME).await;
    let mut runs: Vec<String> = provider.protected_snapshot_ids().into_iter().collect();
    runs.sort();
    let _ = recorded_compactions::take(NAME);
    let pass = |provider: &CayenneTableProvider| {
        let provider = provider.clone_for_write();
        async move {
            let merged = provider
                .compact_protected_snapshots_subset(usize::MAX)
                .await;
            (merged.ok(), recorded_compactions::take(NAME))
        }
    };
    let declined = |outcome| {
        (
            Some(false),
            vec![(CompactionKind::ProtectedSubset, outcome)],
        )
    };

    // Three runs under a trigger of four.
    let too_few = pass(&provider).await;
    // A running merge claims two of the three, leaving one. It holds a tier
    // above the runs' own, so only the claim stops this pass, not its tier.
    let claimed = {
        let _running = ProtectedMergeClaimGuard::try_claim(
            &provider.protected_merge_claims,
            runs[..2].to_vec(),
            Some(1),
            0,
            None,
            |_| true,
        );
        pass(&provider).await
    };
    // A running merge at the lowest tier claims one, leaving two.
    let lowest_tier_running = {
        let _running = ProtectedMergeClaimGuard::try_claim(
            &provider.protected_merge_claims,
            runs[..1].to_vec(),
            Some(0),
            0,
            None,
            |_| true,
        );
        pass(&provider).await
    };
    let writer_holds_the_lock = {
        let _writer = provider.write_lock_arc().lock_owned().await;
        pass(&provider).await
    };
    // The fourth flush makes the merge due; it folds the four runs into one.
    let flushed = provider.checkpoint_inlined_data().await.ok();
    let merged = tokio::time::timeout(std::time::Duration::from_secs(20), async {
        while provider.protected_snapshot_ids().len() != 1
            || provider.post_write_compaction_state.load(Ordering::Acquire)
                != super::super::COALESCED_TASK_IDLE
        {
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    })
    .await
    .is_ok();
    let _ = recorded_compactions::take(NAME);
    let one_run = pass(&provider).await;
    assert_eq!(
        (
            too_few,
            claimed,
            lowest_tier_running,
            writer_holds_the_lock,
            (flushed, merged),
            one_run,
        ),
        (
            declined(CompactionOutcome::DeclinedNoQualifyingTier),
            declined(CompactionOutcome::DeclinedLockBusy),
            declined(CompactionOutcome::DeclinedLockBusy),
            declined(CompactionOutcome::DeclinedWriterActive),
            (Some(50), true),
            declined(CompactionOutcome::DeclinedNoCandidates),
        ),
        "each pass that chooses no inputs records the reason as its outcome"
    );
}

/// A merge waiting for `write_lock` behind a writer stops waiting once the
/// table's maintenance is closed, so closing it does not wait for that writer,
/// and no merge runs after the close.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn closing_maintenance_ends_a_merge_waiting_for_a_writer() {
    const NAME: &str = "close_ends_a_merge_waiting_for_a_writer";
    let (provider, _uploads) = keyed_position_table_one_flush_from_a_merge(NAME).await;
    let (waiting, at_the_wait) = tokio::sync::oneshot::channel::<()>();
    let waiting = Arc::new(std::sync::Mutex::new(Some(waiting)));
    *provider.test_mem_tier_step_hook.lock() = Some(Arc::new(move |step| {
        if step == "CompactionQueuedForWriter"
            && let Some(signal) = waiting.lock().expect("the wait signal").take()
        {
            let _ = signal.send(());
        }
        Box::pin(async {})
    }));
    let writer = provider.write_lock_arc().lock_owned().await;
    let flushed = provider.checkpoint_inlined_data().await;
    let merge_waits = tokio::time::timeout(std::time::Duration::from_secs(10), at_the_wait)
        .await
        .is_ok_and(|signal| signal.is_ok());
    assert_eq!(
        (flushed.ok(), merge_waits),
        (Some(50), true),
        "premise: the flush made the merge due, and it declined and queued for the writer's lock"
    );
    // The writer still holds the lock throughout the close.
    let closed = tokio::time::timeout(std::time::Duration::from_secs(10), provider.quiesce())
        .await
        .is_ok();
    drop(writer);
    // Time for a merge that outlived the close to run once the lock is free.
    tokio::time::sleep(std::time::Duration::from_millis(500)).await;
    *provider.test_mem_tier_step_hook.lock() = None;
    assert_eq!(
        (closed, provider.protected_snapshot_ids().len()),
        (true, 4),
        "the close returns while the writer holds the lock, and no merge ran after the close"
    );
}

/// Closing the table's maintenance ends the write-driven compaction task's check
/// of whether a merge would choose inputs, even while that check waits on its
/// storage reads, so closing does not wait for them and no merge runs after.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn closing_maintenance_ends_a_merge_check_waiting_on_storage() {
    const NAME: &str = "close_ends_a_merge_check_waiting_on_storage";
    let (provider, _uploads) = keyed_position_table_one_flush_from_a_merge(NAME).await;
    let steps = Arc::new(WriterWaitSteps::default());
    // The check's sizing reads wait until the test releases them.
    let (parked, at_the_sizing) = tokio::sync::oneshot::channel::<()>();
    let parked = Arc::new(std::sync::Mutex::new(Some(parked)));
    let (release, released) = tokio::sync::watch::channel(false);
    {
        let steps = Arc::clone(&steps);
        *provider.test_mem_tier_step_hook.lock() = Some(Arc::new(move |step| {
            let _ = steps.count(step);
            let parked = (step == "ProtectedMergeSizing")
                .then(|| parked.lock().expect("the sizing signal").take())
                .flatten();
            let mut released = released.clone();
            Box::pin(async move {
                if let Some(parked) = parked {
                    let _ = parked.send(());
                    let _ = released.wait_for(|released| *released).await;
                }
            })
        }));
    }
    let writer = provider.write_lock_arc().lock_owned().await;
    let flushed = provider.checkpoint_inlined_data().await;
    let checking = tokio::time::timeout(std::time::Duration::from_secs(10), at_the_sizing)
        .await
        .is_ok_and(|signal| signal.is_ok());
    assert_eq!(
        (flushed.ok(), checking),
        (Some(50), true),
        "premise: the flush made the merge due, it declined for the writer, and the check waits on its sizing reads"
    );
    // The sizing reads stay parked throughout the close.
    let closed = tokio::time::timeout(std::time::Duration::from_secs(10), provider.quiesce())
        .await
        .is_ok();
    let _ = release.send(true);
    drop(writer);
    // Time for a merge that outlived the close to run once the lock is free.
    tokio::time::sleep(std::time::Duration::from_millis(500)).await;
    *provider.test_mem_tier_step_hook.lock() = None;
    assert_eq!(
        (
            closed,
            provider.protected_snapshot_ids().len(),
            steps.counts()
        ),
        (true, 4, (1, 0, 0)),
        "the close returns while the check waits on its reads, the task never queues for the lock, and no merge runs after the close"
    );
}

/// The check the write-driven task makes before it waits for a writer leaves a
/// held-back merge's note alone: when the merge it then runs holding the
/// writer's lock finds another pass holding `compaction_lock`, it declines, the
/// note stays, and the other pass's release of the lock asks for the pass, which
/// merges the four protected snapshots into one and retires the note.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_merge_that_declines_after_a_writer_wait_runs_when_the_compaction_lock_is_released() {
    const NAME: &str = "merge_declining_after_a_writer_wait_runs_at_the_release";
    let (provider, _uploads) = keyed_position_table_one_flush_from_a_merge(NAME).await;
    // A merge that a pending mem-tier delete held back noted it, and a clear of
    // the tier has since lifted the cap.
    provider.note_merge_held_back_by_pending_delete(provider.mem_tier_clear_count());

    // Where the merge queues for the writer's lock, another pass takes
    // `compaction_lock` and holds it until the test releases it.
    let (release_tx, release_rx) = tokio::sync::oneshot::channel::<()>();
    let release_rx = Arc::new(std::sync::Mutex::new(Some(release_rx)));
    let other_pass = Arc::new(std::sync::Mutex::new(None::<tokio::task::JoinHandle<()>>));
    {
        let table = provider.clone_for_write();
        let other_pass = Arc::clone(&other_pass);
        *provider.test_mem_tier_step_hook.lock() = Some(Arc::new(move |step| {
            let release = (step == "CompactionQueuedForWriter")
                .then(|| release_rx.lock().expect("the release signal").take())
                .flatten();
            let table = table.clone_for_write();
            let other_pass = Arc::clone(&other_pass);
            Box::pin(async move {
                if let Some(release) = release {
                    let (held_tx, held_rx) = tokio::sync::oneshot::channel::<()>();
                    let holder = tokio::spawn(async move {
                        let _alone = table.compaction_lock_exclusive().await;
                        let _ = held_tx.send(());
                        let _ = release.await;
                    });
                    *other_pass.lock().expect("the other pass") = Some(holder);
                    let _ = held_rx.await;
                }
            })
        }));
    }

    // The flush's caller holds `write_lock`, as the automatic flush does.
    let caller = provider.write_lock_arc().lock_owned().await;
    let flushed = provider.checkpoint_inlined_data().await;
    let taken = tokio::time::timeout(std::time::Duration::from_secs(10), async {
        while other_pass.lock().expect("the other pass").is_none() {
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
    })
    .await
    .is_ok();
    drop(caller);
    // The merge declines for the compaction lock, and the task finishes.
    let finished = tokio::time::timeout(std::time::Duration::from_secs(10), async {
        while provider.post_write_compaction_state.load(Ordering::Acquire)
            != super::super::COALESCED_TASK_IDLE
        {
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
    })
    .await
    .is_ok();
    let after_the_decline = (
        provider.protected_snapshot_ids().len(),
        provider.merge_held_back_by_pending_delete.is_set(),
    );
    // The other pass releases the lock; nothing writes or clears the tier.
    let _ = release_tx.send(());
    let holder = other_pass.lock().expect("the other pass").take();
    let other_finished = writer_finished(holder).await;
    let merged = tokio::time::timeout(std::time::Duration::from_secs(20), async {
        while provider.protected_snapshot_ids().len() > 1 {
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    })
    .await
    .is_ok();
    *provider.test_mem_tier_step_hook.lock() = None;
    assert_eq!(
        (
            (flushed.ok(), taken),
            finished,
            after_the_decline,
            other_finished,
            merged,
            provider.merge_held_back_by_pending_delete.is_set()
        ),
        ((Some(50), true), true, (4, true), Some(()), true, false),
        "the merge after the writer wait declines for the compaction lock and leaves the note, and the lock's release asks for the pass that merges the four snapshots and retires it"
    );
    let expected: Vec<i64> = (0..200).collect();
    assert_eq!(ids_served(&provider).await, Ok(expected), "every row once");
}

/// A held-back merge on a table whose merges take `compaction_lock` alone (a
/// primary key with position deletes) is turned away while another pass shares
/// the lock, as a datalake merge does. The lock records it, and the sharer's
/// release asks for the pass, so the four protected snapshots merge into one with
/// no further write or clear, and the note is retired.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_merge_turned_away_by_a_pass_sharing_the_compaction_lock_runs_at_its_release() {
    const NAME: &str = "merge_turned_away_by_a_sharer_runs_at_its_release";
    let (provider, _uploads) = keyed_position_table_one_flush_from_a_merge(NAME).await;
    // A merge that a pending mem-tier delete held back noted it, and a clear of
    // the tier has since lifted the cap.
    provider.note_merge_held_back_by_pending_delete(provider.mem_tier_clear_count());

    let sharing = provider.compaction_lock_shared().await;
    let flushed = provider.checkpoint_inlined_data().await;
    // The pass the flush asks for finds the lock shared, and the lock records it.
    let turned_away = tokio::time::timeout(std::time::Duration::from_secs(10), async {
        while !provider.compaction_lock.record.lock().turned_away {
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
    })
    .await
    .is_ok();
    let finished = tokio::time::timeout(std::time::Duration::from_secs(10), async {
        while provider.post_write_compaction_state.load(Ordering::Acquire)
            != super::super::COALESCED_TASK_IDLE
        {
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
    })
    .await
    .is_ok();
    let while_shared = provider.protected_snapshot_ids().len();

    // The sharer releases the lock; nothing writes or clears the tier.
    drop(sharing);
    let merged = tokio::time::timeout(std::time::Duration::from_secs(20), async {
        while provider.protected_snapshot_ids().len() > 1 {
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    })
    .await
    .is_ok();
    assert_eq!(
        (
            flushed.ok(),
            (turned_away, finished, while_shared),
            merged,
            provider.merge_held_back_by_pending_delete.is_set()
        ),
        (Some(50), (true, true, 4), true, false),
        "the merge the shared lock turned away runs at the sharer's release, merges the four protected snapshots into one, and retires the note"
    );
    let expected: Vec<i64> = (0..200).collect();
    assert_eq!(ids_served(&provider).await, Ok(expected), "every row once");
}

/// A table on the SQLite metastore with its data in a local directory, and the
/// directory, which holds both until it is dropped.
async fn sqlite_table(
    name: &str,
    primary_key: Vec<String>,
    vortex_config: VortexConfig,
) -> (CayenneTableProvider, tempfile::TempDir) {
    let dir = tempfile::tempdir().expect("a temporary directory");
    let root = dir.path().to_str().expect("a UTF-8 path").to_string();
    let metadata = format!("{root}/metadata");
    std::fs::create_dir_all(&metadata).expect("create the metadata directory");
    let catalog: Arc<dyn MetadataCatalog> = Arc::new(
        crate::CayenneCatalog::new(format!("sqlite://{metadata}/cayenne.db"))
            .expect("open the SQLite catalog"),
    );
    catalog.init().await.expect("init the catalog");
    let ctx = SessionContext::new();
    let provider = CayenneTableProviderBuilder::new(catalog, ctx.runtime_env())
        .create(CreateTableOptions {
            table_name: name.to_string(),
            schema: schema(),
            primary_key,
            on_conflict: None,
            base_path: format!("{root}/data"),
            partition_column: None,
            vortex_config,
        })
        .await
        .expect("create the table");
    (provider, dir)
}

/// The tick that records an owed source position makes no new row durable, so
/// it leaves the seal cadence alone: rows waiting past it are sealed by the
/// same tick and their source is acknowledged.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_tick_that_records_an_owed_position_still_seals_the_rows_due() {
    const NAME: &str = "owed_position_keeps_the_seal_cadence";
    let bucket: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let (provider, native) =
        memory_cdc_table_with_config_in(NAME, Arc::clone(&bucket), bucket, 1, 20).await;
    let advancer =
        Arc::new(PositionSavingAdvancer::new(&native, NAME).with_fault(PositionFault::Fails));
    provider.install_slot_advancer(Arc::clone(&advancer) as _);
    let owed = write_into_the_mem_tier(&provider, 0..100).await;
    let first = provider
        .checkpoint_mem_tier()
        .await
        .map_err(|error| error.to_string());
    assert_eq!(
        (first, advancer.saved().await),
        (Ok(100), None),
        "premise: the checkpoint committed and its position was refused"
    );
    let later = write_into_the_mem_tier(&provider, 100..200).await;
    let due = tokio::time::timeout(std::time::Duration::from_secs(30), async {
        while !provider.seal_due() {
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
    })
    .await
    .is_ok();
    assert!(due, "premise: the rows written since are due a seal");
    provider.run_mem_tier_checkpoint_tick_now().await;
    assert_eq!(
        (advancer.acknowledged(), advancer.saved().await),
        (vec![owed, later], Some(later)),
        "the tick records the owed position and seals the rows due"
    );
}

/// A position is owed to a source callback. While none is installed, neither
/// the tick nor a checkpoint that makes later rows durable can record it, and
/// neither may count it recorded: once a callback is installed again, the tick
/// records it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_owed_position_waits_for_a_source_callback() {
    const NAME: &str = "owed_position_waits_for_a_callback";
    let bucket: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let (provider, native) = memory_cdc_table_in(NAME, Arc::clone(&bucket), bucket).await;
    let advancer =
        Arc::new(PositionSavingAdvancer::new(&native, NAME).with_fault(PositionFault::Fails));
    provider.install_slot_advancer(Arc::clone(&advancer) as _);
    let owed = write_into_the_mem_tier(&provider, 0..100).await;
    let first = provider
        .checkpoint_mem_tier()
        .await
        .map_err(|error| error.to_string());
    write_into_the_mem_tier(&provider, 100..200).await;
    assert_eq!(
        (
            first,
            advancer.saved().await,
            provider.mem_tier.total_rows(),
            provider.is_memory_resident_mode()
        ),
        (Ok(100), None, 100, false),
        "premise: the checkpoint's position was refused, rows wait in the tier, and the tick runs without a callback"
    );
    provider.clear_slot_advancer();
    provider.run_mem_tier_checkpoint_tick_now().await;
    let drained = provider
        .checkpoint_mem_tier()
        .await
        .map_err(|error| error.to_string());
    assert_eq!(
        (drained, provider.mem_tier.total_rows()),
        (Ok(100), 0),
        "premise: a checkpoint without a callback made the waiting rows durable"
    );
    provider.install_slot_advancer(Arc::clone(&advancer) as _);
    provider.run_mem_tier_checkpoint_tick_now().await;
    assert_eq!(
        (advancer.saved().await, advancer.acknowledged()),
        (Some(owed), vec![owed]),
        "the owed position is recorded once a callback is installed again"
    );
}

/// Where [`assert_a_delete_of_every_row_records_its_position_after`] holds the
/// checkpoint in flight.
enum CheckpointHold {
    /// Just before it tells its source.
    BeforeItsRecord,
    /// While its source callback records the position.
    InItsRecord,
}

/// A delete of every row discards the in-memory tier and tells the source a
/// position later than that of a checkpoint in flight, held at `hold`. Told
/// before the checkpoint records its position, or while it does, the delete's
/// position would be replaced by the checkpoint's earlier one, and a restart
/// would replay changes the delete covered: the delete waits for the
/// checkpoint and is told after it.
async fn assert_a_delete_of_every_row_records_its_position_after(
    name: &'static str,
    hold: CheckpointHold,
) {
    let bucket: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let (provider, native) =
        memory_cdc_table_in(name, Arc::clone(&bucket), Arc::clone(&bucket)).await;
    let advancer = Arc::new(PositionSavingAdvancer::new(&native, name));
    provider.install_slot_advancer(Arc::clone(&advancer) as _);
    let first = write_into_the_mem_tier(&provider, 0..100).await;
    // Signalled at the checkpoint's publish, where `BeforeItsRecord` holds it;
    // the flag is set as the delete is about to wait for the checkpoint.
    let (reached, reaching) = tokio::sync::oneshot::channel::<()>();
    let reached = Arc::new(std::sync::Mutex::new(Some(reached)));
    let at_purge_wait = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let release = Arc::new(tokio::sync::Notify::new());
    let holds_publish = matches!(hold, CheckpointHold::BeforeItsRecord);
    {
        let release = Arc::clone(&release);
        let at_purge_wait = Arc::clone(&at_purge_wait);
        *provider.test_mem_tier_step_hook.lock() = Some(Arc::new(move |step| {
            if step == "PurgeWait" {
                at_purge_wait.store(true, Ordering::Release);
            }
            let at_publish = (holds_publish && step == "CkPublish")
                .then(|| reached.lock().expect("the publish signal").take())
                .flatten();
            let release = Arc::clone(&release);
            Box::pin(async move {
                if let Some(signal) = at_publish {
                    let _ = signal.send(());
                    release.notified().await;
                }
            })
        }));
    }
    let (reaching, release) = match hold {
        CheckpointHold::BeforeItsRecord => (reaching, release),
        CheckpointHold::InItsRecord => advancer.hold_next_record(),
    };
    let checkpointing = {
        let provider = provider.clone_for_write();
        tokio::spawn(async move {
            provider
                .checkpoint_mem_tier()
                .await
                .map_err(|error| error.to_string())
        })
    };
    let checkpoint_held = tokio::time::timeout(std::time::Duration::from_secs(30), reaching)
        .await
        .is_ok_and(|signal| signal.is_ok());
    assert!(
        checkpoint_held,
        "premise: the checkpoint is held before it tells its source"
    );
    // Rows written while the checkpoint is held stay in the tier.
    let later = tokio::time::timeout(std::time::Duration::from_secs(30), async {
        let ctx = SessionContext::new();
        let write = provider
            .write_cdc_append_stream(single_batch_stream(rows(100..200)), &ctx.task_ctx())
            .await
            .expect("write into the in-memory tier");
        let epoch = write
            .in_memory_epoch()
            .expect("premise: the rows are in the in-memory tier");
        write.finish().await.expect("the in-memory write publishes");
        epoch
    })
    .await
    .expect("premise: a write lands while the checkpoint is held");
    // The delete runs in this task under `write_lock`, as the delete sinks run
    // it, so the test sees where it stands: polled once, it has passed its
    // `PurgeWait` step and waits for the checkpoint's lock.
    let write = provider.write_lock_arc().lock_owned().await;
    let mut deleting = Box::pin(provider.purge_mem_tier_all());
    let first_poll = futures::poll!(deleting.as_mut());
    let waiting_at_the_lock = first_poll.is_pending() && at_purge_wait.load(Ordering::Acquire);
    // A delete that does not wait for the checkpoint finishes, telling its
    // source, at the first poll or within the second it is driven after.
    let early = match first_poll {
        std::task::Poll::Ready(deleted) => Some(deleted),
        std::task::Poll::Pending => {
            tokio::time::timeout(std::time::Duration::from_secs(1), deleting.as_mut())
                .await
                .ok()
        }
    };
    let waited = early.is_none();
    release.notify_one();
    let deleted = match early {
        Some(deleted) => Some(deleted),
        None => tokio::time::timeout(std::time::Duration::from_secs(30), deleting)
            .await
            .ok(),
    }
    .map(|deleted| deleted.map_err(|error| error.to_string()));
    drop(write);
    let checkpointed = tokio::time::timeout(std::time::Duration::from_secs(30), checkpointing)
        .await
        .ok()
        .and_then(std::result::Result::ok);
    *provider.test_mem_tier_step_hook.lock() = None;
    assert_eq!(
        (waiting_at_the_lock, waited, checkpointed, deleted),
        (true, true, Some(Ok(100)), Some(Ok(100))),
        "the delete waits for the checkpoint at its lock; the checkpoint flushed the first rows and the delete discarded the later ones"
    );
    assert_eq!(
        (advancer.acknowledged(), advancer.saved().await),
        (vec![first, later], Some(later)),
        "the delete's later position is recorded after the checkpoint's"
    );
    assert_eq!(
        saved_after_reopen(bucket, name).await,
        Some(later),
        "a restart reads the delete's later position"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_delete_of_every_row_records_its_position_after_a_checkpoint_about_to_record_its_own() {
    assert_a_delete_of_every_row_records_its_position_after(
        "truncate_before_a_checkpoint_records",
        CheckpointHold::BeforeItsRecord,
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_delete_of_every_row_records_its_position_after_a_checkpoint_recording_its_own() {
    assert_a_delete_of_every_row_records_its_position_after(
        "truncate_while_a_checkpoint_records",
        CheckpointHold::InItsRecord,
    )
    .await;
}

/// A delete of every row of the in-memory tier while a checkpoint has committed
/// the rows it captured and not yet published them, then rows written once the
/// delete returns. The checkpoint clears the rows it captured from the tier by
/// segment count when it publishes, so a delete that emptied the tier first
/// would have it clear the later rows instead, losing them, and would report
/// as removed rows the checkpoint then serves. The delete waits for the
/// checkpoint: it removes what the checkpoint left in the tier (nothing here),
/// and the later rows are kept.
async fn assert_a_delete_of_every_row_waits_for_a_checkpoint_in_flight(
    provider: &CayenneTableProvider,
    name: &str,
) {
    // CDC rows wait in the in-memory tier only while a source callback is installed.
    provider.install_slot_advancer(Arc::new(NoopSlotAdvancer));
    write_into_the_mem_tier(provider, 0..100).await;
    // Signalled where the checkpoint is held, committed and unpublished; the
    // flag is set as the delete is about to wait for it.
    let (staged, staging) = tokio::sync::oneshot::channel::<()>();
    let staged = Arc::new(std::sync::Mutex::new(Some(staged)));
    let at_purge_wait = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let release = Arc::new(tokio::sync::Notify::new());
    {
        let release = Arc::clone(&release);
        let at_purge_wait = Arc::clone(&at_purge_wait);
        *provider.test_mem_tier_step_hook.lock() = Some(Arc::new(move |step| {
            if step == "PurgeWait" {
                at_purge_wait.store(true, Ordering::Release);
            }
            let at_stage = (step == "CkStage")
                .then(|| staged.lock().expect("the stage signal").take())
                .flatten();
            let release = Arc::clone(&release);
            Box::pin(async move {
                if let Some(signal) = at_stage {
                    let _ = signal.send(());
                    release.notified().await;
                }
            })
        }));
    }
    let checkpointing = {
        let provider = provider.clone_for_write();
        tokio::spawn(async move {
            provider
                .checkpoint_mem_tier()
                .await
                .map_err(|error| error.to_string())
        })
    };
    let checkpoint_held = tokio::time::timeout(std::time::Duration::from_secs(30), staging)
        .await
        .is_ok_and(|signal| signal.is_ok());
    assert!(
        checkpoint_held,
        "premise: the checkpoint committed the rows it captured and has not published them"
    );
    // The delete runs in this task under `write_lock`, as the delete sinks run
    // it, so the test sees where it stands: polled once, it has passed its
    // `PurgeWait` step and waits for the checkpoint's lock.
    let mut write = Some(provider.write_lock_arc().lock_owned().await);
    let mut deleting = Box::pin(provider.purge_mem_tier_all());
    let first_poll = futures::poll!(deleting.as_mut());
    let waiting_at_the_lock = first_poll.is_pending() && at_purge_wait.load(Ordering::Acquire);
    // Later rows, written once the delete releases `write_lock`.
    let writing = {
        let provider = provider.clone_for_write();
        tokio::spawn(async move {
            let ctx = SessionContext::new();
            let write = provider
                .write_cdc_append_stream(single_batch_stream(rows(100..150)), &ctx.task_ctx())
                .await
                .map_err(|error| error.to_string())?;
            let in_the_tier = write.in_memory_epoch().is_some();
            write.finish().await.map_err(|error| error.to_string())?;
            Ok::<bool, String>(in_the_tier)
        })
    };
    let early = match first_poll {
        std::task::Poll::Ready(deleted) => Some(deleted),
        std::task::Poll::Pending => {
            tokio::time::timeout(std::time::Duration::from_secs(1), deleting.as_mut())
                .await
                .ok()
        }
    };
    let waited = early.is_none();
    if !waited {
        // A delete that does not wait for the checkpoint returns at once, and
        // the later rows reach the tier before the checkpoint clears it.
        drop(write.take());
        let _ = tokio::time::timeout(std::time::Duration::from_secs(30), async {
            while !writing.is_finished() {
                tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            }
        })
        .await;
    }
    release.notify_one();
    let deleted = match early {
        Some(deleted) => Some(deleted),
        None => tokio::time::timeout(std::time::Duration::from_secs(30), deleting)
            .await
            .ok(),
    }
    .map(|deleted| deleted.map_err(|error| error.to_string()));
    drop(write.take());
    let finished = tokio::time::timeout(std::time::Duration::from_secs(30), async {
        (checkpointing.await.ok(), writing.await.ok())
    })
    .await;
    *provider.test_mem_tier_step_hook.lock() = None;
    // Expected rows come from the generated ids, never from the table.
    let expected: Vec<i64> = (0..150).collect();
    assert_eq!(
        (
            (waiting_at_the_lock, waited),
            finished,
            deleted,
            ids_served(provider).await
        ),
        (
            (true, true),
            Ok((Some(Ok(100)), Some(Ok(true)))),
            Some(Ok(0)),
            Ok(expected.clone())
        ),
        "the delete waits for the checkpoint at its lock; the checkpoint flushed the first rows, the delete after it found none left in the tier, and the checkpoint's rows and the later rows are served"
    );
    let drained = provider
        .checkpoint_mem_tier()
        .await
        .map_err(|error| error.to_string());
    assert_eq!(drained, Ok(50), "the later rows are still in the tier");
    assert_eq!(
        ids_after_reopen(provider, name).await,
        expected,
        "the checkpoint's rows and the later rows after a reopen"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_delete_of_every_row_waits_for_a_checkpoint_in_flight() {
    const NAME: &str = "truncate_during_a_checkpoint";
    let bucket: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let (provider, _native) = memory_cdc_table_in(NAME, Arc::clone(&bucket), bucket).await;
    assert_a_delete_of_every_row_waits_for_a_checkpoint_in_flight(&provider, NAME).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_delete_of_every_row_on_sqlite_waits_for_a_checkpoint_in_flight() {
    const NAME: &str = "truncate_during_a_checkpoint_on_sqlite";
    let (provider, _dir) = sqlite_table(
        NAME,
        vec!["id".to_string()],
        VortexConfig {
            deletion_mode: DeletionMode::Key,
            cdc_durability: CdcDurability::Memory,
            inline_max_rows: 0,
            inline_max_bytes: 0,
            inline_max_buffer_bytes: 0,
            compaction_background_interval_ms: 3_600_000,
            ..VortexConfig::default()
        },
    )
    .await;
    hold_off_scheduled_compaction(&provider);
    assert_a_delete_of_every_row_waits_for_a_checkpoint_in_flight(&provider, NAME).await;
}

/// A delete of every row cancelled while it waits for a checkpoint in flight,
/// with rows written after the checkpoint captured its own. A delete that
/// discarded the tier before that wait would leave those rows gone and their
/// source position never recorded, so the source's commits waiting on it would
/// stall: cancelled before it discards, the delete changes nothing, and the next
/// checkpoint makes the later rows durable and records their position.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_delete_of_every_row_cancelled_while_it_waits_for_a_checkpoint_changes_nothing() {
    const NAME: &str = "truncate_cancelled_during_a_checkpoint";
    let bucket: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let (provider, native) =
        memory_cdc_table_in(NAME, Arc::clone(&bucket), Arc::clone(&bucket)).await;
    let advancer = Arc::new(PositionSavingAdvancer::new(&native, NAME));
    provider.install_slot_advancer(Arc::clone(&advancer) as _);
    let first = write_into_the_mem_tier(&provider, 0..100).await;
    // Signalled where the checkpoint is held, committed and unpublished; the
    // flag is set as the delete is about to wait for it.
    let (staged, staging) = tokio::sync::oneshot::channel::<()>();
    let staged = Arc::new(std::sync::Mutex::new(Some(staged)));
    let at_purge_wait = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let release = Arc::new(tokio::sync::Notify::new());
    {
        let release = Arc::clone(&release);
        let at_purge_wait = Arc::clone(&at_purge_wait);
        *provider.test_mem_tier_step_hook.lock() = Some(Arc::new(move |step| {
            if step == "PurgeWait" {
                at_purge_wait.store(true, Ordering::Release);
            }
            let at_stage = (step == "CkStage")
                .then(|| staged.lock().expect("the stage signal").take())
                .flatten();
            let release = Arc::clone(&release);
            Box::pin(async move {
                if let Some(signal) = at_stage {
                    let _ = signal.send(());
                    release.notified().await;
                }
            })
        }));
    }
    let checkpointing = {
        let provider = provider.clone_for_write();
        tokio::spawn(async move {
            provider
                .checkpoint_mem_tier()
                .await
                .map_err(|error| error.to_string())
        })
    };
    let checkpoint_held = tokio::time::timeout(std::time::Duration::from_secs(30), staging)
        .await
        .is_ok_and(|signal| signal.is_ok());
    assert!(
        checkpoint_held,
        "premise: the checkpoint committed the rows it captured and has not published them"
    );
    // Rows written while the checkpoint is held stay in the tier.
    let later = tokio::time::timeout(std::time::Duration::from_secs(30), async {
        let ctx = SessionContext::new();
        let write = provider
            .write_cdc_append_stream(single_batch_stream(rows(100..200)), &ctx.task_ctx())
            .await
            .expect("write into the in-memory tier");
        let epoch = write
            .in_memory_epoch()
            .expect("premise: the rows are in the in-memory tier");
        write.finish().await.expect("the in-memory write publishes");
        epoch
    })
    .await
    .expect("premise: a write lands while the checkpoint is held");
    // The delete runs in this task under `write_lock`, as the delete sinks run
    // it, so the test sees where it stands: polled once, it has passed its
    // `PurgeWait` step and waits for the checkpoint's lock, and dropping it
    // there cancels it.
    let write = provider.write_lock_arc().lock_owned().await;
    let mut deleting = Box::pin(provider.purge_mem_tier_all());
    let first_poll = futures::poll!(deleting.as_mut());
    let waiting_at_the_lock = first_poll.is_pending() && at_purge_wait.load(Ordering::Acquire);
    // A delete that discards before it waits has emptied the tier at the first
    // poll or within the second it is driven after, and one that does not wait
    // finishes.
    let cancelled_while_waiting = match first_poll {
        std::task::Poll::Ready(_) => false,
        std::task::Poll::Pending => {
            tokio::time::timeout(std::time::Duration::from_secs(1), deleting.as_mut())
                .await
                .is_err()
        }
    };
    drop(deleting);
    drop(write);
    release.notify_one();
    let checkpointed = tokio::time::timeout(std::time::Duration::from_secs(30), checkpointing)
        .await
        .ok()
        .and_then(std::result::Result::ok);
    *provider.test_mem_tier_step_hook.lock() = None;
    assert_eq!(
        checkpointed,
        Some(Ok(100)),
        "premise: the checkpoint flushed the first rows"
    );
    let drained = provider
        .checkpoint_mem_tier()
        .await
        .map_err(|error| error.to_string());
    // Expected rows come from the generated ids, never from the table.
    let expected: Vec<i64> = (0..200).collect();
    assert_eq!(
        (
            (waiting_at_the_lock, cancelled_while_waiting),
            drained,
            ids_served(&provider).await,
            advancer.acknowledged()
        ),
        (
            (true, true),
            Ok(100),
            Ok(expected.clone()),
            vec![first, later]
        ),
        "the delete is cancelled while it waits for the checkpoint at its lock, having discarded nothing: the next checkpoint makes the later rows durable and records their position"
    );
    assert_eq!(
        (
            ids_after_reopen(&provider, NAME).await,
            saved_after_reopen(bucket, NAME).await
        ),
        (expected, Some(later)),
        "every row, and the later position, after a reopen"
    );
}

/// A SQL delete of every row, through the deletion sink the runtime builds for
/// it, while a checkpoint has committed the rows it captured and not yet
/// published them, then rows written once the delete returns. The delete waits
/// for the checkpoint under `write_lock` and makes the tier durable, so its purge
/// of the tier finds it empty and does not wait; it removes the checkpoint's rows
/// from the durable tier and reports their count, and the later rows are kept.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_sql_delete_of_every_row_during_a_checkpoint_removes_its_rows_and_keeps_later_ones() {
    const NAME: &str = "sql_delete_of_every_row_during_a_checkpoint";
    let bucket: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let (provider, _native) = memory_cdc_table_in(NAME, Arc::clone(&bucket), bucket).await;
    // CDC rows wait in the in-memory tier only while a source callback is installed.
    provider.install_slot_advancer(Arc::new(NoopSlotAdvancer));
    write_into_the_mem_tier(&provider, 0..100).await;
    let (staged, staging) = tokio::sync::oneshot::channel::<()>();
    let staged = Arc::new(std::sync::Mutex::new(Some(staged)));
    let release = Arc::new(tokio::sync::Notify::new());
    // Set if the delete's purge of the tier gets as far as waiting for the
    // checkpoint's lock, which it does only with rows still in the tier.
    let at_purge_wait = Arc::new(std::sync::atomic::AtomicBool::new(false));
    {
        let release = Arc::clone(&release);
        let at_purge_wait = Arc::clone(&at_purge_wait);
        *provider.test_mem_tier_step_hook.lock() = Some(Arc::new(move |step| {
            if step == "PurgeWait" {
                at_purge_wait.store(true, Ordering::Release);
            }
            let at_stage = (step == "CkStage")
                .then(|| staged.lock().expect("the stage signal").take())
                .flatten();
            let release = Arc::clone(&release);
            Box::pin(async move {
                if let Some(signal) = at_stage {
                    let _ = signal.send(());
                    release.notified().await;
                }
            })
        }));
    }
    let checkpointing = {
        let provider = provider.clone_for_write();
        tokio::spawn(async move {
            provider
                .checkpoint_mem_tier()
                .await
                .map_err(|error| error.to_string())
        })
    };
    let checkpoint_held = tokio::time::timeout(std::time::Duration::from_secs(30), staging)
        .await
        .is_ok_and(|signal| signal.is_ok());
    assert!(
        checkpoint_held,
        "premise: the checkpoint committed the rows it captured and has not published them"
    );
    let deleting = {
        let provider = provider.clone_for_write();
        tokio::spawn(async move {
            let ctx = SessionContext::new();
            let plan = provider
                .delete_from(&ctx.state(), vec![datafusion_expr::lit(true)])
                .await
                .map_err(|error| error.to_string())?;
            let batches = collect(plan, ctx.task_ctx())
                .await
                .map_err(|error| error.to_string())?;
            let counts: Vec<u64> = batches
                .iter()
                .filter_map(|batch| {
                    batch
                        .column(0)
                        .as_any()
                        .downcast_ref::<arrow::array::UInt64Array>()
                })
                .flat_map(|counts| counts.iter().flatten())
                .collect();
            Ok::<Vec<u64>, String>(counts)
        })
    };
    // The delete takes `write_lock` before it waits for the checkpoint; nothing
    // else here holds it.
    let delete_holds_the_lock = tokio::time::timeout(std::time::Duration::from_secs(30), async {
        while provider.write_lock_arc().try_lock().is_ok() {
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
    })
    .await
    .is_ok();
    assert!(
        delete_holds_the_lock && !deleting.is_finished(),
        "premise: the delete holds `write_lock` and waits for the checkpoint"
    );
    let writing = {
        let provider = provider.clone_for_write();
        tokio::spawn(async move {
            let ctx = SessionContext::new();
            let write = provider
                .write_cdc_append_stream(single_batch_stream(rows(100..150)), &ctx.task_ctx())
                .await
                .map_err(|error| error.to_string())?;
            let in_the_tier = write.in_memory_epoch().is_some();
            write.finish().await.map_err(|error| error.to_string())?;
            Ok::<bool, String>(in_the_tier)
        })
    };
    release.notify_one();
    let finished = tokio::time::timeout(std::time::Duration::from_secs(30), async {
        (
            checkpointing.await.ok(),
            deleting.await.ok(),
            writing.await.ok(),
        )
    })
    .await;
    *provider.test_mem_tier_step_hook.lock() = None;
    // Expected rows come from the generated ids, never from the table.
    let expected: Vec<i64> = (100..150).collect();
    assert_eq!(
        (
            finished,
            at_purge_wait.load(Ordering::Acquire),
            ids_served(&provider).await
        ),
        (
            Ok((Some(Ok(100)), Some(Ok(vec![100])), Some(Ok(true)))),
            false,
            Ok(expected.clone())
        ),
        "the checkpoint flushed the first rows, the delete made the tier durable under its own hold and so found it empty when it purged, removed the checkpoint's rows and counted them, and the later rows are served"
    );
    let drained = provider
        .checkpoint_mem_tier()
        .await
        .map_err(|error| error.to_string());
    assert_eq!(drained, Ok(50), "the later rows are still in the tier");
    assert_eq!(
        ids_after_reopen(&provider, NAME).await,
        expected,
        "only the later rows after a reopen"
    );
}

/// A table whose outcome is unknown refuses work until it reloads, and the
/// periodic tick records no owed position meanwhile: the reload reads what its
/// catalog committed.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_table_whose_outcome_is_unknown_records_no_owed_position_until_it_reloads() {
    const NAME: &str = "owed_position_while_outcome_unknown";
    let bucket: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let (provider, native) = memory_cdc_table_in(NAME, Arc::clone(&bucket), bucket).await;
    let advancer =
        Arc::new(PositionSavingAdvancer::new(&native, NAME).with_fault(PositionFault::Fails));
    provider.install_slot_advancer(Arc::clone(&advancer) as _);
    write_into_the_mem_tier(&provider, 0..200).await;
    let checkpointed = provider
        .checkpoint_mem_tier()
        .await
        .map_err(|error| error.to_string());
    assert_eq!(
        (
            checkpointed,
            advancer.records_asked(),
            advancer.saved().await
        ),
        (Ok(200), 1, None),
        "premise: the checkpoint committed and the position store refused its position"
    );
    provider.mark_publication_outcome_unknown();
    provider.run_mem_tier_checkpoint_tick_now().await;
    assert_eq!(
        (
            advancer.records_asked(),
            advancer.acknowledged(),
            advancer.saved().await
        ),
        (1, Vec::new(), None),
        "the tick asks for no position while the outcome is unknown"
    );
}

/// A position owed while a checkpoint is in flight waits for it: the
/// checkpoint records its later position, which supersedes the owed one, and
/// the tick then records nothing of its own.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_owed_position_waits_for_a_checkpoint_in_flight() {
    const NAME: &str = "owed_position_waits_for_a_checkpoint";
    let bucket: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let (provider, native) = memory_cdc_table_in(NAME, Arc::clone(&bucket), bucket).await;
    let advancer =
        Arc::new(PositionSavingAdvancer::new(&native, NAME).with_fault(PositionFault::Fails));
    provider.install_slot_advancer(Arc::clone(&advancer) as _);
    let owed = write_into_the_mem_tier(&provider, 0..100).await;
    let first = provider
        .checkpoint_mem_tier()
        .await
        .map_err(|error| error.to_string());
    assert_eq!(
        (first, advancer.saved().await),
        (Ok(100), None),
        "premise: the first checkpoint committed and its position was refused"
    );
    let later = write_into_the_mem_tier(&provider, 100..200).await;
    // The next checkpoint stops just before it records its position.
    let (reached, reaching) = tokio::sync::oneshot::channel::<()>();
    let reached = Arc::new(std::sync::Mutex::new(Some(reached)));
    let release = Arc::new(tokio::sync::Notify::new());
    {
        let release = Arc::clone(&release);
        *provider.test_mem_tier_step_hook.lock() = Some(Arc::new(move |step| {
            let signal = (step == "CkPublish")
                .then(|| reached.lock().expect("the publish signal").take())
                .flatten();
            let release = Arc::clone(&release);
            Box::pin(async move {
                if let Some(signal) = signal {
                    let _ = signal.send(());
                    release.notified().await;
                }
            })
        }));
    }
    let checkpointing = {
        let provider = provider.clone_for_write();
        tokio::spawn(async move {
            provider
                .checkpoint_mem_tier()
                .await
                .map_err(|error| error.to_string())
        })
    };
    let at_publish = tokio::time::timeout(std::time::Duration::from_secs(30), reaching)
        .await
        .is_ok_and(|signal| signal.is_ok());
    assert!(at_publish, "premise: the checkpoint reached its publish");
    let ticking = {
        let provider = provider.clone_for_write();
        tokio::spawn(async move { provider.run_mem_tier_checkpoint_tick_now().await })
    };
    // The tick either records the owed position meanwhile or waits.
    let _ = tokio::time::timeout(std::time::Duration::from_secs(1), async {
        while !advancer.acknowledged().contains(&owed) {
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
    })
    .await;
    release.notify_one();
    let finished = tokio::time::timeout(std::time::Duration::from_secs(30), async {
        (checkpointing.await.ok(), ticking.await.is_ok())
    })
    .await;
    *provider.test_mem_tier_step_hook.lock() = None;
    assert_eq!(
        finished,
        Ok((Some(Ok(100)), true)),
        "premise: the checkpoint and the tick finished"
    );
    assert_eq!(
        (advancer.acknowledged(), advancer.saved().await),
        (vec![later], Some(later)),
        "only the checkpoint's later position is recorded and acknowledged"
    );
}

/// A checkpoint whose changes committed and whose source position the
/// position store refused leaves its source unacknowledged, and an idle source
/// sends nothing that would make a later checkpoint save a later position. The
/// periodic checkpoint tick must save the owed position although the tier is
/// empty, which releases the source commits waiting on those rows.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_refused_source_position_is_saved_by_the_periodic_tick_of_an_idle_tier() {
    const NAME: &str = "mem_tier_position_owed_to_the_tick";
    let bucket: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let (provider, native) = memory_cdc_table_in(NAME, Arc::clone(&bucket), bucket).await;
    let advancer =
        Arc::new(PositionSavingAdvancer::new(&native, NAME).with_fault(PositionFault::Fails));
    provider.install_slot_advancer(Arc::clone(&advancer) as _);
    let epoch = write_into_the_mem_tier(&provider, 0..200).await;
    let first = provider.checkpoint_mem_tier().await;
    assert!(
        first.is_ok(),
        "the checkpoint commits its record: {first:?}"
    );
    assert_eq!(
        (
            advancer.acknowledged(),
            advancer.saved().await,
            provider.mem_tier.is_empty()
        ),
        (Vec::new(), None, true),
        "premise: the position store refused the checkpoint's position, and the tier is empty"
    );
    provider.run_mem_tier_checkpoint_tick_now().await;
    assert_eq!(
        (advancer.acknowledged(), advancer.saved().await),
        (vec![epoch], Some(epoch)),
        "the periodic tick saves the refused position and acknowledges its source"
    );
    assert_eq!(
        ids_after_reopen(&provider, NAME).await,
        (0..200).collect::<Vec<i64>>(),
        "every row once after a reopen"
    );
}

/// A table without a primary key flushes its inline rows into the snapshot it
/// serves as current, in one commit that names the flush's files there and
/// clears the rows from its catalog. Once another writer has replaced that
/// snapshot in the catalog, the commit would name the files where no reader of
/// the catalog looks and clear rows the catalog holds nowhere else. It fails as
/// a write conflict instead and changes nothing: the catalog still holds every
/// inline row and names none of the flush's files, and the table keeps serving
/// the rows.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_inline_flush_into_a_snapshot_another_writer_replaced_conflicts_and_keeps_its_rows() {
    const NAME: &str = "inline_flush_into_a_replaced_snapshot";
    let bucket: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let (provider, _uploads) = table_in(
        NAME,
        vec![],
        VortexConfig {
            inline_max_rows: 100_000,
            inline_max_bytes: 64 * 1024 * 1024,
            inline_max_buffer_bytes: 64 * 1024 * 1024,
            compaction_background_interval_ms: 3_600_000,
            ..VortexConfig::default()
        },
        Arc::clone(&bucket),
        bucket,
        NativeCatalogConfig::default(),
    )
    .await;
    hold_off_scheduled_compaction(&provider);
    seed(&provider).await;
    let catalog = Arc::clone(provider.catalog());
    let table_id = provider.table_id().to_string();
    let inline_rows_in_catalog = || async {
        catalog
            .get_inlined_data(&table_id)
            .await
            .expect("read the inline rows")
            .iter()
            .map(|data| data.record_count)
            .sum::<i64>()
    };
    let served = provider.get_current_snapshot_id();
    let named_before = catalog
        .get_snapshot_files(&table_id, &served)
        .await
        .expect("read the manifest")
        .len();
    assert_eq!(
        (
            provider.cached_inlined_row_count(),
            inline_rows_in_catalog().await,
            named_before
        ),
        (200, 200, 0),
        "premise: (rows inline in the table, in its catalog, files the served snapshot names)"
    );
    let replacement = uuid::Uuid::now_v7().to_string();
    catalog
        .set_current_snapshot(&table_id, &served, &replacement, None, None)
        .await
        .expect("another writer replaces the snapshot");

    let flushed = provider.checkpoint_inlined_data().await;
    // Expected rows come from the generated ids, never from the table.
    let expected: Vec<i64> = (0..200).collect();
    let named_after = catalog
        .get_snapshot_files(&table_id, &served)
        .await
        .expect("read the manifest")
        .len()
        + catalog
            .get_snapshot_files(&table_id, &replacement)
            .await
            .expect("read the manifest")
            .len();
    assert_eq!(
        (
            matches!(flushed, Err(Error::WriteConflict { .. })),
            provider.cached_inlined_row_count(),
            inline_rows_in_catalog().await,
            named_after,
            ids_served(&provider).await
        ),
        (true, 200, 200, 0, Ok(expected)),
        "(the flush failed as a write conflict, rows inline in the table, in its catalog, files \
         either snapshot names, rows served): {flushed:?}"
    );
}
