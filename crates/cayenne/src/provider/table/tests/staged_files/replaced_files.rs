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

//! A swap of committed files for files another instance merged them into
//! ([`CayenneTableProvider::commit_replaced_files`]).

mod merge_committed;

use super::*;
use crate::provider::ReplacedFiles;

const RESERVING_TXN: &str = "reserving-txn";

/// Numbers the merged files a test stages, so each takes its own slice.
static MERGES: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

type Manifest = Vec<(String, i64, i64, i64)>;

fn object_native(catalog: &Arc<dyn MetadataCatalog>) -> &ObjectNativeCatalog {
    catalog
        .as_any()
        .downcast_ref::<ObjectNativeCatalog>()
        .expect("the table's state is kept in the object-native location")
}

/// The `(id, value)` rows of `batches`, in their order.
fn pairs_of(batches: &[RecordBatch]) -> Vec<(i64, i64)> {
    use arrow::array::Int64Array;
    let mut rows = Vec::new();
    for batch in batches {
        let ids = batch
            .column(batch.schema().index_of("id").expect("id column"))
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("id is Int64")
            .clone();
        let values = batch
            .column(batch.schema().index_of("value").expect("value column"))
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("value is Int64")
            .clone();
        rows.extend((0..batch.num_rows()).map(|row| (ids.value(row), values.value(row))));
    }
    rows
}

/// The `(id, value)` rows of the table, in the order a scan returns them.
async fn rows_in_scan_order(
    ctx: &SessionContext,
    provider: &CayenneTableProvider,
    table_name: &str,
) -> Vec<(i64, i64)> {
    pairs_of(&read_all(ctx, provider, table_name).await)
}

/// `(name, rows, min_sequence, max_sequence)` of every file the current
/// snapshot's manifest names, by sequence.
async fn manifest(provider: &CayenneTableProvider) -> Manifest {
    let mut files: Manifest = provider
        .catalog()
        .get_snapshot_files(provider.table_id(), &provider.get_current_snapshot_id())
        .await
        .expect("read the manifest")
        .into_iter()
        .map(|file| {
            (
                file.file_path,
                file.row_count,
                file.min_sequence,
                file.max_sequence,
            )
        })
        .collect();
    files.sort_by(|a, b| (a.2, &a.0).cmp(&(b.2, &b.0)));
    files
}

/// The writer's manifest and its rows, sorted: what a refused swap leaves
/// as it was.
async fn state(ctx: &SessionContext, fixture: &Fixture) -> (Manifest, Vec<(i64, i64)>) {
    (
        manifest(&fixture.provider).await,
        collect_id_value_pairs(ctx, &fixture.provider, fixture.name).await,
    )
}

/// `rows` written by `replica` as one staged file.
async fn stage_merged(replica: &CayenneTableProvider, rows: &[(i64, i64)]) -> StagedBatch {
    let (ids, values): (Vec<i64>, Vec<i64>) = rows.iter().copied().unzip();
    let stream: SendableRecordBatchStream = Box::pin(RecordBatchStreamAdapter::new(
        schema(),
        futures::stream::iter(vec![Ok(id_value_batch(schema(), &ids, &values))]),
    ));
    let merge = MERGES.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let staged = replica
        .stage_append_files(
            stream,
            StagedBatchId {
                slice: format!("merged-{merge}"),
                number: 1,
            },
        )
        .await
        .expect("the replica writes the merged file");
    assert_eq!(
        staged.files.len(),
        1,
        "precondition: the merged rows are one file"
    );
    staged
}

/// The swap of `inputs` for the files of `staged`.
fn swap_of(inputs: &[(String, u64)], staged: &StagedBatch) -> ReplacedFiles {
    ReplacedFiles {
        write_key: staged.write_key.clone(),
        inputs: inputs.to_vec(),
        outputs: staged.files.clone(),
        partition_spec: staged.partition_spec.clone(),
    }
}

/// A merge an instance that does not write the dataset did: committed files
/// of five rows each, read by a replica in scan order and written by it as
/// one file.
struct Merged {
    replica_ctx: SessionContext,
    replica: CayenneTableProvider,
    /// The committed files, with their sizes.
    inputs: Vec<(String, u64)>,
    /// The lowest and the highest sequence of the committed files.
    range: (i64, i64),
    /// The committed files' rows, in the order the merged file holds them.
    rows: Vec<(i64, i64)>,
    /// The committed files as they were staged.
    staged_inputs: Vec<StagedFile>,
    staged: StagedBatch,
}

impl Merged {
    fn swap(&self) -> ReplacedFiles {
        swap_of(&self.inputs, &self.staged)
    }

    fn output(&self) -> &StagedFile {
        self.staged.files.first().expect("the merged file")
    }

    fn total(&self) -> i64 {
        i64::try_from(self.rows.len()).expect("a row count")
    }

    /// The manifest of a table that holds the merged file alone.
    fn swapped(&self) -> Manifest {
        vec![(
            self.output().name.clone(),
            self.total(),
            self.range.0,
            self.range.1,
        )]
    }

    /// The merged rows, sorted.
    fn sorted(&self) -> Vec<(i64, i64)> {
        let mut rows = self.rows.clone();
        rows.sort_unstable();
        rows
    }
}

/// Commits `files` files of five rows each on the writer (file `n` holds ids
/// `10 n + 4` down to `10 n`), and merges them on a replica opened beside it.
async fn merge_on_a_replica(fixture: &Fixture, files: i64) -> Merged {
    let mut inputs = Vec::new();
    let mut staged_inputs = Vec::new();
    let mut sequences = Vec::new();
    let mut ids = Vec::new();
    for file in 0..files {
        let file_ids: Vec<i64> = (0..5).map(|row| file * 10 + 4 - row).collect();
        let batch = fixture.stage(&file_ids).await;
        let [staged] = batch.files.as_slice() else {
            panic!(
                "precondition: a batch of five rows is one file, not {}",
                batch.files.len()
            );
        };
        inputs.push((staged.name.clone(), staged.size));
        staged_inputs.push(staged.clone());
        sequences.push(fixture.commit(batch).await);
        ids.extend(file_ids);
    }
    let lowest = sequences.iter().copied().min().expect("a commit");
    let highest = sequences.iter().copied().max().expect("a commit");
    assert_eq!(
        manifest(&fixture.provider).await,
        inputs
            .iter()
            .zip(&sequences)
            .map(|((name, _), sequence)| (name.clone(), 5, *sequence, *sequence))
            .collect::<Vec<_>>(),
        "precondition: the snapshot names the committed files, each at its own sequence"
    );
    let replica_ctx = SessionContext::new();
    let replica = fixture.open_replica_beside_the_writer(&replica_ctx).await;
    let rows = rows_in_scan_order(&replica_ctx, &replica, fixture.name).await;
    let mut sorted = rows.clone();
    sorted.sort_unstable();
    assert_eq!(
        sorted,
        rows_of(ids.iter().copied()),
        "precondition: the replica reads every committed row"
    );
    let staged = stage_merged(&replica, &rows).await;
    Merged {
        replica_ctx,
        replica,
        inputs,
        range: (lowest, highest),
        rows,
        staged_inputs,
        staged,
    }
}

/// The reason of a swap refused as changed under it.
fn conflict(error: &Error) -> Option<&str> {
    match error {
        Error::ReplacedFilesConflict { reason, .. } => Some(reason),
        _ => None,
    }
}

/// The reason of a swap refused as it is.
fn refusal(error: &Error) -> Option<&str> {
    match error {
        Error::ReplacedFilesRefused { reason, .. } => Some(reason),
        _ => None,
    }
}

/// Eight committed files, merged into one by an instance that does not write
/// the dataset, are swapped for it by the writer. The swap adds no row. The
/// current snapshot then names the merged file alone, with the eight files'
/// rows and the range of their sequences, and the writer, the replica and a
/// restart read exactly the rows the eight held, in the order the merged file
/// was written. A batch committed after the swap takes a sequence above the
/// range.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_replica_merges_committed_files_and_the_writer_swaps_them() {
    let ctx = SessionContext::new();
    let fixture = Fixture::new("swap_merged_files", &ctx).await;
    let name = fixture.name;
    let merged = merge_on_a_replica(&fixture, 8).await;
    let snapshot = fixture.provider.get_current_snapshot_id();

    let sent = ReplacedFiles::decode(name, &merged.swap().encode()).expect("decode the swap");
    assert_eq!(sent, merged.swap(), "the swap arrives as it was sent");
    assert_eq!(
        fixture
            .provider
            .commit_replaced_files(sent)
            .await
            .expect("the writer commits the swap"),
        StagedCommit::Committed { rows: 0 },
        "a swap adds no row"
    );
    assert_eq!(
        fixture.provider.get_current_snapshot_id(),
        snapshot,
        "the swap commits on the current snapshot"
    );
    assert_eq!(merged.total(), 40);
    assert_eq!(manifest(&fixture.provider).await, merged.swapped());
    assert_eq!(
        rows_in_scan_order(&ctx, &fixture.provider, name).await,
        merged.rows
    );
    assert_eq!(
        rows_in_scan_order(&merged.replica_ctx, &merged.replica, name).await,
        merged.rows
    );
    assert_eq!(
        fixture.stored_file_sizes(&merged.staged.files).await,
        vec![(merged.output().name.clone(), Some(merged.output().size))]
    );
    assert_eq!(
        held(&fixture.provider),
        std::collections::HashSet::new(),
        "the writer's hold on the merged file ended with the commit"
    );

    let later = fixture.stage(&[100, 101]).await;
    let later_names = names(&later);
    let after = fixture.commit(later).await;
    assert!(
        after > merged.range.1,
        "a batch committed after the swap takes a later sequence ({after} > {})",
        merged.range.1
    );
    let mut expected = merged.sorted();
    expected.extend(rows_of([100, 101]));
    assert_eq!(
        collect_id_value_pairs(&ctx, &fixture.provider, name).await,
        expected
    );

    let restart_ctx = SessionContext::new();
    let reopened = fixture.reopen(&restart_ctx).await;
    let mut restarted = merged.swapped();
    restarted.push((
        later_names.first().cloned().expect("the batch's file"),
        2,
        after,
        after,
    ));
    assert_eq!(manifest(&reopened).await, restarted);
    assert_eq!(
        collect_id_value_pairs(&restart_ctx, &reopened, name).await,
        expected
    );
}

/// A swap sent again after it committed is answered as already committed and
/// changes nothing, also once the merged file is older than the writer's
/// cleanup allows a new file to be: the file is the dataset's by then.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_swap_sent_again_is_already_committed() {
    let ctx = SessionContext::new();
    let fixture = Fixture::new("swap_sent_again", &ctx).await;
    let provider = &fixture.provider;
    let merged = merge_on_a_replica(&fixture, 4).await;
    assert_eq!(
        provider
            .commit_replaced_files(merged.swap())
            .await
            .expect("the writer commits the swap"),
        StagedCommit::Committed { rows: 0 }
    );
    let committed = state(&ctx, &fixture).await;
    assert_eq!(committed, (merged.swapped(), merged.sorted()));
    assert_eq!(
        provider
            .commit_replaced_files(merged.swap())
            .await
            .expect("the resend is answered"),
        StagedCommit::AlreadyCommitted { position: 0 }
    );
    assert_eq!(state(&ctx, &fixture).await, committed);

    tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    insert_batch(provider, id_value_batch(schema(), &[1000], &[10_000])).await;
    provider.wait_for_orphan_sweep().await;
    let sweep = provider
        .sweep_orphan_files_now()
        .await
        .expect("run the orphan sweep");
    assert_eq!(sweep.skipped, None, "precondition: the sweep ran");
    assert_eq!(sweep.retired, Vec::<String>::new());
    provider.set_orphan_age_floor(std::time::Duration::ZERO);
    let later = state(&ctx, &fixture).await;
    assert_eq!(
        provider
            .commit_replaced_files(merged.swap())
            .await
            .expect("the late resend is answered"),
        StagedCommit::AlreadyCommitted { position: 0 }
    );
    assert_eq!(state(&ctx, &fixture).await, later);
    assert_eq!(
        fixture.stored_file_sizes(&merged.staged.files).await,
        vec![(merged.output().name.clone(), Some(merged.output().size))]
    );
}

/// Rows deleted from a file after the merge read it are not in the merged
/// file's count and would come back with it: the swap is a conflict and the
/// dataset keeps its files and the delete.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_delete_on_a_replaced_file_is_a_conflict() {
    let ctx = SessionContext::new();
    let fixture = Fixture::new("swap_after_delete", &ctx).await;
    let provider = &fixture.provider;
    let merged = merge_on_a_replica(&fixture, 4).await;
    let delete = provider
        .delete_from(
            &ctx.state(),
            vec![col("id").eq(lit_i64(10)).or(col("id").eq(lit_i64(11)))],
        )
        .await
        .expect("plan the delete");
    collect(delete, ctx.task_ctx())
        .await
        .expect("delete two rows of one file");
    let before = state(&ctx, &fixture).await;
    assert_eq!(
        before.1,
        merged
            .sorted()
            .into_iter()
            .filter(|(id, _)| ![10, 11].contains(id))
            .collect::<Vec<_>>(),
        "precondition: the delete took two rows"
    );

    let error = provider
        .commit_replaced_files(merged.swap())
        .await
        .expect_err("a swap of a file rows were deleted from is refused");
    assert_eq!(
        conflict(&error),
        Some("rows were deleted from a file it replaces"),
        "got: {error:?}"
    );
    assert_eq!(state(&ctx, &fixture).await, before);
    assert_eq!(
        fixture.stored_file_sizes(&merged.staged.files).await,
        vec![(merged.output().name.clone(), Some(merged.output().size))],
        "the refused swap deletes no file"
    );
}

/// A dataset with a protected snapshot takes no swap: a conflict, with the
/// files unchanged. Once the snapshot is no longer protected the same swap
/// commits.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_protected_snapshot_is_a_conflict() {
    let ctx = SessionContext::new();
    let fixture = Fixture::new("swap_protected_snapshot", &ctx).await;
    let provider = &fixture.provider;
    let merged = merge_on_a_replica(&fixture, 2).await;
    let before = state(&ctx, &fixture).await;
    let snapshot = provider.get_current_snapshot_id();
    provider.protected_snapshots.rcu(|current| {
        let mut map = (**current).clone();
        map.insert(snapshot.clone(), 0);
        Arc::new(map)
    });

    let error = provider
        .commit_replaced_files(merged.swap())
        .await
        .expect_err("a swap under a protected snapshot is refused");
    assert_eq!(
        conflict(&error),
        Some("the dataset has a protected snapshot"),
        "got: {error:?}"
    );
    provider.protected_snapshots.store(Arc::new(HashMap::new()));
    assert_eq!(state(&ctx, &fixture).await, before);

    assert_eq!(
        provider
            .commit_replaced_files(merged.swap())
            .await
            .expect("the swap commits once no snapshot is protected"),
        StagedCommit::Committed { rows: 0 }
    );
    assert_eq!(
        state(&ctx, &fixture).await,
        (merged.swapped(), merged.sorted())
    );
}

/// The writer's own compaction replaced the files first: the swap is a
/// conflict and the dataset keeps the writer's merge.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_swap_of_files_the_writer_merged_first_is_a_conflict() {
    let ctx = SessionContext::new();
    let fixture = Fixture::with_config(
        "swap_after_own_merge",
        &ctx,
        VortexConfig {
            compaction_trigger_files: 4,
            compaction_max_files_per_pick: 4,
            inline_max_buffer_bytes: 0,
            ..VortexConfig::default()
        },
    )
    .await;
    let provider = &fixture.provider;
    let merged = merge_on_a_replica(&fixture, 3).await;
    insert_batch(provider, id_value_batch(schema(), &[100], &[1000])).await;
    provider
        .flush_pending_maintenance()
        .await
        .expect("drain the writes' maintenance");
    let unmerged = manifest(provider).await;
    let lowest = unmerged
        .iter()
        .map(|(_, _, lowest, _)| *lowest)
        .min()
        .expect("the dataset has files");
    let highest = unmerged
        .iter()
        .map(|(_, _, _, highest)| *highest)
        .max()
        .expect("the dataset has files");
    drop(provider.compaction_lock.write().await);
    provider
        .compact_current_snapshot_small_files()
        .await
        .expect("compact the small files");
    let before = state(&ctx, &fixture).await;
    assert_eq!(
        before
            .0
            .iter()
            .map(|(_, rows, lowest, highest)| (*rows, *lowest, *highest))
            .collect::<Vec<_>>(),
        vec![(16, lowest, highest)],
        "precondition: the writer's compaction merged the four files into one"
    );
    let mut rows = merged.sorted();
    rows.push((100, 1000));
    assert_eq!(before.1, rows);

    let error = provider
        .commit_replaced_files(merged.swap())
        .await
        .expect_err("a swap of files the writer merged is refused");
    assert_eq!(
        conflict(&error),
        Some("a file it replaces is no longer a file of the dataset"),
        "got: {error:?}"
    );
    assert_eq!(state(&ctx, &fixture).await, before);
}

/// Another instance takes the dataset over before the swap arrives. The
/// writer taken over from commits nothing: the log refuses its record, and
/// from then on it answers that it is not the publisher. The swap sent to the
/// new writer commits once.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_swap_commits_once_across_a_takeover() {
    let ctx = SessionContext::new();
    let fixture = Fixture::new("swap_across_takeover", &ctx).await;
    let name = fixture.name;
    let merged = merge_on_a_replica(&fixture, 3).await;
    let next_ctx = SessionContext::new();
    let next = CayenneTableProviderBuilder::new(
        Arc::new(open_catalog(&fixture.bucket).await),
        next_ctx.runtime_env(),
    )
    .with_object_store(Fixture::store_config(&fixture.bucket, &fixture.data_url))
    .with_partition_key(fixture.key.clone())
    .open(name)
    .await
    .expect("another instance takes the dataset over");
    let before = manifest(&next).await;

    let error = tokio::time::timeout(
        std::time::Duration::from_secs(60),
        fixture.provider.commit_replaced_files(merged.swap()),
    )
    .await
    .expect("the writer taken over from answers")
    .expect_err("the writer taken over from commits no swap");
    assert!(
        matches!(&error, Error::Catalog { .. })
            && error
                .to_string()
                .contains("is now written by another instance"),
        "got: {error:?}"
    );
    assert_eq!(manifest(&next).await, before);
    let error = fixture
        .provider
        .commit_replaced_files(merged.swap())
        .await
        .expect_err("the writer taken over from commits no resend either");
    assert!(
        matches!(&error, Error::StagedBatchNotPublisher { table } if table == name),
        "got: {error:?}"
    );
    assert_eq!(manifest(&next).await, before);

    assert_eq!(
        next.commit_replaced_files(merged.swap())
            .await
            .expect("the new writer commits the swap"),
        StagedCommit::Committed { rows: 0 }
    );
    assert_eq!(manifest(&next).await, merged.swapped());
    assert_eq!(
        next.commit_replaced_files(merged.swap())
            .await
            .expect("the resend is answered"),
        StagedCommit::AlreadyCommitted { position: 0 }
    );
    assert_eq!(manifest(&next).await, merged.swapped());
    assert_eq!(
        collect_id_value_pairs(&next_ctx, &next, name).await,
        merged.sorted()
    );
}

/// A merged file written before the time the writer's cleanup last measured
/// file ages against, by more than the cleanup's margin, may be gone: the
/// swap is refused, the dataset keeps its files, and the cleanup takes the
/// merged file and nothing else.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_swap_of_a_file_the_cleanup_may_have_taken_is_refused() {
    let ctx = SessionContext::new();
    let fixture = Fixture::new("swap_too_old", &ctx).await;
    let provider = &fixture.provider;
    let merged = merge_on_a_replica(&fixture, 2).await;
    // Another commit moves the log head on; the sweep then measures against it.
    tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    insert_batch(provider, id_value_batch(schema(), &[1000], &[10_000])).await;
    provider.wait_for_orphan_sweep().await;
    let sweep = provider
        .sweep_orphan_files_now()
        .await
        .expect("run the orphan sweep");
    assert_eq!(sweep.skipped, None, "precondition: the sweep ran");
    assert_eq!(
        sweep.retired,
        Vec::<String>::new(),
        "precondition: no file is past the default age floor"
    );
    provider.set_orphan_age_floor(std::time::Duration::ZERO);
    let before = state(&ctx, &fixture).await;

    let error = provider
        .commit_replaced_files(merged.swap())
        .await
        .expect_err("a swap of a file older than the cleanup allows is refused");
    assert_eq!(
        refusal(&error),
        Some(
            "a file of it was written more than 0 minutes before the dataset's latest cleanup of \
             files no commit names, so the cleanup may have removed it; merge the dataset's \
             current files again"
        ),
        "got: {error:?}"
    );
    assert_eq!(state(&ctx, &fixture).await, before);
    assert_eq!(
        retire_unnamed_now(provider).await,
        vec![merged.output().name.clone()],
        "the cleanup takes the merged file alone"
    );
    assert_eq!(state(&ctx, &fixture).await, before);
}

/// A swap that declares a file the dataset already names is refused before
/// its record is written: the dataset keeps the file and keeps committing.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_swap_for_a_file_the_dataset_names_is_refused() {
    let ctx = SessionContext::new();
    let fixture = Fixture::new("swap_for_named_file", &ctx).await;
    let provider = &fixture.provider;
    let merged = merge_on_a_replica(&fixture, 2).await;
    let appended = stage_as(
        &merged.replica,
        &(100..110).collect::<Vec<i64>>(),
        "appended",
        1,
    )
    .await;
    let swap = swap_of(&merged.inputs, &appended);
    let [named] = swap.outputs.as_slice() else {
        panic!(
            "precondition: a batch of ten rows is one file, not {}",
            swap.outputs.len()
        );
    };
    fixture.commit(appended).await;
    let before = state(&ctx, &fixture).await;

    let error = provider
        .commit_replaced_files(swap.clone())
        .await
        .expect_err("a swap for a file the dataset names is refused");
    assert_eq!(
        refusal(&error),
        Some(format!("its file '{}' is already a file of the dataset", named.name).as_str()),
        "got: {error:?}"
    );
    assert_eq!(state(&ctx, &fixture).await, before);
    assert_eq!(
        fixture.stored_file_sizes(&swap.outputs).await,
        vec![(named.name.clone(), Some(named.size))],
        "the refused swap deletes no file"
    );

    fixture.commit(fixture.stage(&[200]).await).await;
    let mut expected = before.1.clone();
    expected.extend(rows_of([200]));
    assert_eq!(
        collect_id_value_pairs(&ctx, provider, fixture.name).await,
        expected,
        "the dataset commits on after the refusal"
    );
}

/// While a transaction prepared on the dataset is open its committed files
/// are not settled: a swap is a conflict, and commits once the transaction
/// has ended.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_swap_during_a_prepared_transaction_is_a_conflict() {
    let ctx = SessionContext::new();
    let fixture = Fixture::new("swap_during_transaction", &ctx).await;
    let provider = &fixture.provider;
    let merged = merge_on_a_replica(&fixture, 2).await;
    let before = state(&ctx, &fixture).await;
    let table_id = provider.table_id().to_string();
    let footprint = object_native(provider.catalog())
        .prepare_for_test(&table_id, RESERVING_TXN, i64::MAX / 2)
        .await
        .expect("prepare a transaction on the table");

    let error = provider
        .commit_replaced_files(merged.swap())
        .await
        .expect_err("a swap during a prepared transaction is refused");
    assert_eq!(
        conflict(&error),
        Some("the dataset's committed files are not settled"),
        "got: {error:?}"
    );
    object_native(provider.catalog())
        .resolve_for_test(&table_id, RESERVING_TXN, footprint, false)
        .await
        .expect("abort the prepared transaction");
    assert_eq!(state(&ctx, &fixture).await, before);

    assert_eq!(
        provider
            .commit_replaced_files(merged.swap())
            .await
            .expect("the swap commits once the transaction has ended"),
        StagedCommit::Committed { rows: 0 }
    );
    assert_eq!(
        state(&ctx, &fixture).await,
        (merged.swapped(), merged.sorted())
    );
}

/// A swap that arrives while a compaction pass of the writer holds the
/// compaction lock waits for the pass and then commits. A batch committed
/// while it waits lands beside it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_swap_waits_for_the_writers_compaction_pass() {
    let ctx = SessionContext::new();
    let fixture = Fixture::new("swap_waits_for_pass", &ctx).await;
    let merged = merge_on_a_replica(&fixture, 2).await;
    let before = state(&ctx, &fixture).await;

    let pass = fixture.provider.compaction_lock.write().await;
    let writer = fixture.provider.clone_for_write();
    let swap = merged.swap();
    let sent = tokio::spawn(async move { writer.commit_replaced_files(swap).await });
    tokio::time::sleep(std::time::Duration::from_millis(500)).await;
    assert!(!sent.is_finished(), "the swap waits for the pass");
    assert_eq!(state(&ctx, &fixture).await, before);
    let batch = fixture.stage(&[100]).await;
    let batch_names = names(&batch);
    let sequence = tokio::time::timeout(std::time::Duration::from_secs(20), fixture.commit(batch))
        .await
        .expect("a batch commits while the swap waits");
    assert!(!sent.is_finished(), "the swap still waits for the pass");
    drop(pass);

    assert_eq!(
        tokio::time::timeout(std::time::Duration::from_secs(20), sent)
            .await
            .expect("the swap is answered once the pass has ended")
            .expect("the swap's task")
            .expect("the swap commits"),
        StagedCommit::Committed { rows: 0 }
    );
    let mut files = merged.swapped();
    files.push((
        batch_names.first().cloned().expect("the batch's file"),
        1,
        sequence,
        sequence,
    ));
    let mut rows = merged.sorted();
    rows.extend(rows_of([100]));
    assert_eq!(state(&ctx, &fixture).await, (files, rows));
}

/// The same swap sent again while its first send waits for the compaction
/// lock waits in its turn: one send commits, and the other is answered as
/// already committed.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_swap_sent_again_while_it_waits_commits_once() {
    let ctx = SessionContext::new();
    let fixture = Fixture::new("swap_sent_again_waiting", &ctx).await;
    let merged = merge_on_a_replica(&fixture, 2).await;
    let before = state(&ctx, &fixture).await;

    let pass = fixture.provider.compaction_lock.write().await;
    let mut sent = Vec::new();
    for _ in 0..2 {
        let writer = fixture.provider.clone_for_write();
        let swap = merged.swap();
        sent.push(tokio::spawn(async move {
            writer.commit_replaced_files(swap).await
        }));
        tokio::time::sleep(std::time::Duration::from_millis(500)).await;
    }
    assert_eq!(state(&ctx, &fixture).await, before);
    drop(pass);

    let mut answers = Vec::new();
    for send in sent {
        answers.push(
            tokio::time::timeout(std::time::Duration::from_secs(20), send)
                .await
                .expect("each send is answered once the pass has ended")
                .expect("the swap's task")
                .expect("neither send is refused"),
        );
    }
    let committed = StagedCommit::Committed { rows: 0 };
    let again = StagedCommit::AlreadyCommitted { position: 0 };
    assert!(
        answers == [committed, again] || answers == [again, committed],
        "got: {answers:?}"
    );
    assert_eq!(
        state(&ctx, &fixture).await,
        (merged.swapped(), merged.sorted())
    );
}

/// A scan a replica planned before the swap reads every row to the end after
/// it: the swap deletes none of the files it replaces.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_scan_planned_before_the_swap_reads_to_the_end() {
    let ctx = SessionContext::new();
    let fixture = Fixture::new("swap_under_a_scan", &ctx).await;
    let name = fixture.name;
    let merged = merge_on_a_replica(&fixture, 4).await;
    let plan = merged
        .replica
        .scan(&merged.replica_ctx.state(), None, &[], None)
        .await
        .expect("plan a scan before the swap");

    assert_eq!(
        fixture
            .provider
            .commit_replaced_files(merged.swap())
            .await
            .expect("the writer commits the swap"),
        StagedCommit::Committed { rows: 0 }
    );
    assert_eq!(
        rows_in_scan_order(&merged.replica_ctx, &merged.replica, name).await,
        merged.rows,
        "the replica reads the merged file"
    );
    let mut read = pairs_of(
        &collect(plan, merged.replica_ctx.task_ctx())
            .await
            .expect("the scan planned before the swap reads to the end"),
    );
    read.sort_unstable();
    assert_eq!(read, merged.sorted());
}

/// A swap that is no merge (it replaces fewer than two files, or puts none in
/// their place), or that names a file twice or on both sides, is refused as
/// it is, and one that declares another size for a file it replaces is a
/// conflict; none changes the dataset or keeps a hold, so the
/// swap as the merge made it commits afterwards.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_swap_with_malformed_sides_is_refused() {
    let ctx = SessionContext::new();
    let fixture = Fixture::new("swap_malformed", &ctx).await;
    let provider = &fixture.provider;
    let merged = merge_on_a_replica(&fixture, 2).await;
    let before = state(&ctx, &fixture).await;
    let swap = merged.swap();
    let first = swap.inputs.first().cloned().expect("an input");
    let output = merged.output().clone();

    let refused = [
        (
            ReplacedFiles {
                inputs: vec![first.clone(), (format!("x/{}", first.0), first.1)],
                ..swap.clone()
            },
            format!("it replaces file 'x/{}' twice", first.0),
        ),
        (
            ReplacedFiles {
                outputs: vec![StagedFile {
                    name: format!("x/{}", first.0),
                    ..output.clone()
                }],
                ..swap.clone()
            },
            format!(
                "its file 'x/{}' is both replaced and a replacement",
                first.0
            ),
        ),
        (
            ReplacedFiles {
                inputs: vec![first.clone(), first.clone()],
                ..swap.clone()
            },
            format!("it replaces file '{}' twice", first.0),
        ),
        (
            ReplacedFiles {
                outputs: vec![StagedFile {
                    name: first.0.clone(),
                    ..output.clone()
                }],
                ..swap.clone()
            },
            format!(
                "its file '{}' is both replaced and a replacement",
                first.0
            ),
        ),
        (
            ReplacedFiles {
                outputs: vec![output.clone(), output.clone()],
                ..swap.clone()
            },
            format!("it declares file '{}' twice", output.name),
        ),
        (
            ReplacedFiles {
                inputs: Vec::new(),
                ..swap.clone()
            },
            "it replaces 0 file(s) with 1, and a merge replaces two or more files with at least one"
                .to_string(),
        ),
        (
            ReplacedFiles {
                inputs: vec![first.clone()],
                ..swap.clone()
            },
            "it replaces 1 file(s) with 1, and a merge replaces two or more files with at least one"
                .to_string(),
        ),
        (
            ReplacedFiles {
                outputs: Vec::new(),
                ..swap.clone()
            },
            "it replaces 2 file(s) with 0, and a merge replaces two or more files with at least one"
                .to_string(),
        ),
    ];
    for (malformed, reason) in refused {
        let error = provider
            .commit_replaced_files(malformed)
            .await
            .expect_err("a malformed swap is refused");
        assert_eq!(refusal(&error), Some(reason.as_str()), "got: {error:?}");
        assert_eq!(state(&ctx, &fixture).await, before);
    }

    let mut resized = swap.clone();
    resized.inputs[0].1 += 1;
    let error = provider
        .commit_replaced_files(resized)
        .await
        .expect_err("a swap of a file at another size is refused");
    assert_eq!(
        conflict(&error),
        Some("a file it replaces is no longer a file of the dataset"),
        "got: {error:?}"
    );
    assert_eq!(state(&ctx, &fixture).await, before);

    assert_eq!(
        provider
            .commit_replaced_files(swap)
            .await
            .expect("the swap commits"),
        StagedCommit::Committed { rows: 0 }
    );
    assert_eq!(
        state(&ctx, &fixture).await,
        (merged.swapped(), merged.sorted())
    );
}

/// The writer counts the rows on both sides: merged files that hold one row
/// fewer or one row more than the files they replace are refused, and the
/// dataset keeps its files.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_swap_that_changes_the_row_count_is_refused() {
    let ctx = SessionContext::new();
    let fixture = Fixture::new("swap_row_count", &ctx).await;
    let provider = &fixture.provider;
    let merged = merge_on_a_replica(&fixture, 2).await;
    let before = state(&ctx, &fixture).await;
    let short = stage_merged(&merged.replica, &merged.rows[..9]).await;
    let mut more = merged.rows.clone();
    more.push((999, 9990));
    let long = stage_merged(&merged.replica, &more).await;

    for (staged, reason) in [
        (
            &short,
            "the files it replaces hold 10 row(s), and its files hold 9",
        ),
        (
            &long,
            "the files it replaces hold 10 row(s), and its files hold 11",
        ),
    ] {
        let error = provider
            .commit_replaced_files(swap_of(&merged.inputs, staged))
            .await
            .expect_err("a swap that changes the row count is refused");
        assert_eq!(refusal(&error), Some(reason), "got: {error:?}");
        assert_eq!(state(&ctx, &fixture).await, before);
    }

    assert_eq!(
        provider
            .commit_replaced_files(merged.swap())
            .await
            .expect("the swap that keeps the row count commits"),
        StagedCommit::Committed { rows: 0 }
    );
    assert_eq!(
        state(&ctx, &fixture).await,
        (merged.swapped(), merged.sorted())
    );
}

/// The writer reads each merged file in storage before it commits: one that
/// is not there at its declared size is refused, and the dataset keeps its
/// files.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_swap_for_a_file_not_stored_as_declared_is_refused() {
    let ctx = SessionContext::new();
    let fixture = Fixture::new("swap_not_stored", &ctx).await;
    let provider = &fixture.provider;
    let merged = merge_on_a_replica(&fixture, 2).await;
    let before = state(&ctx, &fixture).await;
    let output = merged.output();
    let key = fixture.file_key(output);

    fixture
        .bucket
        .put(&key, bytes::Bytes::from_static(b"short").into())
        .await
        .expect("overwrite the merged file");
    let error = provider
        .commit_replaced_files(merged.swap())
        .await
        .expect_err("a swap for a file at another size is refused");
    assert_eq!(
        refusal(&error),
        Some(
            format!(
                "its file '{}' is 5 bytes in storage, not the {} declared",
                output.name, output.size
            )
            .as_str()
        ),
        "got: {error:?}"
    );
    assert_eq!(state(&ctx, &fixture).await, before);

    fixture
        .bucket
        .delete(&key)
        .await
        .expect("delete the merged file");
    let error = provider
        .commit_replaced_files(merged.swap())
        .await
        .expect_err("a swap for a file that is not stored is refused");
    assert_eq!(
        refusal(&error),
        Some(format!("its file '{}' is not in storage", output.name).as_str()),
        "got: {error:?}"
    );
    assert_eq!(state(&ctx, &fixture).await, before);
    assert_eq!(
        held(provider),
        std::collections::HashSet::new(),
        "a refused swap keeps no hold"
    );
}

/// An instance that does not write the dataset commits no swap: it answers
/// that it is not the publisher, and the writer commits the same swap.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_replica_commits_no_swap() {
    let ctx = SessionContext::new();
    let fixture = Fixture::new("swap_sent_to_replica", &ctx).await;
    let name = fixture.name;
    let merged = merge_on_a_replica(&fixture, 2).await;
    let before = state(&ctx, &fixture).await;

    let error = merged
        .replica
        .commit_replaced_files(merged.swap())
        .await
        .expect_err("a replica commits no swap");
    assert!(
        matches!(&error, Error::StagedBatchNotPublisher { table } if table == name),
        "got: {error:?}"
    );
    assert_eq!(state(&ctx, &fixture).await, before);

    assert_eq!(
        fixture
            .provider
            .commit_replaced_files(merged.swap())
            .await
            .expect("the writer commits the swap"),
        StagedCommit::Committed { rows: 0 }
    );
    assert_eq!(
        state(&ctx, &fixture).await,
        (merged.swapped(), merged.sorted())
    );
}

/// Bytes that are not a swap this version reads are refused, with the reason.
#[test]
fn bytes_that_are_no_swap_are_refused() {
    let error = ReplacedFiles::decode("t", &[0x08, 0x02]).expect_err("an unknown format");
    let unreadable = "it has format 2, which this version of Spice cannot read";
    assert!(
        matches!(&error, Error::ReplacedFilesRefused { table, reason }
            if table == "t" && reason == unreadable),
        "got: {error:?}"
    );
    let error = ReplacedFiles::decode("t", &[0xff]).expect_err("no protobuf message");
    assert!(
        refusal(&error)
            .is_some_and(|reason| reason.starts_with("it is not an encoded swap of files: ")),
        "got: {error:?}"
    );
}

/// A swap that waited for a pass while another instance took the dataset over
/// is answered as by a table that does not write the dataset: the sender looks
/// for the writer, which commits it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_swap_that_waited_through_a_takeover_is_left_to_the_writer() {
    let ctx = SessionContext::new();
    let fixture = Fixture::new("swap_waited_through_takeover", &ctx).await;
    let name = fixture.name;
    let merged = merge_on_a_replica(&fixture, 2).await;
    let batch = fixture.stage(&[100]).await;

    let pass = fixture.provider.compaction_lock.write().await;
    let writer = fixture.provider.clone_for_write();
    let swap = merged.swap();
    let sent = tokio::spawn(async move { writer.commit_replaced_files(swap).await });
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert!(!sent.is_finished(), "the swap waits for the pass");

    let next_ctx = SessionContext::new();
    let next = CayenneTableProviderBuilder::new(
        Arc::new(open_catalog(&fixture.bucket).await),
        next_ctx.runtime_env(),
    )
    .with_object_store(Fixture::store_config(&fixture.bucket, &fixture.data_url))
    .with_partition_key(fixture.key.clone())
    .open(name)
    .await
    .expect("another instance takes the dataset over");
    let before = manifest(&next).await;
    // The table taken over from learns of it from a commit of its own.
    tokio::time::timeout(
        Duration::from_secs(60),
        fixture.provider.commit_staged_files(batch),
    )
    .await
    .expect("the table taken over from answers")
    .expect_err("the table taken over from commits nothing");
    assert!(
        !fixture.provider.writes_dataset(),
        "precondition: the table taken over from knows it no longer writes the dataset"
    );

    drop(pass);
    let error = tokio::time::timeout(Duration::from_secs(60), sent)
        .await
        .expect("the swap is answered once the pass has ended")
        .expect("the swap's task")
        .expect_err("the table taken over from commits no swap");
    assert!(
        matches!(&error, Error::StagedBatchNotPublisher { table } if table == name),
        "got: {error:?}"
    );
    assert_eq!(manifest(&next).await, before);

    assert_eq!(
        next.commit_replaced_files(merged.swap())
            .await
            .expect("the writer commits the swap"),
        StagedCommit::Committed { rows: 0 }
    );
    assert_eq!(manifest(&next).await, merged.swapped());
    assert_eq!(
        collect_id_value_pairs(&next_ctx, &next, name).await,
        merged.sorted()
    );
}

/// A change of the table that waits in the catalog's buffer is committed
/// before the swap is checked against the dataset's committed files: the swap
/// commits beside it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_swap_beside_a_buffered_change_commits() {
    let ctx = SessionContext::new();
    let fixture = Fixture::new("swap_beside_buffered_change", &ctx).await;
    let provider = &fixture.provider;
    let merged = merge_on_a_replica(&fixture, 2).await;
    let table_id = provider.table_id().to_string();
    crate::catalog::with_deferred_commits(provider.catalog().increment_sequence_number(&table_id))
        .await
        .expect("buffer a change to the table");
    assert!(
        provider
            .committed_data_file_keys()
            .await
            .expect("read the dataset's committed files")
            .is_none(),
        "precondition: the change waits in the buffer"
    );

    assert_eq!(
        provider
            .commit_replaced_files(merged.swap())
            .await
            .expect("the swap commits beside the buffered change"),
        StagedCommit::Committed { rows: 0 }
    );
    assert_eq!(
        state(&ctx, &fixture).await,
        (merged.swapped(), merged.sorted())
    );
}

/// A swap that replaces a file the dataset still names is not a committed swap
/// sent again, even when the dataset names all its merged files: it is a
/// conflict.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_swap_of_a_live_file_for_committed_files_is_a_conflict() {
    let ctx = SessionContext::new();
    let fixture = Fixture::new("swap_live_file_for_committed", &ctx).await;
    let provider = &fixture.provider;
    let merged = merge_on_a_replica(&fixture, 3).await;
    assert_eq!(
        provider
            .commit_replaced_files(merged.swap())
            .await
            .expect("the swap commits"),
        StagedCommit::Committed { rows: 0 }
    );
    let batch = fixture.stage(&[200]).await;
    let [live] = batch.files.as_slice() else {
        panic!(
            "precondition: a batch of one row is one file, not {}",
            batch.files.len()
        );
    };
    let live = (live.name.clone(), live.size);
    fixture.commit(batch).await;
    let before = state(&ctx, &fixture).await;
    let gone = merged.inputs.first().cloned().expect("a replaced file");

    let error = provider
        .commit_replaced_files(ReplacedFiles {
            inputs: vec![live, gone],
            ..merged.swap()
        })
        .await
        .expect_err("a swap of a live file is not the committed swap");
    assert_eq!(
        conflict(&error),
        Some("a file it replaces is no longer a file of the dataset"),
        "got: {error:?}"
    );
    assert_eq!(state(&ctx, &fixture).await, before);
}

/// A file the dataset had and no longer names is not a new file: a swap that
/// brings it back is refused before its record, and the dataset goes on
/// committing.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_swap_for_a_file_the_dataset_retired_is_refused() {
    let ctx = SessionContext::new();
    let fixture = Fixture::new("swap_for_retired_file", &ctx).await;
    let provider = &fixture.provider;
    let merged = merge_on_a_replica(&fixture, 2).await;
    assert_eq!(
        provider
            .commit_replaced_files(merged.swap())
            .await
            .expect("the swap commits"),
        StagedCommit::Committed { rows: 0 }
    );
    let mut live = Vec::new();
    for ids in [[100, 101, 102, 103, 104], [110, 111, 112, 113, 114]] {
        let batch = fixture.stage(&ids).await;
        let [staged] = batch.files.as_slice() else {
            panic!(
                "precondition: a batch of five rows is one file, not {}",
                batch.files.len()
            );
        };
        live.push((staged.name.clone(), staged.size));
        fixture.commit(batch).await;
    }
    let before = state(&ctx, &fixture).await;
    let retired = merged.staged_inputs.first().expect("a replaced file");

    let error = provider
        .commit_replaced_files(ReplacedFiles {
            write_key: format!("{}-again", merged.staged.write_key),
            inputs: live,
            outputs: merged.staged_inputs.clone(),
            partition_spec: merged.staged.partition_spec.clone(),
        })
        .await
        .expect_err("a retired file is not made a file of the dataset again");
    assert_eq!(
        refusal(&error),
        Some(
            format!(
                "its file '{}' is already a file of the dataset",
                retired.name
            )
            .as_str()
        ),
        "got: {error:?}"
    );
    assert_eq!(state(&ctx, &fixture).await, before);

    let batch = fixture.stage(&[200]).await;
    fixture.commit(batch).await;
    let mut rows = before.1;
    rows.extend(rows_of([200]));
    assert_eq!(
        collect_id_value_pairs(&ctx, provider, fixture.name).await,
        rows
    );
}

/// A dataset that keeps an index of its rows takes no swap: only its own
/// compaction writes the index for merged files.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_swap_for_a_dataset_with_an_index_is_refused() {
    let ctx = SessionContext::new();
    let bucket: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let catalog = open_catalog(&bucket).await;
    let name = "swap_with_index";
    let data_url = format!(
        "s3://bucket/{}/{}/data",
        catalog.datasets_prefix(),
        new_dataset_folder(name)
    );
    let provider = CayenneTableProviderBuilder::new(Arc::new(catalog), ctx.runtime_env())
        .with_object_store(Fixture::store_config(&bucket, &data_url))
        .with_secondary_indexes(vec![vec!["id".to_string()]])
        .create(CreateTableOptions {
            table_name: name.to_string(),
            schema: schema(),
            primary_key: Vec::new(),
            on_conflict: None,
            base_path: data_url.clone(),
            partition_column: None,
            vortex_config: VortexConfig::default(),
        })
        .await
        .expect("create the dataset with an index");
    assert!(
        provider.lookup_index.is_some(),
        "precondition: the dataset keeps an index"
    );

    let error = provider
        .commit_replaced_files(ReplacedFiles {
            write_key: "merged".to_string(),
            inputs: vec![("a.vortex".to_string(), 1), ("b.vortex".to_string(), 1)],
            outputs: vec![StagedFile {
                e_tag: None,
                name: "c.vortex".to_string(),
                size: 1,
                statistics: None,
                partition_values: None,
            }],
            partition_spec: Vec::new(),
        })
        .await
        .expect_err("a dataset with an index takes no swap");
    assert_eq!(
        refusal(&error),
        Some(
            "the dataset keeps an index of its rows, which only its own compaction writes for merged files"
        ),
        "got: {error:?}"
    );
}
