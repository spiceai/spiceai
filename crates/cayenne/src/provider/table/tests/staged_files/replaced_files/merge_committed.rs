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

//! An instance that does not write the dataset merges committed files with
//! the plan of the writer's own compaction and declares their swap.

use super::*;

/// Merges the committed files on the replica, has the writer commit the swap,
/// and returns the one merged file's name with the writer's rows in scan order.
async fn merge_and_swap(
    ctx: &SessionContext,
    fixture: &Fixture,
    committed: &Merged,
) -> (String, Vec<(i64, i64)>) {
    let merged = committed
        .replica
        .merge_committed_files(&committed.inputs)
        .await
        .expect("the replica merges the committed files")
        .expect("the snapshot names every file and no row of them is deleted");
    let swap = merged.swap().clone();
    assert_eq!(swap.inputs, committed.inputs);
    let [output] = swap.outputs.as_slice() else {
        panic!("the rows are one file, not {}", swap.outputs.len());
    };
    let output = output.clone();
    assert_eq!(
        fixture.stored_file_sizes(&swap.outputs).await,
        vec![(output.name.clone(), Some(output.size))],
        "the merged file is stored with the size the swap declares"
    );
    assert_eq!(
        fixture
            .provider
            .commit_replaced_files(swap)
            .await
            .expect("the writer commits the swap"),
        StagedCommit::Committed { rows: 0 }
    );
    (
        output.name,
        rows_in_scan_order(ctx, &fixture.provider, fixture.name).await,
    )
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_replica_merges_committed_files_whole_and_the_writer_swaps_them() {
    let ctx = SessionContext::new();
    let fixture = Fixture::new("merge_committed_files", &ctx).await;
    let committed = merge_on_a_replica(&fixture, 8).await;

    let (output, rows) = merge_and_swap(&ctx, &fixture, &committed).await;
    assert_eq!(
        manifest(&fixture.provider).await,
        vec![(output, 40, committed.range.0, committed.range.1)]
    );
    let mut files: Vec<Vec<(i64, i64)>> = rows.chunks(5).map(<[_]>::to_vec).collect();
    files.sort_unstable();
    let expected: Vec<Vec<(i64, i64)>> = (0..8)
        .map(|file| {
            (0..5)
                .rev()
                .map(|row| (10 * file + row, 100 * file + 10 * row))
                .collect()
        })
        .collect();
    assert_eq!(
        files, expected,
        "each committed file's rows stay together, in the file's order"
    );
    let mut replica_rows =
        rows_in_scan_order(&committed.replica_ctx, &committed.replica, fixture.name).await;
    replica_rows.sort_unstable();
    assert_eq!(replica_rows, committed.sorted());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_replica_merges_a_sorted_datasets_files_into_a_sorted_file() {
    let ctx = SessionContext::new();
    let fixture = Fixture::with_config(
        "merge_sorted_files",
        &ctx,
        VortexConfig {
            sort_columns: vec!["id".to_string()],
            sort_columns_origin: crate::metadata::SortColumnsOrigin::User,
            inline_max_buffer_bytes: 0,
            ..VortexConfig::default()
        },
    )
    .await;
    let committed = merge_on_a_replica(&fixture, 4).await;

    let (output, rows) = merge_and_swap(&ctx, &fixture, &committed).await;
    assert_eq!(
        manifest(&fixture.provider).await,
        vec![(output, 20, committed.range.0, committed.range.1)]
    );
    assert_eq!(
        rows,
        committed.sorted(),
        "the merged file holds the rows in the dataset's sort order"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_replica_merges_no_file_the_dataset_no_longer_names() {
    let ctx = SessionContext::new();
    let fixture = Fixture::new("merge_replaced_files", &ctx).await;
    let committed = merge_on_a_replica(&fixture, 4).await;
    assert_eq!(
        fixture
            .provider
            .commit_replaced_files(committed.swap())
            .await
            .expect("the writer commits a first swap of the files"),
        StagedCommit::Committed { rows: 0 }
    );
    let before = held(&committed.replica);

    let merged = committed
        .replica
        .merge_committed_files(&committed.inputs)
        .await
        .expect("the replica reads the dataset's snapshot");
    assert!(
        merged.is_none(),
        "the snapshot names none of the files, so nothing is merged"
    );
    assert_eq!(
        held(&committed.replica),
        before,
        "the replica began no write"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_replica_declares_no_merge_of_a_file_with_deleted_rows() {
    let ctx = SessionContext::new();
    let fixture = Fixture::new("merge_after_delete", &ctx).await;
    let committed = merge_on_a_replica(&fixture, 4).await;
    let delete = fixture
        .provider
        .delete_from(
            &ctx.state(),
            vec![col("id").eq(lit_i64(10)).or(col("id").eq(lit_i64(11)))],
        )
        .await
        .expect("plan the delete");
    collect(delete, ctx.task_ctx())
        .await
        .expect("delete two rows of one file");
    let before = held(&committed.replica);

    let merged = committed
        .replica
        .merge_committed_files(&committed.inputs)
        .await
        .expect("the replica reads the committed files");
    assert!(
        merged.is_none(),
        "the merge holds two rows fewer than the dataset records for its files"
    );
    assert_eq!(
        held(&committed.replica),
        before,
        "the replica holds no file of the merge"
    );
}

/// Stages `files` files of five rows on a replica of the `fixture`'s dataset,
/// file `n` with ids `10n` to `10n + 4`, and commits each on the writer.
/// Returns the replica, each batch as the writer took it, and each file's
/// name and size.
async fn staged_by_a_replica(
    fixture: &Fixture,
    ctx: &SessionContext,
    files: i64,
) -> (CayenneTableProvider, Vec<Vec<u8>>, Vec<(String, u64)>) {
    let replica = fixture.open_replica_beside_the_writer(ctx).await;
    let mut batches = Vec::new();
    let mut inputs = Vec::new();
    for file in 0..files {
        let ids: Vec<i64> = (0..5).map(|row| file * 10 + row).collect();
        let batch = stage_on(&replica, &ids).await;
        let [staged] = batch.files.as_slice() else {
            panic!(
                "precondition: a batch of five rows is one file, not {}",
                batch.files.len()
            );
        };
        inputs.push((staged.name.clone(), staged.size));
        let sent = batch.encode();
        fixture
            .commit(StagedBatch::decode(&sent).expect("the writer reads the batch"))
            .await;
        batches.push(sent);
    }
    (replica, batches, inputs)
}

fn bytes_of(files: &[(String, u64)]) -> u64 {
    files.iter().map(|(_, size)| *size).sum()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_replica_merges_the_oldest_files_it_remembers_once_they_hold_a_target() {
    let ctx = SessionContext::new();
    let fixture = Fixture::new("merge_remembered_files", &ctx).await;
    let replica_ctx = SessionContext::new();
    let (replica, batches, inputs) = staged_by_a_replica(&fixture, &replica_ctx, 6).await;
    let target = bytes_of(&inputs[..4]);
    assert!(
        bytes_of(&inputs[4..]) < target,
        "precondition: the last two files hold less than the first four"
    );

    for batch in &batches[..3] {
        replica
            .remember_committed_staged_batch(batch)
            .expect("remember a committed batch");
    }
    assert!(
        replica
            .merge_remembered_files_holding(target)
            .await
            .expect("no merge runs")
            .is_none(),
        "three files hold less than the target"
    );
    for batch in &batches[3..] {
        replica
            .remember_committed_staged_batch(batch)
            .expect("remember a committed batch");
    }
    let merged = replica
        .merge_remembered_files_holding(target)
        .await
        .expect("the replica merges the files it remembers")
        .expect("six files hold the target");
    let swap = merged.swap().clone();
    assert_eq!(
        swap.inputs,
        inputs[..4],
        "the oldest four files, in the order they were staged"
    );
    let [output] = swap.outputs.as_slice() else {
        panic!("the rows are one file, not {}", swap.outputs.len());
    };
    let output = output.name.clone();
    assert_eq!(
        fixture
            .provider
            .commit_replaced_files(swap)
            .await
            .expect("the writer commits the swap"),
        StagedCommit::Committed { rows: 0 }
    );
    let named: Vec<_> = manifest(&fixture.provider)
        .await
        .into_iter()
        .map(|(name, rows, _, _)| (name, rows))
        .collect();
    assert_eq!(
        named,
        vec![
            (output, 20),
            (inputs[4].0.clone(), 5),
            (inputs[5].0.clone(), 5)
        ],
        "the merged file stands for the four, and the two files left are as they were"
    );
    assert!(
        replica
            .merge_remembered_files_holding(target)
            .await
            .expect("no merge runs")
            .is_none(),
        "the two files left hold less than the target"
    );
}

/// A merge that declares nothing costs its own files' merge only: the next
/// call merges the files after them.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_merge_that_declares_nothing_does_not_stop_the_next_merge() {
    let ctx = SessionContext::new();
    let fixture = Fixture::new("merge_after_no_merge", &ctx).await;
    let replica_ctx = SessionContext::new();
    let (replica, batches, inputs) = staged_by_a_replica(&fixture, &replica_ctx, 8).await;
    let target = bytes_of(&inputs[..4]).min(bytes_of(&inputs[4..]));
    assert!(
        bytes_of(&inputs[..3]) < target && bytes_of(&inputs[4..7]) < target,
        "precondition: no three files of either half hold the target"
    );
    for batch in &batches {
        replica
            .remember_committed_staged_batch(batch)
            .expect("remember a committed batch");
    }
    let delete = fixture
        .provider
        .delete_from(
            &ctx.state(),
            vec![col("id").eq(lit_i64(0)).or(col("id").eq(lit_i64(1)))],
        )
        .await
        .expect("plan the delete");
    collect(delete, ctx.task_ctx())
        .await
        .expect("delete two rows of the oldest file");

    assert!(
        replica
            .merge_remembered_files_holding(target)
            .await
            .expect("the merge of the oldest four ends without an error")
            .is_none(),
        "the oldest file lost two rows, so the merge of the oldest four declares nothing"
    );
    let merged = replica
        .merge_remembered_files_holding(target)
        .await
        .expect("the replica merges the files after them")
        .expect("the four files after them hold the target");
    let swap = merged.swap().clone();
    assert_eq!(
        swap.inputs,
        inputs[4..],
        "the four files after the ones whose merge declared nothing"
    );
    assert_eq!(
        fixture
            .provider
            .commit_replaced_files(swap)
            .await
            .expect("the writer commits the swap"),
        StagedCommit::Committed { rows: 0 }
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_writer_of_a_dataset_merges_none_of_the_files_it_remembers() {
    let ctx = SessionContext::new();
    let fixture = Fixture::new("merge_on_the_writer", &ctx).await;
    let sent = fixture.stage(&[0, 1, 2, 3, 4]).await.encode();
    fixture
        .commit(StagedBatch::decode(&sent).expect("the writer reads the batch"))
        .await;
    fixture
        .provider
        .remember_committed_staged_batch(&sent)
        .expect("remember a committed batch");

    assert!(
        fixture
            .provider
            .merge_remembered_files_holding(1)
            .await
            .expect("no merge runs")
            .is_none(),
        "the writer's own compaction takes its files"
    );
}

#[test]
fn an_instance_remembers_four_targets_of_files_and_takes_the_oldest_target() {
    let own = crate::provider::table::merge_committed::OwnCommittedFiles::default();
    let file = |number: u64, size: u64| (format!("file-{number}"), size);
    assert_eq!(own.take(100), None, "nothing is remembered");

    own.remember([file(0, 100), file(1, 60)], 100);
    assert_eq!(
        own.take(100),
        None,
        "a file that holds the target is not remembered, and 60 bytes are less than it"
    );

    own.remember((2..=8).map(|number| file(number, 60)), 100);
    assert_eq!(
        own.take(100),
        Some(vec![file(3, 60), file(4, 60)]),
        "eight files of 60 bytes are more than four targets, so the oldest two are forgotten"
    );
    assert_eq!(own.take(100), Some(vec![file(5, 60), file(6, 60)]));
    assert_eq!(own.take(100), Some(vec![file(7, 60), file(8, 60)]));
    assert_eq!(own.take(100), None, "every file is taken once");
}
