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
