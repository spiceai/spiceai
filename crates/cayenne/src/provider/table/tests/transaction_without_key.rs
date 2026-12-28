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

//! Transactions that append to a table without a primary key on the `SQLite`
//! metastore. Their files join the table's current snapshot at COMMIT: a stop at
//! any point leaves all of a transaction's rows or none, and what writes and
//! compacts the table meanwhile neither loses nor repeats a row.

use super::*;
use crate::CayenneTransaction;
use crate::provider::transaction::test_seams;

fn schema() -> SchemaRef {
    Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]))
}

fn rows(ids: &[i64]) -> RecordBatch {
    RecordBatch::try_new(schema(), vec![Arc::new(Int64Array::from(ids.to_vec()))]).expect("batch")
}

/// The rows of `ids`, as one stream.
fn stream(ids: &[i64]) -> SendableRecordBatchStream {
    single_batch_stream(rows(ids))
}

/// Every write settles as its own file, and compaction starts at `trigger` files.
fn settings(trigger: usize) -> VortexConfig {
    VortexConfig {
        inline_max_rows: 0,
        inline_max_bytes: 0,
        inline_max_buffer_bytes: 0,
        compaction_trigger_files: trigger,
        compaction_max_files_per_pick: trigger.min(8),
        compaction_background_interval_ms: 3_600_000,
        ..VortexConfig::default()
    }
}

/// Tables named `names`, the first without a primary key and the others keyed on
/// `id`, on one metastore.
async fn tables(names: &[&str], trigger: usize) -> (Vec<CayenneTableProvider>, TempDir) {
    tables_with(names, trigger, settings(trigger)).await
}

/// [`tables`], with `keyed` as the settings of those that have a primary key.
async fn tables_with(
    names: &[&str],
    trigger: usize,
    keyed: VortexConfig,
) -> (Vec<CayenneTableProvider>, TempDir) {
    let dir = tempfile::tempdir().expect("temp dir");
    std::fs::create_dir_all(dir.path().join("metadata")).expect("metadata dir");
    let catalog = catalog(dir.path());
    catalog.init().await.expect("init the catalog");
    let mut tables = Vec::new();
    for (index, name) in names.iter().enumerate() {
        let primary_key = if index == 0 {
            vec![]
        } else {
            vec!["id".to_string()]
        };
        let options = CreateTableOptions {
            table_name: (*name).to_string(),
            schema: schema(),
            on_conflict: (index > 0).then(|| {
                OnConflict::Upsert(
                    datafusion_table_providers::util::column_reference::ColumnReference::new(
                        primary_key.clone(),
                    ),
                )
            }),
            primary_key,
            base_path: dir.path().join("data").to_string_lossy().into_owned(),
            partition_column: None,
            vortex_config: if index == 0 {
                settings(trigger)
            } else {
                keyed.clone()
            },
        };
        let ctx = SessionContext::new();
        tables.push(
            CayenneTableProviderBuilder::new(Arc::clone(&catalog), ctx.runtime_env())
                .create(options)
                .await
                .expect("create the table"),
        );
    }
    (tables, dir)
}

async fn table(name: &str, trigger: usize) -> (CayenneTableProvider, TempDir) {
    let (mut tables, dir) = tables(&[name], trigger).await;
    (tables.remove(0), dir)
}

fn database(root: &std::path::Path) -> std::path::PathBuf {
    root.join("metadata/cayenne.db")
}

fn catalog(root: &std::path::Path) -> Arc<dyn MetadataCatalog> {
    Arc::new(
        CayenneCatalog::new(format!("sqlite://{}", database(root).display())).expect("catalog"),
    )
}

/// A transaction that has staged `ids` into each of `tables`.
async fn staged(tables: &[&CayenneTableProvider], ids: &[i64]) -> CayenneTransaction {
    let txn = CayenneTransaction::new();
    for table in tables {
        let token = table.transaction_write_token().await;
        txn.register(
            table.table_id().to_string(),
            token.clone(),
            table.clone_for_write_operations(),
        );
        let staged = table
            .begin_staged_upsert_occ(token, stream(ids), 1)
            .await
            .expect("stage the rows");
        txn.set_staged(table.table_id(), staged);
    }
    txn
}

/// What the table named `name` holds once opened from a copy of the files under
/// `root`, as a start after a stop at this moment finds them.
async fn ids_after_a_stop(root: &std::path::Path, name: &str) -> Vec<i64> {
    let copy = tempfile::tempdir().expect("temp dir");
    copy_dir(root, copy.path()).await;
    let connection = rusqlite::Connection::open(database(copy.path())).expect("open the copy");
    let moved = connection
        .execute(
            "UPDATE cayenne_table SET path = replace(path, ?1, ?2)",
            [root, copy.path()].map(|path| path.to_string_lossy().into_owned()),
        )
        .expect("point the copy's tables at its data");
    assert_ne!(moved, 0, "fixture: the metastore names its tables");
    drop(connection);
    let ctx = SessionContext::new();
    let opened = CayenneTableProviderBuilder::new(catalog(copy.path()), ctx.runtime_env())
        .open(name)
        .await
        .expect("open the table after the stop");
    assert!(
        opened
            .snapshot_dir_path_for(STAGING_DIR_NAME)
            .starts_with(copy.path()),
        "fixture: the copy is what is open"
    );
    scan_sorted_ids(&opened).await
}

/// Copies `from` as it is at one moment, which is what a stop leaves. The table
/// may still be compacting and deleting files, so the folder is read until two
/// reads in a row agree: a copy made file by file could pair the metastore of
/// one moment with the data files of another.
async fn copy_dir(from: &std::path::Path, to: &std::path::Path) {
    let mut last = None;
    for _ in 0..1000 {
        let read = read_dir_contents(from).ok();
        if read == last
            && let Some(entries) = read
        {
            for (path, contents) in entries {
                let target = to.join(path);
                match contents {
                    Some(bytes) => std::fs::write(target, bytes).expect("write file"),
                    None => std::fs::create_dir_all(target).expect("create dir"),
                }
            }
            return;
        }
        last = read;
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    }
    panic!("{} never came to rest", from.display());
}

/// Every folder (`None`) and file below `root`, by its path relative to `root`.
fn read_dir_contents(
    root: &std::path::Path,
) -> std::io::Result<BTreeMap<std::path::PathBuf, Option<Vec<u8>>>> {
    let mut entries = BTreeMap::new();
    let mut folders = vec![std::path::PathBuf::new()];
    while let Some(folder) = folders.pop() {
        for entry in std::fs::read_dir(root.join(&folder))? {
            let entry = entry?;
            let path = folder.join(entry.file_name());
            if entry.file_type()?.is_dir() {
                folders.push(path.clone());
                entries.insert(path, None);
            } else {
                entries.insert(path, Some(std::fs::read(entry.path())?));
            }
        }
    }
    Ok(entries)
}

/// The data files under the table's `_staging/`.
fn staged_files(table: &CayenneTableProvider) -> usize {
    let staging = table.snapshot_dir_path_for(STAGING_DIR_NAME);
    let Ok(writes) = std::fs::read_dir(staging) else {
        return 0;
    };
    writes
        .flatten()
        .filter_map(|write| std::fs::read_dir(write.path()).ok())
        .flat_map(|files| files.flatten().collect::<Vec<_>>())
        .count()
}

/// Every file under `dir`.
fn files_under(dir: &std::path::Path) -> HashSet<std::path::PathBuf> {
    let mut files = HashSet::new();
    for entry in std::fs::read_dir(dir).expect("read dir").flatten() {
        if entry.path().is_dir() {
            files.extend(files_under(&entry.path()));
        } else {
            files.insert(entry.path());
        }
    }
    files
}

/// Two tables written in one transaction, one with a primary key: a stop before
/// its commit leaves the rows of neither, and one between its commit and the move
/// of its files leaves both tables'.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stop_leaves_all_of_a_transaction_or_none_of_it() {
    const NAMES: [&str; 2] = ["stopped", "stopped_keyed"];
    let (tables, dir) = tables(&NAMES, 1_000).await;
    let root = dir.path().to_path_buf();
    let after_a_stop = move || {
        let root = root.clone();
        async move {
            let mut found = Vec::new();
            for name in NAMES {
                found.push(ids_after_a_stop(&root, name).await);
            }
            found
        }
    };
    for table in &tables {
        insert_batch(table, rows(&[1, 2])).await;
    }
    let txn = staged(&tables.iter().collect::<Vec<_>>(), &[10, 11]).await;
    assert_eq!(
        scan_sorted_ids(&tables[0]).await,
        [1, 2],
        "staged rows are not served"
    );
    assert_ne!(staged_files(&tables[0]), 0, "fixture: the rows are staged");
    assert_eq!(after_a_stop().await, [[1, 2], [1, 2]], "before the commit");

    let (found, stopped) = tokio::sync::oneshot::channel();
    let in_between = after_a_stop.clone();
    test_seams::pause_after_commit(
        tables[0].table_id(),
        Box::new(move || {
            Box::pin(async move {
                let _ = found.send(in_between().await);
            })
        }),
    );
    txn.commit().await.expect("commit");
    let all = [[1, 2, 10, 11], [1, 2, 10, 11]];
    assert_eq!(
        stopped.await.expect("the pause ran"),
        all,
        "between the commit and the move of its files"
    );
    for table in &tables {
        assert_eq!(scan_sorted_ids(table).await, all[0]);
    }
    assert_eq!(staged_files(&tables[0]), 0, "nothing is left staged");
    assert_eq!(after_a_stop().await, all, "after the commit");
}

/// A transaction that ends without a commit leaves no row and no file.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_rolled_back_transaction_leaves_nothing() {
    let (table, dir) = table("rolled_back", 1_000).await;
    insert_batch(&table, rows(&[1])).await;
    let txn = staged(&[&table], &[10]).await;
    assert_ne!(staged_files(&table), 0, "fixture: the row is staged");
    txn.abort().await;
    assert_eq!(staged_files(&table), 0);
    insert_batch(&table, rows(&[2])).await;
    assert_eq!(scan_sorted_ids(&table).await, [1, 2]);
    assert_eq!(ids_after_a_stop(dir.path(), "rolled_back").await, [1, 2]);
}

/// The metastore refuses a COMMIT whose files are staged and whose staging WAL is
/// written, while a writer and a checkpoint of each table wait for the commit's
/// locks: the rollback ends and leaves no row and no file, the others get the
/// locks only once its files are gone, and the next transaction commits.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_refused_commit_leaves_nothing_and_lets_waiting_checkpoints_run() {
    const NAMES: [&str; 2] = ["refused", "refused_keyed"];
    /// More files for the rollback to remove, so that it takes much longer than
    /// a task that waits for a lock takes to get it.
    const MORE_FILES: usize = 2_000;
    const LIMIT: Duration = Duration::from_secs(60);
    // One shard waits for the checkpoint lock only, more also for the write lock.
    for shards in [1, 2] {
        let keyed = VortexConfig {
            cdc_durability: crate::metadata::CdcDurability::Memory,
            deletion_mode: crate::metadata::DeletionMode::Key,
            cdc_mem_tier_min_flush_bytes: 0,
            cdc_mem_tier_max_bytes: 0,
            cdc_mem_tier_shards: shards,
            ..settings(1_000)
        };
        let (tables, dir) = tables_with(&NAMES, 1_000, keyed).await;
        let [keyless, keyed] = [&tables[0], &tables[1]];
        keyed.install_slot_advancer(Arc::new(NoopSlotAdvancer));
        for table in &tables {
            insert_batch(table, rows(&[1])).await;
        }
        let ctx = SessionContext::new();
        let change = keyed
            .write_cdc_append_stream(stream(&[2]), &ctx.task_ctx())
            .await
            .expect("write a change");
        assert!(
            change.in_memory_epoch().is_some(),
            "fixture: the mem tier has a row to move"
        );

        let metastore = rusqlite::Connection::open(database(dir.path())).expect("open");
        metastore
            .execute_batch(&format!(
                "CREATE TRIGGER refuse BEFORE INSERT ON cayenne_snapshot_file \
                 WHEN NEW.table_id = '{}' BEGIN SELECT RAISE(ABORT, 'refused here'); END",
                keyless.table_id()
            ))
            .expect("refuse the files of the table without a primary key");
        let data = dir.path().join("data");
        let before = files_under(&data);
        let txn = staged(&[keyless, keyed], &[10]).await;
        // The commit takes this fence after its locks and its staging WAL.
        let fence = keyless.lock_listing_fence_write_owned().await;
        let commit = tokio::spawn(async move { txn.commit().await });
        let staging = keyless.snapshot_dir_path_for(STAGING_DIR_NAME);
        tokio::time::timeout(LIMIT, async {
            while !std::fs::read_dir(&staging)
                .expect("read the staging directory")
                .flatten()
                .any(|write| write.path().join(STAGING_WAL_FILENAME).exists())
            {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("the commit writes its staging WAL");
        for write in std::fs::read_dir(&staging).expect("read dir").flatten() {
            for file in 0..MORE_FILES {
                std::fs::write(write.path().join(format!("{file}.more")), []).expect("write");
            }
        }
        let written: Vec<_> = files_under(&data).difference(&before).cloned().collect();
        assert_eq!(
            written.len(),
            3 + MORE_FILES,
            "fixture: a data file of each table and one staging WAL"
        );
        let mut waiting = Vec::new();
        for table in &tables {
            for checkpoint in [false, true] {
                let table = table.clone_for_write_operations();
                let written = written.clone();
                waiting.push(tokio::spawn(async move {
                    let mut writer = None;
                    let mut moved = 0;
                    if checkpoint {
                        moved = table.checkpoint_mem_tier().await.expect("checkpoint");
                    } else {
                        writer = Some(table.write_lock_arc().lock_owned().await);
                    }
                    let left = written.iter().filter(|file| file.exists()).count();
                    drop(writer);
                    (moved, left)
                }));
            }
        }
        tokio::time::sleep(Duration::from_millis(300)).await;
        assert!(
            !commit.is_finished() && waiting.iter().all(|task| !task.is_finished()),
            "fixture: the writers and the checkpoints wait for the commit"
        );
        drop(fence);

        let refused = tokio::time::timeout(LIMIT, commit)
            .await
            .expect("the rollback ends")
            .expect("join the commit")
            .expect_err("the metastore refuses the commit");
        assert!(refused.to_string().contains("refused here"), "{refused}");
        let mut found = Vec::new();
        for task in waiting {
            found.push(
                tokio::time::timeout(LIMIT, task)
                    .await
                    .expect("the waiting task gets its lock")
                    .expect("join the waiting task"),
            );
        }
        assert_eq!(
            found,
            [(0, 0), (0, 0), (0, 0), (1, 0)],
            "rows each task moved to files, and files of the refused commit it met"
        );
        assert_eq!(staged_files(keyless), 0);
        for (table, expected) in tables.iter().zip([vec![1], vec![1, 2]]) {
            assert_eq!(scan_sorted_ids(table).await, expected);
            assert_eq!(
                ids_after_a_stop(dir.path(), table.table_name()).await,
                expected
            );
        }

        metastore
            .execute_batch("DROP TRIGGER refuse")
            .expect("accept the files again");
        let txn = staged(&[keyless, keyed], &[10]).await;
        tokio::time::timeout(LIMIT, txn.commit())
            .await
            .expect("the next commit ends")
            .expect("the next commit lands");
        for (table, expected) in tables.iter().zip([vec![1, 10], vec![1, 2, 10]]) {
            assert_eq!(scan_sorted_ids(table).await, expected);
            assert_eq!(
                ids_after_a_stop(dir.path(), table.table_name()).await,
                expected
            );
        }
    }
}

/// A compaction while a transaction's rows are staged keeps its staged files, and
/// the transaction commits into the snapshot the compaction made.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_compaction_while_rows_are_staged_keeps_every_row() {
    let (table, dir) = table("compacted_meanwhile", 4).await;
    let held = table
        .try_compaction_lock_exclusive()
        .expect("no pass runs on a new table");
    for id in 1..=6 {
        insert_batch(&table, rows(&[id])).await;
    }
    let before = table.get_current_snapshot_id();
    let txn = staged(&[&table], &[100]).await;
    drop(held);
    for _ in 0..200 {
        table
            .compact_current_snapshot_small_files()
            .await
            .expect("compact");
        if table.get_current_snapshot_id() != before {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    assert_ne!(
        table.get_current_snapshot_id(),
        before,
        "fixture: the compaction replaced the current snapshot"
    );
    assert_ne!(staged_files(&table), 0, "the staged files are kept");
    txn.commit().await.expect("commit");
    let expected = [1, 2, 3, 4, 5, 6, 100];
    assert_eq!(scan_sorted_ids(&table).await, expected);
    assert_eq!(
        ids_after_a_stop(dir.path(), "compacted_meanwhile").await,
        expected
    );
}

/// A write that commits while a transaction's rows are staged makes its COMMIT a
/// conflict, which the client may retry: it leaves nothing, and the retry lands.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_write_while_rows_are_staged_makes_the_commit_a_conflict() {
    let (table, dir) = table("written_meanwhile", 1_000).await;
    insert_batch(&table, rows(&[1])).await;
    let txn = staged(&[&table], &[10]).await;
    insert_batch(&table, rows(&[2])).await;
    let conflict = txn.commit().await.expect_err("a write came in between");
    assert!(
        matches!(conflict, Error::WriteConflict { .. }),
        "{conflict}"
    );
    assert_eq!(staged_files(&table), 0);
    assert_eq!(scan_sorted_ids(&table).await, [1, 2]);
    staged(&[&table], &[10])
        .await
        .commit()
        .await
        .expect("the retry commits");
    assert_eq!(scan_sorted_ids(&table).await, [1, 2, 10]);
    assert_eq!(
        ids_after_a_stop(dir.path(), "written_meanwhile").await,
        [1, 2, 10]
    );
}

/// The metastore refuses a publication whose files join a snapshot that is not
/// the table's current one, and rolling it back leaves nothing behind.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_publication_into_a_replaced_snapshot_is_refused() {
    let (table, _dir) = table("replaced", 1_000).await;
    insert_batch(&table, rows(&[1])).await;
    let token = table.transaction_write_token().await;
    let staged = table
        .begin_staged_upsert_occ(token, stream(&[10]), 1)
        .await
        .expect("stage the row");
    let _write = table.write_lock_arc().lock_owned().await;
    let prepared = staged.prepare_commit().await.expect("prepare");
    let publication = prepared.catalog_publication().expect("a publication");
    let refused = table
        .catalog()
        .commit_publications(&[crate::catalog::CatalogPublication {
            snapshot_id: "an-earlier-snapshot",
            files: &[SnapshotFile {
                snapshot_id: "an-earlier-snapshot".to_string(),
                ..publication.files[0].clone()
            }],
            ..publication
        }])
        .await
        .expect_err("the snapshot is not current");
    assert!(
        matches!(
            refused,
            crate::catalog::CatalogError::SnapshotReplaced { .. }
        ),
        "{refused:?}"
    );
    assert!(
        !prepared
            .landed(table.catalog().as_ref())
            .await
            .expect("read the outcome back")
    );
    prepared.rollback().await;
    assert_eq!(staged_files(&table), 0);
    assert_eq!(scan_sorted_ids(&table).await, [1]);
}

/// The stored row count covers the rows from before a restart as well as those a
/// transaction adds after it, and the transaction's commit marks it inexact.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_transaction_after_a_restart_adds_to_the_stored_row_count() {
    const NAME: &str = "counted";
    let (table, dir) = table(NAME, 1_000).await;
    insert_batch(&table, rows(&[1, 2, 3, 4, 5])).await;
    table.flush_pending_maintenance().await.expect("maintain");
    let table_id = table.table_id().to_string();
    let stored = async || {
        let stored = catalog(dir.path())
            .get_table_statistics(&table_id)
            .await
            .expect("read the record")
            .expect("a record");
        (stored.num_rows, stored.num_rows_exact)
    };
    assert_eq!(stored().await, (5, true));
    drop(table);

    let ctx = SessionContext::new();
    let opened = CayenneTableProviderBuilder::new(catalog(dir.path()), ctx.runtime_env())
        .open(NAME)
        .await
        .expect("open the table again");
    let (counted, before_maintenance) = tokio::sync::oneshot::channel();
    let (seen_by, id) = (catalog(dir.path()), table_id.clone());
    test_seams::pause_after_commit(
        &table_id,
        Box::new(move || {
            Box::pin(async move {
                let stored = seen_by.get_table_statistics(&id).await;
                let _ = counted.send(stored.expect("read the record").expect("a record"));
            })
        }),
    );
    staged(&[&opened], &[10, 11])
        .await
        .commit()
        .await
        .expect("commit");
    let between = before_maintenance.await.expect("paused after the commit");
    assert_eq!((between.num_rows, between.num_rows_exact), (5, false));
    opened.flush_pending_maintenance().await.expect("maintain");
    assert_eq!(stored().await.0, 7);
}

/// The files of transactions count toward the compaction trigger as an append's
/// do, so a table written only by transactions is compacted.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_table_written_only_by_transactions_is_compacted() {
    const WRITES: i64 = 40;
    let (table, dir) = table("compacted", 8).await;
    for id in 0..WRITES {
        staged(&[&table], &[id])
            .await
            .commit()
            .await
            .expect("commit");
    }
    let expected: Vec<i64> = (0..WRITES).collect();
    let mut files = usize::MAX;
    for _ in 0..200 {
        files = table
            .list_snapshot_files_with_sizes(&table.get_current_snapshot_id())
            .await
            .expect("list the current snapshot")
            .len();
        if files <= 16 {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    assert!(files <= 16, "{WRITES} transactions left {files} files");
    assert_eq!(scan_sorted_ids(&table).await, expected);
    assert_eq!(ids_after_a_stop(dir.path(), "compacted").await, expected);
}
