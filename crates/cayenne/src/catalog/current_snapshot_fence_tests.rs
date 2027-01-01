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

//! A commit that requires a current snapshot checks it inside the transaction
//! (`SQLite`) or state lease (object-native) that records its change, so a
//! replacement of the snapshot cannot land between the check and the record.
//! Each race test starts a replacement right after the check, from a hook the
//! check itself runs, and gives it time to land there: a check made before the
//! transaction or lease lets it land, and the commit then records its files in
//! a snapshot the table no longer serves.
//!
//! A rewrite that keeps the replaced snapshot's rows names the files it read,
//! and lands only while the snapshot's manifest names no other file with rows,
//! checked in the same transaction or lease as the pointer swap: the contract
//! on both metastores and every rewrite entry point, and a race that commits a
//! file into the snapshot right after that check.

use super::{
    AFTER_SNAPSHOT_CHECK, CatalogError, CatalogResult, ClearedTableState, ColdTombstoneKeep,
    DatalakeMoveRead, MemTierDurableCommit, MetadataCatalog, SnapshotCheck, SnapshotCheckHook,
};
use crate::CayenneCatalog;
use crate::metadata::{CreateTableOptions, InlinedData, SnapshotFile, VortexConfig};
use crate::metastore::object_native::{ObjectNativeCatalog, new_dataset_folder};
use object_store::{ObjectStore, memory::InMemory, path::Path};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

const TABLE: &str = "fenced";
const FILE: &str = "fenced.vortex";
/// How long a replacement started inside the check gets to land there. A
/// replacement that is not held off lands in milliseconds.
const WINDOW: Duration = Duration::from_secs(2);

/// The entry point a commit into the current snapshot goes through.
#[derive(Clone, Copy, Debug)]
enum Entry {
    /// [`MetadataCatalog::upsert_current_snapshot_files`].
    Upsert,
    /// [`MetadataCatalog::commit_mem_tier_durable`], clearing the inline rows.
    MemTier,
}

/// How a competing commit, started right after a check, ended.
enum Competing {
    /// It returned within [`WINDOW`], while the checking commit was still
    /// inside its check.
    InWindow(CatalogResult<()>),
    /// It was still waiting when the window closed.
    Waiting(tokio::task::JoinHandle<CatalogResult<()>>),
}

/// What a race left: whether the replacement landed inside the commit's check,
/// whether the commit and the replacement landed, the replaced snapshot's
/// manifest, whether the table serves the replacement, and its inline row
/// count.
type Outcome = (bool, bool, bool, Vec<String>, bool, usize);

fn table_options(base_path: String) -> CreateTableOptions {
    CreateTableOptions {
        table_name: TABLE.to_string(),
        schema: Arc::new(arrow_schema::Schema::new(vec![arrow_schema::Field::new(
            "id",
            arrow_schema::DataType::Int64,
            false,
        )])),
        primary_key: vec![],
        on_conflict: None,
        base_path,
        partition_column: None,
        vortex_config: VortexConfig::default(),
    }
}

fn inline_row(table_id: &str) -> InlinedData {
    InlinedData {
        inlined_id: String::new(),
        table_id: table_id.to_string(),
        partition_key: None,
        data_ipc: vec![1, 2, 3],
        encoding: crate::inline_payload::Encoding::ArrowIpc,
        record_count: 1,
        sequence_number: 0,
        created_at: String::new(),
    }
}

fn manifest_row(table_id: &str, snapshot_id: &str) -> SnapshotFile {
    SnapshotFile {
        table_id: table_id.to_string(),
        snapshot_id: snapshot_id.to_string(),
        file_path: FILE.to_string(),
        row_count: 1,
        file_size_bytes: 10,
        min_sequence: 0,
        max_sequence: 0,
        digest: None,
        e_tag: None,
        recorded_statistics: None,
        partition_values: None,
        sketch_pending: false,
        layout: None,
    }
}

/// Commits [`FILE`] into the table's current snapshot through `entry`, while
/// a replacement of that snapshot starts right after the commit's check.
async fn race(catalog: Arc<dyn MetadataCatalog>, table_id: &str, entry: Entry) -> Outcome {
    catalog
        .add_inlined_data(inline_row(table_id))
        .await
        .expect("plant an inline row");
    let first = catalog
        .get_table(TABLE)
        .await
        .expect("read the table")
        .current_snapshot_id;
    let second = uuid::Uuid::now_v7().to_string();

    let started = Arc::new(AtomicBool::new(false));
    let replacement = Arc::new(parking_lot::Mutex::new(None::<Competing>));
    let hook: SnapshotCheckHook = {
        let (catalog, table_id, first, second) = (
            Arc::clone(&catalog),
            table_id.to_string(),
            first.clone(),
            second.clone(),
        );
        let (started, replacement) = (Arc::clone(&started), Arc::clone(&replacement));
        Arc::new(move |check| {
            let (catalog, table_id, first, second) = (
                Arc::clone(&catalog),
                table_id.clone(),
                first.clone(),
                second.clone(),
            );
            let (started, replacement) = (Arc::clone(&started), Arc::clone(&replacement));
            Box::pin(async move {
                if check != SnapshotCheck::Current || started.swap(true, Ordering::SeqCst) {
                    return;
                }
                let mut task = tokio::spawn(async move {
                    catalog
                        .set_current_snapshot(&table_id, &first, &second, None, None)
                        .await
                });
                let ended = match tokio::time::timeout(WINDOW, &mut task).await {
                    Ok(result) => Competing::InWindow(result.expect("the replacement task runs")),
                    Err(_) => Competing::Waiting(task),
                };
                *replacement.lock() = Some(ended);
            })
        })
    };

    let committed = AFTER_SNAPSHOT_CHECK
        .scope(hook, async {
            match entry {
                Entry::Upsert => {
                    catalog
                        .upsert_current_snapshot_files(
                            table_id,
                            &first,
                            &[manifest_row(table_id, &first)],
                        )
                        .await
                }
                Entry::MemTier => {
                    catalog
                        .commit_mem_tier_durable(MemTierDurableCommit {
                            table_id: table_id.to_string(),
                            manifest_files: vec![manifest_row(table_id, &first)],
                            clear_inlined: true,
                            requires_current_snapshot: Some(first.clone()),
                            ..MemTierDurableCommit::default()
                        })
                        .await
                }
            }
        })
        .await;

    let ended = replacement
        .lock()
        .take()
        .expect("the commit ran its check and started the replacement");
    let (in_window, replaced) = match ended {
        Competing::InWindow(result) => (true, result),
        Competing::Waiting(task) => (false, task.await.expect("the replacement task runs")),
    };
    let manifest = catalog
        .get_snapshot_files(table_id, &first)
        .await
        .expect("read the replaced snapshot's manifest")
        .into_iter()
        .map(|file| file.file_path)
        .collect();
    let current = catalog
        .get_table(TABLE)
        .await
        .expect("read the table")
        .current_snapshot_id;
    let inline_rows = catalog
        .get_inlined_data(table_id)
        .await
        .expect("read the inline rows")
        .len();
    assert!(
        committed.is_ok() || matches!(committed, Err(CatalogError::SnapshotReplaced { .. })),
        "the commit either lands or is refused as replaced: {committed:?}"
    );
    (
        in_window,
        committed.is_ok(),
        replaced.is_ok(),
        manifest,
        current == second,
        inline_rows,
    )
}

/// The commit holds the replacement off until it has recorded its file in the
/// snapshot it checked: the replacement lands after it, and the file stays in
/// the replaced snapshot's manifest, as a commit made just before a
/// replacement leaves it. The mem-tier commit cleared the inline row with it.
fn expected(entry: Entry) -> Outcome {
    let inline_rows = match entry {
        Entry::Upsert => 1,
        Entry::MemTier => 0,
    };
    (false, true, true, vec![FILE.to_string()], true, inline_rows)
}

async fn sqlite_catalog() -> (Arc<dyn MetadataCatalog>, String, tempfile::TempDir) {
    let dir = tempfile::tempdir().expect("a directory for the catalog and the table");
    let catalog = CayenneCatalog::new(format!(
        "sqlite://{}",
        dir.path().join("cayenne.db").display()
    ))
    .expect("create the catalog");
    catalog.init().await.expect("initialize the catalog");
    let base_path = dir
        .path()
        .join("data")
        .to_str()
        .expect("the temporary directory is a UTF-8 path")
        .to_owned();
    let table_id = catalog
        .create_table(table_options(base_path))
        .await
        .expect("create the table");
    (Arc::new(catalog), table_id, dir)
}

async fn object_native_catalog() -> (Arc<dyn MetadataCatalog>, String) {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let catalog = ObjectNativeCatalog::create(store, Path::from("state/cayenne/v1/catalog"))
        .await
        .expect("create the catalog");
    let data_url = format!(
        "s3://bucket/{}/{}/data",
        catalog.datasets_prefix(),
        new_dataset_folder(TABLE)
    );
    let table_id = catalog
        .create_table(table_options(data_url))
        .await
        .expect("create the table");
    (Arc::new(catalog), table_id)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn sqlite_upsert_holds_a_replacement_off_until_it_records_its_files() {
    let (catalog, table_id, _dir) = sqlite_catalog().await;
    let outcome = race(catalog, &table_id, Entry::Upsert).await;
    assert_eq!(
        outcome,
        expected(Entry::Upsert),
        "(replaced inside the check, commit landed, replacement landed, replaced snapshot's \
         manifest, table serves the replacement, inline rows)"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn sqlite_mem_tier_commit_holds_a_replacement_off_until_it_records_its_files() {
    let (catalog, table_id, _dir) = sqlite_catalog().await;
    let outcome = race(catalog, &table_id, Entry::MemTier).await;
    assert_eq!(
        outcome,
        expected(Entry::MemTier),
        "(replaced inside the check, commit landed, replacement landed, replaced snapshot's \
         manifest, table serves the replacement, inline rows)"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn object_native_upsert_holds_a_replacement_off_until_it_records_its_files() {
    let (catalog, table_id) = object_native_catalog().await;
    let outcome = race(catalog, &table_id, Entry::Upsert).await;
    assert_eq!(
        outcome,
        expected(Entry::Upsert),
        "(replaced inside the check, commit landed, replacement landed, replaced snapshot's \
         manifest, table serves the replacement, inline rows)"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn object_native_mem_tier_commit_holds_a_replacement_off_until_it_records_its_files() {
    let (catalog, table_id) = object_native_catalog().await;
    let outcome = race(catalog, &table_id, Entry::MemTier).await;
    assert_eq!(
        outcome,
        expected(Entry::MemTier),
        "(replaced inside the check, commit landed, replacement landed, replaced snapshot's \
         manifest, table serves the replacement, inline rows)"
    );
}

/// The metastore a test runs against.
#[derive(Clone, Copy, Debug)]
enum Metastore {
    Sqlite,
    ObjectNative,
}

/// A fresh catalog of `metastore` holding one table, and the directory a
/// `SQLite` catalog lives in.
async fn open(
    metastore: Metastore,
) -> (Arc<dyn MetadataCatalog>, String, Option<tempfile::TempDir>) {
    match metastore {
        Metastore::Sqlite => {
            let (catalog, table_id, dir) = sqlite_catalog().await;
            (catalog, table_id, Some(dir))
        }
        Metastore::ObjectNative => {
            let (catalog, table_id) = object_native_catalog().await;
            (catalog, table_id, None)
        }
    }
}

/// The entry point a rewrite that keeps the replaced snapshot's rows commits
/// through.
#[derive(Clone, Copy, Debug)]
enum Rewrite {
    /// [`MetadataCatalog::set_current_snapshot`].
    Swap,
    /// [`MetadataCatalog::commit_compaction_fenced`].
    FencedCompaction,
    /// [`MetadataCatalog::commit_overwrite_to_cold`], moving the snapshot's
    /// rows to the datalake (here, no files).
    Datalake,
}

/// The file a rewrite read.
const READ: &str = "read.vortex";
/// A file a rewrite did not read.
const UNREAD: &str = "unread.vortex";

fn file_row(table_id: &str, snapshot_id: &str, path: &str, size: i64) -> SnapshotFile {
    SnapshotFile {
        file_path: path.to_string(),
        file_size_bytes: size,
        row_count: i64::from(size > 0),
        ..manifest_row(table_id, snapshot_id)
    }
}

async fn current_snapshot(catalog: &Arc<dyn MetadataCatalog>) -> String {
    catalog
        .get_table(TABLE)
        .await
        .expect("read the table")
        .current_snapshot_id
}

/// The paths `snapshot_id`'s manifest names, sorted.
async fn manifest_of(
    catalog: &Arc<dyn MetadataCatalog>,
    table_id: &str,
    snapshot_id: &str,
) -> Vec<String> {
    let mut paths: Vec<String> = catalog
        .get_snapshot_files(table_id, snapshot_id)
        .await
        .expect("read the snapshot's manifest")
        .into_iter()
        .map(|file| file.file_path)
        .collect();
    paths.sort();
    paths
}

/// Replaces `replaced` with `replacement` through `rewrite`, having read `read`.
async fn replace(
    catalog: &Arc<dyn MetadataCatalog>,
    table_id: &str,
    rewrite: Rewrite,
    (replaced, replacement): (&str, &str),
    read: Option<&[String]>,
) -> CatalogResult<()> {
    match rewrite {
        Rewrite::Swap => {
            catalog
                .set_current_snapshot(table_id, replaced, replacement, read, None)
                .await
        }
        Rewrite::FencedCompaction => {
            catalog
                .commit_compaction_fenced(
                    table_id,
                    replaced,
                    replacement,
                    crate::catalog::TombstoneClear::Through(i64::MAX),
                    &[],
                    read,
                    None,
                    None,
                )
                .await
        }
        Rewrite::Datalake => {
            catalog
                .commit_overwrite_to_cold(
                    table_id,
                    replaced,
                    replacement,
                    &[],
                    ColdTombstoneKeep::Nothing,
                    read.map(|files| DatalakeMoveRead {
                        files,
                        protected_snapshots: &[],
                        inlined: &[],
                    }),
                )
                .await
        }
    }
}

/// The replaced snapshot's manifest, as a test compares it: `None` once the
/// datalake move landed, whose overwrite retires the snapshot, so what its
/// manifest still names is not this contract's.
fn compared_manifest(rewrite: Rewrite, landed: bool, manifest: Vec<String>) -> Option<Vec<String>> {
    (!(landed && matches!(rewrite, Rewrite::Datalake))).then_some(manifest)
}

/// The error variant a commit failed with, `"ok"` when it landed, and the file
/// a [`CatalogError::SnapshotFilesChanged`] names.
fn describe(result: &CatalogResult<()>) -> (String, Option<String>) {
    match result {
        Ok(()) => ("ok".to_string(), None),
        Err(CatalogError::SnapshotFilesChanged { file, .. }) => {
            ("SnapshotFilesChanged".to_string(), Some(file.clone()))
        }
        Err(CatalogError::SnapshotReplaced { .. }) => ("SnapshotReplaced".to_string(), None),
        Err(other) => (format!("other: {other}"), None),
    }
}

/// What a rewrite left: [`describe`] of its result, whether the table serves
/// the rewritten snapshot, and the replaced snapshot's manifest
/// ([`compared_manifest`]).
type RewriteOutcome = (String, Option<String>, bool, Option<Vec<String>>);

/// One case of [`read_set_contract`]: what it shows, the files recorded in the
/// snapshot, which snapshot the rewrite names and what it read, and the outcome.
type ContractCase<'a> = (
    &'a str,
    &'a [(&'a str, i64)],
    (Replaced, Option<&'a [String]>),
    RewriteOutcome,
);

/// Which snapshot a rewrite names as the one it replaces.
#[derive(Clone, Copy, Debug)]
enum Replaced {
    /// The table's current snapshot.
    Current,
    /// A snapshot the table no longer points at.
    Stale,
}

/// Records `planted` in the current snapshot's manifest, then rewrites the
/// snapshot named by `replaced` through `rewrite`, having read `read`.
async fn rewrite_after(
    metastore: Metastore,
    rewrite: Rewrite,
    planted: &[(&str, i64)],
    (replaced, read): (Replaced, Option<&[String]>),
) -> RewriteOutcome {
    let (catalog, table_id, _dir) = open(metastore).await;
    let first = current_snapshot(&catalog).await;
    let rows: Vec<SnapshotFile> = planted
        .iter()
        .map(|(path, size)| file_row(&table_id, &first, path, *size))
        .collect();
    catalog
        .upsert_current_snapshot_files(&table_id, &first, &rows)
        .await
        .expect("record the snapshot's files");
    let named = match replaced {
        Replaced::Current => first.clone(),
        Replaced::Stale => uuid::Uuid::now_v7().to_string(),
    };
    let second = uuid::Uuid::now_v7().to_string();
    let result = replace(&catalog, &table_id, rewrite, (&named, &second), read).await;
    let (variant, file) = describe(&result);
    let landed = current_snapshot(&catalog).await == second;
    (
        variant,
        file,
        landed,
        compared_manifest(
            rewrite,
            landed,
            manifest_of(&catalog, &table_id, &first).await,
        ),
    )
}

/// A file with rows the rewrite did not read refuses it and changes nothing,
/// as a table that no longer points at the snapshot does. A file of zero
/// bytes holds no rows, so it does not. A rewrite that read every file, or
/// that names no read set, lands.
async fn read_set_contract(metastore: Metastore, rewrite: Rewrite) {
    let read = [READ.to_string()];
    let both = || vec![READ.to_string(), UNREAD.to_string()];
    let landed = |manifest: Vec<String>| {
        (
            "ok".to_string(),
            None,
            true,
            compared_manifest(rewrite, true, manifest),
        )
    };
    let cases: [ContractCase<'_>; 5] = [
        (
            "an unread file with rows",
            &[(READ, 10), (UNREAD, 10)],
            (Replaced::Current, Some(&read)),
            (
                "SnapshotFilesChanged".to_string(),
                Some(UNREAD.to_string()),
                false,
                Some(both()),
            ),
        ),
        (
            "a snapshot the table no longer points at",
            &[(READ, 10)],
            (Replaced::Stale, Some(&read)),
            (
                "SnapshotReplaced".to_string(),
                None,
                false,
                Some(vec![READ.to_string()]),
            ),
        ),
        (
            "an unread file of zero bytes",
            &[(READ, 10), (UNREAD, 0)],
            (Replaced::Current, Some(&read)),
            landed(both()),
        ),
        (
            "every file read",
            &[(READ, 10)],
            (Replaced::Current, Some(&read)),
            landed(vec![READ.to_string()]),
        ),
        (
            "no read set",
            &[(READ, 10), (UNREAD, 10)],
            (Replaced::Current, None),
            landed(both()),
        ),
    ];
    for (case, planted, named, expected) in cases {
        assert_eq!(
            rewrite_after(metastore, rewrite, planted, named).await,
            expected,
            "{metastore:?} {rewrite:?}, {case}: (error, the file it names, table serves the \
             rewrite, replaced snapshot's manifest)"
        );
    }
}

#[tokio::test]
async fn sqlite_swap_lands_only_while_the_snapshot_names_no_unread_file() {
    read_set_contract(Metastore::Sqlite, Rewrite::Swap).await;
}

#[tokio::test]
async fn sqlite_fenced_compaction_lands_only_while_the_snapshot_names_no_unread_file() {
    read_set_contract(Metastore::Sqlite, Rewrite::FencedCompaction).await;
}

#[tokio::test]
async fn object_native_swap_lands_only_while_the_snapshot_names_no_unread_file() {
    read_set_contract(Metastore::ObjectNative, Rewrite::Swap).await;
}

#[tokio::test]
async fn object_native_fenced_compaction_lands_only_while_the_snapshot_names_no_unread_file() {
    read_set_contract(Metastore::ObjectNative, Rewrite::FencedCompaction).await;
}

#[tokio::test]
async fn sqlite_datalake_move_lands_only_while_the_snapshot_names_no_unread_file() {
    read_set_contract(Metastore::Sqlite, Rewrite::Datalake).await;
}

#[tokio::test]
async fn object_native_datalake_move_lands_only_while_the_snapshot_names_no_unread_file() {
    read_set_contract(Metastore::ObjectNative, Rewrite::Datalake).await;
}

/// What a race between a rewrite and a commit of [`UNREAD`] into the snapshot
/// it rewrites left: whether the commit ended inside the rewrite's read-set
/// check, [`describe`] of the rewrite's and the commit's results, whether the
/// table serves the rewrite, and whether the replaced snapshot's manifest
/// names [`UNREAD`].
type ReadSetRaceOutcome = (bool, String, String, bool, bool);

/// Rewrites the current snapshot, having read [`READ`], while a commit of
/// [`UNREAD`] into the snapshot starts right after the rewrite's read-set
/// check. Held off until the rewrite lands, the commit then finds the
/// snapshot replaced; let in between, it would record a file the rewrite
/// never read in a snapshot no reader scans once the rewrite lands.
async fn read_set_race(metastore: Metastore, rewrite: Rewrite) -> ReadSetRaceOutcome {
    let (catalog, table_id, _dir) = open(metastore).await;
    let first = current_snapshot(&catalog).await;
    catalog
        .upsert_current_snapshot_files(&table_id, &first, &[file_row(&table_id, &first, READ, 10)])
        .await
        .expect("record the file the rewrite reads");
    let second = uuid::Uuid::now_v7().to_string();

    let started = Arc::new(AtomicBool::new(false));
    let commit = Arc::new(parking_lot::Mutex::new(None::<Competing>));
    let hook: SnapshotCheckHook = {
        let (catalog, table_id, first) = (Arc::clone(&catalog), table_id.clone(), first.clone());
        let (started, commit) = (Arc::clone(&started), Arc::clone(&commit));
        Arc::new(move |check| {
            let (catalog, table_id, first) =
                (Arc::clone(&catalog), table_id.clone(), first.clone());
            let (started, commit) = (Arc::clone(&started), Arc::clone(&commit));
            Box::pin(async move {
                if check != SnapshotCheck::FilesRead || started.swap(true, Ordering::SeqCst) {
                    return;
                }
                let mut task = tokio::spawn(async move {
                    let row = file_row(&table_id, &first, UNREAD, 10);
                    catalog
                        .upsert_current_snapshot_files(&table_id, &first, &[row])
                        .await
                });
                let ended = match tokio::time::timeout(WINDOW, &mut task).await {
                    Ok(result) => Competing::InWindow(result.expect("the commit task runs")),
                    Err(_) => Competing::Waiting(task),
                };
                *commit.lock() = Some(ended);
            })
        })
    };
    let read = [READ.to_string()];
    let rewritten = AFTER_SNAPSHOT_CHECK
        .scope(
            hook,
            replace(&catalog, &table_id, rewrite, (&first, &second), Some(&read)),
        )
        .await;
    let ended = commit
        .lock()
        .take()
        .expect("the rewrite ran its read-set check and started the commit");
    let (in_window, committed) = match ended {
        Competing::InWindow(result) => (true, result),
        Competing::Waiting(task) => (false, task.await.expect("the commit task runs")),
    };
    (
        in_window,
        describe(&rewritten).0,
        describe(&committed).0,
        current_snapshot(&catalog).await == second,
        manifest_of(&catalog, &table_id, &first)
            .await
            .iter()
            .any(|path| path == UNREAD),
    )
}

/// The rewrite holds the commit off until it lands, and the commit is then
/// refused: the replaced snapshot never names the file the rewrite did not
/// read.
fn read_set_race_expected() -> ReadSetRaceOutcome {
    (
        false,
        "ok".to_string(),
        "SnapshotReplaced".to_string(),
        true,
        false,
    )
}

const READ_SET_RACE: &str = "(the commit ended inside the rewrite's check, the rewrite's result, \
                             the commit's result, table serves the rewrite, replaced snapshot's \
                             manifest names the unread file)";

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn sqlite_swap_holds_a_commit_into_the_snapshot_off_until_it_lands() {
    assert_eq!(
        read_set_race(Metastore::Sqlite, Rewrite::Swap).await,
        read_set_race_expected(),
        "{READ_SET_RACE}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn sqlite_fenced_compaction_holds_a_commit_into_the_snapshot_off_until_it_lands() {
    assert_eq!(
        read_set_race(Metastore::Sqlite, Rewrite::FencedCompaction).await,
        read_set_race_expected(),
        "{READ_SET_RACE}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn object_native_swap_holds_a_commit_into_the_snapshot_off_until_it_lands() {
    assert_eq!(
        read_set_race(Metastore::ObjectNative, Rewrite::Swap).await,
        read_set_race_expected(),
        "{READ_SET_RACE}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn object_native_fenced_compaction_holds_a_commit_into_the_snapshot_off_until_it_lands() {
    assert_eq!(
        read_set_race(Metastore::ObjectNative, Rewrite::FencedCompaction).await,
        read_set_race_expected(),
        "{READ_SET_RACE}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn sqlite_datalake_move_holds_a_commit_into_the_snapshot_off_until_it_lands() {
    assert_eq!(
        read_set_race(Metastore::Sqlite, Rewrite::Datalake).await,
        read_set_race_expected(),
        "{READ_SET_RACE}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn object_native_datalake_move_holds_a_commit_into_the_snapshot_off_until_it_lands() {
    assert_eq!(
        read_set_race(Metastore::ObjectNative, Rewrite::Datalake).await,
        read_set_race_expected(),
        "{READ_SET_RACE}"
    );
}

/// State of a table a datalake move's commit clears besides the snapshot it
/// replaces.
#[derive(Clone, Copy, Debug)]
enum Planted {
    /// A protected snapshot, registered as a resolved append registers one.
    ProtectedSnapshot,
    /// An inline entry.
    InlineEntry,
}

impl Planted {
    fn cleared(self) -> ClearedTableState {
        match self {
            Self::ProtectedSnapshot => ClearedTableState::ProtectedSnapshot,
            Self::InlineEntry => ClearedTableState::InlineEntry,
        }
    }

    /// Commits one of these to `table_id`, returning its id.
    async fn commit(
        self,
        catalog: &Arc<dyn MetadataCatalog>,
        table_id: &str,
    ) -> CatalogResult<String> {
        match self {
            Self::ProtectedSnapshot => {
                let id = uuid::Uuid::now_v7().to_string();
                catalog
                    .set_snapshot_sequence(table_id, &id, 1, None)
                    .await?;
                Ok(id)
            }
            Self::InlineEntry => catalog.add_inlined_data(inline_row(table_id)).await,
        }
    }

    /// Whether `table_id` holds the one with `id`.
    async fn held(self, catalog: &Arc<dyn MetadataCatalog>, table_id: &str, id: &str) -> bool {
        match self {
            Self::ProtectedSnapshot => catalog
                .get_all_snapshot_sequences(table_id)
                .await
                .expect("read the protected snapshots")
                .contains_key(id),
            Self::InlineEntry => catalog
                .get_inlined_data(table_id)
                .await
                .expect("read the inline entries")
                .iter()
                .any(|entry| entry.inlined_id == id),
        }
    }
}

/// The error variant a datalake move failed with, `"ok"` when it landed, and
/// what a [`CatalogError::UnreadTableState`] names.
fn describe_move(result: &CatalogResult<()>) -> (String, Option<(ClearedTableState, String)>) {
    match result {
        Err(CatalogError::UnreadTableState { state, id, .. }) => {
            ("UnreadTableState".to_string(), Some((*state, id.clone())))
        }
        other => (describe(other).0, None),
    }
}

/// What a datalake move left: [`describe_move`] of its result, whether the
/// table serves the move's snapshot, and whether the table still holds the
/// planted state.
type MoveOutcome = (String, Option<(ClearedTableState, String)>, bool, bool);

/// Plants `planted` in the table, then moves the current snapshot, having read
/// [`READ`] and, when `read_planted`, the planted state.
async fn move_after(
    metastore: Metastore,
    planted: Planted,
    read_planted: bool,
) -> (MoveOutcome, String) {
    let (catalog, table_id, _dir) = open(metastore).await;
    let first = current_snapshot(&catalog).await;
    catalog
        .upsert_current_snapshot_files(&table_id, &first, &[file_row(&table_id, &first, READ, 10)])
        .await
        .expect("record the file the move reads");
    let id = planted
        .commit(&catalog, &table_id)
        .await
        .expect("plant the state");
    let second = uuid::Uuid::now_v7().to_string();
    let files = [READ.to_string()];
    let ids = if read_planted {
        vec![id.clone()]
    } else {
        Vec::new()
    };
    let (protected_snapshots, inlined): (&[String], &[String]) = match planted {
        Planted::ProtectedSnapshot => (&ids, &[]),
        Planted::InlineEntry => (&[], &ids),
    };
    let result = catalog
        .commit_overwrite_to_cold(
            &table_id,
            &first,
            &second,
            &[],
            ColdTombstoneKeep::Nothing,
            Some(DatalakeMoveRead {
                files: &files,
                protected_snapshots,
                inlined,
            }),
        )
        .await;
    let (variant, named) = describe_move(&result);
    (
        (
            variant,
            named,
            current_snapshot(&catalog).await == second,
            planted.held(&catalog, &table_id, &id).await,
        ),
        id,
    )
}

/// A protected snapshot or an inline entry the move did not read refuses it
/// and changes nothing; once the move read it, the move lands and clears it.
async fn move_state_contract(metastore: Metastore) {
    for planted in [Planted::ProtectedSnapshot, Planted::InlineEntry] {
        let (refused, id) = move_after(metastore, planted, false).await;
        assert_eq!(
            refused,
            (
                "UnreadTableState".to_string(),
                Some((planted.cleared(), id)),
                false,
                true
            ),
            "{metastore:?} {planted:?} the move did not read: (error, what it names, table \
             serves the move, table holds the planted state)"
        );
        let (landed, _) = move_after(metastore, planted, true).await;
        assert_eq!(
            landed,
            ("ok".to_string(), None, true, false),
            "{metastore:?} {planted:?} the move read: (error, what it names, table serves the \
             move, table holds the planted state)"
        );
    }
}

#[tokio::test]
async fn sqlite_datalake_move_lands_only_while_the_table_holds_nothing_it_did_not_read() {
    move_state_contract(Metastore::Sqlite).await;
}

#[tokio::test]
async fn object_native_datalake_move_lands_only_while_the_table_holds_nothing_it_did_not_read() {
    move_state_contract(Metastore::ObjectNative).await;
}

/// What a race between a datalake move and a commit of `planted` started
/// right after the move's check of the table's state left: whether the
/// commit ended inside the check, [`describe`] of the move's and the commit's
/// results, whether the table serves the move, and whether it holds the
/// committed state.
type MoveRaceOutcome = (bool, String, String, bool, bool);

/// Moves the current snapshot, having read [`READ`] and nothing else, while a
/// commit of `planted` starts right after the move's check of the table's
/// state. Held off until the move lands, the commit keeps its rows; let in
/// between, the move's overwrite would clear them.
async fn move_state_race(metastore: Metastore, planted: Planted) -> MoveRaceOutcome {
    let (catalog, table_id, _dir) = open(metastore).await;
    let first = current_snapshot(&catalog).await;
    catalog
        .upsert_current_snapshot_files(&table_id, &first, &[file_row(&table_id, &first, READ, 10)])
        .await
        .expect("record the file the move reads");
    let second = uuid::Uuid::now_v7().to_string();

    let started = Arc::new(AtomicBool::new(false));
    let commit = Arc::new(parking_lot::Mutex::new(
        None::<(bool, tokio::task::JoinHandle<CatalogResult<String>>)>,
    ));
    let hook: SnapshotCheckHook = {
        let (catalog, table_id) = (Arc::clone(&catalog), table_id.clone());
        let (started, commit) = (Arc::clone(&started), Arc::clone(&commit));
        Arc::new(move |check| {
            let (catalog, table_id) = (Arc::clone(&catalog), table_id.clone());
            let (started, commit) = (Arc::clone(&started), Arc::clone(&commit));
            Box::pin(async move {
                if check != SnapshotCheck::TableStateRead || started.swap(true, Ordering::SeqCst) {
                    return;
                }
                let mut task =
                    tokio::spawn(async move { planted.commit(&catalog, &table_id).await });
                let in_window = tokio::time::timeout(WINDOW, &mut task).await.is_ok();
                *commit.lock() = Some((in_window, task));
            })
        })
    };
    let files = [READ.to_string()];
    let moved = AFTER_SNAPSHOT_CHECK
        .scope(
            hook,
            catalog.commit_overwrite_to_cold(
                &table_id,
                &first,
                &second,
                &[],
                ColdTombstoneKeep::Nothing,
                Some(DatalakeMoveRead {
                    files: &files,
                    protected_snapshots: &[],
                    inlined: &[],
                }),
            ),
        )
        .await;
    let (in_window, task) = commit
        .lock()
        .take()
        .expect("the move ran its check of the table's state and started the commit");
    let committed = task.await.expect("the commit task runs");
    let held = match &committed {
        Ok(id) => planted.held(&catalog, &table_id, id).await,
        Err(_) => false,
    };
    (
        in_window,
        describe(&moved).0,
        describe(&committed.map(|_| ())).0,
        current_snapshot(&catalog).await == second,
        held,
    )
}

const MOVE_STATE_RACE: &str = "(the commit ended inside the move's check, the move's result, the \
                               commit's result, table serves the move, table holds the committed \
                               state)";

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn sqlite_datalake_move_holds_a_protected_snapshot_off_until_it_lands() {
    assert_eq!(
        move_state_race(Metastore::Sqlite, Planted::ProtectedSnapshot).await,
        (false, "ok".to_string(), "ok".to_string(), true, true),
        "{MOVE_STATE_RACE}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn sqlite_datalake_move_holds_an_inline_entry_off_until_it_lands() {
    assert_eq!(
        move_state_race(Metastore::Sqlite, Planted::InlineEntry).await,
        (false, "ok".to_string(), "ok".to_string(), true, true),
        "{MOVE_STATE_RACE}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn object_native_datalake_move_holds_a_protected_snapshot_off_until_it_lands() {
    assert_eq!(
        move_state_race(Metastore::ObjectNative, Planted::ProtectedSnapshot).await,
        (false, "ok".to_string(), "ok".to_string(), true, true),
        "{MOVE_STATE_RACE}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn object_native_datalake_move_holds_an_inline_entry_off_until_it_lands() {
    assert_eq!(
        move_state_race(Metastore::ObjectNative, Planted::InlineEntry).await,
        (false, "ok".to_string(), "ok".to_string(), true, true),
        "{MOVE_STATE_RACE}"
    );
}

/// Records `merged.vortex` and `carried.vortex` in the current snapshot, adds
/// a position delete of two rows of each, and returns the delete files' ids,
/// in that order. A delete names a live file, as a delete the engine plans
/// does.
async fn add_position_deletes(catalog: &Arc<dyn MetadataCatalog>, table_id: &str) -> [String; 2] {
    let names = ["merged.vortex", "carried.vortex"];
    let snapshot = current_snapshot(catalog).await;
    let rows: Vec<SnapshotFile> = names
        .iter()
        .map(|name| file_row(table_id, &snapshot, name, 10))
        .collect();
    catalog
        .upsert_current_snapshot_files(table_id, &snapshot, &rows)
        .await
        .expect("record the files the deletes name");
    for name in names {
        catalog
            .add_delete_file(crate::metadata::DeleteFile {
                delete_file_id: String::new(),
                table_id: table_id.to_string(),
                source_data_file_path: Some(name.to_string()),
                path: format!("{name}.deletes.arrow"),
                path_is_relative: true,
                format: "arrow_ipc".to_string(),
                delete_count: 2,
                file_size_bytes: 64,
                deletion_type: crate::metadata::DeletionType::PositionBased,
                sequence_number: 1,
                reinsert_sequence: None,
                inline: None,
            })
            .await
            .expect("add the delete file");
    }
    let rows = catalog
        .get_table_delete_files(table_id)
        .await
        .expect("read the delete files");
    names.map(|name| {
        rows.iter()
            .find(|row| row.source_data_file_path.as_deref() == Some(name))
            .map(|row| row.delete_file_id.clone())
            .expect("the delete file's row")
    })
}

/// The data files the table's delete files name, sorted.
async fn delete_files_of(catalog: &Arc<dyn MetadataCatalog>, table_id: &str) -> Vec<String> {
    let mut named: Vec<String> = catalog
        .get_table_delete_files(table_id)
        .await
        .expect("read the delete files")
        .into_iter()
        .filter_map(|row| row.source_data_file_path)
        .collect();
    named.sort();
    named
}

/// A subset compaction commit retires the delete files it applied, by id, and leaves
/// every other delete file in place. Returns the data files the remaining delete
/// files name, and whether the table serves the compaction.
async fn retire_by_id(metastore: Metastore) -> (Vec<String>, bool) {
    let (catalog, table_id, _dir) = open(metastore).await;
    let [merged, _carried] = add_position_deletes(&catalog, &table_id).await;
    let source = current_snapshot(&catalog).await;
    let compacted = uuid::Uuid::now_v7().to_string();
    catalog
        .commit_compaction_fenced(
            &table_id,
            &source,
            &compacted,
            super::TombstoneClear::DeleteFiles {
                retire: &[merged],
                relink: &[],
            },
            &[],
            None,
            None,
            None,
        )
        .await
        .expect("the compaction commits");
    (
        delete_files_of(&catalog, &table_id).await,
        current_snapshot(&catalog).await == compacted,
    )
}

#[tokio::test]
async fn sqlite_compaction_retires_only_the_delete_files_it_lists() {
    assert_eq!(
        retire_by_id(Metastore::Sqlite).await,
        (vec!["carried.vortex".to_string()], true)
    );
}

#[tokio::test]
async fn object_native_compaction_retires_only_the_delete_files_it_lists() {
    assert_eq!(
        retire_by_id(Metastore::ObjectNative).await,
        (vec!["carried.vortex".to_string()], true)
    );
}

/// The object-native metastore keeps data files flat, so a compaction carries each
/// file at its key: a commit that would relink a delete file is refused, and changes
/// nothing.
#[tokio::test]
async fn object_native_compaction_refuses_to_relink_a_delete_file() {
    let (catalog, table_id, _dir) = open(Metastore::ObjectNative).await;
    let [merged, carried] = add_position_deletes(&catalog, &table_id).await;
    let source = current_snapshot(&catalog).await;
    let result = catalog
        .commit_compaction_fenced(
            &table_id,
            &source,
            &uuid::Uuid::now_v7().to_string(),
            super::TombstoneClear::DeleteFiles {
                retire: &[merged],
                relink: &[(carried, "elsewhere.vortex".to_string())],
            },
            &[],
            None,
            None,
            None,
        )
        .await;
    assert_eq!(
        (
            matches!(result, Err(CatalogError::InvalidOperationNoSource { .. })),
            current_snapshot(&catalog).await == source,
            delete_files_of(&catalog, &table_id).await,
        ),
        (
            true,
            true,
            vec!["carried.vortex".to_string(), "merged.vortex".to_string()]
        )
    );
}

/// A compaction's statistics commit with its snapshot or not at all: a commit
/// refused because the table moved on leaves the record as it was, and one that
/// lands replaces it.
async fn compaction_statistics(metastore: Metastore) -> [(bool, Option<i64>); 2] {
    let (catalog, table_id, _dir) = open(metastore).await;
    let statistics = |num_rows| crate::metadata::TableStatistics {
        table_id: table_id.clone(),
        statistics_blob: vec![1, 2, 3],
        num_rows,
        ndv_sketches: Some(vec![4, 5, 6]),
        num_rows_exact: true,
        sketched_files: Vec::new(),
    };
    catalog
        .upsert_table_statistics(&statistics(7))
        .await
        .expect("record the statistics before the compaction");
    let current = current_snapshot(&catalog).await;
    let mut outcomes = [(false, None); 2];
    for (outcome, source) in outcomes
        .iter_mut()
        .zip([uuid::Uuid::now_v7().to_string(), current])
    {
        let committed = catalog
            .commit_compaction_fenced(
                &table_id,
                &source,
                &uuid::Uuid::now_v7().to_string(),
                super::TombstoneClear::Through(i64::MAX),
                &[],
                None,
                None,
                Some(super::StatisticsCommit {
                    record: &statistics(3),
                    staged: None,
                }),
            )
            .await;
        assert!(
            matches!(
                committed,
                Ok(()) | Err(CatalogError::SnapshotReplaced { .. })
            ),
            "{committed:?}"
        );
        *outcome = (
            committed.is_ok(),
            catalog
                .get_table_statistics(&table_id)
                .await
                .expect("read the statistics")
                .map(|stats| stats.num_rows),
        );
    }
    outcomes
}

#[tokio::test]
async fn sqlite_compaction_records_its_statistics_only_with_its_snapshot() {
    assert_eq!(
        compaction_statistics(Metastore::Sqlite).await,
        [(false, Some(7)), (true, Some(3))]
    );
}

#[tokio::test]
async fn object_native_compaction_records_its_statistics_only_with_its_snapshot() {
    assert_eq!(
        compaction_statistics(Metastore::ObjectNative).await,
        [(false, Some(7)), (true, Some(3))]
    );
}
