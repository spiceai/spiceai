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

//! A client that times out drops its small write wherever the write is, then
//! sends the same keys again. Each key must be stored once, whether the
//! dropped write had stored its rows or not, in the open table and in one
//! opened again from storage.

use super::*;
use crate::metadata::{CdcDurability, DeletionMode, ObjectStoreConfig};
use crate::metastore::object_native::{ObjectNativeCatalog, new_dataset_folder};
use datafusion_expr::lit;
use datafusion_table_providers::util::column_reference::ColumnReference;
use object_store::memory::InMemory;
use object_store::throttle::{ThrottleConfig, ThrottledStore};
use tokio::sync::Notify;

const STEP_TIMEOUT: Duration = Duration::from_secs(20);
const CATALOG_PREFIX: &str = "state/cayenne/v1/catalog";
const LOCATION: &str = "s3://bucket/state/cayenne/v1";

type Rows = Vec<(i64, i64)>;

/// The row [`Storage::table`] stores, which [`rows`] leaves out.
const FIRST_ROW: (i64, i64) = (-1, -1);

fn schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("value", DataType::Int64, false),
    ]))
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Metastore {
    Sqlite,
    ObjectNative,
}

const METASTORES: [Metastore; 2] = [Metastore::Sqlite, Metastore::ObjectNative];

/// Storage that tables share through one catalog.
struct Storage {
    metastore: Metastore,
    dir: tempfile::TempDir,
    bucket: Arc<dyn ObjectStore>,
    catalog: Arc<dyn MetadataCatalog>,
    datasets_prefix: String,
}

struct Table {
    name: &'static str,
    data: String,
    provider: CayenneTableProvider,
}

impl Storage {
    async fn new(metastore: Metastore) -> Self {
        let dir = tempfile::tempdir().expect("temp dir");
        // Each request waits, as one to a remote store does, so a write can be
        // dropped in the middle of any of them.
        let bucket: Arc<dyn ObjectStore> = Arc::new(ThrottledStore::new(
            InMemory::new(),
            ThrottleConfig {
                wait_put_per_call: Duration::from_millis(1),
                wait_get_per_call: Duration::from_millis(1),
                ..ThrottleConfig::default()
            },
        ));
        let (catalog, datasets_prefix) = Self::open_catalog(metastore, &dir, &bucket).await;
        catalog.init().await.expect("init the catalog");
        Self {
            metastore,
            dir,
            bucket,
            catalog,
            datasets_prefix,
        }
    }

    async fn open_catalog(
        metastore: Metastore,
        dir: &tempfile::TempDir,
        bucket: &Arc<dyn ObjectStore>,
    ) -> (Arc<dyn MetadataCatalog>, String) {
        match metastore {
            Metastore::Sqlite => {
                let catalog =
                    CayenneCatalog::new(format!("sqlite://{}/cayenne.db", dir.path().display()))
                        .expect("open the SQLite catalog");
                (Arc::new(catalog), String::new())
            }
            Metastore::ObjectNative => {
                let catalog = ObjectNativeCatalog::open_or_create_at(
                    Arc::clone(bucket),
                    ObjectStorePath::from(CATALOG_PREFIX),
                    LOCATION,
                )
                .await
                .expect("open the object-native catalog");
                let prefix = catalog.datasets_prefix().to_string();
                (Arc::new(catalog), prefix)
            }
        }
    }

    fn builder(
        &self,
        catalog: Arc<dyn MetadataCatalog>,
        data: &str,
    ) -> CayenneTableProviderBuilder {
        let builder =
            CayenneTableProviderBuilder::new(catalog, SessionContext::new().runtime_env());
        match self.metastore {
            Metastore::Sqlite => builder,
            Metastore::ObjectNative => builder.with_object_store(ObjectStoreConfig {
                url: url::Url::parse(data).expect("data url"),
                store: Arc::clone(&self.bucket),
            }),
        }
    }

    /// A table keyed by `id`, whose small writes are kept inline and which
    /// runs no flush or compaction of its own. It holds a row, because an
    /// empty table loads its first rows on a path of its own.
    async fn table(&self, name: &'static str) -> Table {
        let table = self.empty_table(name, 16 * 1024 * 1024).await;
        write(&table.provider, &[FIRST_ROW])
            .await
            .expect("first row");
        table
    }

    /// An empty table that keeps a write inline up to `inline_max_bytes`.
    async fn empty_table(&self, name: &'static str, inline_max_bytes: usize) -> Table {
        self.create(name, inline_max_bytes, true).await
    }

    async fn create(&self, name: &'static str, inline_max_bytes: usize, keyed: bool) -> Table {
        let data = match self.metastore {
            Metastore::Sqlite => self.dir.path().join("data").to_string_lossy().into_owned(),
            Metastore::ObjectNative => format!(
                "s3://bucket/{}/{}/data",
                self.datasets_prefix,
                new_dataset_folder(name)
            ),
        };
        let provider = self
            .builder(Arc::clone(&self.catalog), &data)
            .create(CreateTableOptions {
                table_name: name.to_string(),
                schema: schema(),
                primary_key: keyed.then(|| "id".to_string()).into_iter().collect(),
                on_conflict: keyed
                    .then(|| OnConflict::Upsert(ColumnReference::new(vec!["id".to_string()]))),
                base_path: data.clone(),
                partition_column: None,
                vortex_config: VortexConfig {
                    cdc_durability: CdcDurability::File,
                    deletion_mode: DeletionMode::Key,
                    inline_max_rows: 1_000,
                    inline_max_bytes,
                    inline_max_buffer_bytes: 16 * 1024 * 1024,
                    inline_flush_max_rows: 1_000_000,
                    inline_flush_max_segments: 1_000_000,
                    inline_flush_max_bytes: 64 * 1024 * 1024,
                    stream_publish_interval_ms: 0,
                    compaction_background_interval_ms: 3_600_000,
                    ..VortexConfig::default()
                },
            })
            .await
            .expect("create the table");
        Table {
            name,
            data,
            provider,
        }
    }

    /// What a process that opens `table` from storage alone reads.
    async fn reopened_rows(&self, table: &Table) -> Rows {
        table.provider.quiesce().await;
        let (catalog, _) = Self::open_catalog(self.metastore, &self.dir, &self.bucket).await;
        let reopened = self
            .builder(catalog, &table.data)
            .open(table.name)
            .await
            .expect("open the table again");
        rows(&reopened).await
    }
}

fn batch(rows: &[(i64, i64)]) -> RecordBatch {
    let (ids, values): (Vec<i64>, Vec<i64>) = rows.iter().copied().unzip();
    id_value_batch(schema(), &ids, &values)
}

/// One client's small write, as an owned future the test can drop anywhere.
fn write(
    provider: &CayenneTableProvider,
    rows: &[(i64, i64)],
) -> futures::future::BoxFuture<'static, datafusion_common::Result<()>> {
    let provider = provider.clone_for_write();
    let batch = batch(rows);
    Box::pin(async move {
        let ctx = SessionContext::new();
        let input = MemorySourceConfig::try_new_exec(&[vec![batch]], schema(), None)?;
        let plan = provider
            .insert_into(&ctx.state(), input, InsertOp::Append)
            .await?;
        collect(plan, ctx.task_ctx()).await.map(|_| ())
    })
}

/// The table's rows, without one copy of [`FIRST_ROW`].
async fn rows(provider: &CayenneTableProvider) -> Rows {
    let mut rows = scan_id_values(provider).await;
    if let Some(first) = rows.iter().position(|row| *row == FIRST_ROW) {
        rows.remove(first);
    }
    rows
}

/// `value` for each id of `ids`.
fn keys(ids: std::ops::Range<i64>, value: i64) -> Rows {
    ids.map(|id| (id, value)).collect()
}

/// Where a test drops a write.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Dropped {
    /// Its files are written, with nothing handed to the catalog.
    BeforeCommit,
    /// The catalog has the change; the write has not yet left its publish.
    AfterCommit,
    /// The write has left its publish, or run it.
    BeforeAcknowledgement,
    /// Its publish has begun.
    DuringPublish,
}

const AFTER_COMMIT: [Dropped; 3] = [
    Dropped::AfterCommit,
    Dropped::BeforeAcknowledgement,
    Dropped::DuringPublish,
];

/// Park the next write of `provider` at `at`: the first notify says it is
/// there, the second lets it go on.
fn park(provider: &CayenneTableProvider, at: Dropped) -> (Arc<Notify>, Arc<Notify>) {
    let hook = match at {
        Dropped::BeforeCommit => &provider.test_pre_catalog_commit_hook,
        Dropped::AfterCommit => &provider.test_post_inline_commit_hook,
        Dropped::BeforeAcknowledgement => &provider.test_post_inline_publish_hook,
        Dropped::DuringPublish => &provider.test_pre_inline_publish_hook,
    };
    let (parked, resume) = (Arc::new(Notify::new()), Arc::new(Notify::new()));
    let (parked_in_hook, resume_in_hook) = (Arc::clone(&parked), Arc::clone(&resume));
    *hook.lock() = Some(Box::new(move || {
        Box::pin(async move {
            parked_in_hook.notify_one();
            resume_in_hook.notified().await;
        })
    }));
    (parked, resume)
}

/// Start a write of `sent`, drop it at `at`, then let what is left of it, if
/// anything, go on.
async fn drop_write_at(provider: &CayenneTableProvider, sent: &[(i64, i64)], at: Dropped) {
    drop_at(provider, write(provider, sent), at)
        .await
        .notify_one();
}

/// Start `write`, a write of `provider`, and drop it at `at`. What is left of
/// it goes on once the returned notify is used.
async fn drop_at<T: Send + 'static>(
    provider: &CayenneTableProvider,
    write: futures::future::BoxFuture<'static, T>,
    at: Dropped,
) -> Arc<Notify> {
    let (parked, resume) = park(provider, at);
    let client = tokio::spawn(write);
    tokio::time::timeout(STEP_TIMEOUT, parked.notified())
        .await
        .unwrap_or_else(|_| panic!("premise: the write reaches {at:?}"));
    client.abort();
    assert!(
        client.await.is_err_and(|error| error.is_cancelled()),
        "premise: the client gave up at {at:?}"
    );
    resume
}

/// Wait until every write of `provider` has ended, its caller there or not.
async fn writes_ended(provider: &CayenneTableProvider) {
    let deadline = Instant::now() + STEP_TIMEOUT;
    while provider.admitted_writes_running() > 0 {
        assert!(Instant::now() < deadline, "a write never ended");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

/// What the table holds before the write a test drops.
#[derive(Clone, Copy, Debug)]
enum Stored {
    /// None of the write's keys.
    NewKeys,
    /// Half of its keys, inline.
    Inline,
    /// Half of its keys, in data files.
    Files,
}

const STORED: [Stored; 3] = [Stored::NewKeys, Stored::Inline, Stored::Files];

async fn store_before(provider: &CayenneTableProvider, stored: Stored) {
    if matches!(stored, Stored::NewKeys) {
        return;
    }
    write(provider, &keys(0..5, 1))
        .await
        .expect("store the rows");
    if matches!(stored, Stored::Files) {
        let flushed = provider
            .checkpoint_inlined_data()
            .await
            .expect("flush the rows");
        assert!(flushed > 0, "premise: the rows are in data files");
    }
}

/// Wrong outcomes, so one run reports every case that fails.
#[derive(Default)]
struct Wrong(Vec<String>);

impl Wrong {
    fn check(&mut self, case: &str, actual: &Rows, expected: &Rows) {
        if actual != expected {
            self.0.push(format!("{case}: {actual:?}, not {expected:?}"));
        }
    }

    fn none(self) {
        assert!(self.0.is_empty(), "{}", self.0.join("\n"));
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_retry_of_a_write_dropped_after_its_commit_stores_each_key_once() {
    let mut wrong = Wrong::default();
    for metastore in METASTORES {
        for stored in STORED {
            for at in AFTER_COMMIT {
                let case = format!("{metastore:?}, {stored:?}, dropped {at:?}");
                let storage = Storage::new(metastore).await;
                let table = storage.table("t").await;
                store_before(&table.provider, stored).await;
                drop_write_at(&table.provider, &keys(0..10, 2), at).await;

                let retried =
                    tokio::time::timeout(STEP_TIMEOUT, write(&table.provider, &keys(0..10, 3)))
                        .await
                        .unwrap_or_else(|_| panic!("{case}: the retry never returned"));
                if let Err(error) = retried {
                    wrong.0.push(format!("{case}: the retry failed: {error}"));
                    continue;
                }
                wrong.check(&case, &rows(&table.provider).await, &keys(0..10, 3));
                // A later write moves what readers see past every earlier one.
                write(&table.provider, &[(100, 4)])
                    .await
                    .expect("a later write");
                let mut expected = keys(0..10, 3);
                expected.push((100, 4));
                wrong.check(
                    &format!("{case}, after a later write"),
                    &rows(&table.provider).await,
                    &expected,
                );
                table
                    .provider
                    .checkpoint_inlined_data()
                    .await
                    .expect("flush");
                wrong.check(
                    &format!("{case}, flushed"),
                    &rows(&table.provider).await,
                    &expected,
                );
                wrong.check(
                    &format!("{case}, reopened"),
                    &storage.reopened_rows(&table).await,
                    &expected,
                );
            }
        }
    }
    wrong.none();
}

/// Poll `write` at most `polls` times, then drop it. Whether it finished.
async fn drop_after_polls(
    mut write: futures::future::BoxFuture<'static, datafusion_common::Result<()>>,
    polls: usize,
) -> bool {
    let mut left = polls;
    std::future::poll_fn(move |cx| {
        if left == 0 {
            return std::task::Poll::Ready(false);
        }
        left -= 1;
        match write.as_mut().poll(cx) {
            std::task::Poll::Ready(outcome) => {
                outcome.expect("an undisturbed write succeeds");
                std::task::Poll::Ready(true)
            }
            std::task::Poll::Pending if left == 0 => std::task::Poll::Ready(false),
            std::task::Poll::Pending => std::task::Poll::Pending,
        }
    })
    .await
}

/// Drop a write of new keys at each place a write waits, one place after the
/// other on one table, and retry each, as a client with a short deadline does.
/// The table keeps small writes inline, or is too tight for them and stores
/// each in data files.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_write_dropped_wherever_it_waits_stores_each_key_once() {
    let mut wrong = Wrong::default();
    for (metastore, inline_max_bytes) in METASTORES
        .into_iter()
        .flat_map(|metastore| [(metastore, 16 * 1024 * 1024), (metastore, 1)])
    {
        let case = format!("{metastore:?}, inline up to {inline_max_bytes} bytes");
        let storage = Storage::new(metastore).await;
        let table = storage.empty_table("t", inline_max_bytes).await;
        // The second write replaces the first one's row, so the table holds a
        // delete that the writes after it must not be hidden by.
        for value in [0, FIRST_ROW.1] {
            write(&table.provider, &[(FIRST_ROW.0, value)])
                .await
                .expect("first row");
        }
        let mut expected = Rows::new();
        let mut polls = 1;
        loop {
            let first = i64::try_from(polls).expect("small") * 10;
            let finished =
                drop_after_polls(write(&table.provider, &keys(first..first + 10, 2)), polls).await;
            if finished {
                expected.extend(keys(first..first + 10, 2));
                break;
            }
            if let Err(error) = write(&table.provider, &keys(first..first + 10, 3)).await {
                wrong.0.push(format!(
                    "{case}, dropped after {polls} polls: the retry failed: {error}"
                ));
                break;
            }
            expected.extend(keys(first..first + 10, 3));
            polls += 1;
            assert!(polls < 1_000, "{case}: the write never finishes");
        }
        eprintln!("{case}: dropped {} writes", polls - 1);
        assert!(polls > 1, "premise: writes were dropped");
        wrong.check(&case, &rows(&table.provider).await, &expected);
        wrong.check(
            &format!("{case}, reopened"),
            &storage.reopened_rows(&table).await,
            &expected,
        );
    }
    wrong.none();
}

/// A dropped write that replaced inline rows leaves none of them behind for
/// the flushes that follow to write to files again.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn flushes_after_a_dropped_write_store_each_replaced_row_once() {
    let mut wrong = Wrong::default();
    for metastore in METASTORES {
        let storage = Storage::new(metastore).await;
        let table = storage.table("t").await;
        store_before(&table.provider, Stored::Inline).await;
        drop_write_at(&table.provider, &keys(0..5, 2), Dropped::AfterCommit).await;
        let mut expected = keys(0..5, 2);
        for later in 100..104 {
            write(&table.provider, &[(later, 4)])
                .await
                .expect("a later write");
            expected.push((later, 4));
            table
                .provider
                .checkpoint_inlined_data()
                .await
                .expect("flush");
            wrong.check(
                &format!("{metastore:?}, flushed after key {later}"),
                &rows(&table.provider).await,
                &expected,
            );
        }
        wrong.check(
            &format!("{metastore:?}, reopened"),
            &storage.reopened_rows(&table).await,
            &expected,
        );
    }
    wrong.none();
}

/// A write dropped before its commit may start stores nothing, and one dropped
/// after stores all its rows, with no retry and no later write to show them.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_dropped_write_stores_all_of_its_rows_or_none() {
    let mut wrong = Wrong::default();
    for metastore in METASTORES {
        for stored in STORED {
            for at in [
                Dropped::BeforeCommit,
                Dropped::AfterCommit,
                Dropped::BeforeAcknowledgement,
                Dropped::DuringPublish,
            ] {
                let case = format!("{metastore:?}, {stored:?}, dropped {at:?}");
                let storage = Storage::new(metastore).await;
                let table = storage.table("t").await;
                store_before(&table.provider, stored).await;
                let before = rows(&table.provider).await;
                let resume =
                    drop_at(&table.provider, write(&table.provider, &keys(0..10, 2)), at).await;
                // What a reload of the table waits for before it opens another.
                let running = table.provider.admitted_writes_running() > 0;
                if running != (at != Dropped::BeforeCommit) {
                    wrong
                        .0
                        .push(format!("{case}: admitted and running: {running}"));
                }
                resume.notify_one();
                writes_ended(&table.provider).await;
                let expected = if at == Dropped::BeforeCommit {
                    before
                } else {
                    keys(0..10, 2)
                };
                if let Err(error) = table.provider.ensure_publication_outcome_known() {
                    wrong.0.push(format!("{case}: {error}"));
                    continue;
                }
                wrong.check(&case, &rows(&table.provider).await, &expected);
                wrong.check(
                    &format!("{case}, reopened"),
                    &storage.reopened_rows(&table).await,
                    &expected,
                );
            }
        }
    }
    wrong.none();
}

/// A small write that goes to data files, dropped with its files written and
/// nothing handed to the catalog, stores nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_write_to_files_dropped_before_its_commit_stores_nothing() {
    let mut wrong = Wrong::default();
    for metastore in METASTORES {
        let storage = Storage::new(metastore).await;
        let table = storage.empty_table("t", 1).await;
        write(&table.provider, &[FIRST_ROW])
            .await
            .expect("first row");
        let sent = write(&table.provider, &keys(0..10, 2));
        drop_at(&table.provider, sent, Dropped::BeforeCommit)
            .await
            .notify_one();
        writes_ended(&table.provider).await;
        let case = format!("{metastore:?}");
        wrong.check(&case, &rows(&table.provider).await, &Rows::new());
        wrong.check(
            &format!("{case}, reopened"),
            &storage.reopened_rows(&table).await,
            &Rows::new(),
        );
    }
    wrong.none();
}

/// While one client's dropped write is still between its commit and its
/// publish, another client writes some of its keys to the same table, and a
/// third writes the same keys to another table of the catalog.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_dropped_write_leaves_the_writes_beside_it_exact() {
    let mut wrong = Wrong::default();
    for metastore in METASTORES {
        for at in AFTER_COMMIT {
            let case = format!("{metastore:?}, dropped {at:?}");
            let storage = Storage::new(metastore).await;
            let (table, other) = (storage.table("t").await, storage.table("other").await);
            store_before(&table.provider, Stored::Inline).await;
            store_before(&other.provider, Stored::Files).await;

            let resume =
                drop_at(&table.provider, write(&table.provider, &keys(0..10, 2)), at).await;
            let beside = tokio::spawn(write(&table.provider, &keys(5..15, 3)));
            // The other table does not wait for the dropped write.
            tokio::time::timeout(STEP_TIMEOUT, write(&other.provider, &keys(0..10, 4)))
                .await
                .unwrap_or_else(|_| panic!("{case}: the other table waits"))
                .expect("write the other table");
            wrong.check(
                &format!("{case}, other table"),
                &rows(&other.provider).await,
                &keys(0..10, 4),
            );
            resume.notify_one();
            let beside = tokio::time::timeout(STEP_TIMEOUT, beside)
                .await
                .unwrap_or_else(|_| panic!("{case}: the write beside it never returned"))
                .expect("join");
            if let Err(error) = beside {
                wrong
                    .0
                    .push(format!("{case}: the write beside it failed: {error}"));
                continue;
            }
            let mut expected = keys(0..5, 2);
            expected.extend(keys(5..15, 3));
            wrong.check(&case, &rows(&table.provider).await, &expected);
            wrong.check(
                &format!("{case}, reopened"),
                &storage.reopened_rows(&table).await,
                &expected,
            );
            wrong.check(
                &format!("{case}, other table reopened"),
                &storage.reopened_rows(&other).await,
                &keys(0..10, 4),
            );
        }
    }
    wrong.none();
}

/// The other ways a small write reaches the inline tier: the first load of an
/// empty table, the insert of an `UPDATE`, which runs under the write lock the
/// `UPDATE` holds, and a change stream's batch.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn every_inline_write_dropped_after_its_commit_ends_published() {
    let mut wrong = Wrong::default();
    for metastore in METASTORES {
        for path in ["first load", "held write lock", "change stream"] {
            for at in [Dropped::AfterCommit, Dropped::DuringPublish] {
                let case = format!("{metastore:?}, {path}, dropped {at:?}");
                let storage = Storage::new(metastore).await;
                let table = if path == "first load" {
                    storage.empty_table("t", 16 * 1024 * 1024).await
                } else {
                    storage.table("t").await
                };
                let provider = table.provider.clone_for_write();
                let sent = keys(0..10, 2);
                let resume = match path {
                    "first load" => drop_at(&table.provider, write(&provider, &sent), at).await,
                    "held write lock" => {
                        let insert = write(&provider, &sent);
                        let update = Box::pin(async move {
                            let hold = Arc::new(provider.write_lock_arc().lock_owned().await);
                            crate::provider::write_lock_held::scope(hold, insert).await
                        });
                        drop_at(&table.provider, update, at).await
                    }
                    _ => {
                        let input = batch(&sent);
                        let apply = Box::pin(async move {
                            let input: SendableRecordBatchStream =
                                Box::pin(RecordBatchStreamAdapter::new(
                                    schema(),
                                    futures::stream::iter([Ok(input)]),
                                ));
                            provider
                                .write_cdc_append_stream(input, &SessionContext::new().task_ctx())
                                .await
                                .map(|_| ())
                        });
                        drop_at(&table.provider, apply, at).await
                    }
                };
                let free = table.provider.write_lock_arc().try_lock_owned().is_ok();
                if free {
                    wrong.0.push(format!(
                        "{case}: the write lock is free before the rows are visible"
                    ));
                }
                resume.notify_one();
                writes_ended(&table.provider).await;
                wrong.check(
                    &format!("{case}, before the retry"),
                    &rows(&table.provider).await,
                    &sent,
                );
                if let Err(error) = write(&table.provider, &keys(0..10, 3)).await {
                    wrong.0.push(format!("{case}: the retry failed: {error}"));
                    continue;
                }
                wrong.check(&case, &rows(&table.provider).await, &keys(0..10, 3));
                wrong.check(
                    &format!("{case}, reopened"),
                    &storage.reopened_rows(&table).await,
                    &keys(0..10, 3),
                );
            }
        }
    }
    wrong.none();
}

/// A change batch that writes `first`, then waits for the returned notify
/// before it writes `second` and commits both as one record. Returns once
/// `first` is written.
async fn start_change_batch(
    table: &CayenneTableProvider,
    first: Rows,
    second: Rows,
) -> (tokio::task::JoinHandle<()>, Arc<Notify>) {
    let (first_written, go_on) = (Arc::new(Notify::new()), Arc::new(Notify::new()));
    let batch = tokio::spawn({
        let provider = table.clone_for_write();
        let (first_written, go_on) = (Arc::clone(&first_written), Arc::clone(&go_on));
        async move {
            let ((), after) = crate::catalog::with_same_record_commits(async {
                write(&provider, &first).await.expect("first write");
                first_written.notify_one();
                go_on.notified().await;
                write(&provider, &second).await.expect("second write");
            })
            .await;
            after
                .commit_pending_for(provider.catalog().as_ref(), provider.table_id())
                .await
                .expect("commit the batch");
            after.run().await;
        }
    });
    tokio::time::timeout(STEP_TIMEOUT, first_written.notified())
        .await
        .expect("premise: the batch writes the table");
    (batch, go_on)
}

/// A change batch that has written the table once and will write it again
/// needs the write lock back. A client's write that took the lock in between
/// waits for the batch, and once it is dropped the batch finishes.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_dropped_write_waiting_for_a_change_batch_lets_the_batch_finish() {
    let mut wrong = Wrong::default();
    for metastore in METASTORES {
        let case = format!("{metastore:?}");
        let storage = Storage::new(metastore).await;
        let table = storage.table("t").await;
        let (batch, go_on) =
            start_change_batch(&table.provider, keys(0..5, 1), keys(5..10, 1)).await;
        let provider = table.provider.clone_for_write();
        let mut client = Box::pin(async move {
            let hold = Arc::new(provider.write_lock_arc().lock_owned().await);
            let insert = write(&provider, &keys(20..30, 1));
            crate::provider::write_lock_held::scope(hold, insert).await
        });
        let waited = tokio::time::timeout(Duration::from_millis(500), &mut client).await;
        assert!(waited.is_err(), "premise: the client's write waits");
        assert!(
            table.provider.write_lock_arc().try_lock_owned().is_err(),
            "premise: it holds the write lock"
        );
        drop(client);
        go_on.notify_one();
        if tokio::time::timeout(STEP_TIMEOUT, batch).await.is_err() {
            wrong.0.push(format!("{case}: the batch never finished"));
            continue;
        }
        wrong.check(&case, &rows(&table.provider).await, &keys(0..10, 1));
        wrong.check(
            &format!("{case}, reopened"),
            &storage.reopened_rows(&table).await,
            &keys(0..10, 1),
        );
    }
    wrong.none();
}

/// An `UPDATE` of a table without a primary key deletes the rows it matched
/// and then inserts their replacements. Dropped while it waits for a change
/// batch, it has done neither.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_dropped_update_waiting_for_a_change_batch_changes_nothing() {
    let mut wrong = Wrong::default();
    for (metastore, stored) in METASTORES
        .into_iter()
        .flat_map(|metastore| [(metastore, Stored::Inline), (metastore, Stored::Files)])
    {
        let case = format!("{metastore:?}, {stored:?}");
        let storage = Storage::new(metastore).await;
        let table = storage.create("t", 16 * 1024 * 1024, false).await;
        store_before(&table.provider, stored).await;
        let (batch, go_on) =
            start_change_batch(&table.provider, keys(10..15, 1), keys(15..20, 1)).await;
        let provider = table.provider.clone_for_write();
        let mut update = Box::pin(async move {
            let ctx = SessionContext::new();
            let plan = provider
                .update(
                    &ctx.state(),
                    vec![("value".to_string(), lit(2_i64))],
                    vec![col("id").lt(lit(3_i64))],
                )
                .await?;
            collect(plan, ctx.task_ctx()).await
        });
        let waited = tokio::time::timeout(Duration::from_millis(500), &mut update).await;
        assert!(waited.is_err(), "premise: the update waits");
        assert!(
            table.provider.write_lock_arc().try_lock_owned().is_ok(),
            "premise: it leaves the write lock to the batch"
        );
        drop(update);
        go_on.notify_one();
        if tokio::time::timeout(STEP_TIMEOUT, batch).await.is_err() {
            wrong.0.push(format!("{case}: the batch never finished"));
            continue;
        }
        let mut expected = keys(0..5, 1);
        expected.extend(keys(10..20, 1));
        wrong.check(&case, &rows(&table.provider).await, &expected);
        wrong.check(
            &format!("{case}, reopened"),
            &storage.reopened_rows(&table).await,
            &expected,
        );
    }
    wrong.none();
}

/// A write that waited for a change batch which then stopped without
/// publishing is refused: it cannot tell which keys the batch stored.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_write_that_waited_for_an_abandoned_change_batch_is_refused() {
    let mut wrong = Wrong::default();
    for metastore in METASTORES {
        let case = format!("{metastore:?}");
        let storage = Storage::new(metastore).await;
        let table = storage.table("t").await;
        let (batch, _go_on) =
            start_change_batch(&table.provider, keys(0..5, 1), keys(5..10, 1)).await;
        let provider = table.provider.clone_for_write();
        let mut client = Box::pin(async move {
            let hold = Arc::new(provider.write_lock_arc().lock_owned().await);
            let insert = write(&provider, &keys(0..5, 2));
            crate::provider::write_lock_held::scope(hold, insert).await
        });
        let waited = tokio::time::timeout(Duration::from_millis(500), &mut client).await;
        assert!(waited.is_err(), "premise: the write waits");
        batch.abort();
        let outcome = tokio::time::timeout(STEP_TIMEOUT, client)
            .await
            .unwrap_or_else(|_| panic!("{case}: the write never returned"));
        if !outcome
            .as_ref()
            .is_err_and(|error| error.to_string().contains("could not confirm"))
        {
            wrong.0.push(format!("{case}: not refused: {outcome:?}"));
        }
        // SQLite commits each change of the batch as it is made. The
        // object-native catalog buffers them, and the table's next record, if
        // there is one, carries them all.
        let reopened = storage.reopened_rows(&table).await;
        if metastore == Metastore::Sqlite || !reopened.is_empty() {
            wrong.check(&format!("{case}, reopened"), &reopened, &keys(0..5, 1));
        }
    }
    wrong.none();
}

/// A bake dropped while it commits the inline entries without their deleted rows
/// leaves the table taking writes, with each row as it was.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_bake_dropped_after_it_settled_the_inline_rows_leaves_the_table_writable() {
    let mut wrong = Wrong::default();
    for metastore in METASTORES {
        let case = format!("{metastore:?}");
        let storage = Storage::new(metastore).await;
        let table = storage.table("t").await;
        write(&table.provider, &keys(0..5, 1))
            .await
            .expect("store the rows");
        let deleted = table
            .provider
            .delete_from_cdc_fast(&[datafusion_expr::col("id").in_list(vec![lit(0_i64)], false)])
            .await
            .expect("delete a row");
        assert!(deleted.is_some(), "premise: a key delete");

        let baking = table.provider.clone_for_write();
        let settle = Box::pin(async move { baking.drop_hidden_inline_rows().await });
        let resume = drop_at(&table.provider, settle, Dropped::AfterCommit).await;
        let mut quiesced = Box::pin(table.provider.quiesce());
        if tokio::time::timeout(Duration::from_millis(200), &mut quiesced)
            .await
            .is_ok()
        {
            wrong.0.push(format!(
                "{case}: the close of maintenance did not wait for the bake's commit"
            ));
        }
        resume.notify_one();
        if !wrong.0.is_empty() {
            break;
        }
        tokio::time::timeout(STEP_TIMEOUT, quiesced)
            .await
            .expect("the close ends once the commit has");
        writes_ended(&table.provider).await;

        if let Err(error) = write(&table.provider, &keys(5..10, 2)).await {
            wrong
                .0
                .push(format!("{case}: the next write failed: {error}"));
        }
        let expected: Rows = keys(1..5, 1).into_iter().chain(keys(5..10, 2)).collect();
        wrong.check(&case, &rows(&table.provider).await, &expected);
        wrong.check(
            &format!("{case}, reopened"),
            &storage.reopened_rows(&table).await,
            &expected,
        );
    }
    wrong.none();
}
