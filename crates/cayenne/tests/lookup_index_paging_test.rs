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

//! Secondary indexes whose runs are paged to disk. Answers are checked against
//! an ordered map the writes also go to, and the index against the data files.

#![allow(clippy::expect_used, clippy::unwrap_used)]

use crate::common;

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

use arrow::array::{AsArray, Int64Array, RecordBatch};
use arrow::datatypes::{DataType, Field, Int64Type, Schema};
use cayenne::CayenneTableProvider;
use cayenne::lookup_index::{IndexPaging, IndexPersistence};
use cayenne::metadata::{DeletionMode, IndexRunRecord, VortexConfig};
use common::lookup_index::{
    TableSpec, counters, file_mode_config, insert, open_table, poll_until, query, runtime_with_pool,
};
use datafusion::execution::runtime_env::RuntimeEnv;
use futures::stream::BoxStream;
use object_store::{
    CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore,
    PutMultipartOptions, PutOptions, PutPayload, PutResult,
};

const PAGED: IndexPersistence = IndexPersistence::Paged(IndexPaging::Always);
const MIB: usize = 1024 * 1024;
const WAIT: Duration = Duration::from_secs(60);

fn schema() -> Arc<Schema> {
    let column = |name| Field::new(name, DataType::Int64, false);
    Arc::new(Schema::new(vec![
        column("id"),
        column("tenant"),
        column("payload"),
    ]))
}

/// The expected rows: a payload by id. The tenant is a function of the id.
type Model = BTreeMap<i64, i64>;

fn tenant(id: i64) -> i64 {
    id.rem_euclid(97)
}

fn batch(rows: &Model) -> RecordBatch {
    let column = |values: Vec<i64>| Arc::new(Int64Array::from(values)) as _;
    RecordBatch::try_new(
        schema(),
        vec![
            column(rows.keys().copied().collect()),
            column(rows.keys().map(|id| tenant(*id)).collect()),
            column(rows.values().copied().collect()),
        ],
    )
    .expect("batch")
}

async fn open(
    fixture: &common::TestFixture,
    env: &Arc<RuntimeEnv>,
    name: &str,
    persistence: IndexPersistence,
) -> Arc<CayenneTableProvider> {
    let spec = TableSpec::new(name, schema(), &[&["id"], &["tenant"]])
        .upsert_key("id")
        .persistence(persistence);
    open_table(fixture, Arc::clone(env), spec).await
}

/// [`open`] with paged runs, for a table whose upserts look keys up in the
/// index: one that deletes by position does not.
async fn open_keyed(
    fixture: &common::TestFixture,
    env: &Arc<RuntimeEnv>,
    name: &str,
) -> Arc<CayenneTableProvider> {
    let config = VortexConfig {
        deletion_mode: DeletionMode::Key,
        ..file_mode_config()
    };
    let spec = TableSpec::new(name, schema(), &[&["id"], &["tenant"]])
        .config(config)
        .upsert_key("id")
        .persistence(PAGED);
    open_table(fixture, Arc::clone(env), spec).await
}

async fn upsert(table: &Arc<CayenneTableProvider>, name: &str, model: &mut Model, rows: Model) {
    insert(table, name, batch(&rows)).await;
    model.extend(rows);
}

async fn pairs(table: &Arc<CayenneTableProvider>, name: &str, filter: &str) -> Vec<(i64, i64)> {
    let sql = format!("SELECT id, payload FROM {name} WHERE {filter} ORDER BY id");
    let mut found = Vec::new();
    for batch in query(table, name, &sql).await {
        let column = |at: usize| {
            batch
                .column(at)
                .as_primitive::<Int64Type>()
                .values()
                .to_vec()
        };
        found.extend(column(0).into_iter().zip(column(1)));
    }
    found
}

/// Checks a scan, lookups by each key, and an absent key against `model`.
async fn assert_model(table: &Arc<CayenneTableProvider>, name: &str, model: &Model) {
    let all: Vec<_> = model.iter().map(|(id, payload)| (*id, *payload)).collect();
    assert_eq!(pairs(table, name, "true").await, all, "'{name}': scan");
    for id in model.keys().copied().step_by(model.len() / 7 + 1) {
        assert_eq!(
            pairs(table, name, &format!("id = {id}")).await,
            [(id, model[&id])],
            "'{name}': id {id}"
        );
    }
    assert_eq!(pairs(table, name, "id = -5").await, [], "'{name}': absent");
    for wanted in [0, 41] {
        let expected: Vec<_> = (all.iter().copied())
            .filter(|(id, _)| tenant(*id) == wanted)
            .collect();
        assert_eq!(
            pairs(table, name, &format!("tenant = {wanted}")).await,
            expected,
            "'{name}': tenant {wanted}"
        );
    }
}

fn files(dir: &Path, extension: &str) -> Vec<PathBuf> {
    let mut found = Vec::new();
    for entry in std::fs::read_dir(dir).into_iter().flatten().flatten() {
        let path = entry.path();
        if path.is_dir() {
            found.extend(files(&path, extension));
        } else if path.extension().is_some_and(|found| found == extension) {
            found.push(path);
        }
    }
    found
}

async fn registered(fixture: &common::TestFixture, name: &str) -> Vec<IndexRunRecord> {
    let table = fixture.catalog.get_table(name).await.expect("table");
    (fixture.catalog.list_index_runs(&table.table_id).await).expect("runs")
}

/// Waits until every run of `name` is paged: each registered run is a paged
/// one, for both keys, and the index covers every file.
async fn all_paged(fixture: &common::TestFixture, table: &Arc<CayenneTableProvider>, name: &str) {
    poll_until(
        WAIT,
        Duration::from_millis(50),
        async || {
            table.catch_up_lookup_index().await;
            let runs = registered(fixture, name).await;
            let keys: std::collections::HashSet<_> = runs.iter().map(|r| &r.index_key).collect();
            let paged = keys.len() == 2 && keys.iter().all(|key| key.ends_with("-paged"));
            let index = (table.verify_lookup_index_against_read_back().await).expect("verify");
            assert!(index.agrees(), "{index:?}");
            if paged && index.uncovered_files == 0 {
                Ok(())
            } else {
                Err(format!("{runs:?} {index:?}"))
            }
        },
        |state| format!("'{name}' was not paged out: {state}"),
    )
    .await;
}

async fn fixture() -> common::TestFixture {
    common::TestFixture::new(common::BackendType::Sqlite)
        .await
        .expect("fixture")
}

fn range(ids: std::ops::Range<i64>, payload: i64) -> Model {
    ids.map(|id| (id, id * 10 + payload)).collect()
}

/// Upserts, deletes, a compaction and a reopen of a table whose runs are all
/// paged leave the rows an ordered map has.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_paged_index_answers_through_writes_compaction_and_reopen() {
    let (fixture, env) = (fixture().await, Arc::new(RuntimeEnv::default()));
    let name = "paged";
    let mut model = Model::new();
    let table = open(&fixture, &env, name, PAGED).await;
    upsert(&table, name, &mut model, range(0..20_000, 0)).await;
    all_paged(&fixture, &table, name).await;
    assert_model(&table, name, &model).await;

    for round in 1..4 {
        let rows = range(round * 5_000..round * 5_000 + 6_000, round);
        upsert(&table, name, &mut model, rows).await;
        upsert(
            &table,
            name,
            &mut model,
            range(30_000 * round..30_000 * round + 3_000, round),
        )
        .await;
        assert_model(&table, name, &model).await;
        all_paged(&fixture, &table, name).await;
        assert_model(&table, name, &model).await;
    }
    query(
        &table,
        name,
        &format!("DELETE FROM {name} WHERE tenant = 41"),
    )
    .await;
    model.retain(|id, _| tenant(*id) != 41);
    assert_model(&table, name, &model).await;

    table.force_full_compaction().await.expect("compaction");
    assert_model(&table, name, &model).await;
    all_paged(&fixture, &table, name).await;
    assert_model(&table, name, &model).await;
    drop(table);

    let table = open(&fixture, &env, name, PAGED).await;
    let index = (table.verify_lookup_index_against_read_back().await).expect("verify");
    assert!(index.agrees(), "{index:?}");
    let state = (index.uncovered_files, counters(&table).builds_started);
    assert_eq!(state, (0, 0), "the paged runs were not loaded: {index:?}");
    let before = counters(&table);
    assert_eq!(pairs(&table, name, "id = 7").await, [(7, model[&7])]);
    let after = counters(&table);
    assert_eq!((after.full - before.full, after.none), (1, before.none));

    let before = table.indexed_upsert_batches();
    upsert(&table, name, &mut model, range(100..200, 9)).await;
    assert!(
        table.indexed_upsert_batches() > before,
        "the upsert did not look its keys up in the paged index"
    );
    assert_model(&table, name, &model).await;
}

/// A paged run whose file is damaged or gone answers nothing wrong: its files
/// are read in full and indexed again, and an upsert stores no second version.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_damaged_paged_run_is_replaced() {
    for gone in [false, true] {
        let (fixture, env) = (fixture().await, Arc::new(RuntimeEnv::default()));
        let name = "damaged";
        let mut model = Model::new();
        let table = open(&fixture, &env, name, PAGED).await;
        upsert(&table, name, &mut model, range(0..20_000, 0)).await;
        all_paged(&fixture, &table, name).await;
        drop(table);

        // Reopened first, so that the damage is found by a page read and not on
        // opening.
        let table = open(&fixture, &env, name, PAGED).await;
        let damaged = files(&fixture.data_path, "prun");
        assert_ne!(damaged.len(), 0);
        for path in &damaged {
            if gone {
                std::fs::remove_file(path).expect("remove");
            } else {
                let mut bytes = std::fs::read(path).expect("read");
                let pages = bytes.len() / 2;
                bytes[..pages].iter_mut().for_each(|byte| *byte ^= 0x5a);
                std::fs::write(path, bytes).expect("write");
            }
        }
        upsert(&table, name, &mut model, range(5_000..5_100, 3)).await;
        assert_model(&table, name, &model).await;
        all_paged(&fixture, &table, name).await;
        assert_model(&table, name, &model).await;
        poll_until(
            Duration::from_secs(10),
            Duration::from_millis(50),
            async || {
                let left = files(&fixture.data_path, "prun");
                if damaged.iter().any(|path| left.contains(path)) {
                    return Err((left, registered(&fixture, name).await));
                }
                Ok(())
            },
            |left| format!("damaged files stay behind (gone: {gone}): {damaged:?} {left:?}"),
        )
        .await;
    }
}

/// Opening a paged table without paging removes the paged runs and indexes the
/// files again, and paging can be turned back on.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn paging_can_be_turned_off_and_on_again() {
    let (fixture, env) = (fixture().await, Arc::new(RuntimeEnv::default()));
    let name = "switched";
    let mut model = Model::new();
    let table = open(&fixture, &env, name, IndexPersistence::Enabled).await;
    upsert(&table, name, &mut model, range(0..20_000, 0)).await;
    drop(table);
    for round in 1..3 {
        let table = open(&fixture, &env, name, PAGED).await;
        assert_model(&table, name, &model).await;
        upsert(&table, name, &mut model, range(9_000..9_500, round)).await;
        all_paged(&fixture, &table, name).await;
        assert_model(&table, name, &model).await;
        drop(table);

        let table = open(&fixture, &env, name, IndexPersistence::Enabled).await;
        assert_model(&table, name, &model).await;
        upsert(&table, name, &mut model, range(9_400..9_900, round + 10)).await;
        assert_model(&table, name, &model).await;
        poll_until(
            WAIT,
            Duration::from_millis(50),
            async || match files(&fixture.data_path, "prun") {
                left if left.is_empty() => Ok(()),
                left => Err(left),
            },
            |left| format!("paged files were left behind: {left:?}"),
        )
        .await;
        drop(table);
    }
}

/// Two paged tables on one small memory pool, written and read at once, each
/// keep their own rows and release what they held.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn two_paged_tables_share_a_pool() {
    let fixture = fixture().await;
    let (env, pool) = runtime_with_pool(48 * MIB);
    let run = async |name: &'static str, offset: i64| {
        let mut model = Model::new();
        let table = open(&fixture, &env, name, PAGED).await;
        for round in 0..4 {
            let start = offset + round * 4_000;
            upsert(&table, name, &mut model, range(start..start + 8_000, round)).await;
            assert_model(&table, name, &model).await;
        }
        all_paged(&fixture, &table, name).await;
        assert_model(&table, name, &model).await;
    };
    tokio::join!(run("left", 0), run("right", 1_000));
    poll_until(
        WAIT,
        Duration::from_millis(50),
        async || match pool.reserved() {
            0 => Ok(()),
            held => Err(held),
        },
        |held| format!("dropped tables still hold {held} bytes"),
    )
    .await;
}

/// Lookups and upserts through two handles of one table, while its runs are
/// paged out and merged, never miss a row or store a key twice.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn readers_and_a_writer_share_a_table_while_runs_are_paged() {
    let (fixture, env) = (fixture().await, Arc::new(RuntimeEnv::default()));
    let name = "shared";
    let mut model = Model::new();
    let table = open(&fixture, &env, name, PAGED).await;
    upsert(&table, name, &mut model, range(0..10_000, 0)).await;
    let done = AtomicBool::new(false);
    let reading = async |seed: i64| {
        let other = Arc::new(table.clone_for_write_operations());
        let mut id = seed;
        while !done.load(Ordering::Acquire) {
            id = (id * 31 + 7) % 10_000;
            let found = pairs(&other, name, &format!("id = {id}")).await;
            assert_eq!(found.len(), 1, "id {id}: {found:?}");
            assert_eq!(found[0].0, id);
        }
    };
    let writing = async {
        for round in 1..13 {
            let start = round * 700;
            upsert(&table, name, &mut model, range(start..start + 900, round)).await;
        }
        all_paged(&fixture, &table, name).await;
        done.store(true, Ordering::Release);
    };
    tokio::join!(writing, reading(1), reading(5_000));
    assert_model(&table, name, &model).await;
}

/// A local store whose operations on paged run files fail from the `first` one
/// counted, for `count` of them.
#[derive(Debug)]
struct FaultyPages {
    inner: object_store::local::LocalFileSystem,
    operations: AtomicUsize,
    first: AtomicUsize,
    count: AtomicUsize,
}

impl FaultyPages {
    /// Counts from here, failing `count` operations from the `first` on.
    fn arm(&self, first: usize, count: usize) {
        self.count.store(count, Ordering::Release);
        self.first.store(first, Ordering::Release);
        self.operations.store(0, Ordering::Release);
    }

    fn check(&self, path: &object_store::path::Path) -> object_store::Result<()> {
        if path.extension() != Some("prun") {
            return Ok(());
        }
        let at = self.operations.fetch_add(1, Ordering::AcqRel);
        let first = self.first.load(Ordering::Acquire);
        if at < first || at - first >= self.count.load(Ordering::Acquire) {
            return Ok(());
        }
        Err(object_store::Error::Generic {
            store: "faulty pages",
            source: format!("injected failure of operation {at}").into(),
        })
    }
}

impl std::fmt::Display for FaultyPages {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("FaultyPages")
    }
}

#[async_trait::async_trait]
impl ObjectStore for FaultyPages {
    async fn put_opts(
        &self,
        location: &object_store::path::Path,
        payload: PutPayload,
        opts: PutOptions,
    ) -> object_store::Result<PutResult> {
        self.check(location)?;
        self.inner.put_opts(location, payload, opts).await
    }

    async fn put_multipart_opts(
        &self,
        location: &object_store::path::Path,
        opts: PutMultipartOptions,
    ) -> object_store::Result<Box<dyn MultipartUpload>> {
        self.check(location)?;
        self.inner.put_multipart_opts(location, opts).await
    }

    async fn get_opts(
        &self,
        location: &object_store::path::Path,
        options: GetOptions,
    ) -> object_store::Result<GetResult> {
        self.check(location)?;
        self.inner.get_opts(location, options).await
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, object_store::Result<object_store::path::Path>>,
    ) -> BoxStream<'static, object_store::Result<object_store::path::Path>> {
        self.inner.delete_stream(locations)
    }

    fn list(
        &self,
        prefix: Option<&object_store::path::Path>,
    ) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        self.inner.list(prefix)
    }

    async fn list_with_delimiter(
        &self,
        prefix: Option<&object_store::path::Path>,
    ) -> object_store::Result<ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(
        &self,
        from: &object_store::path::Path,
        to: &object_store::path::Path,
        options: CopyOptions,
    ) -> object_store::Result<()> {
        self.inner.copy_opts(from, to, options).await
    }
}

fn faulty() -> (Arc<RuntimeEnv>, Arc<FaultyPages>) {
    let store = Arc::new(FaultyPages {
        inner: object_store::local::LocalFileSystem::new(),
        operations: AtomicUsize::new(0),
        first: AtomicUsize::new(usize::MAX),
        count: AtomicUsize::new(0),
    });
    let env = Arc::new(RuntimeEnv::default());
    env.register_object_store(
        &url::Url::parse("file:///").expect("file URL"),
        Arc::clone(&store) as Arc<dyn ObjectStore>,
    );
    (env, store)
}

/// Whichever read of a paged run fails, once or from then on, during an upsert
/// and the lookups after it, no row is missed and no key is stored twice.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_failure_of_any_page_read_changes_no_answer() {
    let (fixture, name) = (fixture().await, "page_faults");
    let mut model = Model::new();
    let table = open_keyed(&fixture, &Arc::default(), name).await;
    upsert(&table, name, &mut model, range(0..20_000, 0)).await;
    all_paged(&fixture, &table, name).await;
    drop(table);

    for count in [1, usize::MAX] {
        for first in 0.. {
            assert!(first < 64, "the faults never ran out");
            // Opened again for a cache without pages.
            let (env, store) = faulty();
            let table = open_keyed(&fixture, &env, name).await;
            store.arm(first, count);
            let round = i64::try_from(first).expect("small");
            let rows = range(round * 100..round * 100 + 50, round + 1);
            upsert(&table, name, &mut model, rows).await;
            for id in [3, 9_999, 19_999, 77_777] {
                let expected: Vec<_> = model.get(&id).map(|p| (id, *p)).into_iter().collect();
                assert_eq!(pairs(&table, name, &format!("id = {id}")).await, expected);
            }
            let reached = store.operations.load(Ordering::Acquire);
            store.arm(usize::MAX, 0);
            assert_model(&table, name, &model).await;
            let refused = counters(&table).upserts_refused;
            assert_eq!(refused, 0, "a failed read is no lack of memory");
            if reached <= first {
                assert!(first > 0, "no page was read");
                assert!(table.indexed_upsert_batches() > 0);
                break;
            }
        }
    }
}

/// Wherever paging out stops for good, a reopen finds a complete index and
/// pages it out, and leaves no file that is not registered.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn paging_out_may_stop_at_any_step() {
    for first in 0.. {
        assert!(first < 64, "the faults never ran out");
        let (fixture, name) = (fixture().await, "stopped");
        let (env, store) = faulty();
        let mut model = Model::new();
        let table = open(&fixture, &env, name, PAGED).await;
        store.arm(first, usize::MAX);
        upsert(&table, name, &mut model, range(0..6_000, 0)).await;
        assert_model(&table, name, &model).await;
        for _ in 0..40 {
            table.catch_up_lookup_index().await;
            tokio::time::sleep(Duration::from_millis(25)).await;
            if store.operations.load(Ordering::Acquire) > first {
                break;
            }
        }
        let reached = store.operations.load(Ordering::Acquire);
        assert_model(&table, name, &model).await;
        drop(table);
        let table = open(&fixture, &Arc::default(), name, PAGED).await;
        assert_model(&table, name, &model).await;
        upsert(&table, name, &mut model, range(500..700, 1)).await;
        assert_model(&table, name, &model).await;
        all_paged(&fixture, &table, name).await;
        assert_model(&table, name, &model).await;
        drop(table);
        let table = open(&fixture, &Arc::default(), name, PAGED).await;
        assert_eq!(
            files(&fixture.data_path, "prun").len(),
            registered(&fixture, name).await.len()
        );
        assert_model(&table, name, &model).await;
        if reached <= first {
            assert!(first > 0, "nothing was paged out");
            break;
        }
    }
}

/// A stop between publishing a paged run and removing the resident one it was
/// written from leaves both registered. The rows are then indexed once.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_run_registered_both_paged_and_resident_counts_once() {
    let (fixture, name) = (fixture().await, "both");
    let mut model = Model::new();
    let table = open(&fixture, &Arc::default(), name, IndexPersistence::Enabled).await;
    upsert(&table, name, &mut model, range(0..20_000, 0)).await;
    drop(table.persist_lookup_index_for_snapshot().await);
    let resident = registered(&fixture, name).await;
    let kept: Vec<_> = (files(&fixture.data_path, "run").into_iter())
        .map(|path| (std::fs::read(&path).expect("read"), path))
        .collect();
    assert_eq!((resident.len(), kept.len()), (2, 2));
    drop(table);

    let table = open(&fixture, &Arc::default(), name, PAGED).await;
    all_paged(&fixture, &table, name).await;
    drop(table);
    for (bytes, path) in kept {
        std::fs::create_dir_all(path.parent().expect("directory")).expect("create");
        std::fs::write(path, bytes).expect("write");
    }
    for record in &resident {
        (fixture.catalog.register_index_run(record).await).expect("register");
    }
    let table = open(&fixture, &Arc::default(), name, PAGED).await;
    let index = (table.verify_lookup_index_against_read_back().await).expect("verify");
    assert!(index.agrees() && index.uncovered_files == 0, "{index:?}");
    assert_eq!(counters(&table).builds_started, 0);
    assert_model(&table, name, &model).await;
    upsert(&table, name, &mut model, range(400..500, 1)).await;
    all_paged(&fixture, &table, name).await;
    assert_model(&table, name, &model).await;
}
