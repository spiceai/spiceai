/*
Copyright 2026 The Spice.ai OSS Authors
Licensed under the Apache License, Version 2.0 (the "License");
You may obtain a copy of the License at

     https://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

//! A page-out taken step by step, with the other changes to an index and its
//! files placed between the steps.

use arrow::array::{RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema};
use datafusion::datasource::listing::ListingTableUrl;
use datafusion::execution::memory_pool::{GreedyMemoryPool, MemoryPool};
use futures::{FutureExt, TryStreamExt};
use object_store::local::LocalFileSystem;
use object_store::throttle::{ThrottleConfig, ThrottledStore};
use vortex_datafusion::VortexWriteObserver;

use super::super::{FileSetVersion, KeySpec, PersistedTable, store_url};
use super::*;
use crate::CayenneCatalog;
use crate::catalog::{DataWriteGate, MetadataCatalog};
use crate::dataset_storage::DatasetStorage;
use crate::metadata::CreateTableOptions;

const POOL: usize = 64 << 20;

/// Rows of a run of more than 1 MiB.
const LARGE: usize = 120_000;
const FILE: &str = "table/snapshot/a.vortex";
const FILES: [&str; 4] = [
    FILE,
    "table/snapshot/b.vortex",
    "table/snapshot/c.vortex",
    "table/snapshot/d.vortex",
];

fn schema(service: DataType) -> Schema {
    Schema::new(vec![Field::new("service", service, false)])
}

struct Fixture {
    _directory: tempfile::TempDir,
    pool: Arc<dyn MemoryPool>,
    store: Arc<dyn ObjectStore>,
    catalog: Arc<CayenneCatalog>,
    table_id: String,
    files: std::path::PathBuf,
    state: Arc<LookupIndexState>,
}

impl Fixture {
    /// An index with one settled run over [`FILE`], too small to be paged out
    /// unless a test does it.
    async fn new(name: &str) -> Self {
        Self::on_pool(name, POOL).await
    }

    async fn on_pool(name: &str, bytes: usize) -> Self {
        Self::sharing(name, Arc::new(GreedyMemoryPool::new(bytes))).await
    }

    async fn sharing(name: &str, pool: Arc<dyn MemoryPool>) -> Self {
        let directory = tempfile::tempdir().expect("directory");
        let database = format!("sqlite://{}/catalog.db", directory.path().display());
        let catalog = Arc::new(CayenneCatalog::new(database).expect("catalog"));
        catalog.init().await.expect("init");
        let table = CreateTableOptions {
            table_name: name.to_string(),
            schema: Arc::new(schema(DataType::Utf8)),
            primary_key: Vec::new(),
            on_conflict: None,
            base_path: directory.path().display().to_string(),
            partition_column: None,
            vortex_config: crate::metadata::VortexConfig::default(),
        };
        let table_id = catalog.create_table(table).await.expect("table");
        let files = directory.path().join("files");
        std::fs::create_dir(&files).expect("files");
        let store: Arc<dyn ObjectStore> = Arc::new(LocalFileSystem::new());
        let state = Self::open(name, &files, &pool, &catalog, &table_id).await;
        let fixture = Self {
            _directory: directory,
            pool,
            store,
            catalog,
            table_id,
            files,
            state,
        };
        fixture.write(FILE, "s").await;
        fixture.reconcile(1, &[FILE]);
        fixture.synced().await;
        fixture
    }

    /// The index of the table as a provider opens it.
    async fn open(
        name: &str,
        files: &std::path::Path,
        pool: &Arc<dyn MemoryPool>,
        catalog: &Arc<CayenneCatalog>,
        table_id: &str,
    ) -> Arc<LookupIndexState> {
        let location = format!("file://{}/", files.display());
        let store = Arc::new(LocalFileSystem::new());
        Self::open_at(name, &location, store, pool, catalog, table_id).await
    }

    async fn open_at(
        name: &str,
        location: &str,
        store: Arc<dyn ObjectStore>,
        pool: &Arc<dyn MemoryPool>,
        catalog: &Arc<CayenneCatalog>,
        table_id: &str,
    ) -> Arc<LookupIndexState> {
        let state = LookupIndexState::new(
            name,
            vec![KeySpec::new(vec!["service".to_string()]).expect("columns")],
            &schema(DataType::Utf8),
            Arc::clone(pool),
            Arc::new(CayenneMemoryAccount::new(name, pool)),
            Arc::default(),
            None,
        )
        .expect("indexable")
        .expect("state");
        let location = ListingTableUrl::parse(location).expect("location");
        let scoped = location.scheme() == "cayenne";
        let storage = scoped.then(|| {
            let path = format!("file:///{}", location.prefix());
            let (id, store) = ("table", Arc::clone(&store));
            DatasetStorage::new(name, &path, id, store, DataWriteGate::open()).expect("storage")
        });
        let table = PersistedTable {
            store_url: store_url(&location, storage.as_ref()),
            catalog: Arc::clone(catalog) as Arc<dyn MetadataCatalog>,
            table_id: table_id.to_string(),
            in_flight: Arc::default(),
            writes: DataWriteGate::open(),
            paging: Some(IndexPaging::UnderPressure),
        };
        let live = FILES.map(str::to_string).to_vec();
        state
            .open_persisted_runs(store, table, &location, live, None)
            .await;
        state
    }

    /// An index of the first `count` of [`FILES`], the first in a small run and
    /// the others in runs of more than 1 MiB, all of them settled.
    async fn large(name: &str, count: usize) -> Self {
        let fixture = Self::new(name).await;
        for (file, prefix) in FILES[1..count].iter().zip(["b", "c", "d"]) {
            fixture.write_rows(file, prefix, LARGE).await;
        }
        fixture.reconcile(2, &FILES[..count]);
        fixture.synced().await;
        assert_eq!(fixture.large_runs(), count - 1);
        fixture
    }

    /// How many runs large enough to page out are in memory.
    fn large_runs(&self) -> usize {
        let runs = self.shape().index.view().run_list();
        let large = runs
            .iter()
            .filter(|run| IndexPaging::UnderPressure.takes(run));
        large.count()
    }

    /// Waits until `done`, and returns whether it was within ten seconds.
    async fn until(&self, done: impl Fn(&Self) -> bool) -> bool {
        for _ in 0..200 {
            if done(self) {
                return true;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        false
    }

    /// Publishes a run over `file`, of 5000 rows whose keys start with `prefix`.
    async fn write(&self, file: &str, prefix: &str) {
        self.write_rows(file, prefix, 5000).await;
    }

    async fn write_rows(&self, file: &str, prefix: &str, rows: usize) {
        let observer = self.state.write_observer(false);
        let services = (0..rows).map(|row| format!("{prefix}{row}"));
        let services = StringArray::from_iter_values(services);
        let batch =
            RecordBatch::try_new(Arc::new(schema(DataType::Utf8)), vec![Arc::new(services)])
                .expect("batch");
        observer.batch_written(&Path::from(file), 0, &batch);
        self.state.finish_write(&observer, None).await;
    }

    /// Reconciles version `version` of the table's files, which are `files`.
    fn reconcile(&self, version: u64, files: &[&str]) {
        let version = FileSetVersion {
            protected: version,
            ..FileSetVersion::default()
        };
        (self.state).reconcile("snapshot", version, files.iter().copied());
    }

    /// An index of [`FILES`], each in a paged run of its own.
    async fn paged(name: &str) -> Self {
        Self::paged_sharing(name, Arc::new(GreedyMemoryPool::new(POOL))).await
    }

    async fn paged_sharing(name: &str, pool: Arc<dyn MemoryPool>) -> Self {
        let fixture = Self::sharing(name, pool).await;
        for (file, prefix) in FILES[1..].iter().zip(["b", "c", "d"]) {
            fixture.write(file, prefix).await;
        }
        fixture.reconcile(2, &FILES);
        fixture.synced().await;
        let shape = fixture.shape();
        let runs: Vec<_> = shape.index.view().settled_runs().cloned().collect();
        assert_eq!(runs.len(), 4);
        for run in runs {
            let paged = (fixture.state)
                .page_out(&fixture.persisted(), &shape, run)
                .await;
            assert_eq!(paged, Ok(true));
        }
        fixture.synced().await;
        fixture
    }

    fn paged_runs(&self) -> Vec<Arc<PagedRun>> {
        self.shape().index.view().paged_runs().cloned().collect()
    }

    fn root(&self) -> Path {
        Path::from_absolute_path(&self.files).expect("a path")
    }

    fn persisted(&self) -> Arc<PersistedRuns> {
        Arc::clone(self.state.persisted_runs.get().expect("persisted"))
    }

    fn shape(&self) -> Arc<Shape> {
        Arc::clone(&self.state.shapes.load()[0])
    }

    /// Writes the paged form of the settled run, which is not registered yet.
    async fn written(&self) -> (Arc<Shape>, Arc<IndexRun>, Written) {
        let shape = self.shape();
        let view = shape.index.view();
        let run = Arc::clone(view.settled_runs().next().expect("a settled run"));
        let (source, index) = (Arc::clone(&run), shape.persisted_key());
        let written = self
            .state
            .write_paged_run(&self.persisted(), &shape, run.heap_bytes(), 0, move |out| {
                (source.write_paged(index, out)).map_err(|error| error.to_string())
            })
            .await
            .expect("write");
        (shape, run, written)
    }

    /// Waits for every sync scheduled so far.
    async fn synced(&self) {
        let persisted = self.persisted();
        for _ in 0..1000 {
            if !persisted.syncing.load(Ordering::Acquire) && persisted.pending.lock().is_none() {
                return;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        panic!("the syncs did not finish");
    }

    /// Waits for the background merging and paging, and for the syncs after it.
    async fn settled(&self) {
        let idle = |fixture: &Self| !fixture.state.merging.load(Ordering::Acquire);
        assert!(self.until(idle).await);
        self.synced().await;
    }

    /// The name of each registered run.
    async fn names(&self) -> HashSet<String> {
        let registered = self.catalog.list_index_runs(&self.table_id).await;
        let registered = registered.expect("list");
        registered.into_iter().map(|run| run.run_name).collect()
    }

    /// The extension of each registered run, and of each stored one.
    async fn runs(&self) -> (Vec<String>, Vec<String>) {
        let extension = |name: &str| name.rsplit('.').next().unwrap_or_default().to_string();
        let registered = self.catalog.list_index_runs(&self.table_id).await;
        let registered = registered.expect("list");
        let stored: Vec<_> =
            (self.store.list(Some(&self.root())).try_collect().await).expect("list");
        (
            (registered.iter())
                .map(|run| extension(&run.run_name))
                .collect(),
            (stored.iter())
                .map(|file| extension(file.location.as_ref()))
                .collect(),
        )
    }

    /// The rows a lookup of `service` selects, and whether they are all of them.
    async fn lookup(&self, service: &str) -> (Vec<u64>, bool) {
        self.lookup_in(&self.state.published(), service).await
    }

    async fn lookup_in(&self, index: &Arc<LookupIndexView>, service: &str) -> (Vec<u64>, bool) {
        let key = vec![datafusion_common::ScalarValue::from(service)];
        let keys = index.shapes[0].encode_keys(&[key]).expect("encodes");
        let pages = self.state.probe_pages(index, 0, &keys).await;
        let pages = pages.as_ref().map(ProbePages::pages);
        let hit = (index.probe_keys(0, &keys, None, None, pages)).expect("unbounded");
        let answer = Answer {
            index: Arc::clone(index),
            shape: 0,
            paged: hit.paged,
        };
        let rows = hit.per_file.into_values().flatten().collect();
        (rows, answer.covers(FILE))
    }
}

fn one(extension: &str) -> (Vec<String>, Vec<String>) {
    (vec![extension.to_string()], vec![extension.to_string()])
}

/// A sync of the views from before a page-out, whether it runs first or waits
/// for it, leaves the paged run registered and removes only the resident one.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_sync_queued_before_a_page_out_keeps_the_paged_run() {
    for sync_first in [false, true] {
        let fixture = Fixture::new(&format!("queued_sync_{sync_first}")).await;
        assert_eq!(fixture.runs().await, one("run"));
        let (shape, run, written) = fixture.written().await;
        let persisted = fixture.persisted();
        let before = fixture.state.published().persisted_views();

        let held = persisted.coordinator.owner.lock().await;
        let mut swap = Box::pin(fixture.state.swap_in(
            &persisted,
            &shape,
            written,
            |index, paged| index.page_out(&run, paged),
        ));
        if sync_first {
            persisted.schedule(before);
            tokio::time::sleep(Duration::from_millis(50)).await;
            assert!(swap.as_mut().now_or_never().is_none());
        } else {
            // Waits for the lock ahead of the sync.
            assert!(swap.as_mut().now_or_never().is_none());
            persisted.schedule(before);
        }
        drop(held);
        assert_eq!(swap.await, Ok(true));
        fixture.synced().await;
        assert_eq!(fixture.runs().await, one("prun"));
        assert_eq!(fixture.lookup("s1234").await, (vec![1234], true));
        assert_eq!(fixture.lookup("none").await, (vec![], true));
    }
}

/// A key whose encoding changes while its run is written keeps its new, empty
/// index, and the run written for the old one leaves nothing behind.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_key_that_changes_during_a_page_out_drops_the_paged_run() {
    let fixture = Fixture::new("changed_key").await;
    let (shape, run, written) = fixture.written().await;
    let state = &fixture.state;
    let shapes = state.shapes_for(&schema(DataType::LargeUtf8));
    state.adopt_shapes(shapes.expect("indexable"));
    let swapped = state
        .swap_in(&fixture.persisted(), &shape, written, |index, paged| {
            index.page_out(&run, paged)
        })
        .await;
    assert_eq!(swapped, Ok(false));
    fixture.synced().await;
    drop((shape, run));
    assert!(!state.published().indexes(FILE));
    let (registered, stored) = fixture.runs().await;
    assert!(!registered.contains(&"prun".to_string()), "{registered:?}");
    assert!(!stored.contains(&"prun".to_string()), "{stored:?}");
}

/// The pages of a key whose type changed go with its paged runs.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_key_that_changes_lets_go_of_its_cached_pages() {
    let fixture = Fixture::paged("changed_pages").await;
    assert_eq!(fixture.lookup("b7").await, (vec![7], true));
    assert!(fixture.state.account.index_pages().bytes() > 0);
    let shapes = fixture.state.shapes_for(&schema(DataType::LargeUtf8));
    fixture.state.adopt_shapes(shapes.expect("indexable"));
    let pages = fixture.state.account.index_pages();
    assert!(fixture.until(|_| pages.bytes() == 0).await);
}

/// A dropped table's pages, and the memory held for them, go with it, and those
/// of another table on the pool stay.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_dropped_table_lets_go_of_its_cached_pages() {
    let dropped = Fixture::paged("dropped_pages").await;
    let pool = Arc::clone(&dropped.pool);
    let kept = Fixture::paged_sharing("kept_pages_of_other", Arc::clone(&pool)).await;
    let account = Arc::new(CayenneMemoryAccount::new("other", &pool));
    let cached = || account.index_pages().bytes();
    assert_eq!(kept.lookup("b7").await, (vec![7], true));
    let of_kept = cached();
    assert_eq!(dropped.lookup("b7").await, (vec![7], true));
    assert!(of_kept > 0 && cached() > of_kept);

    drop(dropped);
    assert!(kept.until(|_| cached() == of_kept).await, "{}", cached());
    assert_eq!(kept.lookup("b7").await, (vec![7], true));
    drop(kept);
    for _ in 0..100 {
        if pool.reserved() == 0 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert_eq!((cached(), pool.reserved()), (0, 0));
}

/// Runs that leave the index, with the files they cover or because their key
/// changed, take their pages and the memory for them along, while another table
/// keeps the cache.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn runs_that_leave_take_their_cached_pages() {
    for changed in [false, true] {
        let table = Fixture::paged(&format!("leaving_{changed}")).await;
        let pool = Arc::clone(&table.pool);
        let other = Arc::new(CayenneMemoryAccount::new("other", &pool));
        assert_eq!(table.lookup("b7").await, (vec![7], true));
        assert!(other.index_pages().bytes() > 0);
        let earlier = table.state.published();
        if changed {
            let shapes = table.state.shapes_for(&schema(DataType::LargeUtf8));
            table.state.adopt_shapes(shapes.expect("indexable"));
        } else {
            table.reconcile(3, &["e.vortex"]);
        }
        // A lookup that began before they left caches their pages once more.
        assert_eq!(table.lookup_in(&earlier, "c7").await.0, vec![7]);
        drop(earlier);
        let gone = table.until(|_| other.index_pages().bytes() == 0).await;
        assert!(gone, "changed: {changed}");
        drop(table);
        let mut left = pool.reserved();
        for _ in 0..100 {
            if left == 0 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
            left = pool.reserved();
        }
        assert_eq!(left, 0, "changed: {changed}");
    }
}

/// A provider that a newer one replaced publishes and registers nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_replaced_provider_does_not_page_out() {
    let fixture = Fixture::new("replaced").await;
    let (shape, run, written) = fixture.written().await;
    let persisted = fixture.persisted();
    let newer = Arc::new(());
    *persisted.coordinator.owner.lock().await = Arc::downgrade(&newer);
    let swapped = (fixture.state)
        .swap_in(&persisted, &shape, written, |index, paged| {
            index.page_out(&run, paged)
        })
        .await;
    assert_eq!(swapped, Ok(false));
    assert_eq!(fixture.runs().await, one("run"));
    assert_eq!(fixture.lookup("s7").await, (vec![7], true));
}

/// With no memory to write a run, it stays resident and answers, nothing is
/// written, and what was reserved is returned.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_page_out_the_pool_refuses_changes_nothing() {
    let fixture = Fixture::new("refused").await;
    let queries = MemoryConsumer::new("queries").register(&fixture.pool);
    queries.grow(POOL - fixture.pool.reserved());
    let shape = fixture.shape();
    let view = shape.index.view();
    let run = Arc::clone(view.settled_runs().next().expect("a settled run"));
    let refused = (fixture.state)
        .page_out(&fixture.persisted(), &shape, run)
        .await;
    assert!(refused.is_err(), "{refused:?}");
    assert_eq!(fixture.pool.reserved(), POOL);
    assert_eq!(fixture.runs().await, one("run"));
    drop(queries);
    assert_eq!(fixture.lookup("s7").await, (vec![7], true));
}

/// Lookups and upserts of a paged run get no answer when the pool has no room
/// for its pages, rather than one that says there are no rows.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_lookup_without_room_for_pages_does_not_cover_the_file() {
    let fixture = Fixture::new("no_room").await;
    let shape = fixture.shape();
    let view = shape.index.view();
    let run = Arc::clone(view.settled_runs().next().expect("a settled run"));
    drop(view);
    let paged = (fixture.state)
        .page_out(&fixture.persisted(), &shape, run)
        .await;
    assert_eq!(paged, Ok(true));
    let queries = MemoryConsumer::new("queries").register(&fixture.pool);
    queries.grow(POOL - fixture.pool.reserved());
    assert_eq!(fixture.lookup("s7").await, (vec![], false));
    drop(queries);
    assert_eq!(fixture.lookup("s7").await, (vec![7], true));
}

/// Paging out makes room when the indexes hold all they may: the paged run is
/// admitted beside the one whose memory it gives back.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_run_is_paged_out_of_a_full_index_share() {
    let fixture = Fixture::new("full_share").await;
    let account = &fixture.state.account;
    let mut others = account.try_reserve_lookup_index(0).expect("nothing");
    let mut step = POOL;
    while step > 0 {
        if !others.try_resize(others.bytes() + step) {
            step /= 2;
        }
    }
    assert!(account.try_reserve_lookup_index(1).is_none(), "it is full");
    let before = fixture.state.run_bytes();
    let shape = fixture.shape();
    let view = shape.index.view();
    let run = Arc::clone(view.settled_runs().next().expect("a settled run"));
    drop(view);
    let paged = (fixture.state)
        .page_out(&fixture.persisted(), &shape, run)
        .await;
    assert_eq!(paged, Ok(true));
    let held = fixture.state.run_bytes();
    assert!(held < before, "{held} of {before} bytes");
    assert_eq!(
        account.snapshot().lookup_index,
        held + others.bytes(),
        "only what is held is charged"
    );
    assert_eq!(fixture.lookup("s7").await, (vec![7], true));
}

/// A large write's run can be published after a scan reconciled the file set
/// that has its file. The same set again settles it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_run_published_after_its_file_was_seen_settles() {
    let fixture = Fixture::new("late_run").await;
    let files = &FILES[..2];
    fixture.reconcile(2, files);
    fixture.write(FILES[1], "b").await;
    fixture.reconcile(2, files);
    let view = fixture.shape().index.view();
    assert_eq!((view.runs(), view.settled_runs().count()), (2, 2));
}

/// A run whose file is not visible yet does not age while the file set stays
/// the same.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn repeated_scans_do_not_retire_a_run_not_visible_yet() {
    let fixture = Fixture::new("not_visible").await;
    fixture.write(FILES[1], "b").await;
    for _ in 0..20 {
        fixture.reconcile(1, &[FILE]);
    }
    let view = fixture.shape().index.view();
    assert_eq!((view.runs(), view.settled_runs().count()), (2, 1));
}

/// A merge that finds a source damaged, cut short or gone lets go of that run alone, and
/// what is left does not wait for a lookup to find it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_merge_lets_go_of_a_source_it_cannot_read() {
    for damage in ["changed", "cut", "gone"] {
        let fixture = Fixture::paged(&format!("merge_{damage}")).await;
        let runs = fixture.paged_runs();
        let bad = &runs[2];
        let path = PagedRunFile::of(bad).expect("a file").path().clone();
        if damage == "gone" {
            fixture.store.delete(&path).await.expect("delete");
        } else if damage == "cut" {
            let nothing = object_store::PutPayload::new();
            fixture.store.put(&path, nothing).await.expect("put");
        } else {
            let bytes = fixture.store.get(&path).await.expect("get");
            let bytes = bytes.bytes().await.expect("bytes");
            let changed: Vec<u8> = bytes.iter().map(|byte| byte ^ 1).collect();
            fixture.store.put(&path, changed.into()).await.expect("put");
        }
        fixture.state.page_runs().await;
        let left = fixture.paged_runs();
        assert_eq!(left.len(), 3, "{damage}");
        assert!(left.iter().all(|run| run.id() != bad.id()));
        assert!(fixture.state.paging_failed.lock().is_none());
        assert_eq!(fixture.lookup("s7").await, (vec![7], true));
    }
}

/// Four paged runs merge into one that answers for all of them, and their files
/// and cached pages go.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn paged_runs_merge() {
    let fixture = Fixture::paged("merged").await;
    assert_eq!(fixture.lookup("b7").await, (vec![7], true));
    assert!(fixture.state.account.index_pages().bytes() > 0);
    assert!(fixture.state.page_runs().await);
    fixture.synced().await;
    assert_eq!(fixture.paged_runs().len(), 1);
    assert_eq!(fixture.state.account.index_pages().bytes(), 0);
    assert_eq!(fixture.runs().await, one("prun"));
    for (at, prefix) in ["s", "b", "c", "d"].iter().enumerate() {
        let index = fixture.state.published();
        assert!(index.indexes(FILES[at]));
        assert_eq!(fixture.lookup(&format!("{prefix}42")).await.0, [42]);
    }
}

/// A provider that a newer one replaced stops paging instead of writing files
/// only to delete them.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_replaced_provider_stops_paging() {
    let fixture = Fixture::paged("stops").await;
    assert!(fixture.state.paging_due(), "a merge is due");
    let newer = Arc::new(());
    *fixture.persisted().coordinator.owner.lock().await = Arc::downgrade(&newer);
    assert!(!fixture.state.page_runs().await);
    assert!(!fixture.state.paging_due());
    assert_eq!(fixture.paged_runs().len(), 4);
}

/// One refusal pages out half of what the runs hold, not all of it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_refusal_pages_out_half() {
    let fixture = Fixture::large("half", 4).await;
    fixture.state.report_refusal();
    fixture.state.maybe_merge();
    assert!(fixture.until(|fixture| fixture.large_runs() < 3).await);
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert_eq!((fixture.large_runs(), fixture.paged_runs().len()), (1, 2));
}

/// A table that is not used pages out when another one on its pool has no room.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_idle_table_makes_room_for_another() {
    let idle = Fixture::large("idle", 4).await;
    let resting = |idle: &Fixture| !idle.state.merging.load(Ordering::Acquire);
    assert!(idle.until(resting).await);
    let account = &idle.state.account;
    let mut others = account.try_reserve_lookup_index(0).expect("nothing");
    while !account.indexes_nearly_full() {
        assert!(others.try_resize(others.bytes() + (1 << 20)));
    }
    let name = "busy";
    let busy = Fixture::on_pool(name, POOL).await;
    let state = Fixture::open(name, &busy.files, &idle.pool, &busy.catalog, &busy.table_id).await;
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert_eq!(idle.large_runs(), 3, "nothing asked for room yet");
    state.report_refusal();
    assert!(idle.until(|idle| idle.large_runs() < 3).await);
}

/// Pages stay cached when giving them up would not make room.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pages_are_kept_when_they_are_not_enough() {
    let fixture = Fixture::paged("kept_pages").await;
    assert_eq!(fixture.lookup("b7").await, (vec![7], true));
    let account = &fixture.state.account;
    let cached = account.index_pages().bytes();
    assert!(cached > 0);
    let queries = MemoryConsumer::new("queries").register(&fixture.pool);
    queries.grow(POOL - fixture.pool.reserved());
    assert!(account.try_reserve_index_merge(24 << 20).is_none());
    assert!(!fixture.state.build_reservation().try_resize(12 << 20));
    assert_eq!(account.index_pages().bytes(), cached);
}

/// The writes that end while the last attempt waits are settled too.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_write_during_the_last_attempt_is_settled() {
    let fixture = Fixture::new("last_attempt").await;
    fixture.write_rows(FILES[1], "b", LARGE).await;
    fixture.state.report_refusal();
    let attempts = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let settle = || {
        let attempts = Arc::clone(&attempts);
        fixture.state.settle_later(move || {
            attempts.fetch_add(1, Ordering::AcqRel);
            std::future::ready(())
        });
    };
    settle();
    let made = || attempts.load(Ordering::Acquire);
    assert!(fixture.until(|_| made() == SETTLE_ATTEMPTS).await);
    settle();
    assert!(fixture.until(|_| made() > SETTLE_ATTEMPTS).await);
}

/// A table that opens with too little memory for its runs keeps them on disk,
/// and pages out what it holds.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_run_refused_at_open_stays_registered() {
    for paged in [false, true] {
        let name = format!("refused_at_open_{paged}");
        let fixture = Fixture::large(&name, 4).await;
        if paged {
            let shape = fixture.shape();
            let view = shape.index.view();
            let run = view
                .settled_runs()
                .find(|run| IndexPaging::UnderPressure.takes(run))
                .cloned();
            let run = run.expect("a large run");
            let persisted = fixture.persisted();
            let paged = fixture.state.page_out(&persisted, &shape, run);
            assert_eq!(paged.await, Ok(true));
            fixture.synced().await;
        }
        let before = fixture.runs().await.0.len();
        assert_eq!(before, 4);
        let run = fixture.state.run_bytes() / fixture.large_runs();
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(POOL));
        let account = Arc::new(CayenneMemoryAccount::new("others", &pool));
        let mut others = account.try_reserve_lookup_index(0).expect("nothing");
        while others.try_resize(others.bytes() + (64 << 10)) {}
        assert!(others.try_resize(others.bytes() - run * 3 / 2));

        let (files, catalog) = (&fixture.files, &fixture.catalog);
        let state = Fixture::open(&name, files, &pool, catalog, &fixture.table_id).await;
        let persisted = Arc::clone(state.persisted_runs.get().expect("persisted"));
        assert!(persisted.loaded.load(Ordering::Acquire), "paging {paged}");
        assert!(state.refused_runs());
        for _ in 0..40 {
            tokio::time::sleep(Duration::from_millis(50)).await;
            let runs = fixture.runs().await.0;
            assert!(runs.len() >= before, "paging {paged}: {runs:?}");
        }
        let paged_out = state.shapes.load()[0].index.view().paged_runs().count();
        assert!(paged_out > usize::from(paged), "paging {paged}");
    }
}

/// A pool too small for whole upload parts still lets a run be paged out.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_large_run_is_paged_out_of_a_small_pool() {
    let fixture = Fixture::on_pool("small_pool", 48 << 20).await;
    fixture.write_rows(FILES[1], "b", 2 * LARGE).await;
    fixture.reconcile(2, &FILES[..2]);
    let shape = fixture.shape();
    let run = shape
        .index
        .view()
        .run_list()
        .into_iter()
        .find(|run| run.len() > LARGE);
    let run = run.expect("the large run");
    assert!(run.heap_bytes() * 2 > PART_BYTES);
    let paged = fixture
        .state
        .page_out(&fixture.persisted(), &shape, run)
        .await;
    assert_eq!(paged, Ok(true));
}

/// What a process that was killed left of an upload goes at the next open.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_unfinished_upload_is_removed_at_open() {
    let name = "unfinished";
    let fixture = Fixture::paged(name).await;
    let path = PagedRunFile::of(&fixture.paged_runs()[0]).expect("a file");
    let path = std::path::PathBuf::from(format!("/{}", path.path()));
    assert!(path.exists());
    let staged = path.with_extension("prun#1");
    std::fs::write(&staged, b"part").expect("write");
    let (files, catalog) = (&fixture.files, &fixture.catalog);
    let state = Fixture::open(name, files, &fixture.pool, catalog, &fixture.table_id).await;
    assert_eq!(state.shapes.load()[0].index.view().paged_runs().count(), 4);
    assert!(!staged.exists());
    assert!(path.exists());
}

/// Opening a table in an object store deletes nothing on the local disk, where
/// its prefix may be the path of another table.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_table_in_an_object_store_removes_no_local_file() {
    let fixture = Fixture::paged("local_table").await;
    let path = PagedRunFile::of(&fixture.paged_runs()[0]).expect("a file");
    let staged = std::path::PathBuf::from(format!("/{}", path.path())).with_extension("prun#1");
    std::fs::write(&staged, b"part").expect("write");
    let location = format!("s3://bucket{}/", fixture.files.display());
    let store = Arc::new(object_store::memory::InMemory::new());
    let (pool, catalog) = (&fixture.pool, &fixture.catalog);
    let state = Fixture::open_at("remote", &location, store, pool, catalog, "remote").await;
    let persisted = state.persisted_runs.get().expect("persisted");
    assert!(persisted.loaded.load(Ordering::Acquire));
    assert!(staged.exists());
}

/// A run that memory was refused to at open goes once its data files have.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_run_refused_at_open_goes_with_its_files() {
    let name = "refused_gone";
    let fixture = Fixture::large(name, 4).await;
    assert_eq!(fixture.runs().await.0.len(), 4);
    let run = fixture.state.run_bytes() / fixture.large_runs();
    let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(POOL));
    let account = Arc::new(CayenneMemoryAccount::new("others", &pool));
    let mut others = account.try_reserve_lookup_index(0).expect("nothing");
    while others.try_resize(others.bytes() + (64 << 10)) {}
    assert!(others.try_resize(others.bytes() - run * 3 / 2));
    let (files, catalog) = (&fixture.files, &fixture.catalog);
    let state = Fixture::open(name, files, &pool, catalog, &fixture.table_id).await;
    assert!(state.refused_runs());
    let refused: HashSet<String> = (state.persisted_runs.get().expect("persisted"))
        .refused
        .lock()
        .values()
        .flat_map(|files| files.iter().cloned())
        .collect();
    let live = || {
        FILES
            .iter()
            .copied()
            .filter(|file| !refused.contains(super::file_name(file)))
    };
    assert!(!refused.is_empty() && live().count() > 0);
    let loaded = live().count();
    state.reconcile("snapshot", FileSetVersion::default(), live());
    let mut registered = fixture.runs().await.0;
    for _ in 0..100 {
        if registered.len() == loaded {
            return;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
        registered = fixture.runs().await.0;
    }
    panic!("runs of files that are gone stay registered: {registered:?}");
}

/// A run that memory was refused to at open goes with its files even when no
/// other run leaves with them and nothing else is left to sync.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_refused_run_that_leaves_alone_is_unregistered() {
    let name = "refused_alone";
    let mut fixture = Fixture::large(name, 4).await;
    let run = fixture.state.run_bytes() / fixture.large_runs();
    let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(POOL));
    let account = Arc::new(CayenneMemoryAccount::new("others", &pool));
    let mut others = account.try_reserve_lookup_index(0).expect("nothing");
    while others.try_resize(others.bytes() + (64 << 10)) {}
    assert!(others.try_resize(others.bytes() - run * 3 / 2));
    let (files, catalog) = (&fixture.files, &fixture.catalog);
    fixture.state = Fixture::open(name, files, &pool, catalog, &fixture.table_id).await;
    fixture.reconcile(1, &FILES);
    fixture.settled().await;
    let (names, refused): (HashSet<String>, HashSet<String>) =
        (fixture.persisted().refused.lock().iter())
            .map(|((_, name), files)| (name.clone(), files.iter().cloned()))
            .fold(Default::default(), |(mut names, mut all), (name, files)| {
                names.insert(name);
                all.extend(files);
                (names, all)
            });
    let live: Vec<&str> = (FILES.iter().copied())
        .filter(|file| !refused.contains(super::file_name(file)))
        .collect();
    assert!(!refused.is_empty() && !live.is_empty());
    let mut kept = fixture.names().await;
    assert!(names.is_subset(&kept));
    kept.retain(|name| !names.contains(name));
    fixture.reconcile(2, &live);
    fixture.settled().await;
    assert_eq!(fixture.names().await, kept);
    assert_eq!(fixture.runs().await.1.len(), kept.len());
}

/// Two providers that reach a table through different URLs are one owner after
/// the other: the newer one's removals leave a file to the older one's reader,
/// and the older one removes nothing any more.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn providers_under_different_urls_share_files_and_ownership() {
    let name = "another_url";
    let mut fixture = Fixture::paged(name).await;
    fixture.settled().await;
    let view = fixture.state.published();
    let location = format!("cayenne://table{}/", fixture.files.display());
    let store = Arc::new(LocalFileSystem::new());
    let (pool, catalog, id) = (&fixture.pool, &fixture.catalog, &fixture.table_id);
    let newer = Fixture::open_at(name, &location, store, pool, catalog, id).await;
    let older = std::mem::replace(&mut fixture.state, newer);
    fixture.settled().await;
    let registered = fixture.names().await;
    assert_ne!(registered.len(), 0);

    older.reconcile("snapshot", FileSetVersion::default(), std::iter::empty());
    let newer = std::mem::replace(&mut fixture.state, older);
    fixture.settled().await;
    assert_eq!(fixture.names().await, registered);

    fixture.state = newer;
    fixture.reconcile(1, &[]);
    fixture.settled().await;
    assert!(fixture.names().await.is_empty());
    assert_eq!(fixture.lookup_in(&view, "s1").await, (vec![1], true));
    assert_ne!(fixture.runs().await.1.len(), 0);
    drop(view);
    for _ in 0..200 {
        if fixture.runs().await.1.is_empty() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("the files stay after their last reader");
}

/// A writer that fails keeps what it reserved until the parts it handed on are
/// stored.
#[tokio::test]
async fn a_failed_writer_stays_charged_for_parts_still_being_stored() {
    let fixture = Fixture::new("failed_writer").await;
    let store = Arc::new(ThrottledStore::new(
        object_store::memory::InMemory::new(),
        ThrottleConfig::default(),
    ));
    let location = format!("s3://bucket{}/", fixture.files.display());
    let (pool, catalog) = (&fixture.pool, &fixture.catalog);
    let slow = Arc::clone(&store) as Arc<dyn ObjectStore>;
    let state = Fixture::open_at("slow", &location, slow, pool, catalog, "slow").await;
    let persisted = Arc::clone(state.persisted_runs.get().expect("persisted"));
    store.config_mut(|config| config.wait_put_per_call = Duration::from_secs(600));
    let shape = Arc::clone(&state.shapes.load()[0]);
    let before = pool.reserved();
    // Paused, time passes only while no blocking task runs, so the first sleep
    // ends once the writer has failed, and the part is stored long after it.
    tokio::time::pause();
    let (failed, writer_failed) = tokio::sync::oneshot::channel();
    let writing = state.write_paged_run(&persisted, &shape, 64 << 10, 0, move |mut out| {
        let part = out.part;
        out.write_all(&vec![0; part]).expect("hands on a part");
        drop(out);
        let _ = failed.send(part);
        Err("the source cannot be read".to_string())
    });
    let charged = async {
        let part = writer_failed.await.expect("the writer ran");
        tokio::time::sleep(Duration::from_secs(1)).await;
        (part, pool.reserved())
    };
    let (written, (part, during)) = tokio::join!(writing, charged);
    assert!(written.is_err());
    assert!(
        during >= before + part,
        "{during} bytes were reserved, {before} before"
    );
    assert_eq!(pool.reserved(), before);
}
