/*
Copyright 2026 The Spice.ai OSS Authors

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

//! Replicas that read the paged index runs of their writer, which runs in
//! another process, as persistence ownership is process-local.

use std::collections::BTreeMap;

use cayenne::lookup_index::IndexPaging;
use datafusion_table_providers::util::{
    column_reference::ColumnReference, on_conflict::OnConflict,
};

use super::*;
use crate::common::lookup_index::{counters, poll_until};

/// The expected rows: `v` by `OrderId`.
type Model = BTreeMap<i64, i64>;

const WAIT: Duration = Duration::from_secs(60);

/// The rows after each of the writer's steps, which both processes derive from
/// the same calls.
struct Steps(Vec<Model>);

impl Steps {
    fn new() -> Self {
        let mut model = Model::new();
        let mut steps = Vec::new();
        let mut upsert = |ids: std::ops::RangeInclusive<i64>, factor: i64| {
            model.extend(ids.map(|id| (id, id * factor)));
            model.clone()
        };
        for (first, last, factor) in WRITES {
            steps.push(upsert(first..=last, factor));
        }
        Self(steps)
    }
}

/// `(first id, last id, v / id)` of each upsert.
const WRITES: [(i64, i64, i64); 7] = [
    (1, 100, 10),
    (101, 200, 10),
    (51, 150, 20),
    (201, 300, 10),
    (301, 400, 10),
    (1, 20, 30),
    (401, 500, 10),
];
/// The writes before the replicas open, before the merge is checked, and
/// before the compaction.
const FIRST: usize = 2;
const MERGED: usize = 6;

async fn upsert(a: &Instance, (first, last, factor): (i64, i64, i64)) {
    let sql = format!(
        "INSERT INTO {TABLE} SELECT value, value * {factor} FROM generate_series({first}, {last})"
    );
    let plan = a.ctx.sql(&sql).await.expect("plan the upsert");
    plan.collect().await.expect("upsert");
}

fn paged_only(runs: &[String]) -> bool {
    let paged = |run: &String| FsPath::new(run).extension().is_some_and(|e| e == "prun");
    !runs.is_empty() && runs.iter().all(paged)
}

async fn writer_process(directory: &FsPath) {
    let objects = index_test_store(directory);
    let a = Instance::start(&objects, "a", INDEX_TEST_LEASE).await;
    let key = vec!["OrderId".to_string()];
    let column = |name| Field::new(name, DataType::Int64, false);
    let options = CreateTableOptions {
        table_name: TABLE.to_string(),
        schema: Arc::new(Schema::new(vec![column("OrderId"), column("v")])),
        on_conflict: Some(OnConflict::Upsert(ColumnReference::new(key.clone()))),
        primary_key: key,
        base_path: a.data_url.clone(),
        partition_column: None,
        vortex_config: VortexConfig {
            inline_max_rows: 0,
            inline_max_bytes: 0,
            compaction_background_interval_ms: 0,
            compaction_trigger_files: usize::MAX,
            ..VortexConfig::default()
        },
    };
    let table = index_test_builder(&a, &a.data_url)
        .with_index_persistence(IndexPersistence::Paged(IndexPaging::Always))
        .create(options)
        .await
        .expect("create the paged table");
    let table = Arc::new(table);
    a.ctx
        .register_table(TABLE, Arc::clone(&table) as Arc<dyn TableProvider>)
        .expect("register");
    let table_id = a.catalog.get_table(TABLE).await.expect("table").table_id;
    let paged = async |what: &str, at_most: usize| {
        let found = |runs: &[String], files: &[String]| {
            paged_only(runs)
                && runs.len() <= at_most
                && runs
                    .iter()
                    .all(|run| files.iter().any(|f| f.ends_with(run)))
        };
        wait_for_runs(&a, &objects, &table_id, what, found).await.0
    };

    let removed = async |old: &[String]| {
        poll_until(
            WAIT,
            Duration::from_millis(100),
            async || {
                (table.sweep_orphan_files_now().await).expect("retire unregistered runs");
                table.reclaim_retired_snapshots_now().await;
                let registered = registered_runs(&a, &table_id).await;
                let stored = stored_run_files(&objects).await;
                let is_stored = |run: &String| stored.iter().any(|file| file.ends_with(run));
                if registered.iter().all(is_stored) && !old.iter().any(is_stored) {
                    Ok(())
                } else {
                    Err((registered, stored))
                }
            },
            |state| format!("files of replaced runs stay behind: {state:?}"),
        )
        .await;
    };

    let mut first = Vec::new();
    for write in &WRITES[..FIRST] {
        upsert(&a, *write).await;
        first.extend(paged("page out each first write", FIRST).await);
    }
    signal_index_test_step(directory, "first").await;
    wait_for_index_test_step(directory, "first-checked").await;

    for write in &WRITES[FIRST..MERGED] {
        upsert(&a, *write).await;
    }
    let merged = paged("merge the paged runs", 3).await;
    // Their data files all remain.
    first.retain(|run| !merged.contains(run));
    assert!(!first.is_empty(), "a merge replaced the first runs");
    removed(&first).await;
    signal_index_test_step(directory, "merged").await;
    wait_for_index_test_step(directory, "merged-checked").await;

    let before = registered_runs(&a, &table_id).await;
    poll_until(
        WAIT,
        Duration::from_millis(100),
        async || {
            let compacted = table.force_full_compaction().await.expect("compact");
            compacted.then_some(()).ok_or(())
        },
        |()| "A never compacted".to_string(),
    )
    .await;
    upsert(&a, WRITES[MERGED]).await;
    let is_new = |runs: &[String], _: &[String]| {
        paged_only(runs) && runs.iter().all(|run| !before.contains(run))
    };
    wait_for_runs(&a, &objects, &table_id, "replace the old runs", is_new).await;
    let stored = stored_run_files(&objects).await;
    for run in &before {
        assert!(
            stored.iter().any(|file| file.ends_with(run)),
            "{run} is kept for the replicas that still read it: {stored:?}"
        );
    }
    signal_index_test_step(directory, "compacted").await;
    wait_for_index_test_step(directory, "compacted-checked").await;

    removed(&before).await;
    signal_index_test_step(directory, "reclaimed").await;
    wait_for_index_test_step(directory, "done").await;
}

struct Replica {
    instance: Instance,
    table: Arc<CayenneTableProvider>,
}

impl Replica {
    async fn open(objects: &Arc<dyn ObjectStore>, name: &'static str) -> Self {
        let instance = Instance::start(objects, name, INDEX_TEST_LEASE).await;
        let table = instance.catalog.get_table(TABLE).await.expect("A's table");
        let table = index_test_builder(&instance, &table.path);
        let table = Arc::new(table.open(TABLE).await.expect("open a replica"));
        (instance.ctx)
            .register_table(TABLE, Arc::clone(&table) as Arc<dyn TableProvider>)
            .expect("register");
        table.set_replica_view_lag(Duration::ZERO);
        assert!(!instance.writes_dataset());
        Self { instance, table }
    }

    async fn check_rows(&self, model: &Model) {
        let sql = |filter: &str| {
            format!("SELECT \"OrderId\", v FROM {TABLE} WHERE {filter} ORDER BY \"OrderId\"")
        };
        let rows = |model: &Model| -> Vec<_> {
            model.iter().map(|(id, v)| (Some(*id), Some(*v))).collect()
        };
        let all = replica_lookup_rows(&self.instance, &sql("true")).await;
        assert_eq!(all, rows(model), "scan");
        for id in [1, 20, 21, 51, 100, 101, 150, 151, 200, 250, 400, 450, -1] {
            let expected = model.get(&id).map(|v| (id, *v)).into_iter().collect();
            let sql = sql(&format!("\"OrderId\" = {id}"));
            let found = replica_lookup_rows(&self.instance, &sql).await;
            assert_eq!(found, rows(&expected), "id {id}");
        }
    }

    /// Checks the rows, and that the writer's runs alone answered: the replica
    /// built nothing, and holds an index of every file that agrees with it.
    async fn check_indexed(&self, model: &Model) {
        self.check_rows(model).await;
        let coverage = self.table.verify_lookup_index_against_read_back().await;
        let coverage = coverage.expect("verify");
        assert!(coverage.agrees(), "{coverage:?}");
        assert_eq!(coverage.uncovered_files, 0, "{coverage:?}");
        let counters = counters(&self.table);
        assert_eq!(counters.builds_started, 0, "{counters:?}");
        assert!(counters.full > 0, "{counters:?}");
        let log = self.instance.requests.log();
        let writes = log.iter().filter(|request| {
            request.path.as_ref().contains("/_lookup_index/")
                && matches!(request.op, Op::Put | Op::MultipartComplete | Op::Delete)
        });
        assert_eq!(writes.count(), 0, "a replica changes no index file");
    }
}

/// Two replicas of one table, one open all along and one that opens later,
/// answer as an ordered map does from the runs of a writer that pages, merges
/// and compacts. Lost and damaged files cost a full read, never a row.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn replicas_answer_from_the_writers_paged_runs() {
    if let Some(directory) = std::env::var_os(INDEX_WRITER_DIRECTORY) {
        writer_process(&PathBuf::from(directory)).await;
        return;
    }
    let directory = tempfile::tempdir().expect("shared location");
    let path = directory.path();
    std::fs::create_dir(path.join("objects")).expect("store directory");
    let name =
        "object_native_writer_lease_test::paging::replicas_answer_from_the_writers_paged_runs";
    let mut writer = IndexTestWriter(
        Command::new(std::env::current_exe().expect("test binary"))
            .args(["--nocapture", "--exact", name])
            .env(INDEX_WRITER_DIRECTORY, path)
            .spawn()
            .expect("start the writer"),
    );
    let objects = index_test_store(path);
    let Steps(steps) = Steps::new();

    writer.wait_for_step(path, "first").await;
    let early = Replica::open(&objects, "b").await;
    early.check_indexed(&steps[FIRST - 1]).await;
    signal_index_test_step(path, "first-checked").await;

    writer.wait_for_step(path, "merged").await;
    let late = Replica::open(&objects, "c").await;
    for replica in [&early, &late] {
        replica.check_indexed(&steps[MERGED - 1]).await;
    }
    signal_index_test_step(path, "merged-checked").await;

    writer.wait_for_step(path, "compacted").await;
    tokio::join!(
        early.check_indexed(&steps[MERGED]),
        late.check_indexed(&steps[MERGED]),
    );
    signal_index_test_step(path, "compacted-checked").await;

    writer.wait_for_step(path, "reclaimed").await;
    for replica in [&early, &late] {
        replica.check_indexed(&steps[MERGED]).await;
    }

    let stalled = Replica::open(&objects, "e").await;
    (stalled.instance.requests).gate_reads(|path| path.extension() == Some("prun"));
    let started = Instant::now();
    let sql = format!("SELECT \"OrderId\", v FROM {TABLE} WHERE \"OrderId\" = 60");
    let found = replica_lookup_rows(&stalled.instance, &sql).await;
    assert_eq!(found, [(Some(60), Some(1200))]);
    let took = started.elapsed();
    assert!(
        took >= Duration::from_secs(5),
        "no page was waited for: {took:?}"
    );
    stalled.instance.requests.open_reads();
    stalled.check_indexed(&steps[MERGED]).await;

    let files = stored_run_files(&objects).await;
    for (at, file) in files.iter().enumerate() {
        let file = Path::from(file.as_str());
        if at % 2 == 0 {
            objects.delete(&file).await.expect("lose a run");
        } else {
            let size = objects.head(&file).await.expect("head").size;
            let bytes = vec![0xA5; usize::try_from(size).expect("fits")];
            let damaged = objects.put(&file, PutPayload::from(bytes)).await;
            damaged.expect("damage a run");
        }
    }
    let reopened = Replica::open(&objects, "d").await;
    for replica in [&early, &late, &stalled, &reopened] {
        replica.check_rows(&steps[MERGED]).await;
    }
    signal_index_test_step(path, "done").await;
}
