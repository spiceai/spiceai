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

//! `LIKE '%word%'` answered from the text index equals an in-memory oracle that
//! evaluates the same SQL, whatever files are indexed, and does not read the
//! searched column.

use std::collections::BTreeSet;
use std::sync::Arc;
use std::time::Duration;

use arrow::array::{Int64Array, RecordBatch, StringArray};
use arrow::util::pretty::pretty_format_batches;
use cayenne::like_index::LikeIndexCounters;
use cayenne::metadata::{CreateTableOptions, ObjectStoreConfig, VortexConfig};
use cayenne::metastore::object_native::{Access, NativeCatalogConfig, ObjectNativeCatalog};
use cayenne::{CayenneTableProvider, MetadataCatalog};
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::datasource::{MemTable, TableProvider};
use datafusion::physical_plan::collect;
use datafusion::physical_plan::metrics::MetricsSet;
use datafusion::prelude::SessionContext;
use datafusion_table_providers::util::{
    column_reference::ColumnReference, on_conflict::OnConflict,
};
use futures::TryStreamExt;
use object_store::memory::InMemory;
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt};
use object_store_sim::Op;
use object_store_sim::fault::FaultStore;
use vortex_datafusion::metrics::VortexMetricsFinder;

const LOCATION: &str = "s3://bucket/state/cayenne/v1";

/// Searches the index answers, alone and combined.
const INDEXED: &[&str] = &[
    "body LIKE '%retry%'",
    "body LIKE '%RETRY%'",
    "body LIKE '%etry%'",
    "body LIKE '%needle%'",
    "body LIKE '%absent%'",
    "body LIKE '%retry%' AND body LIKE '%timeout%'",
    "body LIKE '%retry%' OR body LIKE '%timeout%'",
    "(body LIKE '%retry%' AND body LIKE '%timeout%') OR body LIKE '%needle%'",
    "(body LIKE '%retry%' OR service LIKE '%gateway%') AND body LIKE '%timeout%'",
    "body LIKE '%retry%' AND id > 20",
    "body LIKE '%retry%' AND service = 'gateway'",
];

/// Searches it leaves to the scan, whole.
const SCANNED: &[&str] = &[
    "body LIKE '%re\\_try%'",
    "body LIKE '%50\\%%'",
    "body LIKE '%re_ry%'",
    "body LIKE '%ret%'",
    "body LIKE '%timed out%'",
    "body LIKE '%réessai%'",
    "body LIKE '%retry%now%'",
    "body LIKE 'retry%'",
    "body LIKE '%%'",
    "body ILIKE '%retry%'",
    "body NOT LIKE '%retry%'",
    "NOT (body LIKE '%retry%' OR body LIKE '%timeout%')",
    "body LIKE '%retry%' OR id < 5",
    "body LIKE '%retry%' OR body IS NULL",
    "(body LIKE '%retry%') IS NULL",
];

fn schema() -> Arc<Schema> {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("service", DataType::Utf8, false),
        Field::new("body", DataType::Utf8, true),
    ]))
}

/// A body for each way a needle can and cannot occur in a value.
fn body(id: i64) -> Option<String> {
    let text = match id % 20 {
        0 => return None,
        1 => String::new(),
        2 => "will retry now".to_string(),
        3 => "retrying after timeout".to_string(),
        4 => "xretry9".to_string(),
        5 => "RETRY Retry".to_string(),
        6 => "ret etr try".to_string(),
        // The next row starts with the rest of the needle.
        7 => "ends with ret".to_string(),
        8 => "ry timeout".to_string(),
        9 => "re_try 50% timed out".to_string(),
        10 => "éretryé réessai".to_string(),
        11 => "日本retry語 timeout".to_string(),
        12 => format!("{}needle{}", "a".repeat(300), "b".repeat(300)),
        13 => "re_try\\re%try".to_string(),
        14 => "retry\nnow".to_string(),
        _ => format!("ok request {id}"),
    };
    Some(text)
}

fn rows(ids: std::ops::RangeInclusive<i64>) -> RecordBatch {
    let ids: Vec<i64> = ids.collect();
    RecordBatch::try_new(
        schema(),
        vec![
            Arc::new(Int64Array::from(ids.clone())),
            Arc::new(StringArray::from_iter_values(
                ids.iter()
                    .map(|id| if id % 3 == 0 { "gateway" } else { "billing" }),
            )),
            Arc::new(ids.iter().map(|id| body(*id)).collect::<StringArray>()),
        ],
    )
    .expect("a batch")
}

/// One instance over the shared store: its own catalog handle and session.
struct Instance {
    catalog: Arc<dyn MetadataCatalog>,
    ctx: SessionContext,
    store: Arc<dyn ObjectStore>,
}

impl Instance {
    async fn open(store: Arc<dyn ObjectStore>, access: Access) -> Self {
        let catalog = ObjectNativeCatalog::open_or_create_at_with_config(
            Arc::clone(&store),
            Path::from(crate::common::LOCATION_CATALOG),
            LOCATION,
            NativeCatalogConfig {
                access,
                ..NativeCatalogConfig::default()
            },
        )
        .await
        .expect("open the object-native catalog");
        catalog.init().await.expect("init");
        Self {
            catalog: Arc::new(catalog),
            ctx: SessionContext::new(),
            store,
        }
    }

    fn data_url(&self, table: &str) -> String {
        let native = self
            .catalog
            .as_any()
            .downcast_ref::<ObjectNativeCatalog>()
            .expect("an object-native catalog");
        crate::common::location_data_url(native, table)
    }

    fn builder(&self, data_url: &str) -> cayenne::CayenneTableProviderBuilder {
        crate::common::table_builder_on_store(
            Arc::clone(&self.catalog),
            self.ctx.runtime_env(),
            ObjectStoreConfig {
                url: url::Url::parse(data_url).expect("data url"),
                store: Arc::clone(&self.store),
            },
        )
    }

    fn register(&self, name: &str, table: CayenneTableProvider) -> Arc<CayenneTableProvider> {
        let table = Arc::new(table);
        self.ctx
            .register_table(name, Arc::clone(&table) as Arc<dyn TableProvider>)
            .expect("register");
        table
    }

    async fn create(
        &self,
        name: &str,
        schema: Arc<Schema>,
        keyed: bool,
    ) -> (Arc<CayenneTableProvider>, String) {
        let data_url = self.data_url(name);
        let table = self
            .builder(&data_url)
            .create(CreateTableOptions {
                table_name: name.to_string(),
                schema,
                primary_key: if keyed {
                    vec!["id".to_string()]
                } else {
                    Vec::new()
                },
                on_conflict: keyed
                    .then(|| OnConflict::Upsert(ColumnReference::new(vec!["id".to_string()]))),
                base_path: data_url.clone(),
                partition_column: None,
                vortex_config: VortexConfig {
                    // Every write makes files, nothing compacts them unasked,
                    // and every query reads the store.
                    inline_max_rows: 0,
                    inline_max_bytes: 0,
                    compaction_background_interval_ms: 0,
                    segment_cache_mb: 0,
                    ..VortexConfig::default()
                },
            })
            .await
            .expect("create the table");
        (self.register(name, table), data_url)
    }

    async fn sql(&self, sql: &str) -> String {
        let batches = self
            .ctx
            .sql(sql)
            .await
            .unwrap_or_else(|error| panic!("plan {sql}: {error}"))
            .collect()
            .await
            .unwrap_or_else(|error| panic!("run {sql}: {error}"));
        pretty_format_batches(&batches)
            .expect("format rows")
            .to_string()
    }

    /// The rows of `sql`, and the bytes its scans read from data files.
    async fn sql_with_bytes(&self, sql: &str) -> (String, usize) {
        let plan = self
            .ctx
            .sql(sql)
            .await
            .expect("plan")
            .create_physical_plan()
            .await
            .expect("physical plan");
        let batches = collect(Arc::clone(&plan), self.ctx.task_ctx())
            .await
            .expect("run");
        let bytes = VortexMetricsFinder::find_all(plan.as_ref())
            .iter()
            .flat_map(MetricsSet::iter)
            .filter(|metric| metric.value().name() == "vortex.io.read.total_size")
            .map(|metric| metric.value().as_usize())
            .sum();
        (
            pretty_format_batches(&batches)
                .expect("format rows")
                .to_string(),
            bytes,
        )
    }
}

/// The same rows in memory, changed by the same SQL.
struct Oracle {
    ctx: SessionContext,
    schema: Arc<Schema>,
}

impl Oracle {
    fn new(name: &str, schema: Arc<Schema>) -> Self {
        let oracle = Self {
            ctx: SessionContext::new(),
            schema,
        };
        oracle.replace(name, Vec::new());
        oracle
    }

    fn replace(&self, name: &str, rows: Vec<RecordBatch>) {
        let table = MemTable::try_new(Arc::clone(&self.schema), vec![rows]).expect("oracle");
        self.ctx.deregister_table(name).expect("deregister");
        self.ctx
            .register_table(name, Arc::new(table))
            .expect("register the oracle");
    }

    async fn select(&self, sql: &str) -> Vec<RecordBatch> {
        self.ctx
            .sql(sql)
            .await
            .expect("plan the oracle")
            .collect()
            .await
            .expect("run the oracle")
    }

    async fn insert(&self, name: &str, batch: RecordBatch) {
        let mut rows = self.select(&format!("SELECT * FROM {name}")).await;
        rows.push(batch);
        self.replace(name, rows);
    }

    async fn delete(&self, name: &str, predicate: &str) {
        let rows = self
            .select(&format!(
                "SELECT * FROM {name} WHERE ({predicate}) IS NOT TRUE"
            ))
            .await;
        self.replace(name, rows);
    }

    async fn sql(&self, sql: &str) -> String {
        pretty_format_batches(&self.select(sql).await)
            .expect("format rows")
            .to_string()
    }
}

/// What the index did between two readings of its counters.
fn since(table: &CayenneTableProvider, before: LikeIndexCounters) -> (u64, u64) {
    let now = table.like_index_counters();
    (
        now.conjuncts_decided - before.conjuncts_decided,
        now.conjuncts_scanned - before.conjuncts_scanned,
    )
}

/// Every search returns the oracle's rows.
async fn check(instance: &Instance, oracle: &Oracle, name: &str, stage: &str) {
    let mut matched = 0;
    for predicate in INDEXED.iter().chain(SCANNED) {
        for sql in [
            format!("SELECT id, body FROM {name} WHERE {predicate} ORDER BY id"),
            format!("SELECT count(*) AS n FROM {name} WHERE {predicate}"),
        ] {
            let expected = oracle.sql(&sql).await;
            matched += expected.lines().count();
            assert_eq!(instance.sql(&sql).await, expected, "{stage}: {sql}");
        }
    }
    assert!(matched > 500, "{stage}: the searches match rows: {matched}");
}

/// The data files the table's registered runs cover.
async fn covered(catalog: &Arc<dyn MetadataCatalog>, table: &CayenneTableProvider) -> Vec<String> {
    let mut files: Vec<String> = catalog
        .list_index_runs(table.table_id())
        .await
        .expect("list runs")
        .into_iter()
        .filter_map(|run| {
            cayenne_text_search::containment::covered_file(&run.run_name).map(str::to_string)
        })
        .collect();
    files.sort();
    files
}

async fn run_objects(store: &Arc<dyn ObjectStore>) -> Vec<Path> {
    let mut objects: Vec<Path> = store
        .list(None)
        .map_ok(|object| object.location)
        .try_filter(|path| {
            std::future::ready(path.as_ref().contains(cayenne_text_search::INDEX_DIR))
        })
        .try_collect()
        .await
        .expect("list objects");
    objects.sort();
    objects
}

async fn insert(
    table: &CayenneTableProvider,
    oracle: &Oracle,
    name: &str,
    ids: std::ops::RangeInclusive<i64>,
) {
    crate::common::insert_batch(table, rows(ids.clone()))
        .await
        .expect("insert");
    oracle.insert(name, rows(ids)).await;
}

/// A table no query searches gets no run; one searched repeatedly does, and
/// then answers the searches the index supports, and only those, from it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn only_a_repeatedly_searched_column_is_indexed_and_answers_exactly() {
    for keyed in [false, true] {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let writer = Instance::open(Arc::clone(&store), Access::Writer).await;
        let (table, _) = writer.create("logs", schema(), keyed).await;
        let oracle = Oracle::new("logs", schema());
        for first in [1, 101, 201] {
            insert(&table, &oracle, "logs", first..=first + 99).await;
        }

        // Nothing here is a search the index answers.
        for predicate in SCANNED.iter().filter(|sql| !sql.contains(" OR ")) {
            for _ in 0..3 {
                writer
                    .sql(&format!("SELECT count(*) FROM logs WHERE {predicate}"))
                    .await;
            }
        }
        assert_eq!(table.build_like_index_now().await.expect("pass"), 0);
        assert_eq!(
            table.like_index_counters(),
            LikeIndexCounters::default(),
            "keyed {keyed}"
        );
        // One search is not yet repeated.
        writer
            .sql("SELECT count(*) FROM logs WHERE body LIKE '%retry%'")
            .await;
        assert_eq!(table.build_like_index_now().await.expect("pass"), 0);
        assert_eq!(run_objects(&store).await, []);

        writer
            .sql("SELECT count(*) FROM logs WHERE body LIKE '%timeout%'")
            .await;
        table.force_full_compaction().await.expect("compact");
        assert!(table.build_like_index_now().await.expect("pass") > 0);
        assert_eq!(table.build_like_index_now().await.expect("again"), 0);
        assert_eq!(
            run_objects(&store).await.len(),
            covered(&writer.catalog, &table).await.len()
        );

        // `service` is searched by one of these, so index it before counting.
        check(&writer, &oracle, "logs", "indexed body").await;
        table.build_like_index_now().await.expect("index service");
        table.drop_predicate_cache_entries();
        check(&writer, &oracle, "logs", "indexed").await;

        for predicate in INDEXED {
            table.drop_predicate_cache_entries();
            let before = table.like_index_counters();
            let sql = format!("SELECT count(*) AS n FROM logs WHERE {predicate}");
            assert_eq!(writer.sql(&sql).await, oracle.sql(&sql).await, "{sql}");
            let (decided, scanned) = since(&table, before);
            assert!(
                decided > 0 && scanned == 0,
                "keyed {keyed}: {predicate}: decided {decided}, scanned {scanned}"
            );
        }
        for predicate in SCANNED {
            table.drop_predicate_cache_entries();
            let before = table.like_index_counters();
            writer
                .sql(&format!("SELECT count(*) FROM logs WHERE {predicate}"))
                .await;
            assert_eq!(since(&table, before), (0, 0), "keyed {keyed}: {predicate}");
        }
    }
}

/// Indexed files beside fresh ones, deletes, and a compaction that replaces
/// the indexed files.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn mixed_coverage_deletes_and_compaction_keep_the_oracle_rows() {
    for keyed in [false, true] {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let writer = Instance::open(Arc::clone(&store), Access::Writer).await;
        let (table, _) = writer.create("logs", schema(), keyed).await;
        let oracle = Oracle::new("logs", schema());
        insert(&table, &oracle, "logs", 1..=200).await;
        check(&writer, &oracle, "logs", "unindexed").await;
        assert!(table.build_like_index_now().await.expect("pass") > 0);
        let first_runs = covered(&writer.catalog, &table).await;

        insert(&table, &oracle, "logs", 201..=400).await;
        table.drop_predicate_cache_entries();
        let before = table.like_index_counters();
        check(
            &writer,
            &oracle,
            "logs",
            "a fresh file beside an indexed one",
        )
        .await;
        let (decided, scanned) = since(&table, before);
        assert!(
            decided > 0 && scanned > 0,
            "keyed {keyed}: both kinds of file were read: {decided}, {scanned}"
        );

        // Rows of the indexed file and of the fresh one.
        for predicate in ["id % 7 = 0", "body LIKE '%RETRY%'", "id = 2"] {
            writer
                .sql(&format!("DELETE FROM logs WHERE {predicate}"))
                .await;
            oracle.delete("logs", predicate).await;
            check(&writer, &oracle, "logs", predicate).await;
        }

        assert!(
            table.force_full_compaction().await.expect("compact"),
            "keyed {keyed}: the files are rewritten"
        );
        check(&writer, &oracle, "logs", "compacted").await;
        assert!(table.build_like_index_now().await.expect("pass") > 0);
        table.drop_predicate_cache_entries();
        let before = table.like_index_counters();
        check(&writer, &oracle, "logs", "compacted and indexed").await;
        let (decided, scanned) = since(&table, before);
        assert!(
            decided > 0 && scanned == 0,
            "keyed {keyed}: every file is covered: {decided}, {scanned}"
        );

        // Runs of the replaced files go once no snapshot can read those files.
        let live = |files: &[String]| {
            files
                .iter()
                .filter(|file| first_runs.contains(file))
                .count()
        };
        assert!(live(&covered(&writer.catalog, &table).await) > 0);
        table.sweep_orphan_files_now().await.expect("sweep");
        assert!(
            live(&covered(&writer.catalog, &table).await) > 0,
            "keyed {keyed}: a run stays while a retained snapshot names its file"
        );
        table.reclaim_retired_snapshots_now().await;
        table.sweep_orphan_files_now().await.expect("sweep");
        let remaining = covered(&writer.catalog, &table).await;
        assert_eq!(live(&remaining), 0, "keyed {keyed}: {remaining:?}");
        assert_ne!(remaining, Vec::<String>::new());
        table.reclaim_retired_snapshots_now().await;
        let named: BTreeSet<String> = run_objects(&store)
            .await
            .iter()
            .filter_map(|path| path.filename())
            .filter_map(cayenne_text_search::containment::covered_file)
            .map(str::to_string)
            .collect();
        assert_eq!(
            named,
            remaining.into_iter().collect(),
            "keyed {keyed}: only registered runs keep an object"
        );
        check(&writer, &oracle, "logs", "reclaimed").await;
    }
}

/// A count that searches an indexed column reads none of it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_indexed_search_does_not_read_the_column() {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("body", DataType::Utf8, true),
    ]));
    // Text that does not compress, so reading it shows, in words too short for
    // the index to hold.
    let mut state = 0x5eed_u64;
    let bodies: StringArray = (0..20_000)
        .map(|id| {
            let words: Vec<String> = (0..8)
                .map(|_| {
                    state = state
                        .wrapping_mul(6_364_136_223_846_793_005)
                        .wrapping_add(1_442_695_040_888_963_407);
                    let digits = format!("{:015x}", state >> 4);
                    let parts = [0, 3, 6, 9, 12].map(|at| &digits[at..at + 3]);
                    parts.join("-")
                })
                .collect();
            Some(format!(
                "{} {}",
                words.join(" "),
                if id % 10 == 3 { "retry" } else { "ok" }
            ))
        })
        .collect();
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int64Array::from_iter_values(0..20_000)),
            Arc::new(bodies),
        ],
    )
    .expect("a batch");

    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let writer = Instance::open(Arc::clone(&store), Access::Writer).await;
    let (table, data_url) = writer.create("logs", schema, false).await;
    crate::common::insert_batch(&table, batch)
        .await
        .expect("insert");
    let sql = "SELECT count(*) AS n FROM logs WHERE body LIKE '%retry%'";
    let expected = "+------+\n| n    |\n+------+\n| 2000 |\n+------+";
    let (counted, scanned_bytes) = writer.sql_with_bytes(sql).await;
    assert_eq!(counted, expected);
    assert!(
        scanned_bytes > 1_000_000,
        "the search reads the column: {scanned_bytes}"
    );
    writer.sql(sql).await;
    assert_eq!(table.build_like_index_now().await.expect("pass"), 1);

    // An instance that never read the table, so nothing is cached.
    let replica = Instance::open(Arc::clone(&store), Access::Replica).await;
    let opened = replica
        .builder(&data_url)
        .open("logs")
        .await
        .expect("open the replica");
    let opened = replica.register("logs", opened);
    let (counted, indexed_bytes) = replica.sql_with_bytes(sql).await;
    assert_eq!(counted, expected);
    let counters = opened.like_index_counters();
    assert_eq!(
        (counters.conjuncts_decided, counters.conjuncts_scanned),
        (1, 0)
    );
    assert!(
        indexed_bytes < scanned_bytes / 10,
        "indexed search read {indexed_bytes} bytes, a scan {scanned_bytes}"
    );
}

/// A replica answers from the runs the writer registered, follows its appends
/// and deletes, and writes nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_replica_answers_from_the_writers_runs() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let writer = Instance::open(Arc::clone(&store), Access::Writer).await;
    let (table, data_url) = writer.create("logs", schema(), false).await;
    let oracle = Oracle::new("logs", schema());
    insert(&table, &oracle, "logs", 1..=200).await;

    let requests = Arc::new(FaultStore::new(Arc::clone(&store)));
    let replica = Instance::open(
        Arc::clone(&requests) as Arc<dyn ObjectStore>,
        Access::Replica,
    )
    .await;
    let followed = replica
        .builder(&data_url)
        .open("logs")
        .await
        .expect("open the replica");
    let followed = replica.register("logs", followed);
    check(&replica, &oracle, "logs", "replica, unindexed").await;
    assert_eq!(followed.like_index_counters().conjuncts_decided, 0);
    assert_eq!(
        followed.build_like_index_now().await.expect("pass"),
        0,
        "a replica builds nothing"
    );

    check(&writer, &oracle, "logs", "writer, unindexed").await;
    assert!(table.build_like_index_now().await.expect("pass") > 0);
    followed.drop_predicate_cache_entries();
    // A commit makes the replica follow the head that names the runs.
    insert(&table, &oracle, "logs", 201..=400).await;
    // Both instances search at once, each from its own memory.
    tokio::join!(
        check(&replica, &oracle, "logs", "replica, indexed"),
        check(&writer, &oracle, "logs", "writer, indexed"),
    );
    let counters = followed.like_index_counters();
    assert!(
        counters.conjuncts_decided > 0 && counters.dictionary_reads > 0,
        "{counters:?}"
    );

    for predicate in ["id % 5 = 2", "body LIKE '%needle%'"] {
        writer
            .sql(&format!("DELETE FROM logs WHERE {predicate}"))
            .await;
        oracle.delete("logs", predicate).await;
        check(&replica, &oracle, "logs", predicate).await;
    }
    table.force_full_compaction().await.expect("compact");
    check(&replica, &oracle, "logs", "replica, compacted").await;
    table.build_like_index_now().await.expect("pass");
    check(&replica, &oracle, "logs", "replica, indexed again").await;
    assert_eq!(followed.like_index_counters().runs_built, 0);

    let changes: Vec<String> = requests
        .log()
        .into_iter()
        .filter(|request| {
            !matches!(
                request.op,
                Op::Get | Op::GetConditional | Op::Head | Op::List
            )
        })
        .map(|request| format!("{:?} {}", request.op, request.path))
        .collect();
    assert_eq!(changes, [] as [String; 0]);
}

/// Two tables of one instance with the same columns and different rows, built
/// and searched at the same time.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn two_tables_keep_their_own_runs() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let writer = Instance::open(Arc::clone(&store), Access::Writer).await;
    let (left, _) = writer.create("left_logs", schema(), false).await;
    let (right, _) = writer.create("right_logs", schema(), false).await;
    let left_oracle = Oracle::new("left_logs", schema());
    let right_oracle = Oracle::new("right_logs", schema());
    insert(&left, &left_oracle, "left_logs", 1..=300).await;
    insert(&right, &right_oracle, "right_logs", 1_007..=1_400).await;
    for stage in ["unindexed", "indexed"] {
        tokio::join!(
            check(&writer, &left_oracle, "left_logs", stage),
            check(&writer, &right_oracle, "right_logs", stage),
        );
        let (left_runs, right_runs) =
            tokio::join!(left.build_like_index_now(), right.build_like_index_now());
        assert_eq!(
            left_runs.expect("left") > 0 && right_runs.expect("right") > 0,
            stage == "unindexed"
        );
        left.drop_predicate_cache_entries();
        right.drop_predicate_cache_entries();
    }
    for table in [&left, &right] {
        assert!(table.like_index_counters().conjuncts_decided > 0);
    }
}

/// A run that is gone, or holds other bytes, costs only the saving.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_lost_or_damaged_run_leaves_the_search_to_the_scan() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let writer = Instance::open(Arc::clone(&store), Access::Writer).await;
    let (table, _) = writer.create("logs", schema(), false).await;
    let oracle = Oracle::new("logs", schema());
    // Two files of the same text, whose runs differ only in the file they name.
    insert(&table, &oracle, "logs", 1..=200).await;
    insert(&table, &oracle, "logs", 1..=200).await;
    check(&writer, &oracle, "logs", "unindexed").await;
    assert!(table.build_like_index_now().await.expect("pass") > 0);
    for damage in ["swapped", "zeroed", "truncated", "deleted"] {
        let paths = run_objects(&store).await;
        if damage == "swapped" {
            swap_runs(&store, &paths).await;
        }
        for path in &paths {
            if damage == "swapped" {
                break;
            }
            let bytes = store
                .get(path)
                .await
                .expect("run")
                .bytes()
                .await
                .expect("run bytes");
            match damage {
                "zeroed" => {
                    store
                        .put(path, vec![0; bytes.len()].into())
                        .await
                        .expect("damage the run");
                }
                "truncated" => {
                    store
                        .put(path, bytes.slice(..bytes.len() / 2).into())
                        .await
                        .expect("damage the run");
                }
                _ => store.delete(path).await.expect("delete the run"),
            }
        }
        table.drop_like_index_entries();
        table.drop_predicate_cache_entries();
        let before = table.like_index_counters();
        check(&writer, &oracle, "logs", damage).await;
        let (decided, scanned) = since(&table, before);
        assert!(
            decided == 0 && scanned > 0,
            "{damage}: decided {decided}, scanned {scanned}"
        );
    }
}

/// Gives the two runs of each column each other's bytes.
async fn swap_runs(store: &Arc<dyn ObjectStore>, paths: &[Path]) {
    let mut paths = paths.to_vec();
    paths.sort();
    for pair in paths.chunks(2) {
        let [first, second] = pair else {
            panic!("a column has one run per file: {pair:?}");
        };
        let read = async |path: &Path| {
            let run = store.get(path).await.expect("run");
            run.bytes().await.expect("run bytes")
        };
        let (first_run, second_run) = (read(first).await, read(second).await);
        assert_eq!(first_run.len(), second_run.len(), "sizes give nothing away");
        assert_ne!(first_run, second_run);
        store
            .put(first, second_run.into())
            .await
            .expect("swap the runs");
        store
            .put(second, first_run.into())
            .await
            .expect("swap the runs");
    }
}

/// Repeated searches alone start the build.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn searches_start_the_build_in_the_background() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let writer = Instance::open(Arc::clone(&store), Access::Writer).await;
    let (table, _) = writer.create("logs", schema(), false).await;
    table.init_scan_view_cache();
    table.set_like_index_settle(Duration::ZERO);
    let oracle = Oracle::new("logs", schema());
    insert(&table, &oracle, "logs", 1..=200).await;
    let sql = "SELECT count(*) AS n FROM logs WHERE body LIKE '%retry%'";
    writer.sql(sql).await;
    table.drain_in_flight_maintenance().await.expect("drain");
    assert_eq!(table.like_index_counters().runs_built, 0);
    writer.sql(sql).await;
    // Waits for the pass the search scheduled.
    table.drain_in_flight_maintenance().await.expect("drain");
    assert_eq!(table.like_index_counters().runs_built, 1);
    table.drop_predicate_cache_entries();
    assert_eq!(writer.sql(sql).await, oracle.sql(sql).await);
    assert_eq!(table.like_index_counters().conjuncts_decided, 1);
}
