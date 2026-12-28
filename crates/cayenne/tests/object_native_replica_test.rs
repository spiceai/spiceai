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

//! Two instances on one object-native location: one writes a dataset, the
//! other serves queries from what the first committed.

use std::sync::Arc;

use arrow::array::{Array, Int64Array, StringArray};
use cayenne::metadata::{CreateTableOptions, ObjectStoreConfig, VortexConfig};
use cayenne::metastore::object_native::{Access, NativeCatalogConfig, ObjectNativeCatalog};
use cayenne::{CayenneTableProvider, CayenneTableProviderBuilder, MetadataCatalog, ScanViewReuse};
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::datasource::TableProvider;
use datafusion::prelude::SessionContext;
use datafusion_table_providers::util::{
    column_reference::ColumnReference, on_conflict::OnConflict,
};
use object_store::ObjectStore;
use object_store::memory::InMemory;
use object_store::path::Path;
use object_store_sim::Op;
use object_store_sim::fault::FaultStore;

const LOCATION: &str = "s3://bucket/state/cayenne/v1";
const TABLE: &str = "orders";

/// Registration on a replica keeps the writer's settings and schema without
/// publishing a config change or a schema widening of its own.
#[tokio::test]
async fn replica_reopens_with_different_settings_and_wider_schema() {
    use cayenne::metadata::SchemaEvolutionMode;
    use futures::TryStreamExt;
    use object_store::ObjectStoreExt;

    for inline in [false, true] {
        let objects: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let requests = Arc::new(FaultStore::new(Arc::clone(&objects)));
        let replica_store: Arc<dyn ObjectStore> = Arc::clone(&requests) as Arc<dyn ObjectStore>;
        let (a, data_url) = Instance::open(&objects, Access::Writer).await;
        let writer_config = VortexConfig {
            sort_columns: vec!["id".to_string()],
            inline_max_rows: if inline { 1000 } else { 0 },
            inline_max_bytes: if inline { 1_000_000 } else { 0 },
            ..VortexConfig::default()
        };
        let options = CreateTableOptions {
            table_name: TABLE.to_string(),
            schema: schema(),
            primary_key: Vec::new(),
            on_conflict: None,
            base_path: data_url.clone(),
            partition_column: None,
            vortex_config: writer_config.clone(),
        };
        a.register(
            a.builder(&objects, &data_url)
                .create(options.clone())
                .await
                .expect("create writer"),
        );
        a.run("INSERT INTO orders VALUES (3, 30), (1, 10), (2, 20)")
            .await
            .expect("write rows");
        let stored = a.catalog.get_table(TABLE).await.expect("writer metadata");
        let heads: Vec<_> = objects
            .list(None)
            .try_collect::<Vec<_>>()
            .await
            .expect("list heads")
            .into_iter()
            .filter(|object| object.location.filename() == Some("head"))
            .collect();
        assert_ne!(heads.len(), 0, "the writer's commits wrote a log head");
        let mut before = Vec::new();
        for head in &heads {
            before.push(
                objects
                    .get(&head.location)
                    .await
                    .expect("head")
                    .bytes()
                    .await
                    .expect("head bytes"),
            );
        }

        let (b, _) = Instance::open(&replica_store, Access::Replica).await;
        let replica = b
            .builder(&replica_store, &data_url)
            .create(CreateTableOptions {
                schema: Arc::new(Schema::new(vec![
                    Field::new("id", DataType::Int64, false),
                    Field::new("v", DataType::Int64, false),
                    Field::new("extra", DataType::Utf8, true),
                ])),
                vortex_config: VortexConfig {
                    sort_columns: vec!["v".to_string()],
                    schema_evolution: SchemaEvolutionMode::Widen,
                    ..writer_config
                },
                ..options
            })
            .await
            .expect("replica opens with its own settings and wider schema");
        assert_eq!(replica.schema().as_ref(), stored.schema.as_ref());
        let reopened = b.catalog.get_table(TABLE).await.expect("replica metadata");
        assert_eq!(reopened.table_id, stored.table_id);
        assert_eq!(reopened.schema, stored.schema);
        assert_eq!(
            serde_json::to_value(&reopened.vortex_config).expect("config"),
            serde_json::to_value(&stored.vortex_config).expect("config")
        );
        b.register(replica);
        let batches = b
            .ctx
            .sql("SELECT id, v FROM orders ORDER BY id")
            .await
            .expect("plan rows")
            .collect()
            .await
            .expect("read rows");
        let rows: Vec<_> = batches
            .iter()
            .flat_map(|batch| {
                let ids = batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .expect("ids");
                let values = batch
                    .column(1)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .expect("values");
                (0..batch.num_rows()).map(move |row| (ids.value(row), values.value(row)))
            })
            .collect();
        assert_eq!(rows, vec![(1, 10), (2, 20), (3, 30)]);
        for (head, expected) in heads.iter().zip(before) {
            assert_eq!(
                objects
                    .get(&head.location)
                    .await
                    .expect("head")
                    .bytes()
                    .await
                    .expect("head bytes"),
                expected
            );
        }
        assert!(
            requests.log().iter().all(|request| matches!(
                request.op,
                Op::Get | Op::GetConditional | Op::Head | Op::List
            )),
            "replica sends only reads"
        );
    }
}

fn schema() -> Arc<Schema> {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("v", DataType::Int64, false),
    ]))
}

/// One instance: its own catalog handle and session over the shared store.
struct Instance {
    catalog: Arc<dyn MetadataCatalog>,
    ctx: SessionContext,
}

#[tokio::test]
async fn replica_open_skips_orphan_dv_sweep() {
    use cayenne::metadata::{DeleteFile, DeletionType, InlineDeletes, InlineDeletesEncoding};

    const BACKLOG: usize = 20;
    crate::common::require_process_per_test("it installs the process-wide meter provider");
    let reader = telemetry::metrics_reader::MetricsReader::new_cumulative();
    opentelemetry::global::set_meter_provider(
        opentelemetry_sdk::metrics::SdkMeterProvider::builder()
            .with_reader(reader.clone())
            .build(),
    );

    let objects: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let (writer, data_url) = Instance::open(&objects, Access::Writer).await;
    let table = Arc::new(
        writer
            .builder(&objects, &data_url)
            .create(CreateTableOptions {
                table_name: TABLE.to_string(),
                schema: schema(),
                primary_key: Vec::new(),
                on_conflict: None,
                base_path: data_url.clone(),
                partition_column: None,
                vortex_config: VortexConfig::default(),
            })
            .await
            .expect("create the writer's table"),
    );
    writer
        .ctx
        .register_table(TABLE, Arc::clone(&table) as Arc<dyn TableProvider>)
        .expect("register the writer's table");
    writer.insert(1, 1).await.expect("write one live row");
    table.drain_in_flight_maintenance().await.expect("drain");
    let table_id = table.table_id();

    // Model a restart after a floor-advancing commit and before the writer
    // signalled cleanup. Empty key vectors at sequence 0 shadow no rows.
    writer
        .catalog
        .add_delete_files(
            (0..BACKLOG)
                .map(|_| {
                    let id = uuid::Uuid::now_v7().to_string();
                    DeleteFile {
                        path: format!("inline:{id}"),
                        delete_file_id: id,
                        table_id: table_id.to_string(),
                        source_data_file_path: None,
                        path_is_relative: false,
                        format: "arrow_ipc".to_string(),
                        delete_count: 0,
                        file_size_bytes: 0,
                        deletion_type: DeletionType::KeyBased,
                        sequence_number: 0,
                        reinsert_sequence: None,
                        inline: Some(InlineDeletes {
                            encoding: InlineDeletesEncoding::SortedKeys,
                            payload: Vec::new(),
                        }),
                    }
                })
                .collect(),
        )
        .await
        .expect("publish the backlog");

    let requests = Arc::new(FaultStore::new(Arc::clone(&objects)));
    let replica_store: Arc<dyn ObjectStore> = Arc::clone(&requests) as Arc<dyn ObjectStore>;
    let (replica, _) = Instance::open(&replica_store, Access::Replica).await;
    let warnings = SweepWarnings::default();
    let captured = warnings.clone();
    let _guard = tracing::subscriber::set_default(
        tracing_subscriber::fmt()
            .with_max_level(tracing::Level::WARN)
            .with_ansi(false)
            .with_writer(move || captured.clone())
            .finish(),
    );
    let replica_table = replica
        .builder(&replica_store, &data_url)
        .open(TABLE)
        .await
        .expect("open the table on the replica");
    replica_table
        .drain_in_flight_maintenance()
        .await
        .expect("drain the open-time sweep");
    {
        let captured = warnings.0.lock().expect("warning buffer");
        let captured = String::from_utf8_lossy(&captured);
        let sweep_warnings: Vec<_> = captured
            .lines()
            .filter(|line| line.contains("reclaimable deletion vector"))
            .collect();
        assert_eq!(
            (
                orphan_dv_sweep_count(&reader, "failed"),
                sweep_warnings.len()
            ),
            (0, 0),
            "replica open must not attempt orphan deletion-vector removal: {sweep_warnings:?}"
        );
    }
    assert_eq!(
        replica
            .catalog
            .get_table_delete_files(table_id)
            .await
            .expect("vectors")
            .len(),
        BACKLOG,
        "the writer's backlog remains on the replica"
    );
    assert!(
        requests.log().iter().all(|request| matches!(
            request.op,
            Op::Get | Op::GetConditional | Op::Head | Op::List
        )),
        "replica sends only reads"
    );

    table.drain_orphan_dv_sweep(BACKLOG).await;
    assert_eq!(orphan_dv_sweep_count(&reader, "reclaimed"), 1);
    assert_eq!(
        writer
            .catalog
            .get_table_delete_files(table_id)
            .await
            .expect("vectors")
            .len(),
        0,
        "the writer reclaims the same backlog"
    );
    replica.register(replica_table);
    assert_eq!(replica.count_and_sum().await, (1, 10));
    assert_eq!(writer.count_and_sum().await, (1, 10));
}

#[derive(Clone, Default)]
struct SweepWarnings(Arc<std::sync::Mutex<Vec<u8>>>);

impl std::io::Write for SweepWarnings {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0
            .lock()
            .expect("warning buffer")
            .extend_from_slice(buf);
        Ok(buf.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

fn orphan_dv_sweep_count(reader: &telemetry::metrics_reader::MetricsReader, outcome: &str) -> u64 {
    use opentelemetry_sdk::metrics::data::{AggregatedMetrics, MetricData, ResourceMetrics};
    use opentelemetry_sdk::metrics::reader::MetricReader as _;

    let mut metrics = ResourceMetrics::default();
    reader.collect(&mut metrics).expect("collect metrics");
    metrics
        .scope_metrics()
        .flat_map(opentelemetry_sdk::metrics::data::ScopeMetrics::metrics)
        .filter(|metric| metric.name() == "cayenne_maintenance_outcome_total")
        .filter_map(|metric| match metric.data() {
            AggregatedMetrics::U64(MetricData::Sum(sum)) => Some(sum),
            _ => None,
        })
        .flat_map(opentelemetry_sdk::metrics::data::Sum::data_points)
        .filter(|point| {
            [
                ("table", TABLE),
                ("op", "orphan_dv_sweep"),
                ("outcome", outcome),
            ]
            .into_iter()
            .all(|(key, value)| {
                point
                    .attributes()
                    .any(|attr| attr.key.as_str() == key && attr.value.as_str() == value)
            })
        })
        .map(opentelemetry_sdk::metrics::data::SumDataPoint::value)
        .sum()
}

impl Instance {
    /// Open the location; returns the instance and the data path a new
    /// dataset `TABLE` would get there.
    async fn open(store: &Arc<dyn ObjectStore>, access: Access) -> (Self, String) {
        let catalog = ObjectNativeCatalog::open_or_create_at_with_config(
            Arc::clone(store),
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
        let data_url = crate::common::location_data_url(&catalog, TABLE);
        (
            Self {
                catalog: Arc::new(catalog),
                ctx: SessionContext::new(),
            },
            data_url,
        )
    }

    fn builder(&self, store: &Arc<dyn ObjectStore>, data_url: &str) -> CayenneTableProviderBuilder {
        crate::common::table_builder_on_store(
            Arc::clone(&self.catalog),
            self.ctx.runtime_env(),
            ObjectStoreConfig {
                url: url::Url::parse(data_url).expect("data url"),
                store: Arc::clone(store),
            },
        )
    }

    fn register(&self, table: impl TableProvider + 'static) {
        self.ctx
            .register_table(TABLE, Arc::new(table))
            .expect("register");
    }

    async fn run(&self, sql: &str) -> datafusion::error::Result<()> {
        self.ctx.sql(sql).await?.collect().await.map(|_| ())
    }

    async fn insert(&self, first: i64, last: i64) -> datafusion::error::Result<()> {
        self.run(&format!(
            "INSERT INTO {TABLE} SELECT value AS id, value * 10 AS v FROM generate_series({first}, {last})"
        ))
        .await
    }

    async fn count_and_sum(&self) -> (i64, i64) {
        let batches = self
            .ctx
            .sql(&format!(
                "SELECT count(*), coalesce(sum(v), 0) FROM {TABLE}"
            ))
            .await
            .expect("plan")
            .collect()
            .await
            .expect("execute");
        let value = |column: usize| {
            batches[0]
                .column(column)
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("Int64")
                .value(0)
        };
        (value(0), value(1))
    }
}

/// `(count, sum(v))` of the rows `ids` with `v = id * 10`.
fn expected(ids: impl Iterator<Item = i64>) -> (i64, i64) {
    ids.fold((0, 0), |(count, sum), id| (count + 1, sum + id * 10))
}

/// How the scenario's table keeps its rows.
#[derive(Clone, Copy, Debug)]
struct Shape {
    /// A primary key with upserts, so a delete lands in deletion vectors.
    keyed: bool,
    /// Small writes inlined into the metastore rather than written as files.
    inline: bool,
}

/// A writes, B opens the same location as a replica and serves A's rows, A
/// keeps writing and deleting, and every query B starts after A's change was
/// acknowledged returns it. B sends no write to the location, and refuses one.
async fn writer_and_replica(shape: Shape) {
    let objects: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let replica_requests = Arc::new(FaultStore::new(Arc::clone(&objects)));
    let replica_store: Arc<dyn ObjectStore> = Arc::clone(&replica_requests) as Arc<dyn ObjectStore>;

    let (a, data_url) = Instance::open(&objects, Access::Writer).await;
    let vortex_config = if shape.inline {
        VortexConfig::default()
    } else {
        VortexConfig {
            inline_max_rows: 0,
            inline_max_bytes: 0,
            ..VortexConfig::default()
        }
    };
    let table = a
        .builder(&objects, &data_url)
        .create(CreateTableOptions {
            table_name: TABLE.to_string(),
            schema: schema(),
            primary_key: if shape.keyed {
                vec!["id".to_string()]
            } else {
                Vec::new()
            },
            on_conflict: shape
                .keyed
                .then(|| OnConflict::Upsert(ColumnReference::new(vec!["id".to_string()]))),
            base_path: data_url.clone(),
            partition_column: None,
            vortex_config,
        })
        .await
        .expect("create the table on A");
    a.register(table);
    a.insert(1, 100).await.expect("A writes 1..=100");
    assert_eq!(a.count_and_sum().await, expected(1..=100), "{shape:?}: A");

    let (b, _) = Instance::open(&replica_store, Access::Replica).await;
    let table = b
        .builder(&replica_store, &data_url)
        .open(TABLE)
        .await
        .expect("open the table on B");
    b.register(table);
    assert_eq!(
        b.count_and_sum().await,
        expected(1..=100),
        "{shape:?}: B serves what A committed before B opened"
    );
    // Unchanged head: B serves the same rows again.
    assert_eq!(
        b.count_and_sum().await,
        expected(1..=100),
        "{shape:?}: B again"
    );

    a.insert(101, 200)
        .await
        .expect("A keeps writing after B opened");
    assert_eq!(a.count_and_sum().await, expected(1..=200), "{shape:?}: A");
    assert_eq!(
        b.count_and_sum().await,
        expected(1..=200),
        "{shape:?}: a query B starts after A's insert was acknowledged returns it"
    );

    a.run(&format!("DELETE FROM {TABLE} WHERE id <= 50"))
        .await
        .expect("A deletes 1..=50");
    assert_eq!(a.count_and_sum().await, expected(51..=200), "{shape:?}: A");
    assert_eq!(
        b.count_and_sum().await,
        expected(51..=200),
        "{shape:?}: a query B starts after A's delete was acknowledged leaves those rows out"
    );

    let refused = b
        .insert(1_000, 1_000)
        .await
        .expect_err("B accepts no write");
    // B is a replica without a lease, so it knows no writer to name.
    let refusal = runtime_status::write_refused_off_writer_message(TABLE, None);
    assert!(
        refused.to_string().contains(&refusal),
        "{shape:?}: {refused}"
    );
    assert_eq!(
        b.count_and_sum().await,
        expected(51..=200),
        "{shape:?}: B after refusing"
    );

    let writes: Vec<String> = replica_requests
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
    assert!(
        writes.is_empty(),
        "{shape:?}: a replica writes nothing to the location: {writes:?}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_replica_follows_appends_and_deletes_in_files() {
    writer_and_replica(Shape {
        keyed: false,
        inline: false,
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_replica_follows_inlined_appends_and_deletes() {
    writer_and_replica(Shape {
        keyed: false,
        inline: true,
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_replica_follows_keyed_upserts_and_deletes_in_files() {
    writer_and_replica(Shape {
        keyed: true,
        inline: false,
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_replica_follows_keyed_inlined_upserts_and_deletes() {
    writer_and_replica(Shape {
        keyed: true,
        inline: true,
    })
    .await;
}

/// A transaction that replaces an inline row commits the replacement and the
/// tombstone that hides the old row in one record, so a replica query started
/// once the writer acknowledged the COMMIT serves exactly one row for the key:
/// the new one (regression test for #17121).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_replica_serves_one_row_per_key_after_a_transaction_replaces_an_inline_row() {
    let objects: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let (a, data_url) = Instance::open(&objects, Access::Writer).await;
    let table = Arc::new(
        a.builder(&objects, &data_url)
            .create(CreateTableOptions {
                table_name: TABLE.to_string(),
                schema: schema(),
                primary_key: vec!["id".to_string()],
                on_conflict: Some(OnConflict::Upsert(ColumnReference::new(vec![
                    "id".to_string(),
                ]))),
                base_path: data_url.clone(),
                partition_column: None,
                vortex_config: VortexConfig {
                    inline_max_rows: 1_000,
                    ..VortexConfig::default()
                },
            })
            .await
            .expect("create the table on A"),
    );
    a.ctx
        .register_table(TABLE, Arc::clone(&table) as Arc<dyn TableProvider>)
        .expect("register");
    a.insert(1, 100).await.expect("A writes 1..=100 inline");
    assert_eq!(
        a.catalog
            .get_inlined_data_stats(table.table_id())
            .await
            .expect("inline stats")
            .record_count,
        100,
        "precondition: every row the transactions replace is inline"
    );

    let (b, _) = Instance::open(&objects, Access::Replica).await;
    b.register(
        b.builder(&objects, &data_url)
            .open(TABLE)
            .await
            .expect("open the table on B"),
    );
    let one_row_per_key = |instance: &Instance| {
        let ctx = instance.ctx.clone();
        async move {
            let batches = ctx
                .sql(&format!(
                    "SELECT count(*), count(DISTINCT id), sum(v) FROM {TABLE}"
                ))
                .await
                .expect("plan")
                .collect()
                .await
                .expect("execute");
            let value = |column: usize| {
                batches[0]
                    .column(column)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .expect("Int64")
                    .value(0)
            };
            (value(0), value(1), value(2))
        }
    };
    let (count, sum) = expected(1..=100);
    assert_eq!(one_row_per_key(&b).await, (count, count, sum), "B before");

    for id in 1..=3_i64 {
        let txn = cayenne::CayenneTransaction::new();
        let token = table.transaction_write_token().await;
        txn.register(
            table.table_id().to_string(),
            token.clone(),
            table.clone_for_write_operations(),
        );
        let batch = arrow::array::RecordBatch::try_new(
            schema(),
            vec![
                Arc::new(Int64Array::from(vec![id])),
                Arc::new(Int64Array::from(vec![0_i64])),
            ],
        )
        .expect("batch");
        let staged = table
            .begin_staged_upsert_occ(token, crate::common::single_batch_stream(batch), 1)
            .await
            .expect("stage the upsert");
        txn.set_staged(table.table_id(), staged);
        txn.commit().await.expect("the transaction commits");

        // Rows 1..=id now hold 0.
        let sum = sum - (1..=id).map(|replaced| replaced * 10).sum::<i64>();
        assert_eq!(
            one_row_per_key(&b).await,
            (count, count, sum),
            "B after the transaction that replaced id {id}"
        );
        assert_eq!(
            one_row_per_key(&a).await,
            (count, count, sum),
            "A after the transaction that replaced id {id}"
        );
    }
}

#[tokio::test]
async fn a_writer_opens_a_provider_during_a_commit() {
    use object_store_sim::fault::Fault;
    use std::time::Duration;

    let requests = Arc::new(FaultStore::new(Arc::new(InMemory::new())));
    let store: Arc<dyn ObjectStore> = Arc::clone(&requests) as Arc<dyn ObjectStore>;
    let (writer, data_url) = Instance::open(&store, Access::Writer).await;
    let table = writer
        .builder(&store, &data_url)
        .create(CreateTableOptions {
            table_name: TABLE.to_string(),
            schema: schema(),
            primary_key: Vec::new(),
            on_conflict: None,
            base_path: data_url.clone(),
            partition_column: None,
            vortex_config: VortexConfig::default(),
        })
        .await
        .expect("create writer table");
    writer.register(table);
    writer.insert(1, 1).await.expect("commit first row");

    let writer = Arc::new(writer);
    requests.arm(
        Op::Cas,
        |path| path.filename() == Some("head"),
        Fault::Stall,
    );
    let commit = tokio::spawn({
        let writer = Arc::clone(&writer);
        async move { writer.insert(2, 2).await }
    });
    let held = tokio::time::timeout(Duration::from_secs(10), requests.wait_held(None))
        .await
        .expect("second insert reaches its commit");
    let opened = tokio::time::timeout(
        Duration::from_secs(2),
        writer.builder(&store, &data_url).open(TABLE),
    )
    .await;
    requests.deliver(held).await.expect("deliver held commit");
    requests.answer(held).expect("answer held commit");
    commit
        .await
        .expect("insert task")
        .expect("commit second row");

    let provider = opened
        .expect("writer opens while commit is held")
        .expect("open writer table");
    assert_eq!(provider.schema(), schema());
    let from = requests.log().len();
    assert_eq!(writer.count_and_sum().await, (2, 30));
    assert_eq!(
        head_polls(&requests, from),
        0,
        "the writer uses local state"
    );
}

/// Concurrent queries on a replica share one read of the dataset head, and a
/// query only shares a read sent after it started. One query's read is held in
/// flight while A commits and sixteen more queries start: those sixteen cannot
/// use the held read, sent before they started, so they share exactly one
/// more, and every query returns A's commit.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_replica_queries_share_one_head_read_sent_after_they_start() {
    let objects: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let replica_requests = Arc::new(FaultStore::new(Arc::clone(&objects)));
    let replica_store: Arc<dyn ObjectStore> = Arc::clone(&replica_requests) as Arc<dyn ObjectStore>;

    let (a, data_url) = Instance::open(&objects, Access::Writer).await;
    let table = a
        .builder(&objects, &data_url)
        .create(CreateTableOptions {
            table_name: TABLE.to_string(),
            schema: schema(),
            primary_key: Vec::new(),
            on_conflict: None,
            base_path: data_url.clone(),
            partition_column: None,
            vortex_config: VortexConfig::default(),
        })
        .await
        .expect("create the table on A");
    a.register(table);
    a.insert(1, 100).await.expect("A writes 1..=100");

    let (b, _) = Instance::open(&replica_store, Access::Replica).await;
    let table = b
        .builder(&replica_store, &data_url)
        .open(TABLE)
        .await
        .expect("open the table on B");
    b.register(table);
    let b = Arc::new(b);
    assert_eq!(b.count_and_sum().await, expected(1..=100), "B before");

    let is_head = |path: &Path| path.filename() == Some("head");
    let head_polls = |from: usize| {
        replica_requests.log()[from..]
            .iter()
            .filter(|request| request.op == Op::GetConditional && is_head(&request.path))
            .count()
    };
    let from = replica_requests.log().len();
    replica_requests.gate_polls(is_head);

    // The first query's read of the head is held before it is sent.
    let first = tokio::spawn({
        let b = Arc::clone(&b);
        async move { b.count_and_sum().await }
    });
    tokio::time::timeout(
        std::time::Duration::from_secs(30),
        replica_requests.wait_gated(1),
    )
    .await
    .expect("a query on B confirms the head with a read sent after it started");

    a.insert(101, 200).await.expect("A writes 101..=200");

    // Sixteen queries start after A's commit, while the first read is held:
    // each runs until it waits for the read in flight.
    let mut later: Vec<_> = (0..16)
        .map(|_| {
            let b = Arc::clone(&b);
            Box::pin(async move { b.count_and_sum().await })
        })
        .collect();
    for query in &mut later {
        assert!(
            futures::poll!(query.as_mut()).is_pending(),
            "a later query waits for the read in flight"
        );
    }

    replica_requests.open_reads();
    assert_eq!(
        first.await.expect("first query"),
        expected(1..=200),
        "the first query"
    );
    for (index, query) in later.into_iter().enumerate() {
        assert_eq!(
            query.await,
            expected(1..=200),
            "later query {index} returns A's commit"
        );
    }
    assert_eq!(
        head_polls(from),
        2,
        "the held read, and one more shared by the sixteen later queries"
    );
}

/// A writer and a replica of an unkeyed table with rows 1..=100, the replica's
/// table built with `reuse` and serving views up to `lag` old (`None`: the
/// builder's default), its requests recorded.
async fn writer_and_replica_with(
    reuse: ScanViewReuse,
    lag: Option<std::time::Duration>,
) -> (
    Instance,
    Instance,
    Arc<CayenneTableProvider>,
    Arc<FaultStore>,
) {
    let objects: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let replica_requests = Arc::new(FaultStore::new(Arc::clone(&objects)));
    let replica_store: Arc<dyn ObjectStore> = Arc::clone(&replica_requests) as Arc<dyn ObjectStore>;

    let (a, data_url) = Instance::open(&objects, Access::Writer).await;
    let table = a
        .builder(&objects, &data_url)
        .create(CreateTableOptions {
            table_name: TABLE.to_string(),
            schema: schema(),
            primary_key: Vec::new(),
            on_conflict: None,
            base_path: data_url.clone(),
            partition_column: None,
            vortex_config: VortexConfig::default(),
        })
        .await
        .expect("create the table on A");
    a.register(table);
    a.insert(1, 100).await.expect("A writes 1..=100");

    let (b, _) = Instance::open(&replica_store, Access::Replica).await;
    let mut builder = b
        .builder(&replica_store, &data_url)
        .with_scan_view_reuse(reuse);
    if let Some(lag) = lag {
        builder = builder.with_replica_view_lag(lag);
    }
    let table = Arc::new(builder.open(TABLE).await.expect("open the table on B"));
    b.ctx
        .register_table(TABLE, Arc::clone(&table) as Arc<dyn TableProvider>)
        .expect("register");
    (a, b, table, replica_requests)
}

/// Conditional reads of a dataset head recorded from `from` on.
fn head_polls(requests: &FaultStore, from: usize) -> usize {
    requests.log()[from..]
        .iter()
        .filter(|request| {
            request.op == Op::GetConditional && request.path.filename() == Some("head")
        })
        .count()
}

/// A replica's query serves its cached view for the replica's lag without
/// reading the location, so a commit made meanwhile shows only once the view
/// is older than the lag and a query confirms the head again. The lag applies
/// whatever the table's own reuse mode: here a `full` dataset's
/// (`UntilInvalidated`), which a commit on its writer would invalidate.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_replica_serves_its_view_for_its_lag_then_confirms_the_head() {
    let lag = std::time::Duration::from_secs(2);
    let (a, b, _table, requests) =
        writer_and_replica_with(ScanViewReuse::UntilInvalidated, Some(lag)).await;
    let first_confirmed = std::time::Instant::now();
    assert_eq!(
        b.count_and_sum().await,
        expected(1..=100),
        "B's first query"
    );

    a.insert(101, 200).await.expect("A writes 101..=200");
    let from = requests.log().len();
    assert_eq!(
        b.count_and_sum().await,
        expected(1..=100),
        "within its lag, B serves the view it confirmed before A's commit"
    );
    assert_eq!(head_polls(&requests, from), 0, "and reads nothing to do so");

    let deadline = first_confirmed + lag * 5;
    loop {
        let answer = b.count_and_sum().await;
        if answer == expected(1..=200) {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "B still serves {answer:?} {:?} after its first confirmation",
            first_confirmed.elapsed()
        );
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    assert!(
        first_confirmed.elapsed() >= lag,
        "B showed A's commit only once its view was older than its lag"
    );
    assert!(
        head_polls(&requests, from) >= 1,
        "a query past the lag confirmed the head"
    );
}

/// While queries use a replica's table, the background refresh confirms the
/// head and rebuilds the view ahead of them, so a query after a commit finds a
/// fresh view and reads nothing itself.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_replica_refreshes_its_view_in_the_background_while_queried() {
    let lag = std::time::Duration::from_secs(6);
    let (a, b, table, requests) =
        writer_and_replica_with(ScanViewReuse::UntilInvalidated, Some(lag)).await;
    table.init_scan_view_cache();
    assert_eq!(
        b.count_and_sum().await,
        expected(1..=100),
        "B's first query"
    );

    let from = requests.log().len();
    a.insert(101, 200).await.expect("A writes 101..=200");
    tokio::time::timeout(lag * 2, async {
        while head_polls(&requests, from) == 0 {
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the background refresh confirms the head while no query runs");

    // The refresh rebuilt the view after confirming the head; the next round is
    // half a lag away, so this query is served by that view.
    let before = requests.log().len();
    assert_eq!(
        b.count_and_sum().await,
        expected(1..=200),
        "B's next query shows A's commit"
    );
    assert_eq!(head_polls(&requests, before), 0, "and reads nothing itself");
}

/// The background refresh of a queried replica starts a round every half lag,
/// however long the round before it took to read the head, so the next view is
/// built before this one is older than the lag. A round that takes longer than
/// that ends before the next one starts, and a failed one is followed by a whole
/// pause.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_replica_starts_its_refresh_rounds_half_a_lag_apart() {
    let lag = std::time::Duration::from_secs(4);
    let half = lag / 2;
    let (_a, b, table, requests) =
        writer_and_replica_with(ScanViewReuse::UntilInvalidated, Some(lag)).await;
    let is_head = |path: &Path| path.filename() == Some("head");
    // When the next round reads the head. The read is held from then on.
    let next_round = async || {
        tokio::time::timeout(lag * 2, requests.wait_gated(1))
            .await
            .expect("a round reads the head");
        std::time::Instant::now()
    };
    b.count_and_sum().await;
    requests.gate_polls(is_head);
    table.init_scan_view_cache();

    let mut started = next_round().await;
    // The shortest pause between two rounds.
    let pause = std::time::Duration::from_millis(100);
    for (held, expected) in [(half * 3 / 4, half), (half * 3 / 2, half * 3 / 2 + pause)] {
        tokio::time::sleep(held).await;
        let from = requests.log().len();
        requests.open_reads();
        while head_polls(&requests, from) == 0 {
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
        // Keeps the table in use, and waits for the round if its view is needed.
        b.count_and_sum().await;
        requests.gate_polls(is_head);
        let next = next_round().await;
        let apart = next - started;
        assert!(
            apart >= expected && apart < expected + half / 2,
            "a round that took {held:?} began {apart:?} before the next one"
        );
        started = next;
    }

    tokio::time::sleep(half / 2).await;
    requests.fail_while(Op::GetConditional, is_head);
    let failed = std::time::Instant::now();
    requests.open_reads();
    tokio::time::sleep(half / 4).await;
    requests.clear_rules();
    requests.gate_polls(is_head);
    let apart = next_round().await - failed;
    assert!(
        apart >= half,
        "the next round began {apart:?} after a failed one"
    );
    requests.open_reads();
}

/// A replica built without a view lag, or with a zero one
/// (`CAYENNE_SCAN_VIEW_FRESHNESS_MS=0`), is strict whatever view lag the table
/// allows its writer: a query serves every commit acknowledged before it
/// started.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_replica_with_no_view_lag_serves_every_commit_acknowledged_before_a_query() {
    for (reuse, lag) in [
        (ScanViewReuse::UntilInvalidated, None),
        (
            ScanViewReuse::WithinLag(std::time::Duration::from_secs(3_600)),
            None,
        ),
        (
            ScanViewReuse::UntilInvalidated,
            Some(std::time::Duration::ZERO),
        ),
    ] {
        let (a, b, _table, requests) = writer_and_replica_with(reuse, lag).await;
        assert_eq!(
            b.count_and_sum().await,
            expected(1..=100),
            "{reuse:?}, lag {lag:?}: B before"
        );
        a.insert(101, 200).await.expect("A writes 101..=200");
        let from = requests.log().len();
        assert_eq!(
            b.count_and_sum().await,
            expected(1..=200),
            "{reuse:?}, lag {lag:?}: B's next query returns A's commit"
        );
        assert_eq!(
            head_polls(&requests, from),
            1,
            "{reuse:?}, lag {lag:?}: after one read of the head"
        );
    }
}

/// A location's identity is recorded once in the location: instances that
/// reach it by different spellings of its URL read the same one, a replica
/// reads the one its writer recorded, and another location has its own.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_location_has_one_identity_however_it_is_reached() {
    let open = |store: Arc<dyn ObjectStore>, location: &'static str, access: Access| async move {
        ObjectNativeCatalog::open_or_create_at_with_config(
            store,
            Path::from(crate::common::LOCATION_CATALOG),
            location,
            NativeCatalogConfig {
                access,
                ..NativeCatalogConfig::default()
            },
        )
        .await
        .expect("open the object-native catalog")
    };
    let objects: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let writer = open(Arc::clone(&objects), LOCATION, Access::Writer).await;
    let replica = open(
        Arc::clone(&objects),
        "s3://bucket/state/cayenne/v1/",
        Access::Replica,
    )
    .await;
    let id = writer.location_id().await.expect("the writer's identity");
    assert!(uuid::Uuid::parse_str(&id).is_ok(), "a UUID: {id}");
    assert_eq!(
        replica.location_id().await.expect("the replica's identity"),
        id,
        "the replica reads the identity its writer recorded"
    );
    assert_eq!(
        writer.location_id().await.expect("asked again"),
        id,
        "recorded once"
    );

    let elsewhere = open(Arc::new(InMemory::new()), LOCATION, Access::Writer).await;
    assert_ne!(
        elsewhere
            .location_id()
            .await
            .expect("another location's identity"),
        id,
        "another location at the same URL has an identity of its own"
    );
}

/// A replica follows both live CDC evolution and registration-time schema
/// publication without reopening, for files and an inline corpus.
#[tokio::test]
async fn replica_adopts_committed_schema() {
    use arrow_tools::schema_evolution::{EvolutionContext, SchemaEvolution, classify};

    for live in [false, true] {
        for inline in [false, true] {
            let objects: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
            let (a, data_url) = Instance::open(&objects, Access::Writer).await;
            let initial = Arc::new(Schema::new(vec![
                Field::new("id", DataType::Int64, false),
                Field::new("v", DataType::Int32, false),
            ]));
            let mut writer = Arc::new(
                a.builder(&objects, &data_url)
                    .create(CreateTableOptions {
                        table_name: TABLE.to_string(),
                        schema: Arc::clone(&initial),
                        primary_key: Vec::new(),
                        on_conflict: None,
                        base_path: data_url.clone(),
                        partition_column: None,
                        vortex_config: VortexConfig {
                            inline_max_rows: if inline { 1000 } else { 0 },
                            inline_max_bytes: if inline { 1_000_000 } else { 0 },
                            ..VortexConfig::default()
                        },
                    })
                    .await
                    .expect("create writer"),
            );
            a.ctx
                .register_table(TABLE, Arc::clone(&writer) as Arc<dyn TableProvider>)
                .expect("register writer");
            a.run("INSERT INTO orders VALUES (1, 7)")
                .await
                .expect("initial row");
            let (b, _) = Instance::open(&objects, Access::Replica).await;
            let replica = Arc::new(
                b.builder(&objects, &data_url)
                    .open(TABLE)
                    .await
                    .expect("open replica"),
            );
            b.ctx
                .register_table(TABLE, Arc::clone(&replica) as Arc<dyn TableProvider>)
                .expect("register replica");
            assert_eq!(b.count_and_sum().await, (1, 7));
            // Followed before the change: the replica holds these rows at the old width.
            a.run("INSERT INTO orders VALUES (0, 0)")
                .await
                .expect("second row");
            assert_eq!(b.count_and_sum().await, (2, 7));

            let evolved = Arc::new(Schema::new(vec![
                Field::new("id", DataType::Int64, false),
                Field::new("v", DataType::Int64, false),
                Field::new("extra", DataType::Utf8, true),
            ]));
            if live {
                let SchemaEvolution::Widening(plan) = classify(
                    &initial,
                    &evolved,
                    &EvolutionContext {
                        constraint_columns: &[],
                    },
                ) else {
                    panic!("the change must widen");
                };
                writer
                    .evolve_schema_live(&plan)
                    .await
                    .expect("live evolution");
            } else {
                a.ctx.deregister_table(TABLE).expect("unregister writer");
                drop(writer);
                let metadata = a.catalog.get_table(TABLE).await.expect("stored writer");
                a.catalog
                    .update_table_schema(&metadata.table_id, &evolved)
                    .await
                    .expect("registration schema publication");
                writer = Arc::new(
                    a.builder(&objects, &data_url)
                        .open(TABLE)
                        .await
                        .expect("open evolved writer"),
                );
                a.ctx
                    .register_table(TABLE, Arc::clone(&writer) as Arc<dyn TableProvider>)
                    .expect("replace writer");
            }
            a.run("INSERT INTO orders VALUES (2, 3000000001, 'wide')")
                .await
                .unwrap_or_else(|error| panic!("wide row (live={live}, inline={inline}): {error}"));
            writer
                .flush_pending_maintenance()
                .await
                .expect("drain writer statistics");
            assert_eq!(
                a.count_and_sum().await,
                (3, 3_000_000_008),
                "live={live}, inline={inline}"
            );

            // This scan confirms the head using a column whose type did not change.
            let ids = b
                .ctx
                .sql("SELECT id FROM orders ORDER BY id")
                .await
                .expect("plan confirmation")
                .collect()
                .await
                .expect("confirm head");
            let ids: Vec<i64> = ids
                .iter()
                .flat_map(|batch| {
                    batch
                        .column(0)
                        .as_any()
                        .downcast_ref::<Int64Array>()
                        .expect("id")
                        .values()
                        .iter()
                        .copied()
                })
                .collect();
            assert_eq!(ids, vec![0, 1, 2], "live={live}, inline={inline}");
            assert_eq!(
                replica
                    .schema()
                    .field_with_name("v")
                    .expect("v")
                    .data_type(),
                &DataType::Int64
            );

            let batches = b
                .ctx
                .sql("SELECT id, v, extra FROM orders ORDER BY id")
                .await
                .expect("plan adopted schema")
                .collect()
                .await
                .expect("read adopted schema");
            let rows: Vec<(i64, i64, Option<String>)> = batches
                .iter()
                .flat_map(|batch| {
                    let id = batch
                        .column(0)
                        .as_any()
                        .downcast_ref::<Int64Array>()
                        .expect("id");
                    let v = batch
                        .column(1)
                        .as_any()
                        .downcast_ref::<Int64Array>()
                        .expect("v");
                    // Query output may use view strings; cast to the stored string representation.
                    let extra =
                        arrow::compute::cast(batch.column(2), &DataType::Utf8).expect("extra Utf8");
                    let extra = extra.as_any().downcast_ref::<StringArray>().expect("extra");
                    (0..batch.num_rows())
                        .map(|i| {
                            (
                                id.value(i),
                                v.value(i),
                                (!extra.is_null(i)).then(|| extra.value(i).to_string()),
                            )
                        })
                        .collect::<Vec<_>>()
                })
                .collect();
            assert_eq!(
                rows,
                vec![
                    (0, 0, None),
                    (1, 7, None),
                    (2, 3_000_000_001, Some("wide".to_string()))
                ],
                "live={live}, inline={inline}"
            );

            assert_eq!(
                b.count_and_sum().await,
                (3, 3_000_000_008),
                "live={live}, inline={inline}"
            );
            let filtered = b
                .ctx
                .sql("SELECT v FROM orders WHERE extra = 'wide' AND v > 2147483647")
                .await
                .expect("plan inline pruning at adopted width")
                .collect()
                .await
                .expect("execute filtered scan");
            let values: Vec<i64> = filtered
                .iter()
                .flat_map(|batch| {
                    batch
                        .column(0)
                        .as_any()
                        .downcast_ref::<Int64Array>()
                        .expect("v")
                        .values()
                        .iter()
                        .copied()
                })
                .collect();
            assert_eq!(values, vec![3_000_000_001], "live={live}, inline={inline}");
        }
    }
}

/// The count of `orders` rows `ctx` answers for `predicate`.
async fn count_where(ctx: &SessionContext, predicate: &str) -> i64 {
    let batches = ctx
        .sql(&format!("SELECT count(*) FROM {TABLE} WHERE {predicate}"))
        .await
        .expect("plan count")
        .collect()
        .await
        .expect("execute count");
    batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .expect("count")
        .value(0)
}

/// A widening that changes a timestamp's unit (`Second` to `Millisecond`)
/// keeps every row: a filter on the column prunes no file whose rows match,
/// on the writer that evolves and on a replica that takes the schema up.
#[tokio::test]
async fn timestamp_unit_widening_keeps_matching_rows() {
    use arrow_tools::schema_evolution::{EvolutionContext, SchemaEvolution, classify};
    use datafusion::arrow::datatypes::TimeUnit;

    let objects: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let (a, data_url) = Instance::open(&objects, Access::Writer).await;
    let seconds = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("ts", DataType::Timestamp(TimeUnit::Second, None), false),
    ]));
    let writer = Arc::new(
        a.builder(&objects, &data_url)
            .create(CreateTableOptions {
                table_name: TABLE.to_string(),
                schema: Arc::clone(&seconds),
                primary_key: Vec::new(),
                on_conflict: None,
                base_path: data_url.clone(),
                partition_column: None,
                vortex_config: VortexConfig {
                    inline_max_rows: 0,
                    inline_max_bytes: 0,
                    ..VortexConfig::default()
                },
            })
            .await
            .expect("create writer"),
    );
    a.ctx
        .register_table(TABLE, Arc::clone(&writer) as Arc<dyn TableProvider>)
        .expect("register writer");
    // 2026-01-01T00:00:00Z and a day later, one file each.
    for (id, ts) in [(1, 1_767_225_600_i64), (2, 1_767_312_000_i64)] {
        a.run(&format!(
            "INSERT INTO {TABLE} VALUES ({id}, to_timestamp_seconds({ts}))"
        ))
        .await
        .expect("write row");
    }
    writer
        .flush_pending_maintenance()
        .await
        .expect("drain writer statistics");
    let predicate = "ts >= TIMESTAMP '2026-01-01 00:00:00'";
    assert_eq!(
        count_where(&a.ctx, predicate).await,
        2,
        "before the widening"
    );
    writer.wait_for_scan_file_statistics_persistence().await;

    let (b, _) = Instance::open(&objects, Access::Replica).await;
    let replica = Arc::new(
        b.builder(&objects, &data_url)
            .open(TABLE)
            .await
            .expect("open replica"),
    );
    b.ctx
        .register_table(TABLE, Arc::clone(&replica) as Arc<dyn TableProvider>)
        .expect("register replica");
    assert_eq!(count_where(&b.ctx, predicate).await, 2, "replica before");

    let millis = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new(
            "ts",
            DataType::Timestamp(TimeUnit::Millisecond, None),
            false,
        ),
    ]));
    let SchemaEvolution::Widening(plan) = classify(
        &seconds,
        &millis,
        &EvolutionContext {
            constraint_columns: &[],
        },
    ) else {
        panic!("Second -> Millisecond must widen");
    };
    writer
        .evolve_schema_live(&plan)
        .await
        .expect("live evolution");
    writer
        .flush_pending_maintenance()
        .await
        .expect("drain writer statistics");

    for (who, ctx) in [("writer", &a.ctx), ("replica", &b.ctx)] {
        // A fresh session plan, so no plan of the old schema is reused.
        assert_eq!(
            count_where(ctx, "id > 0").await,
            2,
            "{who}: every row after the widening"
        );
        assert_eq!(
            count_where(ctx, predicate).await,
            2,
            "{who}: rows on or after 2026-01-01 after the widening"
        );
        assert_eq!(
            count_where(ctx, "ts >= TIMESTAMP '2026-01-02 00:00:00'").await,
            1,
            "{who}: rows on or after 2026-01-02 after the widening"
        );
    }
}

/// A stored schema the replica cannot widen to fails every query of the
/// replica, a `count(*)` answered from statistics included, rather than serve
/// the rows it held before the change.
#[tokio::test]
async fn replica_refuses_a_stored_schema_it_cannot_widen_to() {
    let objects: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let (a, data_url) = Instance::open(&objects, Access::Writer).await;
    let writer = Arc::new(
        a.builder(&objects, &data_url)
            .create(CreateTableOptions {
                table_name: TABLE.to_string(),
                schema: schema(),
                primary_key: Vec::new(),
                on_conflict: None,
                base_path: data_url.clone(),
                partition_column: None,
                vortex_config: VortexConfig {
                    inline_max_rows: 0,
                    inline_max_bytes: 0,
                    ..VortexConfig::default()
                },
            })
            .await
            .expect("create writer"),
    );
    a.ctx
        .register_table(TABLE, Arc::clone(&writer) as Arc<dyn TableProvider>)
        .expect("register writer");
    a.insert(1, 3).await.expect("write rows");
    writer
        .flush_pending_maintenance()
        .await
        .expect("drain writer statistics");

    let (b, _) = Instance::open(&objects, Access::Replica).await;
    b.register(
        b.builder(&objects, &data_url)
            .open(TABLE)
            .await
            .expect("open replica"),
    );
    assert_eq!(b.count_and_sum().await, (3, 60));

    // The writer stores a schema that narrows `v`, then writes under it.
    let narrowed = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("v", DataType::Int32, false),
    ]));
    let metadata = a.catalog.get_table(TABLE).await.expect("stored writer");
    a.catalog
        .update_table_schema(&metadata.table_id, &narrowed)
        .await
        .expect("store the narrowed schema");
    a.ctx.deregister_table(TABLE).expect("unregister writer");
    drop(writer);
    let writer = Arc::new(
        a.builder(&objects, &data_url)
            .open(TABLE)
            .await
            .expect("reopen writer at the narrowed schema"),
    );
    a.ctx
        .register_table(TABLE, Arc::clone(&writer) as Arc<dyn TableProvider>)
        .expect("register writer");
    a.run(&format!("INSERT INTO {TABLE} VALUES (4, 40)"))
        .await
        .expect("write under the narrowed schema");
    writer
        .flush_pending_maintenance()
        .await
        .expect("drain writer statistics");

    for sql in [
        format!("SELECT id, v FROM {TABLE}"),
        format!("SELECT count(*) FROM {TABLE}"),
        format!("SELECT id, v FROM {TABLE}"),
        format!("SELECT count(*) FROM {TABLE}"),
    ] {
        let answer = async { b.ctx.sql(&sql).await?.collect().await }.await;
        match answer {
            Err(error) => assert!(
                error.to_string().contains("cannot widen to"),
                "{sql}: {error}"
            ),
            Ok(batches) => panic!(
                "{sql}: the replica answered {} under a stored schema it cannot widen to",
                arrow::util::pretty::pretty_format_batches(&batches).expect("format")
            ),
        }
    }
}

const COPY_LOCATION: &str = "s3://copy/state";

pub(super) async fn open_read_replica(
    store: Arc<dyn ObjectStore>,
) -> Result<ObjectNativeCatalog, cayenne::CatalogError> {
    use cayenne::metastore::object_native::ReplicatedLocation;

    ObjectNativeCatalog::open_read_replica_at(
        store,
        Path::from(crate::common::LOCATION_CATALOG),
        ReplicatedLocation {
            recorded_address: Arc::from("s3://bucket/state"),
            configured_address: Arc::from(COPY_LOCATION),
        },
        NativeCatalogConfig::default(),
    )
    .await
}

async fn open_copy_test_writer(store: Arc<dyn ObjectStore>) -> ObjectNativeCatalog {
    ObjectNativeCatalog::open_or_create_at(
        store,
        Path::from(crate::common::LOCATION_CATALOG),
        LOCATION,
    )
    .await
    .expect("open the writer's catalog")
}

fn assert_no_mutations(requests: &FaultStore, from: usize) {
    let log = requests.log();
    let mutations: Vec<_> = log[from..]
        .iter()
        .filter(|request| {
            !matches!(
                request.op,
                Op::Get | Op::GetConditional | Op::Head | Op::List
            )
        })
        .map(|request| (request.op, &request.path))
        .collect();
    assert_eq!(mutations.len(), 0, "mutating requests: {mutations:?}");
}

fn copy_test_options(catalog: &ObjectNativeCatalog, name: &str) -> CreateTableOptions {
    CreateTableOptions {
        table_name: name.to_string(),
        schema: schema(),
        primary_key: Vec::new(),
        on_conflict: None,
        base_path: crate::common::location_data_url(catalog, name),
        partition_column: None,
        vortex_config: VortexConfig::default(),
    }
}

#[tokio::test]
async fn a_copy_opens_prepared_state_without_recovering_it() {
    use cayenne::catalog::CatalogPublication;
    use object_store_occ::headlog::{HeadLogConfig, Writer, head_generation};
    use object_store_sim::fault::Fault;
    use std::time::Duration;

    let requests = Arc::new(FaultStore::new(Arc::new(InMemory::new())));
    let store: Arc<dyn ObjectStore> = Arc::clone(&requests) as Arc<dyn ObjectStore>;
    let writer = Arc::new(open_copy_test_writer(Arc::clone(&store)).await);
    let options = copy_test_options(&writer, TABLE);
    let writer_instance = Instance {
        catalog: Arc::clone(&writer) as Arc<dyn MetadataCatalog>,
        ctx: SessionContext::new(),
    };
    let table = Arc::new(
        writer_instance
            .builder(&store, &options.base_path)
            .create(options.clone())
            .await
            .expect("create writer table"),
    );
    writer_instance
        .ctx
        .register_table(TABLE, Arc::clone(&table) as Arc<dyn TableProvider>)
        .expect("register writer table");
    writer_instance
        .run("INSERT INTO orders VALUES (2, 29), (1, 11)")
        .await
        .expect("commit the input rows");
    table
        .drain_in_flight_maintenance()
        .await
        .expect("settle the writer's maintenance before simulating its stop");
    drop(table);
    let orders = writer.get_table(TABLE).await.expect("orders").table_id;
    let audit = writer
        .create_table(copy_test_options(&writer, "audit"))
        .await
        .expect("create audit");
    let logs = [
        writer.dataset_log(TABLE).expect("orders log"),
        writer.dataset_log("audit").expect("audit log"),
    ];

    requests.arm(
        Op::Create,
        |path| path.filename() == Some("decision"),
        Fault::Hold,
    );
    let coordinator = tokio::spawn({
        let writer = Arc::clone(&writer);
        let orders = orders.clone();
        async move {
            let publications =
                [orders.as_str(), audit.as_str()].map(|table_id| CatalogPublication {
                    table_id,
                    snapshot_id: "uncommitted",
                    snapshot_sequence: 10,
                    insert_sequence: None,
                    delete_files: &[],
                    insert_pk_bytes: &[],
                    inline_tombstone: None,
                    pending_durable_flips: &[],
                    dirty_pk_bytes: std::borrow::Cow::Borrowed(&[]),
                    files: &[],
                    joins_current_snapshot: false,
                    full_text_runs: &[],
                    lookup_runs: &[],
                });
            writer.commit_publications(&publications).await
        }
    });
    tokio::time::timeout(Duration::from_secs(10), requests.wait_held(None))
        .await
        .expect("the coordinator prepared both logs before deciding");
    coordinator.abort();
    assert!(coordinator.await.is_err_and(|error| error.is_cancelled()));
    requests.clear_rules();
    assert!(writer.has_prepared_transaction(&orders).await);
    drop(writer_instance);
    drop(writer);

    // The writer can stop after fencing the participants, before recording
    // the abort. A copy may receive both fenced heads before the decision.
    for log in logs {
        let generation = head_generation(store.as_ref(), &log)
            .await
            .expect("read generation")
            .expect("head exists");
        Writer::take_over(
            Arc::clone(&store),
            log,
            HeadLogConfig::default(),
            generation + 1,
        )
        .await
        .expect("fence the stopped coordinator");
    }

    let from = requests.log().len();
    let opened = open_read_replica(Arc::clone(&store)).await;
    assert_no_mutations(&requests, from);
    let copy = Arc::new(opened.expect("open the prepared state"));
    copy.init().await.expect("init copy");
    let stored = copy.get_table(TABLE).await.expect("orders on the copy");
    assert!(copy.has_prepared_transaction(&orders).await);
    assert!(stored.path.starts_with(COPY_LOCATION), "{}", stored.path);
    let instance = Instance {
        catalog: Arc::clone(&copy) as Arc<dyn MetadataCatalog>,
        ctx: SessionContext::new(),
    };
    instance.register(
        instance
            .builder(&store, &stored.path)
            .create(CreateTableOptions {
                base_path: stored.path,
                ..options
            })
            .await
            .expect("open the copy's table"),
    );
    let batches = instance
        .ctx
        .sql("SELECT id, v FROM orders ORDER BY id")
        .await
        .expect("plan committed rows")
        .collect()
        .await
        .expect("read committed rows");
    let rows: Vec<_> = batches
        .iter()
        .flat_map(|batch| {
            let ints = |column| {
                batch
                    .column(column)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .expect("Int64")
            };
            (0..batch.num_rows()).map(move |row| (ints(0).value(row), ints(1).value(row)))
        })
        .collect();
    assert_eq!(rows, [(1, 11), (2, 29)]);
    assert_no_mutations(&requests, from);

    let from = requests.log().len();
    let reopened = open_copy_test_writer(Arc::clone(&store)).await;
    assert!(!reopened.has_prepared_transaction(&orders).await);
    assert!(requests.log()[from..].iter().any(|request| {
        request.op == Op::Create && request.path.filename() == Some("decision")
    }));
    assert_eq!(
        reopened
            .get_snapshot_sequence(&orders, "uncommitted")
            .await
            .expect("read writer state"),
        None
    );
}

#[tokio::test]
async fn a_copy_leaves_an_old_unregistered_dataset_folder_alone() {
    use object_store::ObjectStoreExt;
    use std::time::Duration;

    let requests = Arc::new(FaultStore::new(Arc::new(InMemory::new())));
    let store: Arc<dyn ObjectStore> = Arc::clone(&requests) as Arc<dyn ObjectStore>;
    let old = Path::from("state/cayenne/v1/datasets/unregistered/data/file.vortex");
    store
        .put(&old, "unregistered".into())
        .await
        .expect("put an old file");
    requests.advance_clock(Duration::from_hours(2));
    drop(open_copy_test_writer(Arc::clone(&store)).await);
    // Put the file back with its original relative age. Registry reclaim runs
    // synchronously on open, so no wait on the process clock is needed.
    requests.set_clock_back(Duration::from_hours(2));
    store
        .put(&old, "unregistered".into())
        .await
        .expect("restore an old file");
    requests.advance_clock(Duration::from_hours(2));

    let from = requests.log().len();
    let opened = open_read_replica(Arc::clone(&store)).await;
    assert_no_mutations(&requests, from);
    opened.expect("open copy").init().await.expect("init copy");
    assert_eq!(store.head(&old).await.expect("old file survives").size, 12);
    assert_no_mutations(&requests, from);

    let from = requests.log().len();
    drop(open_copy_test_writer(Arc::clone(&store)).await);
    assert!(
        requests.log()[from..]
            .iter()
            .any(|request| { request.op == Op::Delete && request.path == old })
    );
    assert!(matches!(
        store.head(&old).await,
        Err(object_store::Error::NotFound { .. })
    ));
}

#[tokio::test]
async fn a_copy_without_a_registry_head_creates_nothing() {
    use object_store::ObjectStoreExt;

    let requests = Arc::new(FaultStore::new(Arc::new(InMemory::new())));
    let store: Arc<dyn ObjectStore> = Arc::clone(&requests) as Arc<dyn ObjectStore>;
    let head = Path::from(crate::common::LOCATION_CATALOG).join("head");
    let opened = open_read_replica(Arc::clone(&store)).await;
    assert_no_mutations(&requests, 0);
    let Err(error) = opened else {
        panic!("a copy with no registry must fail to open")
    };
    assert!(
        matches!(
            &error,
            cayenne::CatalogError::CatalogNotArrived { location } if location.as_ref() == COPY_LOCATION
        ),
        "{error}"
    );
    assert_eq!(
        error.to_string(),
        "The accelerated datasets have not arrived in 's3://copy/state' yet. Check that replication into this location is running; the instance retries."
    );
    assert!(matches!(
        store.head(&head).await,
        Err(object_store::Error::NotFound { .. })
    ));

    let from = requests.log().len();
    drop(open_copy_test_writer(Arc::clone(&store)).await);
    assert!(
        requests.log()[from..]
            .iter()
            .any(|request| { request.op == Op::Create && request.path == head })
    );
    store
        .head(&head)
        .await
        .expect("writer creates the registry");
}

async fn copy_with_orders_and_customers() -> (Arc<dyn ObjectStore>, Path) {
    let source: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let target: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let native = Arc::new(open_copy_test_writer(Arc::clone(&source)).await);
    let writer = Instance {
        catalog: Arc::clone(&native) as Arc<dyn MetadataCatalog>,
        ctx: SessionContext::new(),
    };
    write_copy_test_rows(&native, &writer, &source, 1, 2).await;
    native
        .create_table(copy_test_options(&native, "customers"))
        .await
        .expect("create customers");
    let customers = native.dataset_log("customers").expect("customers log");
    mirror_copy_test_objects(&source, &target).await;
    (target, customers)
}

#[tokio::test]
async fn a_copy_sends_no_requests_for_an_unopened_dataset() {
    let (target, customers) = copy_with_orders_and_customers().await;
    let requests = Arc::new(FaultStore::new(target));
    let store = Arc::clone(&requests) as Arc<dyn ObjectStore>;
    let copy = Arc::new(
        open_read_replica(Arc::clone(&store))
            .await
            .expect("open copy"),
    );
    copy.init().await.expect("initialize the copy catalog");
    let before_first_lookup = requests.log().len();
    let replica = copy_test_replica(&copy, &store).await;
    assert_eq!(
        copy_test_rows(&replica).await.expect("query orders"),
        [(1, 10), (2, 20)]
    );

    let listed = copy.list_table_names().await.expect("list served tables");
    let log = requests.log();
    let orders = copy.dataset_log(TABLE).expect("opened orders log");
    assert!(
        log.iter()
            .any(|request| request.path.prefix_matches(&orders)),
        "the request log contains reads of orders"
    );
    let unexpected: Vec<_> = log
        .iter()
        .filter(|request| request.path.prefix_matches(&customers))
        .map(|request| (request.op, &request.path))
        .collect();
    assert_eq!(unexpected, [], "requests for unopened customers");
    let eager: Vec<_> = log[..before_first_lookup]
        .iter()
        .filter(|request| request.path.prefix_matches(&orders))
        .map(|request| (request.op, &request.path))
        .collect();
    assert_eq!(eager, [], "requests for orders before its first lookup");
    assert_eq!(listed, [TABLE]);
    assert_eq!(copy.dataset_log("customers"), None);
    assert_no_mutations(&requests, 0);
}

#[tokio::test(start_paused = true)]
async fn a_copy_opens_different_datasets_concurrently_and_opens_each_once() {
    use std::time::Duration;

    let (target, customers) = copy_with_orders_and_customers().await;
    let requests = Arc::new(FaultStore::new(target));
    let store = Arc::clone(&requests) as Arc<dyn ObjectStore>;
    let copy = open_read_replica(store)
        .await
        .expect("open the copy catalog");
    let customers_head = customers.join("head");
    requests.gate_reads({
        let customers_head = customers_head.clone();
        move |path| path == &customers_head
    });
    let from = requests.log().len();

    let open_orders = async {
        requests.wait_gated(1).await;
        let orders = copy
            .get_table(TABLE)
            .await
            .expect("look up orders while the customers GET is held");
        requests.open_reads();
        orders
    };
    let (customers, same_customers, orders) = tokio::time::timeout(Duration::from_secs(5), async {
        tokio::join!(
            copy.get_table("customers"),
            copy.get_table("customers"),
            open_orders
        )
    })
    .await
    .expect("orders must open before the customers head GET is released");
    let customers = customers.expect("first customers lookup");
    let same_customers = same_customers.expect("concurrent customers lookup");
    assert_eq!(customers.table_name, "customers");
    assert_eq!(customers.table_id, same_customers.table_id);
    assert_eq!(orders.table_name, TABLE);

    let orders_head = copy
        .dataset_log(TABLE)
        .expect("opened orders log")
        .join("head");
    // Let each follower complete two rounds using Tokio's paused clock.
    tokio::time::sleep(Duration::from_millis(2_500)).await;
    let log = requests.log();
    let head_requests = [customers_head, orders_head].map(|head| {
        [Op::Get, Op::GetConditional].map(|op| {
            log[from..]
                .iter()
                .filter(|request| request.op == op && request.path == head)
                .count()
        })
    });
    assert_eq!(
        head_requests,
        [[1, 2], [1, 2]],
        "one open and one follower per dataset"
    );
}

#[tokio::test]
async fn a_copy_serves_a_dataset_beside_a_corrupt_dataset_log() {
    use object_store::ObjectStoreExt;

    let (store, customers) = copy_with_orders_and_customers().await;
    store
        .put(
            &customers.join("head"),
            bytes::Bytes::from_static(&[0xff]).into(),
        )
        .await
        .expect("replicate a corrupt customers head");

    let copy = Arc::new(
        open_read_replica(Arc::clone(&store))
            .await
            .expect("open copy with a corrupt dataset log"),
    );
    let drop_error = copy
        .drop_table("customers")
        .await
        .expect_err("a copy refuses to drop a registered dataset");
    assert!(
        matches!(&drop_error, cayenne::CatalogError::InvalidOperationNoSource { message }
            if message.contains("Dataset 'customers'") && message.contains("accepts no change")),
        "{drop_error}"
    );
    let error = copy
        .get_table("customers")
        .await
        .expect_err("opening customers reports the corruption");
    assert!(
        matches!(&error, cayenne::CatalogError::InvalidOperationCausedBy { source }
            if matches!(source.downcast_ref::<object_store_occ::headlog::Error>(),
                Some(object_store_occ::headlog::Error::Decode { .. }))),
        "{error}"
    );

    let replica = copy_test_replica(&copy, &store).await;
    assert_eq!(
        copy_test_rows(&replica).await.expect("query orders"),
        [(1, 10), (2, 20)]
    );
}

#[tokio::test]
async fn a_copy_waits_for_the_head_of_a_registered_dataset() {
    use object_store::ObjectStoreExt;

    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let native = Arc::new(open_copy_test_writer(Arc::clone(&store)).await);
    let writer = Instance {
        catalog: Arc::clone(&native) as Arc<dyn MetadataCatalog>,
        ctx: SessionContext::new(),
    };
    for (name, values) in [
        (TABLE, "(2, 29), (1, 11)"),
        ("customers", "(3, 31), (4, 47)"),
    ] {
        let options = copy_test_options(&native, name);
        let table = Arc::new(
            writer
                .builder(&store, &options.base_path)
                .create(options)
                .await
                .expect("create writer table"),
        );
        writer
            .ctx
            .register_table(name, Arc::clone(&table) as Arc<dyn TableProvider>)
            .expect("register writer table");
        writer
            .run(&format!("INSERT INTO {name} VALUES {values}"))
            .await
            .expect("commit test rows");
        table
            .drain_in_flight_maintenance()
            .await
            .expect("settle writer maintenance");
    }
    let head = native
        .dataset_log("customers")
        .expect("customers log")
        .join("head");
    drop(writer);
    drop(native);
    let head_contents = store
        .get(&head)
        .await
        .expect("writer's head")
        .bytes()
        .await
        .expect("read head");
    store.delete(&head).await.expect("hide one dataset head");

    let requests = Arc::new(FaultStore::new(Arc::clone(&store)));
    let replica_store = Arc::clone(&requests) as Arc<dyn ObjectStore>;
    let copy = Arc::new(
        open_read_replica(Arc::clone(&replica_store))
            .await
            .expect("open copy"),
    );
    copy.init().await.expect("initialize the copy");
    let replica = copy_test_replica(&copy, &replica_store).await;
    assert_eq!(
        copy_test_rows(&replica).await.expect("read orders"),
        [(1, 11), (2, 29)]
    );
    let error = copy
        .get_table("customers")
        .await
        .expect_err("customers has not arrived");
    assert!(
        matches!(
            &error,
            cayenne::CatalogError::DatasetNotArrived { dataset, location }
                if dataset == "customers" && location.as_ref() == COPY_LOCATION
        ),
        "{error}"
    );
    store
        .put(&head, head_contents.into())
        .await
        .expect("deliver customers head");
    let stored = copy
        .get_table("customers")
        .await
        .expect("discover customers without reopening");
    // The row reader uses the SQL alias "orders" for the newly discovered table.
    let customers = Instance {
        catalog: Arc::clone(&copy) as Arc<dyn MetadataCatalog>,
        ctx: SessionContext::new(),
    };
    customers.register(
        customers
            .builder(&replica_store, &stored.path)
            .open("customers")
            .await
            .expect("open customers"),
    );
    assert_eq!(
        copy_test_rows(&customers).await.expect("read customers"),
        [(3, 31), (4, 47)]
    );
    assert_no_mutations(&requests, 0);
}

#[tokio::test]
async fn a_copy_refuses_a_data_file_put_in_dataset_storage() {
    use cayenne::dataset_storage::DatasetStorage;
    use object_store::ObjectStoreExt;

    let requests = Arc::new(FaultStore::new(Arc::new(InMemory::new())));
    let store: Arc<dyn ObjectStore> = Arc::clone(&requests) as Arc<dyn ObjectStore>;
    let writer = open_copy_test_writer(Arc::clone(&store)).await;
    let id = writer
        .create_table(copy_test_options(&writer, TABLE))
        .await
        .expect("create orders");
    let from = requests.log().len();
    let copy = open_read_replica(Arc::clone(&store))
        .await
        .expect("open copy");
    let storage_for = |catalog: &ObjectNativeCatalog, path: &str| {
        DatasetStorage::new(
            TABLE,
            path,
            &id,
            Arc::clone(&store),
            catalog.data_write_gate(&id).for_table(),
        )
        .expect("dataset storage")
    };
    let copy_table = copy.get_table(TABLE).await.expect("copy table");
    let storage = storage_for(&copy, &copy_table.path);
    let file = storage.prefix().clone().join("file.vortex");
    let put = storage.store().put(&file, "copy".into()).await;
    assert_no_mutations(&requests, from);
    let error = put.expect_err("the copy must refuse a fresh data file");
    assert!(
        matches!(
            &error,
            object_store::Error::Generic { source, .. }
                if source.is::<cayenne::dataset_storage::ReadReplicaWriteError>()
        ),
        "{error}"
    );

    let writer_table = writer.get_table(TABLE).await.expect("writer table");
    let storage = storage_for(&writer, &writer_table.path);
    let from = requests.log().len();
    storage
        .store()
        .put(&file, "writer".into())
        .await
        .expect("the writer can put");
    assert!(
        requests.log()[from..]
            .iter()
            .any(|request| { request.op == Op::Put && request.path == file })
    );
    assert_eq!(
        store
            .get(&file)
            .await
            .expect("file")
            .bytes()
            .await
            .expect("bytes"),
        "writer"
    );
}

#[tokio::test]
async fn a_leased_standby_is_in_the_writers_own_location() {
    use cayenne::metastore::object_native::LeaseSettings;

    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let open = |identity| {
        ObjectNativeCatalog::open_or_create_at_with_config(
            Arc::clone(&store),
            Path::from(crate::common::LOCATION_CATALOG),
            LOCATION,
            NativeCatalogConfig {
                access: Access::Leased(LeaseSettings {
                    identity: Some(identity),
                    process: Some(identity),
                    ..LeaseSettings::default()
                }),
                ..NativeCatalogConfig::default()
            },
        )
    };
    let writer = open("same-location-writer").await.expect("open writer");
    writer
        .create_table(copy_test_options(&writer, TABLE))
        .await
        .expect("register the writer's table");
    let standby = open("same-location-standby").await.expect("open standby");
    assert!(
        !*standby
            .writer_watch(TABLE)
            .expect("standby follows the writer")
            .borrow()
    );
    assert!(standby.copy_of().is_none());
    assert!(writer.copy_of().is_none());
}

async fn copy_test_rows(instance: &Instance) -> datafusion::error::Result<Vec<(i64, i64)>> {
    let batches = instance
        .ctx
        .sql("SELECT id, v FROM orders ORDER BY id")
        .await?
        .collect()
        .await?;
    Ok(batches
        .iter()
        .flat_map(|batch| {
            let values = |column| {
                batch
                    .column(column)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .expect("Int64")
            };
            (0..batch.num_rows()).map(move |row| (values(0).value(row), values(1).value(row)))
        })
        .collect())
}

async fn copy_test_replica(
    catalog: &Arc<ObjectNativeCatalog>,
    store: &Arc<dyn ObjectStore>,
) -> Instance {
    let path = catalog
        .get_table(TABLE)
        .await
        .expect("replica metadata")
        .path;
    let replica = Instance {
        catalog: Arc::clone(catalog) as Arc<dyn MetadataCatalog>,
        ctx: SessionContext::new(),
    };
    let table = replica
        .builder(store, &path)
        .open(TABLE)
        .await
        .expect("open table");
    replica.register(table);
    replica
}

#[derive(Debug)]
struct GateCopyHead {
    inner: Arc<dyn ObjectStore>,
    path: parking_lot::Mutex<Option<Path>>,
    entered: tokio::sync::Semaphore,
    release: tokio::sync::Semaphore,
}

impl std::fmt::Display for GateCopyHead {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("GateCopyHead")
    }
}

#[async_trait::async_trait]
impl ObjectStore for GateCopyHead {
    async fn get_opts(
        &self,
        path: &Path,
        options: object_store::GetOptions,
    ) -> object_store::Result<object_store::GetResult> {
        let hold = options.head && {
            let mut chosen = self.path.lock();
            if chosen.as_ref() == Some(path) {
                chosen.take();
                true
            } else {
                false
            }
        };
        if hold {
            self.entered.add_permits(1);
            self.release
                .acquire()
                .await
                .expect("gate stays open")
                .forget();
        }
        self.inner.get_opts(path, options).await
    }

    async fn put_opts(
        &self,
        path: &Path,
        payload: object_store::PutPayload,
        options: object_store::PutOptions,
    ) -> object_store::Result<object_store::PutResult> {
        self.inner.put_opts(path, payload, options).await
    }

    async fn put_multipart_opts(
        &self,
        path: &Path,
        options: object_store::PutMultipartOptions,
    ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
        self.inner.put_multipart_opts(path, options).await
    }

    fn delete_stream(
        &self,
        paths: futures::stream::BoxStream<'static, object_store::Result<Path>>,
    ) -> futures::stream::BoxStream<'static, object_store::Result<Path>> {
        self.inner.delete_stream(paths)
    }

    fn list(
        &self,
        prefix: Option<&Path>,
    ) -> futures::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>> {
        self.inner.list(prefix)
    }

    async fn list_with_delimiter(
        &self,
        prefix: Option<&Path>,
    ) -> object_store::Result<object_store::ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(
        &self,
        from: &Path,
        to: &Path,
        options: object_store::CopyOptions,
    ) -> object_store::Result<()> {
        self.inner.copy_opts(from, to, options).await
    }
}

/// Uses separate stores to deliver data, WAL and heads in either order.
#[tokio::test]
async fn a_copy_serves_complete_commits_as_objects_arrive() {
    use cayenne_metastore_actions::Record;
    use futures::TryStreamExt;
    use object_store::ObjectStoreExt;
    use object_store_occ::headlog::{Group, Reader, RecordWithCommit};
    use prost::Message;
    use std::collections::HashSet;
    use std::time::{Duration, SystemTime, UNIX_EPOCH};

    let writer_store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let copy_objects: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let requests = Arc::new(FaultStore::new(Arc::clone(&copy_objects)));
    let gate = Arc::new(GateCopyHead {
        inner: Arc::clone(&requests) as Arc<dyn ObjectStore>,
        path: parking_lot::Mutex::new(None),
        entered: tokio::sync::Semaphore::new(0),
        release: tokio::sync::Semaphore::new(0),
    });
    let copy_store = Arc::clone(&gate) as Arc<dyn ObjectStore>;
    let (writer, url) = Instance::open(&writer_store, Access::Writer).await;
    writer.register(
        writer
            .builder(&writer_store, &url)
            .create(CreateTableOptions {
                table_name: TABLE.to_string(),
                schema: schema(),
                primary_key: Vec::new(),
                on_conflict: None,
                base_path: url,
                partition_column: None,
                vortex_config: VortexConfig {
                    inline_max_rows: 0,
                    inline_max_bytes: 0,
                    ..VortexConfig::default()
                },
            })
            .await
            .expect("create writer table"),
    );
    writer.insert(1, 1).await.expect("first commit");

    let prefix = writer
        .catalog
        .as_any()
        .downcast_ref::<ObjectNativeCatalog>()
        .expect("writer catalog")
        .dataset_log(TABLE)
        .expect("dataset log");
    let head = prefix.clone().join("head");
    let source_head = || async {
        writer_store
            .get(&head)
            .await
            .expect("writer head")
            .bytes()
            .await
            .expect("head bytes")
    };
    let list = || async {
        writer_store
            .list(None)
            .map_ok(|meta| meta.location)
            .try_collect::<Vec<_>>()
            .await
            .expect("list writer objects")
    };
    let replicate = |key: Path| {
        let source = Arc::clone(&writer_store);
        let destination = Arc::clone(&copy_objects);
        async move {
            let bytes = source
                .get(&key)
                .await
                .expect("source object")
                .bytes()
                .await
                .expect("bytes");
            destination
                .put(&key, bytes.into())
                .await
                .expect("replicate object");
        }
    };
    let initial_head = source_head().await;
    let initial: HashSet<_> = list().await.into_iter().collect();
    for key in &initial {
        if key != &head {
            replicate(key.clone()).await;
        }
    }
    copy_objects
        .put(&head, initial_head.clone().into())
        .await
        .expect("replicate initial head");
    let copy = Arc::new(
        open_read_replica(Arc::clone(&copy_store))
            .await
            .expect("open initial copy"),
    );
    let (first, second) = tokio::join!(
        copy_test_replica(&copy, &copy_store),
        copy_test_replica(&copy, &copy_store)
    );
    let table_id = copy
        .get_table(TABLE)
        .await
        .expect("copy table metadata")
        .table_id;
    let (initial_reader, _) =
        Reader::open_with_late_arrival(Arc::clone(&copy_objects), prefix.clone())
            .await
            .expect("read the writer's initial records at the copy");
    let initial_commit = initial_reader.state().head.commit;
    assert_eq!(
        copy_test_rows(&first).await.expect("initial copy rows"),
        [(1, 10)]
    );
    assert_eq!(
        copy_test_rows(&second).await.expect("initial copy rows"),
        [(1, 10)]
    );
    writer.insert(2, 2).await.expect("second commit");
    let middle: HashSet<_> = list().await.into_iter().collect();
    let second_data: Vec<_> = middle
        .difference(&initial)
        .filter(|key| key.as_ref().ends_with(".vortex"))
        .cloned()
        .collect();
    assert_eq!(second_data.len(), 1);
    for key in middle.difference(&initial) {
        replicate(key.clone()).await;
    }
    assert_eq!(
        copy_test_rows(&first).await.expect("data before head"),
        [(1, 10)]
    );
    // Separate the two writer timestamps so waiting and settled lag have distinct origins.
    tokio::time::sleep(Duration::from_millis(25)).await;
    writer.insert(3, 3).await.expect("third commit");
    // Select the head before listing the immutable objects it may reference.
    let third_head = source_head().await;
    let final_keys = list().await;
    let third_data: Vec<_> = final_keys
        .iter()
        .filter(|key| !middle.contains(*key) && key.as_ref().ends_with(".vortex"))
        .cloned()
        .collect();
    assert_eq!(third_data.len(), 1);
    for key in final_keys {
        if !middle.contains(&key) && !third_data.contains(&key) {
            replicate(key).await;
        }
    }
    *gate.path.lock() = Some(third_data[0].clone());
    copy_objects
        .put(&head, third_head.clone().into())
        .await
        .expect("replicate metadata before the third file");

    let (tip, opened) = Reader::open_with_late_arrival(Arc::clone(&copy_objects), prefix)
        .await
        .expect("read the writer's replicated log records");
    let first_unserved = opened
        .records
        .iter()
        .find(|entry| entry.commit == initial_commit + 1)
        .expect("writer record immediately after the served commit");
    let latest = opened.records.last().expect("writer's latest record");
    assert_eq!(latest.commit, tip.state().head.commit);
    assert!(
        latest.commit >= initial_commit + 2,
        "the head includes both inserts"
    );
    let commit_ms = |entry: &RecordWithCommit| {
        Group::decode(entry.record.payload.clone())
            .expect("decode the writer's group")
            .payloads
            .into_iter()
            .map(|payload| {
                Record::decode(payload)
                    .expect("decode writer record")
                    .committed_unix_ms
            })
            .filter(|ms| *ms > 0)
            .min()
            .expect("writer commit is timed")
    };
    let waiting_commit_ms = commit_ms(first_unserved);
    let latest_commit_ms = commit_ms(latest);
    assert!(waiting_commit_ms < latest_commit_ms);
    let delay_since_commit = |committed_ms| {
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("time since epoch");
        Duration::from_millis(
            u64::try_from(now.as_millis())
                .expect("time fits u64")
                .saturating_sub(committed_ms),
        )
    };

    tokio::time::timeout(Duration::from_secs(5), gate.entered.acquire())
        .await
        .expect("the background follower starts checking the pending file")
        .expect("gate stays open")
        .forget();
    let provider = first.ctx.table_provider(TABLE).await.expect("copy table");
    let provider = provider
        .downcast_ref::<CayenneTableProvider>()
        .expect("Cayenne provider");
    assert_copy_follow_revision(&copy, &table_id, &requests, 0).await;
    assert_eq!(
        copy_test_rows(&second)
            .await
            .expect("second reader while waiting"),
        [(1, 10)]
    );
    // The only follower is held at the pending file's presence check. Count
    // only requests to this dataset's head while SQL reads the served rows.
    let from = requests.log().len();
    for _ in 0..3 {
        assert_eq!(
            copy_test_rows(&first).await.expect("query on served copy"),
            [(1, 10)]
        );
    }
    let query_gets = requests.log()[from..]
        .iter()
        .filter(|request| {
            matches!(request.op, Op::Get | Op::GetConditional) && request.path == head
        })
        .count();
    assert_eq!(
        query_gets, 0,
        "queries use the served version without reading the head"
    );

    let min_wait = delay_since_commit(waiting_commit_ms);
    let waiting = provider.replica_lag().expect("waiting lag");
    let max_wait = delay_since_commit(waiting_commit_ms);
    assert!(
        (min_wait..=max_wait).contains(&waiting),
        "waiting lag {waiting:?} outside writer commit age {min_wait:?}..={max_wait:?}"
    );
    tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            assert_eq!(
                copy_test_rows(&first)
                    .await
                    .expect("query while the presence check is held"),
                [(1, 10)]
            );
            let lag = provider.replica_lag().expect("waiting lag");
            if lag >= waiting + Duration::from_millis(25) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("queries return while the presence check is held and lag grows");
    copy_objects
        .put(&head, initial_head.into())
        .await
        .expect("older head arrives out of order");
    let from = requests.log().len();
    gate.release.add_permits(1);
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            // After the gated check misses, the next round reads the lower head
            // and checks the same target again.
            if requests.log()[from..]
                .iter()
                .filter(|call| {
                    call.op == Op::Head && call.path == third_data[0] && call.result.is_err()
                })
                .count()
                >= 2
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the follower keeps checking its target after reading the lower head");
    assert_eq!(copy_test_rows(&first).await.expect("lower head"), [(1, 10)]);

    // FaultStore does not log GETs that fail before I/O. Observe the matching
    // fault directly while the follower is running.
    let head_failed = Arc::new(tokio::sync::Notify::new());
    requests.fail_while(Op::GetConditional, {
        let head = head.clone();
        let head_failed = Arc::clone(&head_failed);
        move |path| {
            if path != &head {
                return false;
            }
            head_failed.notify_one();
            true
        }
    });
    let minimum_delay = delay_since_commit(latest_commit_ms);
    replicate(third_data[0].clone()).await;
    tokio::time::timeout(Duration::from_secs(5), head_failed.notified())
        .await
        .expect("the follower's conditional head GET hits the injected failure");
    assert_eq!(
        (
            copy_test_rows(&first)
                .await
                .expect("first reader during head failure"),
            copy_test_rows(&second)
                .await
                .expect("second reader during head failure"),
        ),
        (vec![(1, 10)], vec![(1, 10)]),
        "the follower's failed head read keeps the previously served rows"
    );
    requests.clear_rules();

    let wanted = [(1, 10), (2, 20), (3, 30)];
    tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            let (first_rows, second_rows) =
                tokio::join!(copy_test_rows(&first), copy_test_rows(&second));
            let first_rows = first_rows.expect("query on first copy table");
            let second_rows = second_rows.expect("query on second copy table");
            if first_rows == wanted && second_rows == wanted {
                break;
            }
            assert!(
                (first_rows == [(1, 10)] || first_rows == wanted)
                    && (second_rows == [(1, 10)] || second_rows == wanted),
                "{first_rows:?} {second_rows:?}"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("both readers serve the retained target when the missing file arrives");
    assert_copy_follow_revision(&copy, &table_id, &requests, 1).await;
    copy_objects
        .put(&head, third_head.into())
        .await
        .expect("restore the latest head");
    let settled = provider.replica_lag().expect("served lag");
    let maximum_delay = delay_since_commit(latest_commit_ms);
    assert!(
        (minimum_delay..=maximum_delay).contains(&settled),
        "commit-to-serve delay {settled:?} outside {minimum_delay:?}..={maximum_delay:?}"
    );
    assert_eq!(
        copy_test_rows(&first).await.expect("another query"),
        [(1, 10), (2, 20), (3, 30)]
    );
    assert_eq!(provider.replica_lag(), Some(settled));
    let log = requests.log();
    for key in [&second_data[0], &third_data[0]] {
        assert_eq!(
            log.iter()
                .filter(|call| call.op == Op::Head && &call.path == key && call.result.is_ok())
                .count(),
            1,
            "one successful presence check for {key}"
        );
    }

    Box::pin(copy_missing_file_and_recovery(
        &writer,
        &first,
        &copy,
        &writer_store,
        &copy_objects,
        &requests,
        replicate,
    ))
    .await;
    assert_no_mutations(&requests, 0);
}

async fn assert_copy_follow_revision(
    copy: &ObjectNativeCatalog,
    table_id: &str,
    requests: &FaultStore,
    expected: u64,
) {
    let before = requests.log().len();
    let revision = tokio::time::timeout(
        std::time::Duration::from_secs(5),
        copy.follow_commits(table_id, 0),
    )
    .await
    .expect("follow_commits returns without waiting for the follower")
    .expect("follow_commits reads the published revision")
    .revision;
    assert_eq!(revision, expected, "published revision");
    assert_eq!(
        requests.log().len() - before,
        0,
        "follow_commits store requests at revision {expected}"
    );
}

async fn copy_missing_file_and_recovery<F, Fut>(
    writer: &Instance,
    replica: &Instance,
    copy: &ObjectNativeCatalog,
    source: &Arc<dyn ObjectStore>,
    destination: &Arc<dyn ObjectStore>,
    requests: &FaultStore,
    replicate: F,
) where
    F: Fn(Path) -> Fut,
    Fut: Future<Output = ()>,
{
    use futures::TryStreamExt;
    use object_store::ObjectStoreExt;
    use std::time::Duration;

    async fn keys(store: &dyn ObjectStore) -> std::collections::HashSet<Path> {
        store
            .list(None)
            .map_ok(|meta| meta.location)
            .try_collect()
            .await
            .expect("list objects")
    }
    let head = copy.dataset_log(TABLE).expect("dataset log").join("head");
    let source_head = || async {
        source
            .get(&head)
            .await
            .expect("writer head")
            .bytes()
            .await
            .expect("head bytes")
    };
    let before = keys(source.as_ref()).await;
    writer
        .run("INSERT OVERWRITE orders VALUES (4, 40)")
        .await
        .expect("replace rows");
    let replacement_head = source_head().await;
    let with_replacement = keys(source.as_ref()).await;
    let replacement: Vec<_> = with_replacement
        .difference(&before)
        .filter(|key| key.as_ref().ends_with(".vortex"))
        .cloned()
        .collect();
    assert_eq!(replacement.len(), 1);
    // A later commit can reuse an immutable blob uploaded between deliveries.
    // Compare with the destination so those objects are delivered too.
    let delivered = keys(destination.as_ref()).await;
    for key in with_replacement.difference(&delivered) {
        replicate(key.clone()).await;
    }
    destination
        .put(&head, replacement_head.into())
        .await
        .expect("replicate replacement head");

    let snapshot = writer
        .catalog
        .get_table(TABLE)
        .await
        .expect("writer table")
        .current_snapshot_id;
    let adopted = tokio::time::timeout(Duration::from_secs(10), async {
        while copy
            .get_table(TABLE)
            .await
            .expect("copy table")
            .current_snapshot_id
            != snapshot
        {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await;
    assert!(
        adopted.is_ok(),
        "replica did not adopt snapshot {snapshot}, replacement {replacement:?}, failed HEADs {:?}, copied log {:?}",
        requests
            .log()
            .iter()
            .filter(|call| call.op == Op::Head && call.result.is_err())
            .map(|call| (&call.path, &call.result))
            .collect::<Vec<_>>(),
        object_store_occ::headlog::Reader::open_with_late_arrival(
            Arc::clone(destination),
            copy.dataset_log(TABLE).expect("dataset log")
        )
        .await
        .map(|(reader, _)| (reader.state().head.commit, reader.state().head.floor)),
    );

    writer
        .run("INSERT OVERWRITE orders VALUES (5, 50)")
        .await
        .expect("replace the file that will be deleted");
    let latest_head = source_head().await;
    source
        .delete(&replacement[0])
        .await
        .expect("writer reclaims the replaced file");
    destination
        .delete(&replacement[0])
        .await
        .expect("replicate a delete");
    let key = replacement[0].as_ref();
    let (directory, object) = key
        .split_once("/data/")
        .expect("the deleted file is in the dataset's data directory");
    let expected = format!(
        "Execution error: Failed to open Vortex file Object at location {key} not found: Failed to query dataset 'orders' (cayenne): data file '{object}' is missing from 's3://copy/{directory}/data', so the query fails rather than return partial results. To reload the dataset from its source, start it once with `acceleration.mode: file_create`. See: https://spiceai.org/docs/components/data-accelerators/cayenne"
    );
    let error = copy_test_rows(replica)
        .await
        .expect_err("missing served data fails the query");
    assert_eq!(error.strip_backtrace(), expected);

    let delivered = keys(destination.as_ref()).await;
    for key in keys(source.as_ref()).await.difference(&delivered) {
        replicate(key.clone()).await;
    }
    destination
        .put(&head, latest_head.into())
        .await
        .expect("replicate the next head");
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            match copy_test_rows(replica).await {
                Ok(rows) => {
                    assert_eq!(rows, [(5, 50)]);
                    return;
                }
                Err(error) => assert_eq!(error.strip_backtrace(), expected),
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("serve the next complete version");
}

#[tokio::test]
async fn a_cold_copy_waits_for_the_latest_commit() {
    Box::pin(check_cold_copy_waits_for_the_latest_commit()).await;
}

async fn check_cold_copy_waits_for_the_latest_commit() {
    use futures::TryStreamExt;
    use object_store::ObjectStoreExt;
    use std::collections::HashSet;

    let source: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let target: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let (writer, url) = Instance::open(&source, Access::Writer).await;
    writer.register(
        writer
            .builder(&source, &url)
            .create(CreateTableOptions {
                table_name: TABLE.to_string(),
                schema: schema(),
                primary_key: Vec::new(),
                on_conflict: None,
                base_path: url,
                partition_column: None,
                vortex_config: VortexConfig {
                    inline_max_rows: 0,
                    inline_max_bytes: 0,
                    ..VortexConfig::default()
                },
            })
            .await
            .expect("create writer table"),
    );
    let table = writer
        .ctx
        .table_provider(TABLE)
        .await
        .expect("writer table");
    let table = table
        .downcast_ref::<CayenneTableProvider>()
        .expect("Cayenne provider");
    writer.insert(1, 1).await.expect("write row");
    table
        .flush_pending_maintenance()
        .await
        .expect("finish first insert maintenance");
    let list = || async {
        source
            .list(None)
            .map_ok(|meta| meta.location)
            .try_collect::<HashSet<_>>()
            .await
            .expect("list source")
    };
    let initial_keys = list().await;
    let table_id = writer
        .catalog
        .get_table(TABLE)
        .await
        .expect("writer table")
        .table_id;
    writer
        .catalog
        .update_table_schema(&table_id, &schema())
        .await
        .expect("commit a new named schema blob");
    let schema_keys = list().await;
    let schema_blob_suffix = format!("/data/{table_id}/blobs/");
    let new_blobs: Vec<_> = schema_keys
        .difference(&initial_keys)
        .filter(|key| key.as_ref().contains(&schema_blob_suffix))
        .collect();
    assert_eq!(new_blobs.len(), 1, "the schema update writes a table blob");
    writer
        .insert(2, 2)
        .await
        .expect("write a row after the schema update");
    table
        .flush_pending_maintenance()
        .await
        .expect("finish second insert maintenance");

    let mut data = Vec::new();
    let mut withheld_blob = None;
    for key in list().await {
        let bytes = source
            .get(&key)
            .await
            .expect("source object")
            .bytes()
            .await
            .expect("bytes");
        if &key == new_blobs[0] {
            withheld_blob = Some((key, bytes));
        } else if key.as_ref().ends_with(".vortex") {
            data.push((key, bytes));
        } else {
            target
                .put(&key, bytes.into())
                .await
                .expect("replicate metadata");
        }
    }
    assert_eq!(data.len(), 2);
    let first = Arc::new(
        open_read_replica(Arc::clone(&target))
            .await
            .expect("open the registry while the newest dataset files are missing"),
    );
    assert_copy_dataset_pending(&first).await;
    for (key, bytes) in data {
        target
            .put(&key, bytes.into())
            .await
            .expect("replicate data");
    }
    let second = Arc::new(
        open_read_replica(Arc::clone(&target))
            .await
            .expect("open the registry while the newest schema blob is missing"),
    );
    assert_copy_dataset_pending(&second).await;
    assert_copy_dataset_pending(&first).await;
    let (key, bytes) = withheld_blob.expect("withheld the new named schema blob");
    target
        .put(&key, bytes.into())
        .await
        .expect("replicate the named schema blob");

    for copy in [&first, &second] {
        wait_for_copy_dataset(copy).await;
        let replica = copy_test_replica(copy, &target).await;
        assert_eq!(
            copy_test_rows(&replica).await.expect("copy rows"),
            [(1, 10), (2, 20)]
        );
    }
}

async fn assert_copy_dataset_pending(copy: &ObjectNativeCatalog) {
    let error = copy
        .get_table(TABLE)
        .await
        .expect_err("newest commit is incomplete");
    assert!(
        matches!(
            &error,
            cayenne::CatalogError::DatasetNotArrived { dataset, location }
                if dataset == TABLE && location.as_ref() == COPY_LOCATION
        ),
        "{error:?}"
    );
}

async fn wait_for_copy_dataset(copy: &ObjectNativeCatalog) {
    use std::time::Duration;

    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            match copy.get_table(TABLE).await {
                Ok(_) => break,
                Err(cayenne::CatalogError::DatasetNotArrived { dataset, location })
                    if dataset == TABLE && location.as_ref() == COPY_LOCATION =>
                {
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
                Err(error) => {
                    panic!("unexpected lookup error while waiting for the copy: {error:?}")
                }
            }
        }
    })
    .await
    .expect("dataset becomes ready once the newest commit is complete");
}

#[tokio::test]
async fn a_dataset_recreated_on_the_writer_is_served_by_a_copy_opened_afterwards() {
    Box::pin(check_recreated_dataset_on_copy()).await;
}

async fn check_recreated_dataset_on_copy() {
    use std::time::Duration;

    let source: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let target: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let native = Arc::new(open_copy_test_writer(Arc::clone(&source)).await);
    let writer = Instance {
        catalog: Arc::clone(&native) as Arc<dyn MetadataCatalog>,
        ctx: SessionContext::new(),
    };
    let old_rows = [(1, 10), (2, 20)];

    write_copy_test_rows(&native, &writer, &source, 1, 2).await;
    mirror_copy_test_objects(&source, &target).await;
    let copy = Arc::new(
        open_read_replica(Arc::clone(&target))
            .await
            .expect("open copy"),
    );
    let replica = copy_test_replica(&copy, &target).await;
    assert_eq!(
        copy_test_rows(&replica).await.expect("original rows"),
        old_rows
    );

    writer
        .ctx
        .deregister_table(TABLE)
        .expect("unregister writer provider");
    assert!(
        native
            .drop_table(TABLE)
            .await
            .expect("drop original dataset")
    );
    write_copy_test_rows(&native, &writer, &source, 3, 4).await;
    mirror_copy_test_objects(&source, &target).await;

    let fresh = Arc::new(
        open_read_replica(Arc::clone(&target))
            .await
            .expect("open fresh copy"),
    );
    let fresh_replica = copy_test_replica(&fresh, &target).await;
    assert_eq!(
        copy_test_rows(&fresh_replica)
            .await
            .expect("recreated rows"),
        [(3, 30), (4, 40)]
    );

    let error = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            match copy_test_rows(&replica).await {
                Ok(rows) => assert_eq!(rows, old_rows),
                Err(error) => break error,
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the copy opened before recreation stops serving the dropped dataset");
    assert!(
        error.to_string().contains("Table not found: orders"),
        "{error}"
    );
}

async fn write_copy_test_rows(
    native: &ObjectNativeCatalog,
    writer: &Instance,
    source: &Arc<dyn ObjectStore>,
    first: i64,
    last: i64,
) {
    let mut options = copy_test_options(native, TABLE);
    options.vortex_config.inline_max_rows = 0;
    options.vortex_config.inline_max_bytes = 0;
    let table = writer
        .builder(source, &options.base_path)
        .create(options)
        .await
        .expect("create writer table");
    writer.register(table);
    writer.insert(first, last).await.expect("write rows");
    let table = writer
        .ctx
        .table_provider(TABLE)
        .await
        .expect("writer table");
    table
        .downcast_ref::<CayenneTableProvider>()
        .expect("Cayenne provider")
        .flush_pending_maintenance()
        .await
        .expect("finish insert maintenance");
}

pub(super) async fn mirror_copy_test_objects(
    source: &Arc<dyn ObjectStore>,
    target: &Arc<dyn ObjectStore>,
) {
    use futures::TryStreamExt;
    use object_store::ObjectStoreExt;
    use std::collections::HashSet;

    let source_keys: HashSet<_> = source
        .list(None)
        .map_ok(|meta| meta.location)
        .try_collect()
        .await
        .expect("list writer objects");
    for object in target
        .list(None)
        .try_collect::<Vec<_>>()
        .await
        .expect("list copy objects")
    {
        if !source_keys.contains(&object.location) {
            target
                .delete(&object.location)
                .await
                .expect("mirror deleted object");
        }
    }
    for key in source_keys {
        let bytes = source
            .get(&key)
            .await
            .expect("writer object")
            .bytes()
            .await
            .expect("writer bytes");
        target.put(&key, bytes.into()).await.expect("mirror object");
    }
}

/// A checkpoint can reference missing data that a later commit retires.
#[tokio::test]
async fn an_open_copy_keeps_serving_during_an_incomplete_checkpoint_reopen() {
    use bytes::Bytes;
    use cayenne_metastore_actions::{DatasetState, Record, state_as_root};
    use futures::TryStreamExt;
    use object_store::ObjectStoreExt;
    use object_store_occ::headlog::{Group, HeadLogConfig, Outcome, Reader, Writer};
    use prost::Message;
    use std::{collections::HashSet, time::Duration};

    let source: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let target: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let requests = Arc::new(FaultStore::new(Arc::clone(&target)));
    let replica_store = Arc::clone(&requests) as Arc<dyn ObjectStore>;
    let log = HeadLogConfig {
        batch_max_records: 1,
        ..HeadLogConfig::default()
    };
    let catalog = Arc::new(
        ObjectNativeCatalog::open_or_create_at_with_config(
            Arc::clone(&source),
            Path::from(crate::common::LOCATION_CATALOG),
            LOCATION,
            NativeCatalogConfig {
                log,
                checkpoint_after_batches: 100,
                ..NativeCatalogConfig::default()
            },
        )
        .await
        .expect("writer catalog"),
    );
    let data_path = crate::common::location_data_url(&catalog, TABLE);
    let writer = Instance {
        catalog: Arc::clone(&catalog) as Arc<dyn MetadataCatalog>,
        ctx: SessionContext::new(),
    };
    writer.register(
        writer
            .builder(&source, &data_path)
            .create(CreateTableOptions {
                table_name: TABLE.to_string(),
                schema: schema(),
                base_path: data_path,
                primary_key: Vec::new(),
                on_conflict: None,
                partition_column: None,
                vortex_config: VortexConfig {
                    inline_max_rows: 0,
                    inline_max_bytes: 0,
                    ..VortexConfig::default()
                },
            })
            .await
            .expect("create table"),
    );
    writer.insert(1, 1).await.expect("first append");
    let prefix = catalog.dataset_log(TABLE).expect("dataset log");
    let (initial, _) = Reader::open(Arc::clone(&source), prefix.clone())
        .await
        .expect("initial head");
    let initial_commit = initial.state().head.commit;
    let list = || async {
        source
            .list(None)
            .map_ok(|meta| meta.location)
            .try_collect::<HashSet<_>>()
            .await
            .expect("list")
    };
    let replicate = |key: Path| {
        let source = Arc::clone(&source);
        let target = Arc::clone(&target);
        async move {
            let bytes = source
                .get(&key)
                .await
                .expect("source object")
                .bytes()
                .await
                .expect("bytes");
            target.put(&key, bytes.into()).await.expect("replicate");
        }
    };
    let initial_keys = list().await;
    for key in &initial_keys {
        replicate(key.clone()).await;
    }
    let copy = Arc::new(
        open_read_replica(Arc::clone(&replica_store))
            .await
            .expect("initial copy"),
    );
    let served_snapshot = copy
        .get_table(TABLE)
        .await
        .expect("initial dataset metadata")
        .current_snapshot_id;
    let replica = copy_test_replica(&copy, &replica_store).await;
    assert_eq!(
        copy_test_rows(&replica).await.expect("initial rows"),
        [(1, 10)]
    );

    writer.insert(2, 2).await.expect("second append");
    let after_append = list().await;
    let hidden: Vec<_> = after_append
        .difference(&initial_keys)
        .filter(|key| key.as_ref().ends_with(".vortex"))
        .cloned()
        .collect();
    assert_eq!(hidden.len(), 1);

    // Seal the append at a batch boundary so the checkpoint includes both rows.
    let mut raw = Writer::take_over(
        Arc::clone(&source),
        prefix.clone(),
        log,
        initial.state().head.lease + 1,
    )
    .await
    .expect("take over the test dataset log");
    let empty_payload = || {
        Bytes::from(
            Group {
                payloads: vec![Bytes::from(
                    Record {
                        committed_unix_ms: 0,
                        actions: Vec::new(),
                    }
                    .encode_to_vec(),
                )],
            }
            .encode_to_vec(),
        )
    };
    for _ in 0..3 {
        let attempt = raw.prepare(empty_payload()).await.expect("prepare");
        let next = raw.state().head.commit + 1;
        assert_eq!(
            raw.commit(&attempt).await.expect("seal a batch"),
            Outcome::Accepted { commit: next }
        );
        raw.wait_for_sealing().await;
    }
    let floor = *raw.state().head.batches.last().expect("sealed batch");
    assert!(floor > initial_commit);
    let (_, opened) = Reader::open(Arc::clone(&source), prefix.clone())
        .await
        .expect("replay to checkpoint");
    assert_eq!(opened.floor, 0);
    let mut checkpoint = DatasetState::default();
    for entry in opened
        .records
        .into_iter()
        .take_while(|entry| entry.commit <= floor)
    {
        for payload in Group::decode(entry.record.payload).expect("group").payloads {
            checkpoint
                .apply(&Record::decode(payload).expect("record"))
                .expect("apply");
        }
    }
    let table = checkpoint.tables.values().next().expect("checkpoint table");
    assert_eq!(table.live_files().len(), 2);
    raw.publish_checkpoint(
        floor,
        Bytes::from(state_as_root(&checkpoint).encode_to_vec()),
    )
    .await
    .expect("checkpoint past served position");
    let publish = raw
        .prepare(empty_payload())
        .await
        .expect("prepare publication");
    let next = raw.state().head.commit + 1;
    assert_eq!(
        raw.commit(&publish).await.expect("publish floor"),
        Outcome::Accepted { commit: next }
    );
    assert_eq!(raw.state().head.floor, floor);

    let head = prefix.join("head");
    let from = requests.log().len();
    for key in list().await {
        if !initial_keys.contains(&key) && !hidden.contains(&key) {
            replicate(key).await;
        }
    }
    replicate(head.clone()).await;
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            // Two failed checks show that a full follower round finished with the file missing.
            if requests.log()[from..]
                .iter()
                .filter(|call| {
                    call.op == Op::Head && call.path == hidden[0] && call.result.is_err()
                })
                .count()
                >= 2
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the follower sees that the new floor's file is missing");
    assert_eq!(
        copy.get_table(TABLE)
            .await
            .expect("an open copy stays ready through the floor move")
            .current_snapshot_id,
        served_snapshot
    );
    assert_eq!(
        copy_test_rows(&replica)
            .await
            .expect("old state during floor move"),
        [(1, 10)]
    );
    let cold = open_read_replica(Arc::clone(&replica_store))
        .await
        .expect("registry can open while dataset waits");
    assert_copy_dataset_pending(&cold).await;

    replicate(hidden[0].clone()).await;
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let rows = copy_test_rows(&replica)
                .await
                .expect("query during floor recovery");
            if rows == [(1, 10), (2, 20)] {
                break;
            }
            assert_eq!(rows, [(1, 10)]);
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("serve the complete state after the floor move");

    wait_for_copy_dataset(&cold).await;
    let initialized_late = copy_test_replica(&Arc::new(cold), &replica_store).await;
    assert_eq!(
        copy_test_rows(&initialized_late)
            .await
            .expect("rows after late initialization"),
        [(1, 10), (2, 20)]
    );

    // A committed removal can retire both files, leaving a complete state
    // after the floor even when neither file from the checkpoint remains.
    let (id, table) = checkpoint.tables.iter().next().expect("table identity");
    let retirement = Record {
        committed_unix_ms: 0,
        actions: vec![cayenne_metastore_actions::Action::new(
            cayenne_metastore_actions::Kind::RemoveFiles(
                cayenne_metastore_actions::proto::RemoveBySnapshot {
                    table_id: id.clone(),
                    select: cayenne_metastore_actions::proto::Select::Listed as i32,
                    snapshot_ids: vec![table.current_snapshot_id.clone()],
                },
            ),
        )],
    };
    let retire = raw
        .prepare(Bytes::from(
            Group {
                payloads: vec![Bytes::from(retirement.encode_to_vec())],
            }
            .encode_to_vec(),
        ))
        .await
        .expect("prepare retirement");
    let next = raw.state().head.commit + 1;
    assert_eq!(
        raw.commit(&retire).await.expect("retire checkpoint files"),
        Outcome::Accepted { commit: next }
    );
    for key in list().await {
        if key.as_ref().ends_with(".vortex") {
            target.delete(&key).await.expect("replicated deletion");
        } else {
            replicate(key).await;
        }
    }
    let cold = Arc::new(
        open_read_replica(Arc::clone(&replica_store))
            .await
            .expect("open with retired checkpoint data"),
    );
    let cold = copy_test_replica(&cold, &replica_store).await;
    assert_eq!(
        copy_test_rows(&cold).await.expect("newest complete commit"),
        []
    );
    assert_no_mutations(&requests, 0);
}

#[tokio::test]
async fn a_same_location_replica_keeps_the_last_adoption_delay() {
    use std::time::Duration;

    let (writer, replica, table, requests) =
        writer_and_replica_with(ScanViewReuse::UntilInvalidated, Some(Duration::ZERO)).await;
    assert_eq!(table.replica_lag(), Some(Duration::ZERO));

    requests.gate_polls(|path| path.filename() == Some("head"));
    writer
        .insert(101, 101)
        .await
        .expect("commit an additional row");
    let rows = replica.count_and_sum();
    tokio::pin!(rows);
    let hold = async {
        tokio::time::timeout(Duration::from_secs(5), requests.wait_gated(1))
            .await
            .expect("replica tries to confirm the commit");
        // The commit time is real, so intentionally hold the read until a
        // measurable commit-to-serve delay has elapsed.
        tokio::time::sleep(Duration::from_millis(30)).await;
        requests.open_reads();
    };
    let (rows, ()) = tokio::join!(rows, hold);
    assert_eq!(rows, expected(1..=101));
    let delay = table.replica_lag().expect("settled replica delay");
    assert!(delay >= Duration::from_millis(30), "{delay:?}");
    assert_eq!(replica.count_and_sum().await, expected(1..=101));
    assert_eq!(table.replica_lag(), Some(delay));
}

/// A query through a table another instance opened before the dataset was
/// dropped, once its folder is deleted and the dataset is created again with
/// the dropped dataset's path. `lag` is how old a view its scans may reuse.
async fn select_after_a_dataset_is_created_again(lag: Option<std::time::Duration>) {
    use futures::TryStreamExt;
    use std::time::Duration;
    const WITHIN: Duration = Duration::from_secs(30);

    let objects: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let catalog = Arc::new(
        ObjectNativeCatalog::open_or_create_at_with_config(
            Arc::clone(&objects),
            Path::from(crate::common::LOCATION_CATALOG),
            LOCATION,
            NativeCatalogConfig {
                dropped_grace: Duration::from_millis(100),
                ..NativeCatalogConfig::default()
            },
        )
        .await
        .expect("open the writer's catalog"),
    );
    let writer = Instance {
        catalog: Arc::clone(&catalog) as Arc<dyn MetadataCatalog>,
        ctx: SessionContext::new(),
    };
    let options = |base_path: String| CreateTableOptions {
        table_name: TABLE.to_string(),
        schema: schema(),
        primary_key: Vec::new(),
        on_conflict: None,
        base_path,
        partition_column: None,
        vortex_config: VortexConfig {
            inline_max_rows: 0,
            inline_max_bytes: 0,
            ..VortexConfig::default()
        },
    };
    let data_url = crate::common::location_data_url(&catalog, TABLE);
    let first = writer
        .builder(&objects, &data_url)
        .create(options(data_url.clone()))
        .await
        .expect("create the dataset");
    let dropped = first.table_path_str().to_string();
    let first_log = catalog.dataset_log(TABLE).expect("its log");
    writer.register(first);
    writer.insert(1, 100).await.expect("insert 1..=100");

    let (replica, _) = Instance::open(&objects, Access::Replica).await;
    let mut builder = replica.builder(&objects, &dropped);
    if let Some(lag) = lag {
        builder = builder.with_replica_view_lag(lag);
    }
    let table = Arc::new(builder.open(TABLE).await.expect("open the replica"));
    table.init_scan_view_cache();
    replica
        .ctx
        .register_table(TABLE, Arc::clone(&table) as Arc<dyn TableProvider>)
        .expect("register");
    let select = |when: &'static str| {
        let ctx = replica.ctx.clone();
        async move {
            let read = async {
                let batches = ctx
                    .sql(&format!(
                        "SELECT count(id), coalesce(sum(v), 0) FROM {TABLE} WHERE v > 0"
                    ))
                    .await?
                    .collect()
                    .await?;
                let value = |column: usize| {
                    batches[0]
                        .column(column)
                        .as_any()
                        .downcast_ref::<Int64Array>()
                        .expect("Int64")
                        .value(0)
                };
                Ok::<_, datafusion::error::DataFusionError>((value(0), value(1)))
            };
            let read = tokio::time::timeout(WITHIN, read)
                .await
                .unwrap_or_else(|_| panic!("the SELECT {when} returns"));
            eprintln!("SELECT on the old replica (view lag {lag:?}) {when}: {read:?}");
            read
        }
    };
    let old = expected(1..=100);
    assert_eq!(
        select("before the drop").await.expect("the replica reads"),
        old,
        "precondition: the replica serves the dataset"
    );

    writer.ctx.deregister_table(TABLE).expect("deregister");
    assert!(catalog.drop_table(TABLE).await.expect("drop the dataset"));
    let stored = || async {
        objects
            .list(Some(&first_log))
            .map_ok(|object| object.location)
            .try_collect::<Vec<_>>()
            .await
            .expect("list the dropped folder")
    };
    let started = std::time::Instant::now();
    while !stored().await.is_empty() {
        assert!(started.elapsed() < WITHIN, "the dropped folder is deleted");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    match select("once the folder is deleted").await {
        Ok(rows) => assert_eq!(rows, old, "the replica answers with other rows"),
        Err(error) => {
            let error = format!("{error:?}");
            assert!(
                error.contains("NotFound") && error.contains(first_log.as_ref()),
                "not the dropped log's missing object: {error}"
            );
        }
    }

    let second = writer
        .builder(&objects, &dropped)
        .create(options(dropped.clone()))
        .await
        .expect("create the dataset again");
    writer.register(second);
    writer.insert(1001, 1010).await.expect("insert 1001..=1010");
    assert_eq!(writer.count_and_sum().await, expected(1001..=1010));
    let read = select("once the dataset is created again").await;
    let again = select("a second time").await;
    assert_eq!(
        stored().await,
        Vec::<Path>::new(),
        "nothing is stored where the replica still looks"
    );
    for read in [read, again] {
        let error = format!("{:?}", read.expect_err("the old replica answers with rows"));
        assert!(
            error.contains("NotFound") && error.contains(first_log.as_ref()),
            "not the dropped log's missing object: {error}"
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_select_on_a_dropped_datasets_replica_fails_once_it_is_created_again() {
    select_after_a_dataset_is_created_again(None).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_select_through_a_cached_view_of_a_dropped_dataset_fails_once_it_is_created_again() {
    select_after_a_dataset_is_created_again(Some(std::time::Duration::from_millis(50))).await;
}
