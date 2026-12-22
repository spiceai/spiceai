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

use crate::accelerated::{
    AcceleratedTable, drain_tests,
    refresh::Refresh,
    refresh_completion::RefreshCompletionOutcome,
    sink::{AccelerationSink, RefreshWrite},
    synchronized_table::SynchronizedTable,
};
use arrow::array::{ArrayRef, Int32Array, RecordBatch};
use cayenne::metadata::{CreateTableOptions, VortexConfig};
use cayenne::{CayenneCatalog, CayenneTableProviderBuilder, MetadataCatalog};
use datafusion::{
    catalog::TableProvider, common::TableReference, error::DataFusionError,
    execution::SendableRecordBatchStream, logical_expr::dml::InsertOp,
    physical_plan::stream::RecordBatchStreamAdapter, prelude::col,
};
use futures::{StreamExt, stream};
use std::{ops::Range, sync::Arc, time::Duration};
use tokio::{sync::Notify, time::timeout};

type Table = Arc<dyn TableProvider>;
const WAIT: Duration = Duration::from_secs(10);

fn batch(ids: Range<i32>) -> RecordBatch {
    RecordBatch::try_from_iter([(
        "EventId",
        Arc::new(Int32Array::from_iter_values(ids)) as ArrayRef,
    )])
    .expect("events")
}

fn rows(ids: Range<i32>) -> SendableRecordBatchStream {
    Box::pin(RecordBatchStreamAdapter::new(
        batch(0..1).schema(),
        stream::iter(ids.map(|id| Ok(batch(id..id + 1)))),
    ))
}

async fn table(dir: &tempfile::TempDir, name: &str, config: VortexConfig) -> Table {
    table_with_schema(dir, name, config, batch(0..1).schema()).await
}

async fn table_with_schema(
    dir: &tempfile::TempDir,
    name: &str,
    config: VortexConfig,
    schema: arrow::datatypes::SchemaRef,
) -> Table {
    let catalog = Arc::new(
        CayenneCatalog::new(format!(
            "sqlite://{}",
            dir.path().join(format!("{name}.db")).display()
        ))
        .expect("catalog"),
    );
    catalog.init().await.expect("catalog init");
    let provider = CayenneTableProviderBuilder::new(
        catalog,
        util::session_state::session_context().runtime_env(),
    )
    .create(CreateTableOptions {
        table_name: name.into(),
        schema,
        primary_key: vec![],
        on_conflict: None,
        base_path: dir.path().join(name).to_string_lossy().into_owned(),
        partition_column: None,
        vortex_config: config,
    })
    .await
    .expect("Cayenne table");
    Arc::new(provider)
}

async fn synchronized(parent: &Table, copies: &[&Table]) -> AccelerationSink {
    let (owner, _, _) = drain_tests::table().await;
    let mut sink = AccelerationSink::new(Arc::clone(parent), "events".into());
    for (i, copy) in copies.iter().enumerate() {
        sink.add_synchronized_table(SynchronizedTable::from(
            &owner,
            Arc::clone(copy),
            TableReference::bare(format!("copy_{i}")),
        ));
    }
    sink
}

async fn sorted_rows(table: &Table) -> RecordBatch {
    let batches = util::session_state::session_context()
        .read_table(Arc::clone(table))
        .expect("table")
        .sort(vec![col("\"EventId\"").sort(true, false)])
        .expect("sort")
        .collect()
        .await
        .expect("read");
    arrow::compute::concat_batches(&table.schema(), &batches).expect("combine")
}

async fn assert_rows(tables: &[&Table], expected: Range<i32>) {
    for table in tables {
        assert_eq!(sorted_rows(table).await, batch(expected.clone()));
    }
}

fn memory(limit: i64) -> VortexConfig {
    VortexConfig {
        memory_mode: true,
        cdc_mem_tier_max_bytes: limit,
        ..VortexConfig::default()
    }
}

#[tokio::test]
async fn parent_failure_preserves_both_copies() {
    let dir = tempfile::tempdir().expect("temp dir");
    let parent = table(&dir, "parent", memory(4096)).await;
    let a = table(&dir, "a", memory(i64::MAX)).await;
    let b = table(&dir, "b", VortexConfig::default()).await;
    let sink = synchronized(&parent, &[&a, &b]).await;
    let write = RefreshWrite::default();
    sink.insert_into(rows(1..3), InsertOp::Overwrite, &write)
        .await
        .expect("initial load");
    let input = RecordBatchStreamAdapter::new(parent.schema(), stream::iter([Ok(batch(0..4096))]));
    let error = timeout(
        WAIT,
        sink.insert_into(Box::pin(input), InsertOp::Overwrite, &write),
    )
    .await
    .expect("failed parent hung")
    .expect_err("parent out of memory");
    assert!(
        error
            .to_string()
            .contains("parent (cayenne): the in-memory accelerator reached its memory limit"),
        "{error:?}"
    );
    assert_rows(&[&parent, &a, &b], 1..3).await;
}

#[tokio::test]
async fn failed_copy_does_not_block_sibling_and_next_refresh_repairs_it() {
    let dir = tempfile::tempdir().expect("temp dir");
    let parent = table(&dir, "parent", VortexConfig::default()).await;
    // Allow the scan's full Arrow buffer for the seed and repair. The failed
    // payload alone is twice the limit even with no allocation overhead.
    let a = table(&dir, "limited", memory(1024 * 1024)).await;
    let b = table(&dir, "b", memory(i64::MAX)).await;
    let sink = synchronized(&parent, &[&a, &b]).await;
    let write = RefreshWrite::default();
    sink.insert_into(rows(1..3), InsertOp::Overwrite, &write)
        .await
        .expect("initial load");
    let input =
        RecordBatchStreamAdapter::new(parent.schema(), stream::iter([Ok(batch(0..524_288))]));
    let error = timeout(
        WAIT,
        sink.insert_into(Box::pin(input), InsertOp::Overwrite, &write),
    )
    .await
    .expect("failed copy hung")
    .expect_err("copy out of memory");
    assert!(
        matches!(
            &error,
            util::RetryError::Permanent(crate::accelerated::Error::RefreshFailedAfterCommit { .. })
        ),
        "{error:?}"
    );
    assert!(
        error
            .to_string()
            .contains("limited (cayenne): the in-memory accelerator reached its memory limit"),
        "{error:?}"
    );
    assert_rows(&[&parent, &b], 0..524_288).await;
    assert_rows(&[&a], 1..3).await;
    sink.insert_into(rows(4..6), InsertOp::Overwrite, &write)
        .await
        .expect("repair");
    assert_rows(&[&parent, &a, &b], 4..6).await;
    sink.insert_into(rows(0..0), InsertOp::Overwrite, &write)
        .await
        .expect("empty refresh");
    assert_rows(&[&parent, &a, &b], 0..0).await;
}

#[tokio::test]
async fn source_error_does_not_commit_a_prefix() {
    let dir = tempfile::tempdir().expect("temp dir");
    let parent = table(
        &dir,
        "parent",
        VortexConfig {
            stream_publish_interval_ms: 10,
            ..VortexConfig::default()
        },
    )
    .await;
    let copy = table(&dir, "copy", memory(i64::MAX)).await;
    let sink = synchronized(&parent, &[&copy]).await;
    let write = RefreshWrite {
        as_one_write: true,
        ..RefreshWrite::default()
    };
    sink.insert_into(rows(1..3), InsertOp::Overwrite, &write)
        .await
        .expect("initial load");
    for op in [InsertOp::Overwrite, InsertOp::Append] {
        // The prefix lasts past the point at which an ordinary append can publish a segment.
        let input = RecordBatchStreamAdapter::new(
            parent.schema(),
            rows(7..9).chain(stream::once(async {
                tokio::time::sleep(Duration::from_millis(100)).await;
                Err(DataFusionError::Execution("source interrupted".into()))
            })),
        );
        let error = timeout(WAIT, sink.insert_into(Box::pin(input), op, &write))
            .await
            .expect("source error hung")
            .expect_err("source failed");
        assert!(
            error.to_string().contains("source interrupted"),
            "{error:?}"
        );
        assert_rows(&[&parent, &copy], 1..3).await;
    }
}

// Both pools are process-wide, so each CPU budget needs a fresh process.
#[test]
fn synchronized_cayenne_refresh() {
    const CORES: &str = "SYNCHRONIZED_REFRESH_TEST_CORES";
    let Ok(cores) = std::env::var(CORES) else {
        let name = "accelerated::sink::multi::synchronized_refresh::synchronized_cayenne_refresh";
        for cores in ["3", "4", "8"] {
            let output = std::process::Command::new(std::env::current_exe().expect("test binary"))
                .args(["--exact", name, "--nocapture"])
                .env(CORES, cores)
                .output()
                .expect("run with isolated CPU budget");
            let stdout = String::from_utf8_lossy(&output.stdout);
            assert!(
                output.status.success() && stdout.contains("1 passed"),
                "{cores} cores: {stdout}\n{}",
                String::from_utf8_lossy(&output.stderr)
            );
        }
        return;
    };
    let config = cpu_budget::CpuConfig::from_sources(Some(&cores), None, None);
    cpu_budget::CpuBudget::resolve(&config, &cpu_budget::HostReadings::detect())
        .expect("resolve CPU budget")
        .install()
        .expect("install CPU budget");
    cayenne::set_global_encode_concurrency(cpu_budget::cpu_budget().cayenne_encode_permits());
    let budget = cayenne::encode_budget_snapshot().expect("installed budget");
    assert_eq!(
        budget.total,
        match cores.as_str() {
            "3" => 1,
            "4" => 2,
            "8" => 6,
            _ => panic!("invalid budget"),
        }
    );
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .expect("runtime")
        .block_on(async {
            timeout(WAIT, refresh_and_overlap())
                .await
                .expect("synchronized refresh hung");
        });
}

async fn refresh_and_overlap() {
    let dir = tempfile::tempdir().expect("temp dir");
    let parent = table(
        &dir,
        "parent",
        VortexConfig {
            inline_max_rows: 0,
            ..VortexConfig::default()
        },
    )
    .await;
    let copy = table(
        &dir,
        "copy",
        VortexConfig {
            inline_max_rows: 1,
            ..VortexConfig::default()
        },
    )
    .await;
    let sink = synchronized(&parent, &[&copy]).await;
    let write = RefreshWrite::default();
    for count in [4, 72] {
        eprintln!("batches={count} {:?}", cayenne::encode_budget_snapshot());
        sink.insert_into(rows(0..count), InsertOp::Overwrite, &write)
            .await
            .expect("refresh");
        assert_rows(&[&parent, &copy], 0..count).await;
    }

    // The direct write owns the copy's lock during its inline probe. Its two
    // rows exceed the cap of one, so it needs the gate held by the parent.
    let entered = Arc::new(Notify::new());
    let parked = Arc::clone(&entered);
    let release = Arc::new(Notify::new());
    let signal = Arc::clone(&release);
    let input = RecordBatchStreamAdapter::new(
        copy.schema(),
        stream::once(async move {
            parked.notify_one();
            release.notified().await;
            Ok(batch(401..403))
        }),
    );
    let direct = AccelerationSink::new(Arc::clone(&copy), "copy".into());

    let refresh = async {
        entered.notified().await;
        let first = stream::once(async move {
            let budget = cayenne::encode_budget_snapshot().expect("budget");
            assert_eq!(budget.maintenance_gate_available, 0, "{budget:?}");
            signal.notify_one();
            Ok(batch(100..101))
        });
        let input = first.chain(rows(101..172));
        let input = RecordBatchStreamAdapter::new(parent.schema(), input);
        sink.insert_into(Box::pin(input), InsertOp::Overwrite, &write)
            .await
            .expect("refresh");
    };
    let (result, ()) = tokio::join!(
        direct.insert_into(Box::pin(input), InsertOp::Overwrite, &write),
        refresh
    );
    result.expect("direct overwrite");
    assert_rows(&[&parent, &copy], 100..172).await;

    // Begin a position-delete rewrite while the parent owns the gate. Poll
    // it through its first wait before allowing the parent to drain.
    let provider = copy
        .downcast_ref::<cayenne::CayenneTableProvider>()
        .expect("copy");
    let (start, started) = tokio::sync::oneshot::channel();
    let (resume, resumed) = tokio::sync::oneshot::channel();
    let first = stream::once(async move {
        let budget = cayenne::encode_budget_snapshot().expect("budget");
        assert_eq!(budget.maintenance_gate_available, 0, "{budget:?}");
        start.send(()).expect("start compaction");
        resumed.await.expect("compaction started");
        Ok(batch(200..201))
    });
    let input = RecordBatchStreamAdapter::new(parent.schema(), first.chain(rows(201..272)));
    let compact = async {
        started.await.expect("parent admitted");
        let mut rewrite = Box::pin(provider.force_full_compaction());
        assert!(futures::poll!(&mut rewrite).is_pending());
        resume.send(()).expect("resume refresh");
        assert!(
            rewrite.await.expect("compact copy"),
            "compaction must commit"
        );
    };
    let (result, ()) = tokio::join!(
        sink.insert_into(Box::pin(input), InsertOp::Overwrite, &write),
        compact
    );
    result.expect("refresh during compaction");
    assert_rows(&[&parent, &copy], 200..272).await;
}

#[tokio::test]
async fn object_native_parent_replaces_memory_copy_even_on_append() {
    use cayenne::metadata::ObjectStoreConfig;
    use cayenne::metastore::object_native::{ObjectNativeCatalog, new_dataset_folder};
    use object_store::{ObjectStore, memory::InMemory, path::Path};

    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let catalog = Arc::new(
        ObjectNativeCatalog::open_or_create_at(
            Arc::clone(&store),
            Path::from("state/cayenne/v1/catalog"),
            "s3://bucket/state/cayenne/v1",
        )
        .await
        .expect("object-native catalog"),
    );
    catalog.init().await.expect("catalog init");
    let base_path = format!(
        "s3://bucket/{}/{}/data",
        catalog.datasets_prefix(),
        new_dataset_folder("events")
    );
    let parent: Table = Arc::new(
        CayenneTableProviderBuilder::new(
            catalog,
            util::session_state::session_context().runtime_env(),
        )
        .with_object_store(ObjectStoreConfig {
            url: url::Url::parse(&base_path).expect("data url"),
            store,
        })
        .create(CreateTableOptions {
            table_name: "events".into(),
            schema: batch(0..1).schema(),
            primary_key: vec![],
            on_conflict: None,
            base_path,
            partition_column: None,
            vortex_config: VortexConfig {
                inline_max_rows: 0,
                ..VortexConfig::default()
            },
        })
        .await
        .expect("object-native table"),
    );
    let dir = tempfile::tempdir().expect("temp dir");
    let copy = table(&dir, "copy", memory(i64::MAX)).await;
    let sink = synchronized(&parent, &[&copy]).await;
    let write = RefreshWrite::default();
    sink.insert_into(rows(1..5), InsertOp::Overwrite, &write)
        .await
        .expect("refresh");
    assert_rows(&[&parent, &copy], 1..5).await;
    AccelerationSink::new(Arc::clone(&copy), "copy".into())
        .insert_into(rows(9..10), InsertOp::Overwrite, &write)
        .await
        .expect("diverge");
    sink.insert_into(rows(5..9), InsertOp::Append, &write)
        .await
        .expect("append");
    assert_rows(&[&parent, &copy], 1..9).await;
}

#[tokio::test]
async fn parent_index_failure_after_commit_still_updates_copy() {
    let dir = tempfile::tempdir().expect("temp dir");
    let parent = table(&dir, "parent", memory(i64::MAX)).await;
    let copy = table(&dir, "copy", memory(i64::MAX)).await;
    let index = super::super::tests::FinalizeIndex::new("events_index", true, true);
    let sink = synchronized(&parent, &[&copy])
        .await
        .with_sink_indexes(vec![index]);
    let error = sink
        .insert_into(rows(4..6), InsertOp::Overwrite, &RefreshWrite::default())
        .await
        .expect_err("index failed");
    assert!(
        error
            .to_string()
            .contains("events_index could not finalize"),
        "{error:?}"
    );
    assert_rows(&[&parent, &copy], 4..6).await;
}

#[tokio::test]
async fn a_new_request_during_copy_waits_for_the_save_under_way() {
    use crate::accelerated::{RefreshMode, RefreshTaskRunner, refresh::Refresh};
    use crate::federated::FederatedTable;
    use tokio::sync::RwLock;

    let dir = tempfile::tempdir().expect("temp dir");
    let parent = table(&dir, "events", memory(i64::MAX)).await;
    let copy = table(&dir, "copy", memory(i64::MAX)).await;
    let source =
        datafusion::datasource::MemTable::try_new(parent.schema(), vec![vec![batch(4..6)]])
            .expect("source");
    let mut runner = RefreshTaskRunner::builder(
        runtime_status::RuntimeStatus::new(),
        TableReference::bare("events"),
        Arc::new(FederatedTable::new_unchecked(Arc::new(source))),
        None,
        Arc::new(RwLock::new(Refresh::new(RefreshMode::Full))),
        Arc::clone(&parent),
        tokio::runtime::Handle::current(),
        Arc::new(runtime_acceleration::write_lock::AcceleratorWriteLock::new()),
    )
    .build();
    let (owner, _, _) = drain_tests::table().await;
    runner
        .add_synchronized_table(SynchronizedTable::from(
            &owner,
            Arc::clone(&copy),
            TableReference::bare("copy"),
        ))
        .await;
    let (start, mut completed) = runner.start().expect("start");
    // Hold the copy's write lock across the parent's commit and the next request.
    let (release, wait) = tokio::sync::oneshot::channel();
    let (ready, held) = tokio::sync::oneshot::channel();
    let input = RecordBatchStreamAdapter::new(
        copy.schema(),
        stream::once(async move {
            ready.send(()).expect("signal");
            wait.await.expect("release");
            Ok(batch(1..2))
        }),
    );
    let direct = AccelerationSink::new(Arc::clone(&copy), "copy".into());
    let write = RefreshWrite::default();
    let overlap = async {
        held.await.expect("copy locked");
        start.send((1, None)).await.expect("first refresh");
        let ctx = util::session_state::session_context();
        loop {
            let batches = ctx
                .read_table(Arc::clone(&parent))
                .expect("parent")
                .collect()
                .await
                .expect("read");
            if batches.iter().map(RecordBatch::num_rows).sum::<usize>() == 2 {
                break;
            }
            tokio::task::yield_now().await;
        }
        assert_rows(&[&parent], 4..6).await;
        assert_rows(&[&copy], 0..0).await;
        start.send((2, None)).await.expect("second refresh");
        drop(start.reserve().await.expect("runner received the request"));
        release.send(()).expect("release");
        // The replaced run reports nothing, but its save still reaches the copy.
        let (id, outcome) = completed.recv().await.expect("completion");
        assert_eq!(id, 2);
        outcome.expect("refresh");
    };
    timeout(WAIT, async {
        let (result, ()) = tokio::join!(
            direct.insert_into(Box::pin(input), InsertOp::Overwrite, &write),
            overlap
        );
        result.expect("direct write");
    })
    .await
    .expect("overlapping triggers hung");
    assert_rows(&[&parent, &copy], 4..6).await;
}

#[tokio::test]
async fn a_panicking_copy_cannot_retry_the_append_or_skip_its_sibling() {
    use datafusion::{catalog::Session, physical_plan::ExecutionPlan};
    use spice_table::{SpiceTable, TableLayer};

    #[derive(Debug)]
    struct PanicOnInsert;
    #[async_trait::async_trait]
    impl TableLayer for PanicOnInsert {
        async fn insert_into(
            &self,
            _: &Table,
            _: &dyn Session,
            _: Arc<dyn ExecutionPlan>,
            _: InsertOp,
        ) -> datafusion::error::Result<Arc<dyn ExecutionPlan>> {
            panic!("copy writer stopped");
        }
    }

    let dir = tempfile::tempdir().expect("temp dir");
    let parent = table(&dir, "parent", memory(i64::MAX)).await;
    let failed = table(&dir, "failed", memory(i64::MAX)).await;
    let sibling = table(&dir, "sibling", memory(i64::MAX)).await;
    let broken: Table = SpiceTable::over(Arc::new(PanicOnInsert), Arc::clone(&failed));
    let sink = synchronized(&parent, &[&broken, &sibling]).await;
    let error = sink
        .insert_into(rows(1..3), InsertOp::Append, &RefreshWrite::default())
        .await
        .expect_err("copy failed");
    assert!(
        matches!(
            &error,
            util::RetryError::Permanent(crate::accelerated::Error::RefreshFailedAfterCommit { .. })
        ),
        "{error:?}"
    );
    assert!(
        error.to_string().contains("copy writer stopped"),
        "{error:?}"
    );
    assert_rows(&[&parent, &sibling], 1..3).await;
    assert_rows(&[&failed], 0..0).await;
}

#[test]
fn only_an_overwrite_is_retried_after_its_commit() {
    use crate::accelerated::Error;
    use util::RetryError;

    let failed = |op| {
        let source = DataFusionError::Execution("database is locked".into());
        super::super::after_commit(
            RetryError::transient(Error::FailedToWriteData { source }),
            op,
        )
    };
    assert!(matches!(
        failed(InsertOp::Overwrite),
        RetryError::Transient {
            err: Error::RefreshFailedAfterCommit { .. },
            ..
        }
    ));
    assert!(matches!(
        failed(InsertOp::Append),
        RetryError::Permanent(Error::RefreshFailedAfterCommit { .. })
    ));
}

#[tokio::test]
async fn a_new_request_replaces_a_refresh_whose_source_stalls() {
    use crate::accelerated::{RefreshMode, RefreshTaskRunner, refresh::Refresh};
    use crate::federated::FederatedTable;
    use datafusion::{
        catalog::streaming::StreamingTable, execution::TaskContext,
        physical_plan::streaming::PartitionStream,
    };
    use std::sync::atomic::{AtomicBool, Ordering};
    use tokio::sync::RwLock;

    /// Sends one batch and then nothing on its first read; answers later reads whole.
    #[derive(Debug)]
    struct StallsOnce {
        schema: arrow::datatypes::SchemaRef,
        read: AtomicBool,
        stalled: Arc<Notify>,
    }
    impl PartitionStream for StallsOnce {
        fn schema(&self) -> &arrow::datatypes::SchemaRef {
            &self.schema
        }
        fn execute(&self, _: Arc<TaskContext>) -> SendableRecordBatchStream {
            if self.read.swap(true, Ordering::AcqRel) {
                return rows(4..6);
            }
            let stalled = Arc::clone(&self.stalled);
            let stall = stream::once(async move {
                stalled.notify_one();
                std::future::pending().await
            });
            Box::pin(RecordBatchStreamAdapter::new(
                Arc::clone(&self.schema),
                rows(1..2).chain(stall),
            ))
        }
    }

    let dir = tempfile::tempdir().expect("temp dir");
    let parent = table(&dir, "events", memory(i64::MAX)).await;
    let copy = table(&dir, "copy", memory(i64::MAX)).await;
    let stalled = Arc::new(Notify::new());
    let source = StreamingTable::try_new(
        parent.schema(),
        vec![Arc::new(StallsOnce {
            schema: parent.schema(),
            read: AtomicBool::new(false),
            stalled: Arc::clone(&stalled),
        })],
    )
    .expect("source");
    let mut runner = RefreshTaskRunner::builder(
        runtime_status::RuntimeStatus::new(),
        TableReference::bare("events"),
        Arc::new(FederatedTable::new_unchecked(Arc::new(source))),
        None,
        Arc::new(RwLock::new(Refresh::new(RefreshMode::Full))),
        Arc::clone(&parent),
        tokio::runtime::Handle::current(),
        Arc::new(runtime_acceleration::write_lock::AcceleratorWriteLock::new()),
    )
    .build();
    let (owner, _, _) = drain_tests::table().await;
    runner
        .add_synchronized_table(SynchronizedTable::from(
            &owner,
            Arc::clone(&copy),
            TableReference::bare("copy"),
        ))
        .await;
    let (start, mut completed) = runner.start().expect("start");
    start.send((1, None)).await.expect("first refresh");
    timeout(WAIT, stalled.notified())
        .await
        .expect("source read");
    start.send((2, None)).await.expect("second refresh");
    let (id, outcome) = timeout(WAIT, completed.recv())
        .await
        .expect("the stalled refresh was not replaced")
        .expect("completion");
    assert_eq!(id, 2);
    outcome.expect("refresh");
    assert_rows(&[&parent, &copy], 4..6).await;
}

async fn full_table(
    dir: &tempfile::TempDir,
    name: &str,
    source: Table,
    parent: Option<&AcceleratedTable>,
    sql: Option<&str>,
    mut refresh: Refresh,
) -> AcceleratedTable {
    use crate::accelerated::Builder;
    use crate::federated::FederatedTable;

    let mut schema = source.schema();
    if let Some(sql) = sql {
        let (parsed, projected) = runtime_datafusion::refresh_sql::parse_refresh_sql(
            TableReference::bare(name),
            sql,
            schema,
        )
        .expect("copy SQL");
        refresh = refresh.refresh_sql(parsed);
        schema = projected;
    }
    let accelerator = table_with_schema(dir, name, memory(i64::MAX), schema).await;
    let mut builder = Builder::new(
        runtime_status::RuntimeStatus::new(),
        TableReference::bare(name),
        Arc::new(FederatedTable::new_unchecked(source)),
        "cayenne".into(),
        accelerator,
        refresh,
        tokio::runtime::Handle::current(),
    );
    if let Some(parent) = parent {
        builder.synchronize_with(parent).await.expect("synchronize");
    }
    let table = builder.build().await.expect("build");
    let completion = table.refresher().refresh_completion().expect("completion");
    assert_eq!(
        timeout(WAIT, completion.any().wait())
            .await
            .expect("first load"),
        RefreshCompletionOutcome::Answered
    );
    if parent.is_some() {
        // The copy's worker exits only after registering with the parent.
        timeout(
            WAIT,
            table.refresh_trigger.as_ref().expect("trigger").closed(),
        )
        .await
        .expect("copy attached");
    }
    table
}

async fn events_table(dir: &tempfile::TempDir, data: RecordBatch) -> AcceleratedTable {
    let source =
        datafusion::datasource::MemTable::try_new(data.schema(), vec![vec![data]]).expect("source");
    full_table(
        dir,
        "events",
        Arc::new(source),
        None,
        None,
        Refresh::default(),
    )
    .await
}

async fn copy_table(
    dir: &tempfile::TempDir,
    parent: &AcceleratedTable,
    name: &str,
    sql: Option<&str>,
) -> AcceleratedTable {
    full_table(
        dir,
        name,
        parent.get_accelerator(),
        Some(parent),
        sql,
        Refresh::default(),
    )
    .await
}

async fn refresh_parent(parent: &AcceleratedTable) -> RefreshCompletionOutcome {
    let refreshed = parent
        .refresher()
        .refresh_completion()
        .expect("completion")
        .next();
    parent.trigger_refresh(None).await.expect("parent refresh");
    timeout(WAIT, refreshed.wait()).await.expect("refresh")
}

const FILTER: &str = r#"SELECT * FROM copy WHERE "EventId" <= 2"#;

async fn check_copy_window(sql: Option<&str>, retention: bool, initial: &[i32], refreshed: &[i32]) {
    use arrow::{
        array::{AsArray, TimestampMicrosecondArray},
        datatypes::Int32Type,
    };

    async fn ids(table: &AcceleratedTable) -> Vec<i32> {
        sorted_rows(table.get_accelerator_ref())
            .await
            .column(0)
            .as_primitive::<Int32Type>()
            .values()
            .to_vec()
    }

    let dir = tempfile::tempdir().expect("temp dir");
    let now = Some(chrono::Utc::now().timestamp_micros());
    let times = TimestampMicrosecondArray::from(vec![Some(0), now, now, None, now]);
    let data = RecordBatch::try_from_iter([
        ("EventId", Arc::clone(batch(1..6).column(0))),
        ("CreatedAt", Arc::new(times) as ArrayRef),
    ])
    .expect("events");
    let parent = events_table(&dir, data).await;
    let refresh = Refresh::default()
        .time_column("CreatedAt".into())
        .period(Duration::from_hours(24))
        .period_keeps_null_time(retention);
    let copy = full_table(
        &dir,
        "copy",
        parent.get_accelerator(),
        Some(&parent),
        sql,
        refresh,
    )
    .await;
    assert_eq!(ids(&copy).await, initial);
    update_sql(&parent, r#"SELECT * FROM events WHERE "EventId" < 5"#).await;
    assert_eq!(
        refresh_parent(&parent).await,
        RefreshCompletionOutcome::Answered
    );
    assert_eq!(ids(&parent).await, [1, 2, 3, 4]);
    assert_eq!(ids(&copy).await, refreshed);
}

#[tokio::test]
async fn copy_window_excludes_old_and_null_times_after_parent_refresh() {
    check_copy_window(None, false, &[2, 3, 5], &[2, 3]).await;
}

#[tokio::test]
async fn copy_window_combines_with_refresh_sql() {
    check_copy_window(
        Some(r#"SELECT * FROM copy WHERE "EventId" <> 2"#),
        false,
        &[3, 5],
        &[3],
    )
    .await;
}

#[tokio::test]
async fn copy_window_from_retention_keeps_null_times() {
    check_copy_window(None, true, &[2, 3, 4, 5], &[2, 3, 4]).await;
}

#[tokio::test]
async fn full_parent_refresh_keeps_copy_filter() {
    let dir = tempfile::tempdir().expect("temp dir");
    let parent = events_table(&dir, batch(1..6)).await;
    let copy = copy_table(&dir, &parent, "copy", Some(FILTER)).await;
    let other = copy_table(
        &dir,
        &parent,
        "other",
        Some(r#"SELECT * FROM other WHERE "EventId" > 2"#),
    )
    .await;
    assert_rows(&[copy.get_accelerator_ref()], 1..3).await;
    assert_rows(&[other.get_accelerator_ref()], 3..6).await;
    update_sql(
        &parent,
        r#"SELECT * FROM events WHERE "EventId" > 1 AND "EventId" < 5"#,
    )
    .await;
    assert_eq!(
        refresh_parent(&parent).await,
        RefreshCompletionOutcome::Answered
    );
    assert_rows(&[parent.get_accelerator_ref()], 2..5).await;
    assert_rows(&[copy.get_accelerator_ref()], 2..3).await;
    assert_rows(&[other.get_accelerator_ref()], 3..5).await;
}

#[tokio::test]
async fn copy_projects_reordered_columns_and_filters_on_an_omitted_column() {
    let dir = tempfile::tempdir().expect("temp dir");
    let data = RecordBatch::try_from_iter([
        (
            "EventId",
            Arc::new(Int32Array::from(vec![1, 2, 3])) as ArrayRef,
        ),
        (
            "Score",
            Arc::new(Int32Array::from(vec![Some(7), None, Some(9)])) as ArrayRef,
        ),
        (
            "Amount",
            Arc::new(Int32Array::from(vec![10, 20, 30])) as ArrayRef,
        ),
    ])
    .expect("events");
    let expected = data.project(&[2, 0]).expect("projection").slice(0, 1);
    let parent = events_table(&dir, data).await;
    let copy = copy_table(
        &dir,
        &parent,
        "copy",
        Some(r#"SELECT "Amount", "EventId" FROM copy WHERE "Score" IS NOT NULL"#),
    )
    .await;
    update_sql(&parent, r#"SELECT * FROM events WHERE "EventId" <= 2"#).await;
    assert_eq!(
        refresh_parent(&parent).await,
        RefreshCompletionOutcome::Answered
    );
    let batches = util::session_state::session_context()
        .read_table(copy.get_accelerator())
        .expect("copy")
        .collect()
        .await
        .expect("read");
    assert_eq!(
        arrow::compute::concat_batches(&copy.schema(), &batches).expect("combine"),
        expected
    );
}

async fn update_sql(table: &AcceleratedTable, sql: &str) {
    let (parsed, _) = runtime_datafusion::refresh_sql::parse_refresh_sql(
        table.dataset_name().clone(),
        sql,
        table.schema(),
    )
    .expect("parse SQL");
    table.update_refresh_sql(parsed).await.expect("update SQL");
}

#[tokio::test]
async fn copy_uses_current_sql_and_partition_filters() {
    let dir = tempfile::tempdir().expect("temp dir");
    let parent = events_table(&dir, batch(1..6)).await;
    let copy = copy_table(&dir, &parent, "copy", Some(FILTER)).await;
    assert_eq!(
        refresh_parent(&parent).await,
        RefreshCompletionOutcome::Answered
    );
    assert_rows(&[copy.get_accelerator_ref()], 1..3).await;
    copy.update_partition_filters(Some(vec![
        col("\"EventId\"").lt(datafusion::prelude::lit(5)),
    ]))
    .await
    .expect("assign partitions");
    update_sql(&copy, r#"SELECT * FROM copy WHERE "EventId" > 2"#).await;
    assert_eq!(
        refresh_parent(&parent).await,
        RefreshCompletionOutcome::Answered
    );
    assert_rows(&[copy.get_accelerator_ref()], 3..5).await;
    copy.update_partition_filters(Some(vec![]))
        .await
        .expect("no partitions");
    assert_eq!(
        refresh_parent(&parent).await,
        RefreshCompletionOutcome::Answered
    );
    assert_rows(&[copy.get_accelerator_ref()], 0..0).await;
    assert_rows(&[parent.get_accelerator_ref()], 1..6).await;
}

#[tokio::test]
async fn unfiltered_copy_follows_parent_until_sql_is_set() {
    let dir = tempfile::tempdir().expect("temp dir");
    let parent = events_table(&dir, batch(1..6)).await;
    let copy = copy_table(&dir, &parent, "copy", None).await;
    assert_rows(&[copy.get_accelerator_ref()], 1..6).await;
    update_sql(&parent, r#"SELECT * FROM events WHERE "EventId" > 1"#).await;
    assert_eq!(
        refresh_parent(&parent).await,
        RefreshCompletionOutcome::Answered
    );
    assert_rows(&[copy.get_accelerator_ref()], 2..6).await;
    update_sql(&copy, FILTER).await;
    assert_eq!(
        refresh_parent(&parent).await,
        RefreshCompletionOutcome::Answered
    );
    assert_rows(&[copy.get_accelerator_ref()], 2..3).await;
}

#[tokio::test]
async fn bad_copy_sql_preserves_rows_and_still_refreshes_unfiltered_sibling() {
    let dir = tempfile::tempdir().expect("temp dir");
    let parent = events_table(&dir, batch(1..6)).await;
    let copy = copy_table(&dir, &parent, "copy", Some(FILTER)).await;
    let sibling = copy_table(&dir, &parent, "sibling", None).await;
    assert_rows(&[copy.get_accelerator_ref()], 1..3).await;
    assert_rows(&[sibling.get_accelerator_ref()], 1..6).await;
    update_sql(&parent, r#"SELECT * FROM events WHERE "EventId" > 2"#).await;
    update_sql(&copy, r#"SELECT * FROM copy WHERE "Missing" > 0"#).await;
    assert_eq!(
        refresh_parent(&parent).await,
        RefreshCompletionOutcome::TerminalFailure
    );
    assert_rows(&[copy.get_accelerator_ref()], 1..3).await;
    assert_rows(
        &[parent.get_accelerator_ref(), sibling.get_accelerator_ref()],
        3..6,
    )
    .await;
}
