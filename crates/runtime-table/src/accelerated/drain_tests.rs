/*
Copyright 2024-2026 The Spice.ai OSS Authors

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

use super::{AcceleratedTable, Builder, refresh};
use crate::federated::FederatedTable;
use arrow::{
    array::{Int64Array, RecordBatch},
    datatypes::{DataType, Field, Schema},
};
use datafusion::{common::TableReference, datasource::TableProvider, prelude::SessionContext};
use runtime_acceleration::change_sink::{
    ChangeBatch, ChangeSink, ChangeSinkContext, WriteOptions, provider::ProviderChangeSinkBackend,
};
use std::{sync::Arc, time::Duration};
use tokio::{runtime::Handle, sync::oneshot};

const WAIT: Duration = Duration::from_secs(5);

pub(super) async fn table() -> (
    AcceleratedTable,
    Arc<dyn TableProvider>,
    Arc<runtime_acceleration::write_lock::AcceleratorWriteLock>,
) {
    let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
    let source = Arc::new(
        data_components::arrow::write::MemTable::try_new(Arc::clone(&schema), vec![vec![]])
            .expect("source"),
    );
    let accelerator: Arc<dyn TableProvider> = Arc::new(
        data_components::arrow::write::MemTable::try_new(schema, vec![vec![]])
            .expect("Arrow accelerator"),
    );
    let write_lock = Arc::new(runtime_acceleration::write_lock::AcceleratorWriteLock::new());
    let mut builder = Builder::new(
        runtime_status::RuntimeStatus::new(),
        TableReference::bare("drain_test"),
        Arc::new(FederatedTable::new_unchecked(source)),
        "arrow".into(),
        Arc::clone(&accelerator),
        refresh::Refresh::new(super::RefreshMode::Disabled),
        Handle::current(),
    );
    builder.accelerator_write_mutex(Arc::clone(&write_lock));
    (
        builder.build().await.expect("table"),
        accelerator,
        write_lock,
    )
}

#[tokio::test]
async fn reload_drain_does_not_wait_for_a_streaming_insert() {
    use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
    use futures::StreamExt;
    use runtime_acceleration::dataupdate::StreamingDataUpdateExecutionPlan;
    use spice_table::TableLayer;

    let (mut table, accelerator, write_lock) = table().await;
    table.write_mode = super::WriteMode::AcceleratorOnly;
    let ctx = SessionContext::new();
    let input = RecordBatchStreamAdapter::new(accelerator.schema(), futures::stream::pending());
    let plan = TableLayer::insert_into(
        &table,
        &accelerator,
        &ctx.state(),
        Arc::new(StreamingDataUpdateExecutionPlan::new(Box::pin(input))),
        super::InsertOp::Append,
    )
    .await
    .expect("plan direct insert");
    let mut write = plan.execute(0, ctx.task_ctx()).expect("execute insert");
    assert!(futures::poll!(write.next()).is_pending());
    write_lock.try_lock().expect_err("insert holds the lock");
    tokio::time::timeout(WAIT, table.drain_changes())
        .await
        .expect("reload must not wait for the client's stream to end")
        .expect("drain");
    write_lock
        .try_lock()
        .expect_err("insert still holds the lock");
}

#[tokio::test]
async fn change_sink_drain_joins_producer_and_retains_accepted_write() {
    tokio::time::timeout(WAIT, async {
        let (mut table, accelerator, write_lock) = table().await;
        let mut context =
            ChangeSinkContext::new(TableReference::bare("drain_test"), Arc::clone(&accelerator));
        context.write_lock = Arc::clone(&write_lock);
        let sink = ChangeSink::new(
            Arc::new(ProviderChangeSinkBackend::new(context)),
            SessionContext::new(),
            &Handle::current(),
            2,
        );
        table.change_sink = Some(sink.clone());
        let blocked_write = write_lock.lock().await;
        let schema = accelerator.schema();
        let row = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(Int64Array::from(vec![42]))],
        )
        .expect("accepted row");
        let batch = ChangeBatch::append(schema, vec![row]).expect("append");
        let (accepted_tx, accepted) = oneshot::channel();
        let (producer_lifetime, cancelled) = oneshot::channel::<()>();
        let (published_tx, mut published) = oneshot::channel();
        let producer_sink = sink.clone();
        let producer = tokio::spawn(async move {
            producer_sink
                .enqueue(
                    batch,
                    WriteOptions::default(),
                    Box::new(move |result| {
                        let _ = published_tx.send(result);
                    }),
                )
                .await
                .expect("admitted append");
            accepted_tx.send(()).expect("report admission");
            std::future::pending::<()>().await;
            drop(producer_lifetime);
        });
        table.handlers.lock().push(producer);
        accepted.await.expect("producer admitted the write");
        let mut cancelled_waiter = Box::pin(table.drain_changes());
        assert!(futures::poll!(cancelled_waiter.as_mut()).is_pending());
        drop(cancelled_waiter);
        tokio::time::timeout(Duration::ZERO, table.drain_changes())
            .await
            .expect_err("drain remains pending");
        assert!(
            cancelled.await.is_err(),
            "the producer future must be destroyed"
        );
        assert!(matches!(
            published.try_recv(),
            Err(oneshot::error::TryRecvError::Empty)
        ));
        assert!(sink.reserve().await.is_err(), "drain fences new admission");
        let first = table.begin_changes_drain();
        let second = table.begin_changes_drain();
        drop(blocked_write);
        first.wait().await.expect("first drain waiter");
        second.wait().await.expect("second drain waiter");
        table
            .drain_changes()
            .await
            .expect("retry observes completed drain");
        published
            .await
            .expect("retained publication callback")
            .expect("successful write");
        let rows = SessionContext::new()
            .read_table(accelerator)
            .expect("read accelerator")
            .collect()
            .await
            .expect("actual Arrow rows");
        assert_eq!(rows.iter().map(RecordBatch::num_rows).sum::<usize>(), 1);
        let row = rows
            .iter()
            .find(|batch| batch.num_rows() > 0)
            .expect("one row");
        assert_eq!(
            row.column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("id")
                .value(0),
            42
        );
    })
    .await
    .expect("drain must not hang");
}

async fn cayenne_table(
    schema: Arc<Schema>,
) -> (
    tempfile::TempDir,
    Arc<cayenne::CayenneCatalog>,
    cayenne::CayenneTableProvider,
) {
    use cayenne::metadata::{CreateTableOptions, VortexConfig};
    use cayenne::{CayenneCatalog, CayenneTableProviderBuilder, MetadataCatalog};

    let temp_dir = tempfile::tempdir().expect("temp dir");
    let metadata_dir = temp_dir.path().join("metadata");
    tokio::fs::create_dir_all(&metadata_dir)
        .await
        .expect("metadata dir");
    let catalog = Arc::new(
        CayenneCatalog::new(format!("sqlite://{}/cayenne.db", metadata_dir.display()))
            .expect("catalog"),
    );
    catalog.init().await.expect("catalog initialized");
    let cayenne = CayenneTableProviderBuilder::new(
        Arc::clone(&catalog) as Arc<dyn MetadataCatalog>,
        SessionContext::new().runtime_env(),
    )
    .create(CreateTableOptions {
        table_name: "drain_cayenne".to_string(),
        schema,
        primary_key: vec![],
        on_conflict: None,
        base_path: temp_dir.path().join("data").display().to_string(),
        partition_column: None,
        vortex_config: VortexConfig::default(),
    })
    .await
    .expect("Cayenne table");
    (temp_dir, catalog, cayenne)
}

#[derive(Debug)]
struct ObserveAppendEnd(Arc<tokio::sync::Notify>);

#[async_trait::async_trait]
impl spice_table::TableLayer for ObserveAppendEnd {
    async fn insert_into(
        &self,
        below: &Arc<dyn TableProvider>,
        state: &dyn datafusion::catalog::Session,
        input: Arc<dyn datafusion::physical_plan::ExecutionPlan>,
        op: super::InsertOp,
    ) -> datafusion::error::Result<Arc<dyn datafusion::physical_plan::ExecutionPlan>> {
        use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
        use runtime_acceleration::dataupdate::StreamingDataUpdateExecutionPlan;

        assert_eq!(op, super::InsertOp::Append);
        let mut data = input.execute(0, state.task_ctx())?;
        let ended = Arc::clone(&self.0);
        let stream = futures::stream::poll_fn(move |cx| {
            let item = data.as_mut().poll_next(cx);
            if matches!(item, std::task::Poll::Ready(None)) {
                ended.notify_one();
            }
            item
        });
        let plan = StreamingDataUpdateExecutionPlan::new(Box::pin(RecordBatchStreamAdapter::new(
            input.schema(),
            stream,
        )));
        below.insert_into(state, Arc::new(plan), op).await
    }
}

async fn drain_during_append(shutdown: bool) {
    use runtime_component::dataset::TimeFormat;

    tokio::time::timeout(WAIT, async {
        let schema = Arc::new(Schema::new(vec![Field::new(
            "EventTime",
            DataType::Int64,
            false,
        )]));
        let (_dir, catalog, cayenne) = cayenne_table(Arc::clone(&schema)).await;
        let start = |accelerator: Arc<dyn TableProvider>, times: Vec<i64>| {
            let batch =
                RecordBatch::try_new(Arc::clone(&schema), vec![Arc::new(Int64Array::from(times))])
                    .expect("events");
            let source = data_components::arrow::write::MemTable::try_new(
                Arc::clone(&schema),
                vec![vec![batch]],
            )
            .expect("source");
            Builder::new(
                runtime_status::RuntimeStatus::new(),
                TableReference::bare("drain_cayenne"),
                Arc::new(FederatedTable::new_unchecked(Arc::new(source))),
                "cayenne".into(),
                accelerator,
                refresh::Refresh::new(super::RefreshMode::Append)
                    .time_column("EventTime".into())
                    .time_format(TimeFormat::UnixSeconds),
                Handle::current(),
            )
        };
        let ended = Arc::new(tokio::sync::Notify::new());
        let accelerator = spice_table::SpiceTable::over(
            Arc::new(ObserveAppendEnd(Arc::clone(&ended))),
            Arc::new(cayenne),
        );
        let writer = catalog
            .begin_transaction()
            .await
            .expect("hold the SQLite writer");
        let table = start(accelerator, vec![1, 2])
            .build()
            .await
            .expect("first table");
        ended.notified().await;
        if shutdown {
            table.refresher.runtime_status().mark_shutdown();
        }
        let drain = table.begin_changes_drain();
        if shutdown {
            drain.wait().await.expect("shutdown drain");
            assert!(
                table.accelerator_write_mutex.try_lock().is_err(),
                "save still holds the lock"
            );
        } else {
            tokio::time::timeout(Duration::from_millis(100), drain.wait())
                .await
                .expect_err("reload must wait for the save");
        }
        writer.rollback().await.expect("release writer");
        drain.wait().await.expect("drain");
        if shutdown {
            drop(table.accelerator_write_mutex.lock().await);
        }
        assert_eq!(event_times(table.get_accelerator()).await, vec![1, 2]);
        if !shutdown {
            let reopened = cayenne::CayenneTableProviderBuilder::new(
                catalog,
                SessionContext::new().runtime_env(),
            )
            .open("drain_cayenne")
            .await
            .expect("reopen");
            let replacement = start(Arc::new(reopened), vec![1, 2, 3])
                .build()
                .await
                .expect("replacement");
            let completion = replacement
                .refresher
                .refresh_completion()
                .expect("refresh completion");
            assert!(completion.any().wait().await.is_answered());
            assert_eq!(
                event_times(replacement.get_accelerator()).await,
                vec![1, 2, 3]
            );
        }
    })
    .await
    .expect("drain and save finish");
}

async fn event_times(table: Arc<dyn TableProvider>) -> Vec<i64> {
    let batches = SessionContext::new()
        .read_table(table)
        .expect("scan")
        .collect()
        .await
        .expect("event times");
    let mut times = Vec::new();
    for batch in batches {
        let column = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("EventTime");
        times.extend(column.iter().map(|time| time.expect("non-null time")));
    }
    times.sort_unstable();
    times
}

#[tokio::test]
async fn reload_drain_waits_for_the_append_save() {
    drain_during_append(false).await;
}

#[tokio::test]
async fn shutdown_drain_does_not_wait_for_the_append_save() {
    drain_during_append(true).await;
}

/// Draining a generation stops its Cayenne accelerator's background maintenance.
/// The generation that replaces it opens the same table on the same catalog with
/// its own `compaction_lock`, so a compaction pass of the drained instance that
/// outlived the hand-over could interleave with the replacement's and register
/// rows twice (#11581). Nothing else stops it: the maintenance is not a change
/// producer, and the drained table may stay alive while queries hold it.
#[tokio::test]
async fn drain_quiesces_the_cayenne_accelerators_maintenance() {
    tokio::time::timeout(WAIT, async {
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
        let (_dir, _catalog, cayenne) = cayenne_table(Arc::clone(&schema)).await;
        let observer = cayenne.clone_for_write_operations();
        let accelerator: Arc<dyn TableProvider> = Arc::new(cayenne);
        let source = Arc::new(
            data_components::arrow::write::MemTable::try_new(Arc::clone(&schema), vec![vec![]])
                .expect("source"),
        );
        let table = Builder::new(
            runtime_status::RuntimeStatus::new(),
            TableReference::bare("drain_cayenne"),
            Arc::new(FederatedTable::new_unchecked(source)),
            "cayenne".into(),
            accelerator,
            refresh::Refresh::new(super::RefreshMode::Disabled),
            Handle::current(),
        )
        .build()
        .await
        .expect("table");

        assert!(
            !observer.is_maintenance_closed(),
            "a live generation's accelerator runs its maintenance"
        );
        table.drain_changes().await.expect("drain");
        assert!(
            observer.is_maintenance_closed(),
            "draining the generation must stop its Cayenne accelerator's maintenance"
        );
    })
    .await
    .expect("drain finishes");
}

/// Wraps a provider backend whose close fails, as a Cayenne table's does once a
/// write's outcome could not be learned: it refuses every later write and its
/// close with it.
struct RefusedClose(ProviderChangeSinkBackend);

const REFUSED_CLOSE: &str = "table refuses writes until it is reopened";

#[async_trait::async_trait]
impl runtime_acceleration::change_sink::ChangeSinkBackend for RefusedClose {
    fn schema(&self) -> arrow::datatypes::SchemaRef {
        self.0.schema()
    }

    fn capabilities(&self) -> runtime_acceleration::change_sink::ChangeCapabilities {
        self.0.capabilities()
    }

    async fn apply(
        &self,
        write: runtime_acceleration::change_sink::ChangeWrite,
        options: WriteOptions,
        context: &SessionContext,
        positions: Vec<runtime_acceleration::change_sink::PositionWrite>,
    ) -> datafusion::error::Result<runtime_acceleration::change_sink::BackendWrite> {
        self.0.apply(write, options, context, positions).await
    }

    fn set_durability_observer(
        &self,
        observer: Arc<dyn runtime_acceleration::change_sink::DurabilityObserver>,
    ) {
        self.0.set_durability_observer(observer);
    }

    async fn flush(&self) -> datafusion::error::Result<()> {
        Err(datafusion::error::DataFusionError::Execution(
            REFUSED_CLOSE.to_string(),
        ))
    }

    async fn evolve_schema(
        &self,
        plan: &arrow_tools::schema_evolution::WideningPlan,
    ) -> datafusion::error::Result<()> {
        self.0.evolve_schema(plan).await
    }
}

/// Where the writer records its completed initial load; nothing reads it here.
struct InitialLoad(parking_lot::Mutex<Option<String>>);

#[async_trait::async_trait]
impl runtime_checkpoint_api::BlobCheckpointStore for InitialLoad {
    async fn get(
        &self,
    ) -> Result<
        Option<runtime_checkpoint_api::BlobCheckpoint>,
        runtime_checkpoint_api::CheckpointError,
    > {
        Ok(self
            .0
            .lock()
            .clone()
            .map(|data| runtime_checkpoint_api::BlobCheckpoint {
                data,
                updated_at: None,
            }))
    }

    async fn upsert(&self, data: &str) -> Result<(), runtime_checkpoint_api::CheckpointError> {
        *self.0.lock() = Some(data.to_string());
        Ok(())
    }

    async fn delete(&self) -> Result<(), runtime_checkpoint_api::CheckpointError> {
        *self.0.lock() = None;
        Ok(())
    }
}

/// Drains a table over `accelerator` whose change sink's close is refused:
/// one this instance writes through one location when `shared`, or one it
/// alone holds.
async fn drain_a_table_whose_close_is_refused(
    accelerator: Arc<dyn TableProvider>,
    shared: bool,
    status: Arc<runtime_status::RuntimeStatus>,
) -> datafusion::error::Result<()> {
    let schema = accelerator.schema();
    let source = Arc::new(
        data_components::arrow::write::MemTable::try_new(Arc::clone(&schema), vec![vec![]])
            .expect("source"),
    );
    let (writes_tx, writes) = tokio::sync::watch::channel(true);
    let mut builder = Builder::new(
        status,
        TableReference::bare("refused_close_drain"),
        Arc::new(FederatedTable::new_unchecked(source)),
        "arrow".into(),
        Arc::clone(&accelerator),
        refresh::Refresh::new(super::RefreshMode::Disabled),
        Handle::current(),
    );
    if shared {
        builder.shared(super::SharedAcceleration::Writer {
            initial_load: Arc::new(InitialLoad(parking_lot::Mutex::new(None))),
            writes,
            reload: Arc::new(|| {}),
        });
    }
    let mut table = builder.build().await.expect("table");
    let context = ChangeSinkContext::new(TableReference::bare("refused_close_drain"), accelerator);
    table.change_sink = Some(ChangeSink::new(
        Arc::new(RefusedClose(ProviderChangeSinkBackend::new(context))),
        SessionContext::new(),
        &Handle::current(),
        2,
    ));
    let result = table.drain_changes().await;
    // Held until the drain has finished, as the engine holds its side.
    drop(writes_tx);
    result
}

/// Drains, as [`drain_a_table_whose_close_is_refused`] does, a Cayenne table
/// on a `SQLite` metastore, which refuses work until it is reloaded when
/// `refuses_work`.
async fn drain_a_cayenne_table_whose_close_is_refused(
    refuses_work: bool,
    shared: bool,
) -> datafusion::error::Result<()> {
    use cayenne::metadata::{CreateTableOptions, VortexConfig};
    use cayenne::{CayenneCatalog, CayenneTableProviderBuilder, MetadataCatalog};

    tokio::time::timeout(WAIT, async {
        let temp_dir = tempfile::tempdir().expect("temp dir");
        let metadata_dir = temp_dir.path().join("metadata");
        tokio::fs::create_dir_all(&metadata_dir)
            .await
            .expect("metadata dir");
        let catalog = Arc::new(
            CayenneCatalog::new(format!("sqlite://{}/cayenne.db", metadata_dir.display()))
                .expect("catalog"),
        ) as Arc<dyn MetadataCatalog>;
        catalog.init().await.expect("catalog initialized");
        let cayenne =
            CayenneTableProviderBuilder::new(catalog, SessionContext::new().runtime_env())
                .create(CreateTableOptions {
                    table_name: "refused_close_drain".to_string(),
                    schema: Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)])),
                    primary_key: vec![],
                    on_conflict: None,
                    base_path: temp_dir.path().join("data").display().to_string(),
                    partition_column: None,
                    vortex_config: VortexConfig::default(),
                })
                .await
                .expect("Cayenne table");
        if refuses_work {
            cayenne.mark_publication_outcome_unknown();
        }
        assert_eq!(
            cayenne.refuses_work_until_reload(),
            refuses_work,
            "premise: the table refuses work until reloaded exactly when marked"
        );
        let drained = drain_a_table_whose_close_is_refused(
            Arc::new(cayenne),
            shared,
            runtime_status::RuntimeStatus::new(),
        )
        .await;
        drop(temp_dir);
        drained
    })
    .await
    .expect("drain finishes")
}

/// A table whose close fails while its Cayenne table still serves fails its
/// drain, so its dataset is fenced rather than rebuilt over storage whose
/// state is unknown: the failure is not one the table that replaces it
/// recovers from.
#[tokio::test]
async fn a_refused_close_fails_the_drain_of_a_table_that_still_serves() {
    for shared in [true, false] {
        let error = drain_a_cayenne_table_whose_close_is_refused(false, shared)
            .await
            .expect_err("the refused close fails the drain");
        assert!(
            error.to_string().contains(REFUSED_CLOSE),
            "the drain reports the refused close (shared: {shared}): {error}"
        );
    }
}

/// A table whose Cayenne table refuses work until it is reloaded (a write
/// could not learn whether its catalog change committed) does not fail its
/// drain on its close, which can save nothing any more: none of what it had
/// not saved was acknowledged, the table that replaces it reads what its
/// catalog committed, and a failed drain would fence the dataset until a
/// restart. That holds before any reopen the table asked for is signalled.
#[tokio::test]
async fn a_refused_close_does_not_fail_the_drain_of_a_table_that_refuses_work() {
    for shared in [true, false] {
        let result = drain_a_cayenne_table_whose_close_is_refused(true, shared).await;
        assert!(
            result.is_ok(),
            "the close of a table that refuses work does not fail the drain (shared: {shared}): {result:?}"
        );
    }
}

/// What a table's writer lease went through after the table opened.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum LeaseSinceOpen {
    Confirmed,
    /// A late renewal suspended the table's writes, and has resumed them.
    RenewedLate,
    /// This instance lost the lease and took it again.
    TakenAgain,
}

/// Drains, as [`drain_a_table_whose_close_is_refused`] does, a Cayenne table
/// whose catalog and data are in an object-native location, at shutdown when
/// `shutdown` is set.
async fn drain_an_object_native_cayenne_table_whose_close_is_refused(
    lease: LeaseSinceOpen,
    shared: bool,
    shutdown: bool,
) -> (datafusion::error::Result<()>, usize) {
    use cayenne::metadata::{CreateTableOptions, ObjectStoreConfig, VortexConfig};
    use cayenne::metastore::object_native::{ObjectNativeCatalog, new_dataset_folder};
    use cayenne::{CayenneTableProviderBuilder, MetadataCatalog};
    use object_store::{ObjectStore, memory::InMemory, path::Path};

    const ROWS: usize = 25;
    tokio::time::timeout(WAIT, async {
        let bucket: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let catalog = Arc::new(
            ObjectNativeCatalog::open_or_create_at(
                Arc::clone(&bucket),
                Path::from("state/cayenne/v1/catalog"),
                "s3://bucket/state/cayenne/v1",
            )
            .await
            .expect("open the object-native catalog"),
        );
        catalog.init().await.expect("catalog initialized");
        let data_url = format!(
            "s3://bucket/{}/{}/data",
            catalog.datasets_prefix(),
            new_dataset_folder("refused_close_drain")
        );
        let builder = || {
            CayenneTableProviderBuilder::new(
                Arc::clone(&catalog) as Arc<dyn MetadataCatalog>,
                SessionContext::new().runtime_env(),
            )
            .with_object_store(ObjectStoreConfig {
                url: url::Url::parse(&data_url).expect("data url"),
                store: Arc::clone(&bucket),
            })
        };
        let cayenne = Arc::new(
            builder()
                .create(CreateTableOptions {
                    table_name: "refused_close_drain".to_string(),
                    schema: Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)])),
                    primary_key: vec![],
                    on_conflict: None,
                    base_path: data_url.clone(),
                    partition_column: None,
                    vortex_config: VortexConfig::default(),
                })
                .await
                .expect("Cayenne table"),
        );
        let ctx = SessionContext::new();
        ctx.register_table(
            "refused_close_drain",
            Arc::clone(&cayenne) as Arc<dyn TableProvider>,
        )
        .expect("register the table");
        ctx.sql(&format!(
            "INSERT INTO refused_close_drain SELECT value AS id FROM generate_series(1, {ROWS})"
        ))
        .await
        .expect("plan the insert")
        .collect()
        .await
        .expect("commit rows before the drain");
        assert!(
            !cayenne.refuses_work_until_reload(),
            "premise: the table serves, so the drain is not forgiven for refusing work"
        );
        match lease {
            LeaseSinceOpen::Confirmed => {}
            LeaseSinceOpen::RenewedLate => {
                assert!(
                    cayenne.write_gate().suspend(),
                    "the table's writes are suspended"
                );
                cayenne.write_gate().set(true);
            }
            LeaseSinceOpen::TakenAgain => {
                cayenne.write_gate().set(false);
                cayenne.write_gate().set(true);
            }
        }
        let status = runtime_status::RuntimeStatus::new();
        if shutdown {
            status.mark_shutdown();
        }
        let result = drain_a_table_whose_close_is_refused(
            Arc::clone(&cayenne) as Arc<dyn TableProvider>,
            shared,
            status,
        )
        .await;
        cayenne.quiesce().await;
        drop(ctx);
        drop(cayenne);
        // The table that replaces it reads what the location committed.
        let reopened = builder()
            .open("refused_close_drain")
            .await
            .expect("reopen the table from the location");
        let ctx = SessionContext::new();
        ctx.register_table(
            "refused_close_drain",
            Arc::new(reopened) as Arc<dyn TableProvider>,
        )
        .expect("register the reopened table");
        let rows: usize = ctx
            .sql("SELECT id FROM refused_close_drain")
            .await
            .expect("plan the scan")
            .collect()
            .await
            .expect("scan the reopened table")
            .iter()
            .map(arrow::array::RecordBatch::num_rows)
            .sum();
        (result, rows)
    })
    .await
    .expect("drain finishes")
}

/// A table whose close fails after its Cayenne table, in the object-native
/// location, had its writes suspended for a late lease renewal does not fail
/// its drain: the table's changes settle and the location's state is read
/// back first, so none can land after the table that replaces it opens, and
/// that table reads exactly what committed. A failed drain would fence the
/// dataset until a restart.
#[tokio::test]
async fn a_refused_close_after_a_suspension_does_not_fail_the_drain_of_an_object_native_table() {
    for shared in [true, false] {
        let (result, rows) = drain_an_object_native_cayenne_table_whose_close_is_refused(
            LeaseSinceOpen::RenewedLate,
            shared,
            false,
        )
        .await;
        assert!(
            result.is_ok(),
            "the close of an object-native table settles and does not fail the drain (shared: {shared}): {result:?}"
        );
        assert_eq!(
            rows, 25,
            "the replacing table holds every committed row (shared: {shared})"
        );
    }
}

/// Nor does the refused close of a table that opened before this instance took
/// its dataset over again: the table's writes ended with the earlier lease, and
/// the table that replaces it reads what committed.
#[tokio::test]
async fn a_refused_close_after_a_takeover_does_not_fail_the_drain_of_an_object_native_table() {
    for shared in [true, false] {
        let (result, rows) = drain_an_object_native_cayenne_table_whose_close_is_refused(
            LeaseSinceOpen::TakenAgain,
            shared,
            false,
        )
        .await;
        assert!(
            result.is_ok(),
            "the close of an outdated table settles and does not fail the drain (shared: {shared}): {result:?}"
        );
        assert_eq!(
            rows, 25,
            "the replacing table holds every committed row (shared: {shared})"
        );
    }
}

/// The same refused close, from an object-native table whose lease stayed
/// confirmed, still fails the drain: its failure is not the location's, and
/// the dataset stays fenced, as on a `SQLite` metastore
/// ([`a_refused_close_fails_the_drain_of_a_table_that_still_serves`]).
#[tokio::test]
async fn a_refused_close_without_a_suspension_fails_the_drain_of_an_object_native_table() {
    for shared in [true, false] {
        let (result, rows) = drain_an_object_native_cayenne_table_whose_close_is_refused(
            LeaseSinceOpen::Confirmed,
            shared,
            false,
        )
        .await;
        let error = result.expect_err("the refused close fails the drain");
        assert!(
            error.to_string().contains(REFUSED_CLOSE),
            "the drain reports the refused close (shared: {shared}): {error}"
        );
        assert_eq!(
            rows, 25,
            "the committed rows stay committed (shared: {shared})"
        );
    }
}

/// At shutdown no table replaces this one, so the same refused close after a
/// suspension fails the drain at once rather than wait for the location to
/// settle: shutdown does not wait out a writer lease on an unreachable
/// location.
#[tokio::test]
async fn a_refused_close_after_a_suspension_fails_the_drain_at_shutdown() {
    for shared in [true, false] {
        let (result, rows) = drain_an_object_native_cayenne_table_whose_close_is_refused(
            LeaseSinceOpen::RenewedLate,
            shared,
            true,
        )
        .await;
        let error = result.expect_err("the refused close fails the drain at shutdown");
        assert!(
            error.to_string().contains(REFUSED_CLOSE),
            "the drain reports the refused close (shared: {shared}): {error}"
        );
        assert_eq!(
            rows, 25,
            "the committed rows stay committed (shared: {shared})"
        );
    }
}

/// Where the writer records its completed initial load: a write of it waits for a
/// permit from `answers`, and `began` counts the ones that started.
struct SlowInitialLoad {
    record: InitialLoad,
    began: tokio::sync::watch::Sender<usize>,
    answers: tokio::sync::Semaphore,
}

#[async_trait::async_trait]
impl runtime_checkpoint_api::BlobCheckpointStore for SlowInitialLoad {
    async fn get(
        &self,
    ) -> Result<
        Option<runtime_checkpoint_api::BlobCheckpoint>,
        runtime_checkpoint_api::CheckpointError,
    > {
        self.record.get().await
    }

    async fn upsert(&self, data: &str) -> Result<(), runtime_checkpoint_api::CheckpointError> {
        self.began.send_modify(|began| *began += 1);
        self.answers.acquire().await.expect("open").forget();
        self.record.upsert(data).await
    }

    async fn delete(&self) -> Result<(), runtime_checkpoint_api::CheckpointError> {
        self.record.delete().await
    }
}

/// A table this instance writes for others while `writes` holds, with a store
/// that answers `answers` writes of the initial-load record.
async fn writer_table(
    answers: usize,
    writes: tokio::sync::watch::Receiver<bool>,
) -> (AcceleratedTable, Arc<SlowInitialLoad>) {
    let (builder, initial_load) = writer_table_builder(answers, writes);
    (builder.build().await.expect("table"), initial_load)
}

fn writer_table_builder(
    answers: usize,
    writes: tokio::sync::watch::Receiver<bool>,
) -> (Builder, Arc<SlowInitialLoad>) {
    let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
    let empty = || {
        Arc::new(
            data_components::arrow::write::MemTable::try_new(Arc::clone(&schema), vec![vec![]])
                .expect("table"),
        )
    };
    let initial_load = Arc::new(SlowInitialLoad {
        record: InitialLoad(parking_lot::Mutex::new(None)),
        began: tokio::sync::watch::Sender::new(0),
        answers: tokio::sync::Semaphore::new(answers),
    });
    let mut builder = Builder::new(
        runtime_status::RuntimeStatus::new(),
        TableReference::bare("initial_load_record"),
        Arc::new(FederatedTable::new_unchecked(empty())),
        "arrow".into(),
        empty(),
        refresh::Refresh::new(super::RefreshMode::Disabled),
        Handle::current(),
    );
    builder.write_to_accelerator_only();
    builder.shared(super::SharedAcceleration::Writer {
        initial_load: Arc::clone(&initial_load) as _,
        writes,
        reload: Arc::new(|| {}),
    });
    (builder, initial_load)
}

impl SlowInitialLoad {
    fn recorded(&self) -> Option<String> {
        self.record.0.lock().clone()
    }

    async fn write_began(&self) {
        self.began
            .subscribe()
            .wait_for(|began| *began > 0)
            .await
            .expect("the record is being written");
    }
}

/// The record follows the completed load at once, not at the next poll.
#[tokio::test(start_paused = true)]
async fn a_completed_initial_load_is_recorded_at_once() {
    let (_writes, writes) = tokio::sync::watch::channel(true);
    let (table, initial_load) = writer_table(1, writes).await;
    tokio::time::sleep(Duration::from_millis(10_500)).await;
    assert_eq!(*initial_load.began.borrow(), 0, "nothing has loaded yet");

    let completed = tokio::time::Instant::now();
    table.refresher().set_initial_load_completed(true);
    initial_load.write_began().await;
    tokio::time::sleep(Duration::from_millis(1)).await;
    assert_eq!(initial_load.recorded().as_deref(), Some("loaded"));
    assert_eq!(completed.elapsed(), Duration::from_millis(1));
}

/// A writer that closes just after its initial load still records it, or a
/// replica of a copy would never serve the rows it holds.
#[tokio::test(start_paused = true)]
async fn a_closing_table_finishes_the_record_of_its_initial_load() {
    let (_writes, writes) = tokio::sync::watch::channel(true);
    let (table, initial_load) = writer_table(0, writes).await;
    table.refresher().set_initial_load_completed(true);
    initial_load.write_began().await;

    let drain = table.drain_changes();
    tokio::pin!(drain);
    assert!(
        tokio::time::timeout(Duration::from_secs(1), &mut drain)
            .await
            .is_err(),
        "the table waits for its record"
    );
    initial_load.answers.add_permits(1);
    drain.await.expect("the table closes");
    assert_eq!(initial_load.recorded().as_deref(), Some("loaded"));
}

/// The load completes and the table closes before the record's task has run.
#[tokio::test(start_paused = true)]
async fn a_table_that_closes_as_its_initial_load_completes_still_records_it() {
    let (_writes, writes) = tokio::sync::watch::channel(true);
    let (table, initial_load) = writer_table(1, writes).await;
    table.refresher().set_initial_load_completed(true);
    let drain = table.begin_changes_drain();
    assert_eq!(*initial_load.began.borrow(), 0, "the task has not run");
    drain.wait().await.expect("the table closes");
    assert_eq!(initial_load.recorded().as_deref(), Some("loaded"));
}

/// A load that has not completed is never recorded, and closing does not wait.
#[tokio::test(start_paused = true)]
async fn a_table_that_closes_during_its_initial_load_records_nothing() {
    let (_writes, writes) = tokio::sync::watch::channel(true);
    let (table, initial_load) = writer_table(1, writes).await;

    let closing = tokio::time::Instant::now();
    table.drain_changes().await.expect("the table closes");
    assert_eq!(closing.elapsed(), Duration::ZERO);
    assert_eq!(*initial_load.began.borrow(), 0);
    assert_eq!(initial_load.recorded(), None);
}

/// A store that does not answer holds a closing table for a bounded time.
#[tokio::test(start_paused = true)]
async fn a_closing_table_gives_up_on_a_record_that_is_not_answered() {
    let (_writes, writes) = tokio::sync::watch::channel(true);
    let (table, initial_load) = writer_table(0, writes).await;
    table.refresher().set_initial_load_completed(true);
    initial_load.write_began().await;

    let closing = tokio::time::Instant::now();
    table.drain_changes().await.expect("the table closes");
    let took = closing.elapsed();
    let limit = Duration::from_secs(5);
    assert!(
        (limit..limit + Duration::from_millis(100)).contains(&took),
        "closed after {took:?}"
    );
    initial_load.answers.add_permits(1);
    tokio::time::sleep(Duration::from_secs(10)).await;
    assert_eq!(initial_load.recorded(), None, "the write was abandoned");
}

/// An instance that no longer writes the acceleration records nothing, neither
/// once its load completes nor as its table closes.
#[tokio::test(start_paused = true)]
async fn an_instance_that_lost_writing_does_not_record_an_initial_load() {
    let (writing, writes) = tokio::sync::watch::channel(true);
    let (table, initial_load) = writer_table(1, writes).await;
    writing.send_replace(false);
    table.refresher().set_initial_load_completed(true);
    tokio::time::sleep(Duration::from_secs(10)).await;

    let closing = tokio::time::Instant::now();
    table.drain_changes().await.expect("the table closes");
    assert_eq!(closing.elapsed(), Duration::ZERO);
    assert_eq!(*initial_load.began.borrow(), 0);
    assert_eq!(initial_load.recorded(), None);
}

/// Inserts one row straight into the acceleration, and returns the count reported.
async fn write_directly(table: &AcceleratedTable) -> u64 {
    use arrow::array::{AsArray, Int64Array, RecordBatch};
    let ctx = SessionContext::new();
    let rows = RecordBatch::try_new(
        TableProvider::schema(&*table.get_accelerator()),
        vec![Arc::new(Int64Array::from(vec![5000]))],
    )
    .expect("batch");
    let input = ctx
        .read_batch(rows)
        .expect("rows")
        .create_physical_plan()
        .await
        .expect("input plan");
    let accelerator = table.get_accelerator();
    let insert = spice_table::TableLayer::insert_into(
        table,
        &accelerator,
        &ctx.state(),
        input,
        datafusion::logical_expr::dml::InsertOp::Append,
    )
    .await
    .expect("insert plan");
    let reported = datafusion::physical_plan::collect(insert, ctx.task_ctx())
        .await
        .expect("the insert runs");
    reported[0]
        .column(0)
        .as_primitive::<arrow::datatypes::UInt64Type>()
        .value(0)
}

/// The ids a query of the table reads.
async fn served(table: &AcceleratedTable) -> Vec<i64> {
    use arrow::array::{AsArray, RecordBatch};
    let ctx = SessionContext::new();
    let accelerator = table.get_accelerator();
    let state = ctx.state();
    let args = datafusion::catalog::ScanArgs::default();
    let scan = spice_table::TableLayer::scan_with_args(table, &accelerator, &state, args)
        .await
        .expect("the table answers queries")
        .into_inner();
    datafusion::physical_plan::collect(scan, ctx.task_ctx())
        .await
        .expect("the scan runs")
        .iter()
        .flat_map(|rows: &RecordBatch| {
            rows.column(0)
                .as_primitive::<arrow::datatypes::Int64Type>()
                .values()
                .to_vec()
        })
        .collect()
}

/// Rows a client writes are not the source's. Written to the acceleration alone, they
/// leave the table not ready. Written to the source too, they are served, and replicas
/// still wait for the load itself.
#[tokio::test(start_paused = true)]
async fn a_direct_write_is_not_recorded_as_the_initial_load() {
    let (_writes, writes) = tokio::sync::watch::channel(true);
    let (table, initial_load) = writer_table(1, writes).await;
    assert!(!table.refresher().initial_load_completed());
    assert_eq!(write_directly(&table).await, 1);
    assert!(table.not_ready_error().is_some());
    table.refresher().set_written_directly();
    assert_eq!(served(&table).await, vec![5000]);
    tokio::time::sleep(Duration::from_secs(10)).await;
    assert_eq!(*initial_load.began.borrow(), 0);

    table.refresher().set_initial_load_completed(true);
    tokio::time::sleep(Duration::from_millis(1)).await;
    assert_eq!(initial_load.recorded().as_deref(), Some("loaded"));
}

/// A dataset with nothing to load is recorded as loaded from its registration on, so
/// a replica serves it before anything is written.
#[tokio::test(start_paused = true)]
async fn a_dataset_with_nothing_to_load_is_recorded_before_any_write() {
    let (_writes, writes) = tokio::sync::watch::channel(true);
    let (mut builder, initial_load) = writer_table_builder(1, writes);
    builder.source_reads_no_rows();
    builder.initial_load_complete(true);
    let table = builder.build().await.expect("table");
    assert_eq!(served(&table).await, Vec::<i64>::new());
    tokio::time::sleep(Duration::from_millis(1)).await;
    assert_eq!(initial_load.recorded().as_deref(), Some("loaded"));
}

/// Nor does the table record it as it closes.
#[tokio::test(start_paused = true)]
async fn a_table_that_closes_after_only_a_direct_write_records_nothing() {
    let (_writes, writes) = tokio::sync::watch::channel(true);
    let (table, initial_load) = writer_table(1, writes).await;
    assert_eq!(write_directly(&table).await, 1);
    table.refresher().set_written_directly();
    let closing = tokio::time::Instant::now();
    table.drain_changes().await.expect("the table closes");
    assert_eq!(closing.elapsed(), Duration::ZERO);
    assert_eq!(initial_load.recorded(), None);
}

/// A table that replaces another after a change of writer serves what that one did,
/// and records an initial load only if that one had completed it.
#[tokio::test(start_paused = true)]
async fn a_replacement_table_records_only_a_completed_initial_load() {
    for loaded in [true, false] {
        let (_writes, writes) = tokio::sync::watch::channel(true);
        let (previous, _) = writer_table(1, writes.clone()).await;
        let (next, initial_load) = writer_table(1, writes).await;
        assert!(!next.refresher().continue_from(&previous.refresher()));
        assert_eq!(write_directly(&previous).await, 1);
        previous.refresher().set_written_directly();
        previous.refresher().set_initial_load_completed(loaded);
        assert!(next.refresher().continue_from(&previous.refresher()));
        tokio::time::sleep(Duration::from_secs(10)).await;
        assert_eq!(
            initial_load.recorded().as_deref(),
            loaded.then_some("loaded")
        );
    }
}
