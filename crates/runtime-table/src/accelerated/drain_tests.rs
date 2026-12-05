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
use tokio::{
    runtime::Handle,
    sync::{Mutex, oneshot},
};

const WAIT: Duration = Duration::from_secs(5);

pub(super) async fn table() -> (AcceleratedTable, Arc<dyn TableProvider>, Arc<Mutex<()>>) {
    let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
    let source = Arc::new(
        data_components::arrow::write::MemTable::try_new(Arc::clone(&schema), vec![vec![]])
            .expect("source"),
    );
    let accelerator: Arc<dyn TableProvider> = Arc::new(
        data_components::arrow::write::MemTable::try_new(schema, vec![vec![]])
            .expect("Arrow accelerator"),
    );
    let write_lock = Arc::new(Mutex::new(()));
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

/// Draining a generation stops its Cayenne accelerator's background maintenance.
/// The generation that replaces it opens the same table on the same catalog with
/// its own `compaction_lock`, so a compaction pass of the drained instance that
/// outlived the hand-over could interleave with the replacement's and register
/// rows twice (#11581). Nothing else stops it: the maintenance is not a change
/// producer, and the drained table may stay alive while queries hold it.
#[tokio::test]
async fn drain_quiesces_the_cayenne_accelerators_maintenance() {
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
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
        let cayenne =
            CayenneTableProviderBuilder::new(catalog, SessionContext::new().runtime_env())
                .create(CreateTableOptions {
                    table_name: "drain_cayenne".to_string(),
                    schema: Arc::clone(&schema),
                    primary_key: vec![],
                    on_conflict: None,
                    base_path: temp_dir.path().join("data").display().to_string(),
                    partition_column: None,
                    vortex_config: VortexConfig::default(),
                })
                .await
                .expect("Cayenne table");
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

/// Drain a table this instance writes through one location, whose change sink's
/// close is refused, after the engine asked for `reopens_requested` reopens of
/// it since its role was read.
async fn drain_a_shared_writer_whose_close_is_refused(
    reopens_requested: u64,
) -> datafusion::error::Result<()> {
    let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
    let source = Arc::new(
        data_components::arrow::write::MemTable::try_new(Arc::clone(&schema), vec![vec![]])
            .expect("source"),
    );
    let accelerator: Arc<dyn TableProvider> = Arc::new(
        data_components::arrow::write::MemTable::try_new(schema, vec![vec![]])
            .expect("Arrow accelerator"),
    );
    let (_writes_tx, writes) = tokio::sync::watch::channel(true);
    let (reopens_tx, reopens) = tokio::sync::watch::channel(0_u64);
    let mut builder = Builder::new(
        runtime_status::RuntimeStatus::new(),
        TableReference::bare("shared_drain"),
        Arc::new(FederatedTable::new_unchecked(source)),
        "arrow".into(),
        Arc::clone(&accelerator),
        refresh::Refresh::new(super::RefreshMode::Disabled),
        Handle::current(),
    );
    builder.shared(super::SharedAcceleration::Writer {
        initial_load: Arc::new(InitialLoad(parking_lot::Mutex::new(None))),
        writes,
        reopens,
        reload: Arc::new(|| {}),
    });
    let mut table = builder.build().await.expect("table");
    let context = ChangeSinkContext::new(TableReference::bare("shared_drain"), accelerator);
    table.change_sink = Some(ChangeSink::new(
        Arc::new(RefusedClose(ProviderChangeSinkBackend::new(context))),
        SessionContext::new(),
        &Handle::current(),
        2,
    ));
    for _ in 0..reopens_requested {
        reopens_tx.send_modify(|requests| *requests += 1);
    }
    let result = table.drain_changes().await;
    // Held until the drain has finished, as the engine holds its side.
    drop(reopens_tx);
    result
}

/// A shared writer whose close is refused and that nobody asked to reopen
/// fails its drain, so its dataset is fenced rather than rebuilt over storage
/// whose state is unknown.
#[tokio::test]
async fn a_refused_close_fails_the_drain_of_a_writer_not_being_reopened() {
    let error = tokio::time::timeout(WAIT, drain_a_shared_writer_whose_close_is_refused(0))
        .await
        .expect("drain finishes")
        .expect_err("the refused close fails the drain");
    assert!(
        error.to_string().contains(REFUSED_CLOSE),
        "the drain reports the refused close: {error}"
    );
}

/// A shared writer the engine asked to reopen refuses every write, so its close
/// is refused too. Nothing it could not save was acknowledged, and the table
/// that replaces it reads what the location committed, so its drain succeeds
/// and the dataset is rebuilt rather than fenced until a restart.
#[tokio::test]
async fn a_refused_close_does_not_fail_the_drain_of_a_writer_being_reopened() {
    tokio::time::timeout(WAIT, drain_a_shared_writer_whose_close_is_refused(1))
        .await
        .expect("drain finishes")
        .expect("a writer being reopened drains though its close is refused");
}
