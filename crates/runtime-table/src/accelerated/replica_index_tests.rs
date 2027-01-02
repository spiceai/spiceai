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
use super::{AcceleratedTable, Builder, SharedAcceleration, refresh::Refresh};
use crate::{
    federated::FederatedTable,
    refresh_source::{RefreshSource, RefreshSourceError},
};
use arrow::{
    array::{Int64Array, RecordBatch},
    datatypes::{DataType, Field, Schema},
};
use datafusion::{common::TableReference, datasource::TableProvider, error::DataFusionError};
use runtime_checkpoint_api::{BlobCheckpoint, BlobCheckpointStore, CheckpointError};
use runtime_component::dataset::{DatasetSpec, acceleration::RefreshMode};
use spice_table::{Index, IndexLayer, SpiceTable, WriteWindow};
use std::{any::Any, sync::Arc, time::Duration};
use tokio::{runtime::Handle, sync::Semaphore};

/// The writer has recorded its load, which reads as such once `answers` has a permit.
struct Loaded {
    answers: Arc<Semaphore>,
}

#[async_trait::async_trait]
impl BlobCheckpointStore for Loaded {
    async fn get(&self) -> Result<Option<BlobCheckpoint>, CheckpointError> {
        let _answer = self.answers.acquire().await.expect("open");
        Ok(Some(BlobCheckpoint {
            data: "loaded".to_string(),
            updated_at: None,
        }))
    }

    async fn upsert(&self, _data: &str) -> Result<(), CheckpointError> {
        unreachable!("a replica records nothing")
    }

    async fn delete(&self) -> Result<(), CheckpointError> {
        unreachable!("a replica records nothing")
    }
}

/// A search index that follows the committed table. A replay of it waits for a
/// permit from `replays`.
#[derive(Debug)]
struct FollowingIndex {
    replays: Semaphore,
}

#[async_trait::async_trait]
impl Index for FollowingIndex {
    fn name(&self) -> &'static str {
        "following"
    }

    fn required_columns(&self) -> Vec<String> {
        vec!["id".to_string()]
    }

    async fn compute_index(
        &self,
        batches: Vec<RecordBatch>,
    ) -> Result<Vec<RecordBatch>, DataFusionError> {
        Ok(batches)
    }

    async fn on_write_start(&self, _window: WriteWindow) -> Result<(), DataFusionError> {
        self.replays.acquire().await.expect("open").forget();
        Ok(())
    }

    fn follows_committed_accelerator(&self) -> bool {
        true
    }

    fn as_any(&self) -> &dyn Any {
        self
    }
}

fn rows() -> Arc<dyn TableProvider> {
    let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![Arc::new(Int64Array::from(vec![1, 2, 3]))],
    )
    .expect("batch");
    Arc::new(
        data_components::arrow::write::MemTable::try_new(schema, vec![vec![batch]]).expect("table"),
    )
}

fn indexed(index: &Arc<FollowingIndex>) -> Arc<dyn TableProvider> {
    SpiceTable::over(
        Arc::new(IndexLayer::with_indexes(vec![Arc::clone(index) as _])),
        rows(),
    )
}

/// A source reached once `reached` has a permit.
#[derive(Debug)]
struct LateSource {
    reached: Arc<Semaphore>,
    table: Arc<dyn TableProvider>,
}

#[async_trait::async_trait]
impl RefreshSource for LateSource {
    fn resolve_refresh_mode(&self, _requested: Option<RefreshMode>) -> RefreshMode {
        RefreshMode::Disabled
    }

    async fn read_provider(&self) -> Result<Arc<dyn TableProvider>, RefreshSourceError> {
        let _reached = self.reached.acquire().await?;
        Ok(Arc::clone(&self.table))
    }

    async fn checkpointer(
        &self,
    ) -> Option<Arc<dyn runtime_acceleration::dataset_checkpoint::DatasetCheckpointer>> {
        None
    }
}

/// A table another instance writes, whose dataset has nothing to load.
async fn replica(
    source: FederatedTable,
    accelerator: Arc<dyn TableProvider>,
    record: &Arc<Semaphore>,
) -> AcceleratedTable {
    replica_reporting(
        runtime_status::RuntimeStatus::new(),
        source,
        accelerator,
        record,
    )
    .await
}

async fn replica_reporting(
    status: Arc<runtime_status::RuntimeStatus>,
    source: FederatedTable,
    accelerator: Arc<dyn TableProvider>,
    record: &Arc<Semaphore>,
) -> AcceleratedTable {
    let mut builder = Builder::new(
        status,
        TableReference::bare("replica"),
        Arc::new(source),
        "arrow".into(),
        accelerator,
        Refresh::new(RefreshMode::Disabled),
        Handle::current(),
    );
    builder.initial_load_complete(true);
    builder.shared(SharedAcceleration::Replica {
        initial_load: Arc::new(Loaded {
            answers: Arc::clone(record),
        }),
        writer: tokio::sync::watch::channel(None).1,
    });
    builder.build().await.expect("table")
}

async fn searched(table: &AcceleratedTable) {
    tokio::time::timeout(Duration::from_secs(10), async {
        while table.search_not_ready_error().is_some() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("searches are served once the replay ends");
}

/// Scans read the rows the writer committed, but a search reads this instance's own
/// indexes, so it must wait until they hold those rows.
#[tokio::test(start_paused = true)]
async fn a_replica_refuses_searches_until_its_indexes_hold_the_committed_rows() {
    let index = Arc::new(FollowingIndex {
        replays: Semaphore::new(0),
    });
    let table = replica(
        FederatedTable::new_unchecked(rows()),
        indexed(&index),
        &Arc::new(Semaphore::new(1)),
    )
    .await;
    assert!(table.search_not_ready_error().is_some());
    tokio::time::sleep(Duration::from_secs(10)).await;
    // A reload that replaces a loaded table sets this on the new one.
    table.refresher().set_initial_load_completed(true);
    assert!(table.search_not_ready_error().is_some());
    assert!(table.not_ready_error().is_none(), "scans are served");

    index.replays.add_permits(1);
    searched(&table).await;
}

/// The index attaches with a source that is reached after the table is built, before
/// or after the writer's record is read.
#[tokio::test(start_paused = true)]
async fn a_replica_refuses_searches_of_an_index_that_attaches_later() {
    for source_first in [true, false] {
        let index = Arc::new(FollowingIndex {
            replays: Semaphore::new(0),
        });
        let (reached, record) = (Arc::new(Semaphore::new(0)), Arc::new(Semaphore::new(0)));
        let source = LateSource {
            reached: Arc::clone(&reached),
            table: indexed(&index),
        };
        let table = replica(
            FederatedTable::new_deferred(
                Arc::new(DatasetSpec::new(
                    "test:replica".to_string(),
                    TableReference::bare("replica"),
                )),
                Arc::new(source),
                rows().schema(),
                tokio_util::sync::CancellationToken::new(),
            ),
            rows(),
            &record,
        )
        .await;
        assert!(table.search_not_ready_error().is_none(), "no index yet");

        for gate in if source_first {
            [&reached, &record]
        } else {
            [&record, &reached]
        } {
            gate.add_permits(1);
            tokio::time::sleep(Duration::from_secs(10)).await;
        }
        assert!(
            table.search_not_ready_error().is_some(),
            "source first: {source_first}"
        );

        index.replays.add_permits(1);
        searched(&table).await;
    }
}

#[tokio::test]
async fn a_replica_without_search_indexes_refuses_nothing() {
    let table = replica(
        FederatedTable::new_unchecked(rows()),
        rows(),
        &Arc::new(Semaphore::new(1)),
    )
    .await;
    assert!(table.search_not_ready_error().is_none());
}

/// A reload that finds the index attached and still empty takes the readiness back, so the
/// replica reports it again once the index is filled.
#[tokio::test(start_paused = true)]
async fn a_replica_is_ready_again_once_an_index_that_attached_later_is_filled() {
    use runtime_status::{ComponentStatus, RuntimeStatus};
    let index = Arc::new(FollowingIndex {
        replays: Semaphore::new(0),
    });
    let reached = Arc::new(Semaphore::new(0));
    let source = LateSource {
        reached: Arc::clone(&reached),
        table: indexed(&index),
    };
    let status = RuntimeStatus::new();
    let name = TableReference::bare("replica");
    let _table = replica_reporting(
        Arc::clone(&status),
        FederatedTable::new_deferred(
            Arc::new(DatasetSpec::new("test:replica".to_string(), name.clone())),
            Arc::new(source),
            rows().schema(),
            tokio_util::sync::CancellationToken::new(),
        ),
        rows(),
        &Arc::new(Semaphore::new(1)),
    )
    .await;
    tokio::time::sleep(Duration::from_secs(10)).await;
    assert_eq!(
        status.get_dataset_status(&name),
        Some(ComponentStatus::Ready)
    );

    reached.add_permits(1);
    tokio::time::sleep(Duration::from_secs(10)).await;
    status.update_dataset(&name, ComponentStatus::Refreshing);
    index.replays.add_permits(1);
    tokio::time::sleep(Duration::from_secs(10)).await;
    assert_eq!(
        status.get_dataset_status(&name),
        Some(ComponentStatus::Ready)
    );
}
