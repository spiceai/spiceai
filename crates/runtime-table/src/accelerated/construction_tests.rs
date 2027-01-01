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

use super::{
    Builder, SharedAcceleration, caching::SynchronizedCacheTarget, refresh::Refresh,
    synchronized_table::SynchronizedTable,
};
use crate::federated::FederatedTable;
use arrow::{
    array::{Int64Array, RecordBatch},
    datatypes::{DataType, Field, Schema},
};
use async_trait::async_trait;
use datafusion::{common::TableReference, datasource::TableProvider, error::DataFusionError};
use runtime_checkpoint_api::{BlobCheckpoint, BlobCheckpointStore, CheckpointError};
use runtime_component::ClusterRole;
use runtime_component::dataset::acceleration::RefreshMode;
use spice_table::{Index, IndexLayer, SpiceTable};
use std::{
    any::Any,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    task::Poll,
    time::Duration,
};
use tokio::runtime::Handle;

fn memory() -> Arc<dyn TableProvider> {
    Arc::new(
        data_components::arrow::write::MemTable::try_new(
            Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)])),
            vec![vec![]],
        )
        .expect("Arrow table"),
    )
}

fn builder(name: &str, accelerator: Arc<dyn TableProvider>) -> Builder {
    Builder::new(
        runtime_status::RuntimeStatus::new(),
        TableReference::bare(name),
        Arc::new(FederatedTable::new_unchecked(memory())),
        "test".to_string(),
        accelerator,
        Refresh::new(RefreshMode::Caching),
        Handle::current(),
    )
}

#[tokio::test]
async fn cancelled_child_construction_does_not_retain_a_fanout_target() {
    tokio::time::timeout(Duration::from_secs(10), async {
        let parent = builder("parent", memory()).build().await.expect("parent");
        let registry = parent.synchronized_children();
        let mut completed = 0;
        let mut cancelled = 0;
        // Vary the cooperative budget to suspend construction at its actual awaits.
        for debit in 0..128 {
            let accelerator = memory();
            let weak = Arc::downgrade(&accelerator);
            let mut builder = builder("child", accelerator);
            builder
                .synchronize_with(&parent)
                .await
                .expect("compatible parent");
            let mut build = Box::pin(builder.build());
            tokio::task::yield_now().await;
            for _ in 0..debit {
                tokio::task::consume_budget().await;
            }
            match futures::poll!(build.as_mut()) {
                Poll::Ready(result) => {
                    drop(build);
                    let child = result.expect("child construction");
                    assert_eq!(registry.read().await.len(), 1);
                    child.drain_changes().await.expect("child drain");
                    drop(child);
                    completed += 1;
                }
                Poll::Pending => {
                    drop(build);
                    cancelled += 1;
                }
            }
            tokio::time::timeout(Duration::from_secs(2), async {
                loop {
                    if registry.read().await.is_empty() && weak.upgrade().is_none() {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            })
            .await
            .expect("construction/drain must release the registry target and accelerator");
        }
        assert!(completed > 0);
        assert!(cancelled > 0);
        parent.drain_changes().await.expect("parent drain");
    })
    .await
    .expect("bounded construction cancellation coverage");
}

#[tokio::test]
async fn prepared_child_is_not_published_after_parent_closes() {
    tokio::time::timeout(Duration::from_secs(5), async {
        let parent = builder("parent", memory()).build().await.expect("parent");
        let child = builder("child", memory())
            .build()
            .await
            .expect("child owner");
        let synchronized = SynchronizedTable::from(
            &parent,
            child.get_accelerator(),
            TableReference::bare("child"),
        );
        let prepared = synchronized
            .prepare_cache_child(SynchronizedCacheTarget {
                accelerator: child.get_accelerator(),
                writer: child.batch_write_tx.clone().expect("cache writer"),
                in_flight: Arc::clone(&child.in_flight_revalidations),
            })
            .await
            .expect("child snapshot");
        let drain = parent.begin_changes_drain();
        prepared
            .publish()
            .expect_err("a draining parent refuses new children");
        assert!(parent.synchronized_children().read().await.is_empty());
        drain.wait().await.expect("parent drain");
        child.drain_changes().await.expect("child drain");
    })
    .await
    .expect("closed parent must not retain child initialization");
}

/// An index that starts empty and counts the rows it is given, failing while `fail` is set.
#[derive(Debug, Default)]
struct CountingIndex {
    fail: AtomicBool,
    /// Writes wait while this is set.
    stall: AtomicBool,
    stalled: Arc<()>,
    rows: AtomicUsize,
    filled: AtomicBool,
}

#[async_trait]
impl Index for CountingIndex {
    fn name(&self) -> &'static str {
        "counting"
    }

    fn required_columns(&self) -> Vec<String> {
        vec!["id".to_string()]
    }

    async fn compute_index(
        &self,
        batches: Vec<RecordBatch>,
    ) -> Result<Vec<RecordBatch>, DataFusionError> {
        if self.fail.load(Ordering::SeqCst) {
            return Err(DataFusionError::Execution("index write failed".to_string()));
        }
        let _stalled = Arc::clone(&self.stalled);
        while self.stall.load(Ordering::SeqCst) {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        self.rows.fetch_add(
            batches.iter().map(RecordBatch::num_rows).sum(),
            Ordering::SeqCst,
        );
        Ok(batches)
    }

    async fn on_write_complete(&self) -> Result<(), DataFusionError> {
        self.filled.store(true, Ordering::SeqCst);
        Ok(())
    }

    fn requires_rebuild(&self) -> bool {
        !self.is_filled()
    }

    fn is_filled(&self) -> bool {
        self.filled.load(Ordering::SeqCst)
    }

    fn follows_committed_accelerator(&self) -> bool {
        true
    }

    fn as_any(&self) -> &dyn Any {
        self
    }
}

/// The builder of a table that never refreshes, over an acceleration of three rows with `index`.
fn indexed_builder(index: &Arc<CountingIndex>) -> Builder {
    let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
    let rows = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![Arc::new(Int64Array::from(vec![1, 2, 3]))],
    )
    .expect("valid batch");
    let accelerator = SpiceTable::over(
        Arc::new(IndexLayer::with_indexes(vec![
            Arc::clone(index) as Arc<dyn Index + Send + Sync>
        ])),
        Arc::new(
            data_components::arrow::write::MemTable::try_new(schema, vec![vec![rows]])
                .expect("Arrow table"),
        ),
    );
    Builder::new(
        runtime_status::RuntimeStatus::new(),
        TableReference::bare("docs"),
        Arc::new(FederatedTable::new_unchecked(memory())),
        "test".to_string(),
        accelerator,
        Refresh::new(RefreshMode::Disabled),
        Handle::current(),
    )
}

/// The table is returned, and so served, only once its index holds the rows it holds.
#[tokio::test]
async fn an_empty_index_is_filled_before_the_table_is_returned() {
    let index = Arc::new(CountingIndex::default());
    let table = indexed_builder(&index).build().await.expect("table builds");
    assert_eq!(index.rows.load(Ordering::SeqCst), 3);
    assert!(table.full_text_unavailable_error().is_none());
}

/// The executors of a cluster search the table, so its scheduler is ready without an index.
#[tokio::test]
async fn a_scheduler_does_not_wait_for_an_index() {
    let index = Arc::new(CountingIndex::default());
    let mut builder = indexed_builder(&index);
    builder.cluster_role(Some(ClusterRole::Scheduler));
    let table = builder.build().await.expect("table builds");
    assert!(!index.is_filled());
    assert!(table.refresher().indexes_filled());
    assert!(table.full_text_unavailable_error().is_none());
}

/// A replica whose index could not follow the table refuses searches until it has.
#[tokio::test]
async fn an_index_that_could_not_follow_the_table_is_not_searched() {
    let index = Arc::new(CountingIndex::default());
    let table = indexed_builder(&index).build().await.expect("table builds");
    let refresher = table.refresher();
    index.fail.store(true, Ordering::SeqCst);
    refresher
        .replace_sidecar_indexes_from_accelerator()
        .await
        .expect_err("the replay fails");
    assert!(table.full_text_unavailable_error().is_some());
    index.fail.store(false, Ordering::SeqCst);
    refresher
        .replace_sidecar_indexes_from_accelerator()
        .await
        .expect("the replay succeeds");
    assert!(table.full_text_unavailable_error().is_none());
}

/// A load that is cancelled while it fills the index stops the replay too.
#[tokio::test]
async fn a_cancelled_build_stops_filling_the_index() {
    let index = Arc::new(CountingIndex::default());
    index.stall.store(true, Ordering::SeqCst);
    let mut builder = indexed_builder(&index);
    builder.cpu_runtime(Some(Handle::current()));
    let build = tokio::spawn(async move { builder.build().await.map(|_| ()) });
    let writes = |expected: usize| {
        let index = Arc::clone(&index);
        async move {
            tokio::time::timeout(Duration::from_secs(10), async {
                while Arc::strong_count(&index.stalled) != expected + 1 {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
            })
            .await
        }
    };
    writes(1).await.expect("premise: the replay writes");
    build.abort();
    writes(0).await.expect("the replay stops with the build");
    assert_eq!(index.rows.load(Ordering::SeqCst), 0);
}

/// A failed fill leaves nothing running, so that the load can be tried again.
#[tokio::test]
async fn a_failed_fill_fails_the_build_before_anything_starts() {
    let index = Arc::new(CountingIndex::default());
    index.fail.store(true, Ordering::SeqCst);
    let Err(error) = indexed_builder(&index).build().await else {
        panic!("a table with an unfilled index was built");
    };
    assert!(error.is_index_rebuild_failure(), "{error}");
    assert!(!error.may_have_started_ingestion(), "{error}");

    index.fail.store(false, Ordering::SeqCst);
    indexed_builder(&index).build().await.expect("table builds");
    assert_eq!(index.rows.load(Ordering::SeqCst), 3);
}

/// An index that a deferred source carries is refused even when it reports itself filled.
#[tokio::test]
async fn full_text_is_refused_while_the_table_awaits_its_source() {
    let index = Arc::new(CountingIndex::default());
    let mut builder = indexed_builder(&index);
    builder.full_text_awaits_source();
    let table = builder.build().await.expect("table builds");
    let error = table
        .full_text_unavailable_error()
        .expect("search is refused");
    assert!(
        error
            .to_string()
            .contains("its full-text index is built once its source can be read"),
        "{error}"
    );
}

/// An empty acceleration that has not loaded yet fills its index with nothing, which is not
/// an answer to a search.
#[tokio::test]
async fn a_per_instance_index_is_refused_until_the_initial_load_completes() {
    let index = Arc::new(CountingIndex::default());
    let mut builder = indexed_builder(&index);
    builder.full_text_per_instance();
    let table = builder.build().await.expect("table builds");
    assert!(index.is_filled());

    table.refresher().set_initial_load_completed(false);
    let error = table
        .full_text_unavailable_error()
        .expect("search is refused while loading");
    assert!(
        error.to_string().contains("Acceleration not ready"),
        "{error}"
    );

    table.refresher().set_initial_load_completed(true);
    assert!(table.full_text_unavailable_error().is_none());
}

/// The record of a writer's completed initial load.
struct LoadRecorded;

#[async_trait]
impl BlobCheckpointStore for LoadRecorded {
    async fn get(&self) -> Result<Option<BlobCheckpoint>, CheckpointError> {
        Ok(Some(BlobCheckpoint {
            data: String::new(),
            updated_at: None,
        }))
    }

    async fn upsert(&self, _: &str) -> Result<(), CheckpointError> {
        Ok(())
    }

    async fn delete(&self) -> Result<(), CheckpointError> {
        Ok(())
    }
}

/// A replica that takes over from a loaded table keeps answering queries when its index
/// cannot be filled yet, and refuses only searches.
#[tokio::test]
async fn a_replica_whose_index_is_not_filled_refuses_only_searches() {
    let index = Arc::new(CountingIndex::default());
    index.fail.store(true, Ordering::SeqCst);
    let mut builder = indexed_builder(&index);
    let (_writer, writer) = tokio::sync::watch::channel(None);
    builder
        .full_text_per_instance()
        .replaces_served_table(true)
        .shared(SharedAcceleration::Replica {
            initial_load: Arc::new(LoadRecorded),
            writer,
        });
    builder.initial_load_complete(true);
    let table = builder.build().await.expect("table builds");
    assert!(table.not_ready_error().is_none());
    assert!(table.full_text_unavailable_error().is_some());

    index.fail.store(false, Ordering::SeqCst);
    tokio::time::timeout(Duration::from_secs(30), async {
        while table.full_text_unavailable_error().is_some() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the background replay fills the index");
}

/// A replica that filled its index before it takes over from a loaded table never refuses
/// searches.
#[tokio::test]
async fn a_replica_whose_index_is_filled_serves_searches_at_once() {
    let index = Arc::new(CountingIndex::default());
    let mut builder = indexed_builder(&index);
    let (_writer, writer) = tokio::sync::watch::channel(None);
    builder
        .full_text_per_instance()
        .replaces_served_table(true)
        .shared(SharedAcceleration::Replica {
            initial_load: Arc::new(LoadRecorded),
            writer,
        });
    builder.initial_load_complete(true);
    let table = builder.build().await.expect("table builds");
    assert_eq!(index.rows.load(Ordering::SeqCst), 3);
    assert!(table.search_not_ready_error().is_none());
    assert!(table.full_text_unavailable_error().is_none());
}

/// The record of a writer's initial load, which cannot be read.
struct LoadUnreadable;

#[async_trait]
impl BlobCheckpointStore for LoadUnreadable {
    async fn get(&self) -> Result<Option<BlobCheckpoint>, CheckpointError> {
        Ok(None)
    }

    async fn upsert(&self, _: &str) -> Result<(), CheckpointError> {
        Ok(())
    }

    async fn delete(&self) -> Result<(), CheckpointError> {
        Ok(())
    }
}

/// A replica that filled its index while it was built follows the writer without reading the
/// record of its load again, and fills an index that has attached since.
#[tokio::test]
async fn a_replica_follows_its_writer_from_the_first_replay() {
    for attached_since in [false, true] {
        let index = Arc::new(CountingIndex::default());
        let table = indexed_builder(&index).build().await.expect("table builds");
        if attached_since {
            index.filled.store(false, Ordering::SeqCst);
        }
        let status = runtime_status::RuntimeStatus::new();
        let docs = TableReference::bare("docs");
        let follower = tokio::spawn(super::wait_for_writer_load(
            Arc::new(LoadUnreadable),
            table.refresher(),
            Arc::clone(&status),
            docs.clone(),
            super::ComponentKind::Dataset,
            Some(super::FirstReplay { revision: None }),
        ));
        tokio::time::timeout(Duration::from_secs(10), async {
            while status.get_dataset_status(&docs) != Some(runtime_status::ComponentStatus::Ready)
                || !index.is_filled()
            {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("ready and filled, attached since: {attached_since}"));
        follower.abort();
    }
}
