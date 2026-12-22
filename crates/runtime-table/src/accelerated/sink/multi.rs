/*
Copyright 2024-2025 The Spice.ai OSS Authors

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

use std::sync::Arc;

use arrow::{datatypes::SchemaRef, record_batch::RecordBatch};
use datafusion::{
    catalog::TableProvider,
    error::DataFusionError,
    execution::SessionState,
    logical_expr::dml::InsertOp,
    physical_plan::{SendableRecordBatchStream, collect, stream::RecordBatchStreamAdapter},
};
use futures::{StreamExt, TryStreamExt};
use tokio::sync::{broadcast, watch};
use tokio::task::JoinSet;
use tokio_stream::wrappers::BroadcastStream;
use util::RetryError;

use data_components::index_maintenance::perform_index_maintenance;
use spice_table::{Index, WriteWindow};

use crate::accelerated::{
    refresh_task::retry_from_df_error,
    sink::{finalize_indexes, prepare_indexes, prepare_tables_for_reads, rollback_indexes},
    synchronized_table::SynchronizedTable,
};
use runtime_acceleration::dataupdate::StreamingDataUpdateExecutionPlan;
use runtime_datafusion::error::find_datafusion_root;

#[derive(Debug)]
pub(crate) struct MultiSink {
    original_table_provider: Arc<dyn TableProvider>,
    synchronized_tables: Vec<SynchronizedTable>,
    sink_indexes: Vec<Arc<dyn Index + Send + Sync>>,
}

impl MultiSink {
    pub fn new(
        original_table_provider: Arc<dyn TableProvider>,
        synchronized_tables: Vec<SynchronizedTable>,
    ) -> Self {
        Self {
            original_table_provider,
            synchronized_tables,
            sink_indexes: vec![],
        }
    }

    pub fn with_sink_indexes(mut self, indexes: Vec<Arc<dyn Index + Send + Sync>>) -> Self {
        self.sink_indexes = indexes;
        self
    }

    pub fn add_synchronized_table(&mut self, synchronized_table: SynchronizedTable) {
        self.synchronized_tables.push(synchronized_table);
    }

    pub fn synchronized_tables(&self) -> &Vec<SynchronizedTable> {
        &self.synchronized_tables
    }

    async fn write_table(
        provider: Arc<dyn TableProvider>,
        ctx_state: SessionState,
        stream: SendableRecordBatchStream,
        overwrite: InsertOp,
    ) -> Result<(), RetryError<crate::accelerated::Error>> {
        let insertion_plan = provider
            .insert_into(
                &ctx_state,
                Arc::new(StreamingDataUpdateExecutionPlan::new(stream)),
                overwrite,
            )
            .await
            .map_err(|e| {
                RetryError::permanent(crate::accelerated::Error::FailedToWriteData {
                    source: find_datafusion_root(e),
                })
            })?;

        collect(insertion_plan, ctx_state.task_ctx())
            .await
            .map_err(retry_from_df_error)?;
        Ok(())
    }

    pub async fn insert_into(
        &self,
        mut stream: SendableRecordBatchStream,
        overwrite: InsertOp,
        write: &super::RefreshWrite,
    ) -> Result<(), RetryError<crate::accelerated::Error>> {
        // Row versions let one accelerator resolve repeated keys as it writes, but every
        // table here receives the rows and not every one reads them. The refresh resolves
        // them before writing to a table with synchronized children, so one attached since
        // then fails the write, and the next attempt resolves them first.
        if write.row_versions.is_some() {
            return Err(RetryError::transient(
                crate::accelerated::Error::FailedToWriteData {
                    source: DataFusionError::Execution(
                        "a synchronized dataset attached during this refresh, so it was not applied; the next refresh writes the same rows to both".to_string(),
                    ),
                },
            ));
        }
        let schema = stream.schema();
        let (tx, _) = broadcast::channel::<RecordBatch>(32);
        let mut join_set = JoinSet::new();

        let ctx = util::session_state::session_context();

        let (barrier, _) = watch::channel(WriteBarrier::Reading);

        // Run on_write_start for all sink_indexes before any write begins. A fatal start
        // failure returns here, before any task is spawned, so no data is written.
        //
        // The window comes from `overwrite`: a replacing write drops source rows by not
        // re-sending them, so an index backed by its own store has to be told to clear
        // rather than upsert (#12066).
        prepare_indexes(
            "MultiSink",
            self.sink_indexes.iter(),
            WriteWindow::from(overwrite),
        )
        .await
        .map_err(retry_from_df_error)?;

        let input =
            |writer| broadcast_stream(tx.subscribe(), Arc::clone(&schema), barrier.clone(), writer);
        let parent = join_set
            .spawn(Self::write_table(
                Arc::clone(&self.original_table_provider),
                write.state(&ctx.state()),
                input(Writer::Parent),
                overwrite,
            ))
            .id();

        let child_state = write.shared_state(&ctx.state());
        for provider in self
            .synchronized_tables
            .iter()
            .map(SynchronizedTable::child_accelerator)
        {
            join_set.spawn(Self::write_table(
                provider,
                child_state.clone(),
                input(Writer::Child),
                overwrite,
            ));
        }

        loop {
            let Some(batch) = stream.next().await else {
                // A sender dropped on cancellation or a source error must not commit a prefix.
                barrier.send_replace(WriteBarrier::Waiting(self.synchronized_tables.len() + 1));
                break;
            };
            if tx.send(batch.map_err(retry_from_df_error)?).is_err() {
                break;
            }
        }
        drop(stream);
        drop(tx);

        let mut first_error = None;
        while let Some(result) = join_set.join_next_with_id().await {
            let error = match result {
                Ok((id, Ok(()))) if id == parent => {
                    barrier.send_modify(WriteBarrier::arrive);
                    continue;
                }
                Ok((_, Ok(()))) if matches!(*barrier.borrow(), WriteBarrier::Waiting(0)) => {
                    continue;
                }
                Ok((_, Ok(()))) => retry_from_df_error(DataFusionError::Execution(
                    "synchronized write ended before consuming its input".into(),
                )),
                Ok((_, Err(e))) => e,
                Err(e) => RetryError::Permanent(crate::accelerated::Error::FailedToWriteData {
                    source: DataFusionError::External(Box::new(e)),
                }),
            };
            first_error.get_or_insert(error);
            // Children already released are committing. Leave them and the parent alone.
            barrier.send_modify(|state| {
                if !matches!(state, WriteBarrier::Waiting(0)) {
                    *state = WriteBarrier::Failed;
                }
            });
        }

        if let Some(first_error) = first_error {
            // Run on_write_failed for all sink_indexes.
            rollback_indexes("MultiSink", self.sink_indexes.iter()).await;
            return Err(first_error);
        }

        // Rebuild hash indexes (if any) on the parent and every synchronized child
        // accelerator after a successful write, mirroring TableSink. Without this an
        // IndexedMemTable behind a synchronized table would be left permanently
        // dirty after add_synchronized_table converts the sink, serving every PK
        // lookup via a full scan (correct but slow) forever (#11262).
        // perform_index_maintenance is a no-op for providers that don't maintain an
        // index, and a failed rebuild is best-effort: the table stays dirty and
        // reads fall back to a full scan rather than serving stale results.
        let mut maintenance_targets: Vec<Arc<dyn TableProvider>> =
            vec![Arc::clone(&self.original_table_provider)];
        maintenance_targets.extend(
            self.synchronized_tables
                .iter()
                .map(SynchronizedTable::child_accelerator),
        );
        for provider in &maintenance_targets {
            if let Err(e) = perform_index_maintenance(provider.as_ref()).await {
                tracing::warn!(
                    "MultiSink: index maintenance failed after write: {e}. Index may be stale until next refresh."
                );
            }
        }

        // Run on_write_complete for all sink_indexes.
        finalize_indexes("MultiSink", self.sink_indexes.iter())
            .await
            .map_err(retry_from_df_error)?;

        prepare_tables_for_reads(&maintenance_targets).await;

        Ok(())
    }
}

enum Writer {
    Parent,
    Child,
}

enum WriteBarrier {
    Reading,
    // Each child arrives at the end of its input, the parent only after committing.
    Waiting(usize),
    Failed,
}

impl WriteBarrier {
    fn arrive(&mut self) {
        if let Self::Waiting(remaining) = self {
            *remaining -= 1;
        }
    }
}

fn broadcast_stream(
    rx: broadcast::Receiver<RecordBatch>,
    schema: SchemaRef,
    barrier: watch::Sender<WriteBarrier>,
    writer: Writer,
) -> SendableRecordBatchStream {
    let batches = BroadcastStream::new(rx).map_err(|e| DataFusionError::External(Box::new(e)));
    let end = futures::stream::once(async move {
        let commit = match writer {
            Writer::Parent => !matches!(*barrier.borrow(), WriteBarrier::Reading),
            Writer::Child => {
                barrier.send_modify(WriteBarrier::arrive);
                let mut state = barrier.subscribe();
                matches!(
                    state
                        .wait_for(|s| !matches!(s, WriteBarrier::Waiting(1..)))
                        .await
                        .as_deref(),
                    Ok(WriteBarrier::Waiting(0))
                )
            }
        };
        (!commit).then(|| {
            Err(DataFusionError::Execution(
                "synchronized write interrupted".into(),
            ))
        })
    });
    Box::pin(RecordBatchStreamAdapter::new(
        schema,
        batches.chain(end.filter_map(futures::future::ready)),
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::{
        array::Int32Array,
        datatypes::{DataType, Field, Schema},
    };
    use std::time::Duration;
    use tokio::time::sleep;

    fn create_test_schema() -> SchemaRef {
        Arc::new(Schema::new(vec![Field::new(
            "value",
            DataType::Int32,
            false,
        )]))
    }

    fn create_test_record_batch(values: &[i32]) -> RecordBatch {
        RecordBatch::try_new(
            create_test_schema(),
            vec![Arc::new(Int32Array::from(values.to_vec()))],
        )
        .expect("valid record batch")
    }

    #[derive(Debug)]
    enum FailedWriter {
        ParentPanic,
        ParentError,
        ChildError,
    }

    #[async_trait::async_trait]
    impl TableProvider for FailedWriter {
        fn schema(&self) -> SchemaRef {
            create_test_schema()
        }

        fn table_type(&self) -> datafusion::datasource::TableType {
            datafusion::datasource::TableType::Base
        }

        async fn scan(
            &self,
            _: &dyn datafusion::catalog::Session,
            _: Option<&Vec<usize>>,
            _: &[datafusion::prelude::Expr],
            _: Option<usize>,
        ) -> datafusion::error::Result<Arc<dyn datafusion::physical_plan::ExecutionPlan>> {
            panic!("the sink only inserts")
        }

        async fn insert_into(
            &self,
            _: &dyn datafusion::catalog::Session,
            _: Arc<dyn datafusion::physical_plan::ExecutionPlan>,
            _: InsertOp,
        ) -> datafusion::error::Result<Arc<dyn datafusion::physical_plan::ExecutionPlan>> {
            assert!(
                !matches!(self, Self::ParentPanic),
                "parent stopped before completing its write"
            );
            Err(DataFusionError::Execution("rejected write".into()))
        }
    }

    async fn assert_synchronized_failure(failure: FailedWriter) {
        use datafusion::{common::TableReference, datasource::MemTable};

        let (parent, _, _) = crate::accelerated::drain_tests::table().await;
        let table =
            || Arc::new(MemTable::try_new(create_test_schema(), vec![vec![]]).expect("table"));
        let child = table();
        let mut children = vec![SynchronizedTable::from(
            &parent,
            Arc::clone(&child) as Arc<dyn TableProvider>,
            TableReference::bare("copy"),
        )];
        let primary = table();
        let parent_panicked = matches!(failure, FailedWriter::ParentPanic);
        let child_failed = matches!(failure, FailedWriter::ChildError);
        let provider: Arc<dyn TableProvider> = if child_failed {
            children.push(SynchronizedTable::from(
                &parent,
                Arc::new(failure),
                TableReference::bare("failed_copy"),
            ));
            Arc::clone(&primary) as Arc<dyn TableProvider>
        } else {
            Arc::new(failure)
        };
        let sink = MultiSink::new(provider, children);
        let batch = create_test_record_batch(&[1, 2, 3]);
        let input = RecordBatchStreamAdapter::new(
            create_test_schema(),
            futures::stream::iter([Ok(batch.clone())]),
        );
        let error = tokio::time::timeout(
            Duration::from_secs(5),
            sink.insert_into(
                Box::pin(input),
                InsertOp::Append,
                &super::super::RefreshWrite::default(),
            ),
        )
        .await
        .expect("a failed writer must release every waiting child")
        .expect_err("a synchronized write failed");
        let RetryError::Permanent(crate::accelerated::Error::FailedToWriteData { source }) = error
        else {
            panic!("expected the original write failure, got {error:?}");
        };
        if parent_panicked {
            assert!(
                matches!(source, DataFusionError::External(e) if e.downcast_ref::<tokio::task::JoinError>().is_some_and(tokio::task::JoinError::is_panic))
            );
        } else {
            assert!(
                matches!(source, DataFusionError::Execution(message) if message == "rejected write")
            );
        }
        assert_eq!(*child.batches[0].read().await, Vec::<RecordBatch>::new());
        if child_failed {
            assert_eq!(*primary.batches[0].read().await, vec![batch]);
        }
    }

    #[tokio::test]
    async fn synchronized_parent_failure_releases_children() {
        assert_synchronized_failure(FailedWriter::ParentPanic).await;
    }

    #[tokio::test]
    async fn synchronized_parent_error_stops_children() {
        assert_synchronized_failure(FailedWriter::ParentError).await;
    }

    #[tokio::test]
    async fn synchronized_child_failure_releases_siblings() {
        assert_synchronized_failure(FailedWriter::ChildError).await;
    }

    #[tokio::test]
    async fn synchronized_parent_rejects_a_dropped_input() {
        let (tx, rx) = broadcast::channel(1);
        let (barrier, _) = watch::channel(WriteBarrier::Reading);
        let mut stream = broadcast_stream(rx, create_test_schema(), barrier, Writer::Parent);
        let batch = create_test_record_batch(&[1, 2, 3]);
        tx.send(batch.clone()).expect("send batch");
        drop(tx);
        assert_eq!(
            stream.next().await.expect("batch").expect("read batch"),
            batch
        );
        let error = stream
            .next()
            .await
            .expect("dropping the sender must not commit a prefix")
            .expect_err("interrupted write");
        assert!(
            matches!(error, DataFusionError::Execution(message) if message == "synchronized write interrupted")
        );
    }

    #[tokio::test]
    async fn test_data_transmission() {
        let (tx, rx) = broadcast::channel(32);
        let schema = create_test_schema();

        // Send batches first to ensure they're available
        let batches = vec![
            create_test_record_batch(&[1, 2, 3]),
            create_test_record_batch(&[4, 5, 6]),
        ];

        for batch in &batches {
            tx.send(batch.clone()).expect("to send record batch");
        }
        drop(tx);

        let (barrier, _) = watch::channel(WriteBarrier::Waiting(1));
        let mut stream = broadcast_stream(rx, schema, barrier, Writer::Parent);

        let mut received_values: Vec<i32> = Vec::new();
        while let Some(result) = stream.next().await {
            let batch = result.expect("valid record batch");
            let array = batch
                .column(0)
                .as_any()
                .downcast_ref::<Int32Array>()
                .expect("valid int32 array");
            received_values.extend(array.values());
        }

        assert_eq!(received_values, vec![1, 2, 3, 4, 5, 6]);
    }

    #[expect(clippy::cast_possible_wrap)]
    #[expect(clippy::similar_names)]
    #[tokio::test]
    async fn test_barrier_synchronization() {
        let (barrier, _) = watch::channel(WriteBarrier::Waiting(3));
        let (tx, rx1) = broadcast::channel(32);
        let rx2 = tx.subscribe();
        let schema = create_test_schema();

        let stream1 = broadcast_stream(rx1, Arc::clone(&schema), barrier.clone(), Writer::Child);
        let stream2 = broadcast_stream(rx2, schema, barrier.clone(), Writer::Child);

        let now = std::time::Instant::now();

        // Start both tasks
        let task1 = tokio::spawn({
            let mut stream = stream1;
            async move {
                let mut results = Vec::new();
                while let Some(result) = stream.next().await {
                    results.push(result.expect("valid record batch"));
                }
                (results, now.elapsed())
            }
        });

        let task2 = tokio::spawn({
            let mut stream = stream2;
            async move {
                let mut results = Vec::new();
                while let Some(result) = stream.next().await {
                    sleep(Duration::from_millis(100)).await;
                    results.push(result.expect("valid record batch"));
                }
                (results, now.elapsed())
            }
        });

        // Send data and signal completion
        tx.send(create_test_record_batch(&[1, 2, 3]))
            .expect("to send record batch");
        drop(tx);

        // Wait a bit before signaling parent completion
        sleep(Duration::from_millis(50)).await;
        barrier.send_modify(WriteBarrier::arrive);

        let (result1, result2) = tokio::join!(task1, task2);
        let (results1, time1) = result1.expect("task 1 completed");
        let (results2, time2) = result2.expect("task 2 completed");

        // Verify results
        assert_eq!(results1.len(), 1);
        assert_eq!(results2.len(), 1);
        assert!(
            time1.as_millis() >= 100,
            "Fast stream completed too quickly: {time1:?}"
        );
        assert!(
            (time1.as_millis() as i128 - time2.as_millis() as i128).abs() < 50,
            "Streams completed too far apart: {time1:?} vs {time2:?}"
        );
    }

    #[tokio::test]
    async fn test_error_handling() {
        let (barrier, _) = watch::channel(WriteBarrier::Waiting(2));
        let (tx, rx) = broadcast::channel::<RecordBatch>(1); // Small buffer to force lagging error
        let schema = create_test_schema();

        let mut stream = broadcast_stream(rx, schema, barrier, Writer::Child);

        // Fill the channel and cause a lagging error
        for i in 0..10 {
            tx.send(create_test_record_batch(&[i])).unwrap_or_default();
        }

        // A lagged child must fail on the batches it missed rather than write
        // fewer rows: capacity 1 and ten sends leave the receiver nine behind.
        let result = stream.next().await.expect("should have an item");
        let err = result.expect_err("expected lagging error");
        let DataFusionError::External(source) = &err else {
            panic!("expected the broadcast lag as an external error, got: {err}");
        };
        assert_eq!(source.to_string(), "channel lagged by 9");
    }

    #[tokio::test]
    async fn test_child_waits_for_parent() {
        let (barrier, _) = watch::channel(WriteBarrier::Waiting(2));
        let (tx, rx) = broadcast::channel(32);
        let schema = create_test_schema();

        // Create child stream
        let mut child_stream =
            broadcast_stream(rx, Arc::clone(&schema), barrier.clone(), Writer::Child);

        let now = std::time::Instant::now();

        // Start child processing task
        let child_task = tokio::spawn(async move {
            let mut results = Vec::new();
            while let Some(result) = child_stream.next().await {
                results.push(result.expect("valid record batch"));
            }
            (results, now.elapsed())
        });

        // Send test data
        tx.send(create_test_record_batch(&[1, 2, 3]))
            .expect("to send record batch");
        drop(tx);

        // Delay parent completion signal
        sleep(Duration::from_millis(100)).await;
        barrier.send_modify(WriteBarrier::arrive);

        let (results, time) = child_task.await.expect("child task completed");

        // Verify data was received
        assert_eq!(results.len(), 1);
        // Verify child waited for parent
        assert!(time.as_millis() >= 100);
    }

    #[tokio::test]
    async fn test_parent_doesnt_wait() {
        let (tx, rx_parent) = broadcast::channel(32);
        let rx_child = tx.subscribe();
        let schema = create_test_schema();
        let (barrier, _) = watch::channel(WriteBarrier::Waiting(2));

        // Create parent and child streams
        let mut parent_stream = broadcast_stream(
            rx_parent,
            Arc::clone(&schema),
            barrier.clone(),
            Writer::Parent,
        );
        let mut child_stream = broadcast_stream(
            rx_child,
            Arc::clone(&schema),
            barrier.clone(),
            Writer::Child,
        );

        let now = std::time::Instant::now();

        // Start parent processing task
        let parent_task = tokio::spawn(async move {
            let mut results = Vec::new();
            while let Some(result) = parent_stream.next().await {
                results.push(result.expect("valid record batch"));
            }
            (results, now.elapsed())
        });

        // Start child processing task
        let child_task = tokio::spawn(async move {
            let mut results = Vec::new();
            while let Some(result) = child_stream.next().await {
                results.push(result.expect("valid record batch"));
            }
            (results, now.elapsed())
        });

        // Send test data
        tx.send(create_test_record_batch(&[1, 2, 3]))
            .expect("to send record batch");
        drop(tx);

        // Add delay before signaling parent completion
        sleep(Duration::from_millis(100)).await;
        barrier.send_modify(WriteBarrier::arrive);

        // Wait for both tasks and handle their results properly
        let (parent_result, child_result) = tokio::join!(parent_task, child_task);

        let (parent_results, parent_time) = parent_result.expect("parent task completed");
        let (child_results, child_time) = child_result.expect("child task completed");

        // Verify both received the data
        assert_eq!(parent_results.len(), 1);
        assert_eq!(child_results.len(), 1);

        // Verify parent completed quickly without waiting
        assert!(
            parent_time.as_millis() < 50,
            "Parent took too long: {parent_time:?}"
        );
        // Verify child waited for parent completion signal
        assert!(
            child_time.as_millis() >= 100,
            "Child didn't wait long enough: {child_time:?}"
        );
    }

    /// The children take 50, 100 and 150 ms over their batch, yet the barrier
    /// releases them together. Paused time makes that exact: every child's
    /// elapsed time is the slowest child's 150 ms, not its own.
    #[tokio::test(start_paused = true)]
    async fn test_multiple_children_synchronization() {
        let (barrier, _) = watch::channel(WriteBarrier::Waiting(4)); // 3 children
        let (tx, rx1) = broadcast::channel(32);
        let rx2 = tx.subscribe();
        let rx3 = tx.subscribe();
        let schema = create_test_schema();

        // Create three child streams
        let stream1 = broadcast_stream(rx1, Arc::clone(&schema), barrier.clone(), Writer::Child);
        let stream2 = broadcast_stream(rx2, Arc::clone(&schema), barrier.clone(), Writer::Child);
        let stream3 = broadcast_stream(rx3, schema, barrier.clone(), Writer::Child);

        // Start all tasks with different processing delays
        let tasks = vec![
            tokio::spawn(process_stream(stream1, Duration::from_millis(50))),
            tokio::spawn(process_stream(stream2, Duration::from_millis(100))),
            tokio::spawn(process_stream(stream3, Duration::from_millis(150))),
        ];

        // Send test data
        tx.send(create_test_record_batch(&[1, 2, 3]))
            .expect("send success");
        drop(tx);

        sleep(Duration::from_millis(50)).await;
        barrier.send_modify(WriteBarrier::arrive);

        // Wait for all tasks
        let results = futures::future::join_all(tasks).await;

        // Every child got the one batch, and none was released before the
        // slowest had finished its own.
        for result in results {
            let (batches, elapsed) = result.expect("task completed");
            assert_eq!(batches, vec![create_test_record_batch(&[1, 2, 3])]);
            assert_eq!(
                elapsed,
                Duration::from_millis(150),
                "the barrier releases every child together, when the slowest finishes"
            );
        }
    }

    /// Reads `stream` to its end, spending `delay` on each batch, and reports
    /// how long that took on the (possibly paused) tokio clock.
    async fn process_stream(
        mut stream: SendableRecordBatchStream,
        delay: Duration,
    ) -> (Vec<RecordBatch>, Duration) {
        let start = tokio::time::Instant::now();
        let mut results = Vec::new();
        while let Some(result) = stream.next().await {
            sleep(delay).await;
            results.push(result.expect("valid batch"));
        }
        (results, start.elapsed())
    }
}
