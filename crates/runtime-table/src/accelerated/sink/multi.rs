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

use std::{
    future::Future,
    pin::Pin,
    sync::Arc,
    task::{Context, Poll},
};

use arrow::{datatypes::SchemaRef, record_batch::RecordBatch};
use datafusion::{
    catalog::TableProvider,
    error::DataFusionError,
    execution::{RecordBatchStream, SessionState},
    logical_expr::dml::InsertOp,
    physical_plan::collect,
};
use futures::{Stream, StreamExt};
use tokio::sync::{Barrier, BarrierWaitResult, broadcast, watch};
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

/// The error a synchronized dataset's write ends with when its parent's write fails.
fn parent_failed_message(
    parent: &datafusion::common::TableReference,
    child: &datafusion::common::TableReference,
) -> String {
    format!(
        "Failed to write the refresh of dataset '{parent}' to synchronized dataset '{child}': the write to '{parent}' failed, so '{child}' keeps its previous data and the next refresh writes both"
    )
}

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

    async fn spawn_base_task(
        provider: Arc<dyn TableProvider>,
        ctx_state: SessionState,
        stream: RecordBatchBroadcastStream,
        overwrite: InsertOp,
    ) -> Result<(), RetryError<crate::accelerated::Error>> {
        let insertion_plan = provider
            .insert_into(
                &ctx_state,
                Arc::new(StreamingDataUpdateExecutionPlan::new(Box::pin(stream))),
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

    async fn spawn_parent_task(
        provider: Arc<dyn TableProvider>,
        ctx_state: SessionState,
        rx: broadcast::Receiver<RecordBatch>,
        schema: SchemaRef,
        parent_complete_tx: watch::Sender<Option<bool>>,
        overwrite: InsertOp,
    ) -> Result<(), RetryError<crate::accelerated::Error>> {
        let stream = RecordBatchBroadcastStream::new(rx, schema, StreamType::parent());

        let result = Self::spawn_base_task(provider, ctx_state, stream, overwrite).await;
        let _ = parent_complete_tx.send(Some(result.is_ok()));
        result
    }

    async fn spawn_child_task(
        provider: Arc<dyn TableProvider>,
        ctx_state: SessionState,
        rx: broadcast::Receiver<RecordBatch>,
        schema: SchemaRef,
        stream_type: StreamType,
        overwrite: InsertOp,
    ) -> Result<(), RetryError<crate::accelerated::Error>> {
        let stream = RecordBatchBroadcastStream::new(rx, schema, stream_type);

        Self::spawn_base_task(provider, ctx_state, stream, overwrite).await
    }

    pub async fn insert_into(
        &self,
        record_batch_stream: Pin<Box<dyn RecordBatchStream + Send>>,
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
        let schema = record_batch_stream.schema();
        let (tx, _) = broadcast::channel::<RecordBatch>(32);
        let mut join_set = JoinSet::new();

        let ctx = util::session_state::session_context();

        // `None` while the dataset's own table writes, then whether it succeeded.
        let (parent_complete_tx, parent_complete_rx) = watch::channel(None);
        let child_barrier = Arc::new(Barrier::new(self.synchronized_tables.len()));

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

        // Spawn primary task
        let primary_provider = Arc::clone(&self.original_table_provider);
        let parent_task = join_set.spawn(Self::spawn_parent_task(
            primary_provider,
            write.state(&ctx.state()),
            tx.subscribe(),
            Arc::clone(&schema),
            parent_complete_tx,
            overwrite,
        ));

        // Spawn child tasks. Each child publishes a refresh whole, as the
        // dataset's own table does; the row counts and versions stay the parent's.
        let child_state = if write.publish_at_end {
            util::session_state::with_publish_at_end(&ctx.state())
        } else {
            ctx.state()
        };
        for synchronized in &self.synchronized_tables {
            join_set.spawn(Self::spawn_child_task(
                synchronized.child_accelerator(),
                child_state.clone(),
                tx.subscribe(),
                Arc::clone(&schema),
                StreamType::child(
                    Arc::clone(&child_barrier),
                    parent_complete_rx.clone(),
                    parent_failed_message(
                        &synchronized.parent_dataset_name(),
                        &synchronized.child_dataset_name(),
                    )
                    .into(),
                ),
                overwrite,
            ));
        }

        // Process input stream
        let mut stream = record_batch_stream;
        while let Some(batch_result) = stream.next().await {
            let batch = match batch_result {
                Ok(batch) => batch,
                Err(e) => {
                    // End every table's write before closing the channel: a write that
                    // saw it closed would take that as the end of its input and commit.
                    join_set.abort_all();
                    while join_set.join_next().await.is_some() {}
                    drop(tx);
                    rollback_indexes("MultiSink", self.sink_indexes.iter()).await;
                    return Err(retry_from_df_error(e));
                }
            };
            if tx.send(batch).is_err() {
                break;
            }
        }
        drop(tx);

        // Handle task results. The dataset's own table's error comes first: a
        // synchronized table's error may only report that the parent failed.
        let parent_id = parent_task.id();
        let mut parent_error = None;
        let mut child_errors = Vec::new();
        while let Some(joined) = join_set.join_next_with_id().await {
            let (id, error) = match joined {
                Ok((_, Ok(()))) => continue,
                Ok((id, Err(e))) => (id, e),
                Err(e) => (
                    e.id(),
                    RetryError::Permanent(crate::accelerated::Error::FailedToWriteData {
                        source: DataFusionError::External(Box::new(e)),
                    }),
                ),
            };
            if id == parent_id {
                parent_error = Some(error);
            } else {
                child_errors.push(error);
            }
        }

        if let Some(first_error) = parent_error.or_else(|| child_errors.into_iter().next()) {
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

// Stream implementation that wraps a broadcast::Receiver
struct RecordBatchBroadcastStream {
    inner: BroadcastStream<RecordBatch>,
    schema: SchemaRef,
    stream_type: StreamType,
    reached_end: bool,
}

enum StreamType {
    Parent,
    Child {
        barrier: Arc<Barrier>,
        parent_complete_rx: watch::Receiver<Option<bool>>,
        barrier_wait: Option<Pin<Box<dyn Future<Output = BarrierWaitResult> + Send>>>,
        /// Resolves `true` on a change, `false` once the parent's sender is gone.
        parent_complete_rx_changed: Option<Pin<Box<dyn Future<Output = bool> + Send>>>,
        /// The error this child's input ends with when the parent's write fails.
        parent_failed: Arc<str>,
    },
}

impl StreamType {
    fn parent() -> Self {
        Self::Parent
    }

    fn child(
        barrier: Arc<Barrier>,
        parent_complete_rx: watch::Receiver<Option<bool>>,
        parent_failed: Arc<str>,
    ) -> Self {
        Self::Child {
            barrier,
            parent_complete_rx,
            barrier_wait: None,
            parent_complete_rx_changed: None,
            parent_failed,
        }
    }
}

impl RecordBatchBroadcastStream {
    fn new(
        rx: broadcast::Receiver<RecordBatch>,
        schema: SchemaRef,
        stream_type: StreamType,
    ) -> Self {
        Self {
            inner: BroadcastStream::new(rx),
            schema,
            stream_type,
            reached_end: false,
        }
    }
}

impl Stream for RecordBatchBroadcastStream {
    type Item = Result<RecordBatch, DataFusionError>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        match self.inner.poll_next_unpin(cx) {
            Poll::Ready(Some(result)) => Poll::Ready(Some(
                result.map_err(|e| DataFusionError::External(Box::new(e))),
            )),
            Poll::Ready(None) => {
                if self.reached_end {
                    match &mut self.stream_type {
                        StreamType::Parent => Poll::Ready(None),
                        StreamType::Child {
                            barrier,
                            parent_complete_rx,
                            barrier_wait,
                            parent_complete_rx_changed,
                            parent_failed,
                        } => {
                            // Wait for the dataset's own table to finish. If it failed,
                            // or its task ended without saying (a panic), no
                            // synchronized table may commit this write.
                            loop {
                                match *parent_complete_rx.borrow_and_update() {
                                    Some(true) => break,
                                    Some(false) => {
                                        return Poll::Ready(Some(Err(DataFusionError::Execution(
                                            parent_failed.to_string(),
                                        ))));
                                    }
                                    None => {}
                                }
                                let changed = parent_complete_rx_changed.get_or_insert_with(|| {
                                    let mut rx = parent_complete_rx.clone();
                                    Box::pin(async move { rx.changed().await.is_ok() })
                                });
                                match changed.as_mut().poll(cx) {
                                    Poll::Ready(true) => *parent_complete_rx_changed = None,
                                    Poll::Ready(false) => {
                                        *parent_complete_rx_changed = None;
                                        if parent_complete_rx.borrow().is_none() {
                                            return Poll::Ready(Some(Err(
                                                DataFusionError::Execution(
                                                    parent_failed.to_string(),
                                                ),
                                            )));
                                        }
                                    }
                                    Poll::Pending => return Poll::Pending,
                                }
                            }

                            // Parent is complete, wait on barrier
                            if barrier_wait.is_none() {
                                let barrier = Arc::clone(barrier);
                                *barrier_wait = Some(Box::pin(async move { barrier.wait().await }));
                            }

                            // Safe to use as_mut() here since we just ensured it's Some
                            if let Some(wait) = barrier_wait.as_mut() {
                                match wait.as_mut().poll(cx) {
                                    Poll::Ready(_) => Poll::Ready(None),
                                    Poll::Pending => Poll::Pending,
                                }
                            } else {
                                // This shouldn't happen due to the check above, but handle it safely
                                Poll::Pending
                            }
                        }
                    }
                } else {
                    self.reached_end = true;
                    self.poll_next(cx)
                }
            }
            Poll::Pending => Poll::Pending,
        }
    }
}

impl RecordBatchStream for RecordBatchBroadcastStream {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }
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

        let mut stream = RecordBatchBroadcastStream::new(rx, schema, StreamType::parent());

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
        let barrier = Arc::new(Barrier::new(2));
        let (tx, rx1) = broadcast::channel(32);
        let rx2 = tx.subscribe();
        let (parent_complete_tx, parent_complete_rx1) = watch::channel(None);
        let parent_complete_rx2 = parent_complete_rx1.clone();
        let schema = create_test_schema();

        let stream1 = RecordBatchBroadcastStream::new(
            rx1,
            Arc::clone(&schema),
            StreamType::child(
                Arc::clone(&barrier),
                parent_complete_rx1,
                Arc::from("parent failed"),
            ),
        );
        let stream2 = RecordBatchBroadcastStream::new(
            rx2,
            schema,
            StreamType::child(barrier, parent_complete_rx2, Arc::from("parent failed")),
        );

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
        parent_complete_tx
            .send(Some(true))
            .expect("send completion signal");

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
        let barrier = Arc::new(Barrier::new(1));
        let (tx, rx) = broadcast::channel::<RecordBatch>(1); // Small buffer to force lagging error
        let (_parent_complete_tx, parent_complete_rx) = watch::channel(None);
        let schema = create_test_schema();

        let mut stream = RecordBatchBroadcastStream::new(
            rx,
            schema,
            StreamType::child(barrier, parent_complete_rx, Arc::from("parent failed")),
        );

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
        let barrier = Arc::new(Barrier::new(1));
        let (tx, rx) = broadcast::channel(32);
        let (parent_complete_tx, parent_complete_rx) = watch::channel(None);
        let schema = create_test_schema();

        // Create child stream
        let mut child_stream = RecordBatchBroadcastStream::new(
            rx,
            Arc::clone(&schema),
            StreamType::child(barrier, parent_complete_rx, Arc::from("parent failed")),
        );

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
        let _ = parent_complete_tx.send(Some(true));

        let (results, time) = child_task.await.expect("child task completed");

        // Verify data was received
        assert_eq!(results.len(), 1);
        // Verify child waited for parent
        assert!(time.as_millis() >= 100);
    }

    /// Runs a child stream over one batch, then applies `finish` to the parent's
    /// completion signal, and returns how the child's input ends.
    async fn child_end_after(finish: impl FnOnce(watch::Sender<Option<bool>>)) -> DataFusionError {
        let barrier = Arc::new(Barrier::new(1));
        let (tx, rx) = broadcast::channel(32);
        let (parent_complete_tx, parent_complete_rx) = watch::channel(None);
        let message = parent_failed_message(
            &datafusion::common::TableReference::bare("events"),
            &datafusion::common::TableReference::bare("events_copy"),
        );
        let mut child_stream = RecordBatchBroadcastStream::new(
            rx,
            create_test_schema(),
            StreamType::child(barrier, parent_complete_rx, message.into()),
        );
        tx.send(create_test_record_batch(&[1, 2, 3]))
            .expect("to send record batch");
        drop(tx);
        let first = child_stream.next().await.expect("a batch");
        assert_eq!(first.expect("the batch").num_rows(), 3);
        finish(parent_complete_tx);
        tokio::time::timeout(Duration::from_secs(5), child_stream.next())
            .await
            .expect("the child's input ends once the parent is done")
            .expect("an item, not a clean end")
            .expect_err("the parent did not succeed")
    }

    const PARENT_FAILED: &str = "Execution error: Failed to write the refresh of dataset 'events' to synchronized dataset 'events_copy': the write to 'events' failed, so 'events_copy' keeps its previous data and the next refresh writes both";

    /// A synchronized table must not commit a write its dataset's own table
    /// failed: its input then ends in an error, never a clean end.
    #[tokio::test]
    async fn child_input_fails_when_parent_fails() {
        let err = child_end_after(|tx| tx.send(Some(false)).expect("signal sent")).await;
        assert_eq!(err.to_string(), PARENT_FAILED);
    }

    /// A parent task that ends without signalling (a panic) drops its sender;
    /// the child must fail rather than wait forever holding the write lock.
    #[tokio::test]
    async fn child_input_fails_when_parent_sender_dropped() {
        let err = child_end_after(drop).await;
        assert_eq!(err.to_string(), PARENT_FAILED);
    }

    #[tokio::test]
    async fn test_parent_doesnt_wait() {
        let (tx, rx_parent) = broadcast::channel(32);
        let rx_child = tx.subscribe();
        let schema = create_test_schema();
        let barrier = Arc::new(Barrier::new(1));
        let (parent_complete_tx, parent_complete_rx) = watch::channel(None);

        // Create parent and child streams
        let mut parent_stream =
            RecordBatchBroadcastStream::new(rx_parent, Arc::clone(&schema), StreamType::parent());
        let mut child_stream = RecordBatchBroadcastStream::new(
            rx_child,
            Arc::clone(&schema),
            StreamType::child(barrier, parent_complete_rx, Arc::from("parent failed")),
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
        let _ = parent_complete_tx.send(Some(true));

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
        let barrier = Arc::new(Barrier::new(3)); // 3 children
        let (tx, rx1) = broadcast::channel(32);
        let rx2 = tx.subscribe();
        let rx3 = tx.subscribe();
        let (parent_complete_tx, parent_complete_rx1) = watch::channel(None);
        let parent_complete_rx2 = parent_complete_rx1.clone();
        let parent_complete_rx3 = parent_complete_rx1.clone();
        let schema = create_test_schema();

        // Create three child streams
        let stream1 = RecordBatchBroadcastStream::new(
            rx1,
            Arc::clone(&schema),
            StreamType::child(
                Arc::clone(&barrier),
                parent_complete_rx1,
                Arc::from("parent failed"),
            ),
        );
        let stream2 = RecordBatchBroadcastStream::new(
            rx2,
            Arc::clone(&schema),
            StreamType::child(
                Arc::clone(&barrier),
                parent_complete_rx2,
                Arc::from("parent failed"),
            ),
        );
        let stream3 = RecordBatchBroadcastStream::new(
            rx3,
            schema,
            StreamType::child(barrier, parent_complete_rx3, Arc::from("parent failed")),
        );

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
        parent_complete_tx.send(Some(true)).expect("signal sent");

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
        mut stream: RecordBatchBroadcastStream,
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
