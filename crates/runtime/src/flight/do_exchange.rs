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
    collections::VecDeque,
    pin::Pin,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    task::Poll,
    time::Duration,
};

use arrow::array::{ListArray, StringArray, StructArray};
use arrow::array::{ListBuilder, RecordBatch, StringBuilder, new_null_array};
use arrow::datatypes::{DataType, Field, SchemaRef};
use arrow_flight::{FlightData, SchemaAsIpc, flight_service_server::FlightService};
use arrow_ipc::writer::{self, DictionaryTracker, IpcDataGenerator, IpcWriteContext};
use async_stream::try_stream;
use data_components::cdc::changes_schema;
use datafusion::common::TableReference;
use datafusion::common::{Constraint, Constraints};
use datafusion::datasource::TableProvider;
use datafusion::execution::SendableRecordBatchStream;
use datafusion::prelude::SessionContext;
use futures::StreamExt;
use tokio::sync::OwnedSemaphorePermit;
use tokio::sync::broadcast::error::RecvError;
use tokio_util::sync::{CancellationToken, WaitForCancellationFutureOwned};
use tonic::{Request, Response, Status, Streaming};

use crate::datafusion::query::request_session_state;
use crate::datafusion::request_context_extension::get_current_datafusion;
use crate::dataupdate::{DataUpdateReceiver, UpdateType};
use runtime_acceleration::dataupdate::SequencedDataUpdate;

use super::append_stream::StreamMetadata;
use runtime_request_context::{AsyncMarker, RequestContext};

use super::{Service, metrics};

const MAX_PENDING_INITIAL_SNAPSHOT_UPDATES: usize = 1_024;
const MAX_PENDING_INITIAL_SNAPSHOT_UPDATE_BATCHES: usize = 128;
const MAX_PENDING_INITIAL_SNAPSHOT_UPDATE_ROWS: usize = 1_000_000;
const MAX_PENDING_INITIAL_SNAPSHOT_UPDATE_BYTES: usize = 128 * 1024 * 1024;

#[derive(Default)]
struct PendingInitialSnapshotUpdates {
    updates: VecDeque<SequencedDataUpdate>,
    batches: usize,
    rows: usize,
    bytes: usize,
}

impl PendingInitialSnapshotUpdates {
    fn push_back(&mut self, update: SequencedDataUpdate) -> bool {
        let (update_batches, update_rows, update_bytes) = update_stats(&update);
        let next_updates = self.updates.len().saturating_add(1);
        let next_batches = self.batches.saturating_add(update_batches);
        let next_rows = self.rows.saturating_add(update_rows);
        let next_bytes = self.bytes.saturating_add(update_bytes);

        if next_updates > MAX_PENDING_INITIAL_SNAPSHOT_UPDATES
            || next_batches > MAX_PENDING_INITIAL_SNAPSHOT_UPDATE_BATCHES
            || next_rows > MAX_PENDING_INITIAL_SNAPSHOT_UPDATE_ROWS
            || next_bytes > MAX_PENDING_INITIAL_SNAPSHOT_UPDATE_BYTES
        {
            self.clear();
            return false;
        }

        self.batches = next_batches;
        self.rows = next_rows;
        self.bytes = next_bytes;
        self.updates.push_back(update);
        true
    }

    fn pop_front(&mut self) -> Option<SequencedDataUpdate> {
        let update = self.updates.pop_front()?;
        let (update_batches, update_rows, update_bytes) = update_stats(&update);
        self.batches = self.batches.saturating_sub(update_batches);
        self.rows = self.rows.saturating_sub(update_rows);
        self.bytes = self.bytes.saturating_sub(update_bytes);
        Some(update)
    }

    fn clear(&mut self) {
        self.updates.clear();
        self.batches = 0;
        self.rows = 0;
        self.bytes = 0;
    }
}

fn update_stats(update: &SequencedDataUpdate) -> (usize, usize, usize) {
    update.update.data.iter().fold(
        (0usize, 0usize, 0usize),
        |(batch_count, row_count, byte_count), batch| {
            (
                batch_count.saturating_add(1),
                row_count.saturating_add(batch.num_rows()),
                byte_count.saturating_add(batch.get_array_memory_size()),
            )
        },
    )
}

struct ChangeFlightEncoder {
    encoder: IpcDataGenerator,
    tracker: DictionaryTracker,
    compression_context: IpcWriteContext,
    write_options: writer::IpcWriteOptions,
    schema: Option<SchemaRef>,
}

impl Default for ChangeFlightEncoder {
    fn default() -> Self {
        Self {
            encoder: IpcDataGenerator::default(),
            tracker: DictionaryTracker::new(false),
            compression_context: IpcWriteContext::default(),
            write_options: writer::IpcWriteOptions::default(),
            schema: None,
        }
    }
}

impl ChangeFlightEncoder {
    /// A schema message carrying `metadata`, which a subscriber reads as a
    /// marker and not as data. It resends the current schema, so dictionaries
    /// are sent afresh after it.
    fn marker(&mut self, metadata: &StreamMetadata) -> Option<FlightData> {
        let schema = self.schema.as_ref()?;
        let flight = FlightData::from(SchemaAsIpc::new(schema.as_ref(), &self.write_options))
            .with_app_metadata(metadata.to_bytes());
        self.tracker = DictionaryTracker::new(false);
        Some(flight)
    }

    #[cfg(test)]
    fn encode(&mut self, record_batch: &RecordBatch) -> Result<Vec<FlightData>, Status> {
        self.encode_with_metadata(record_batch, None)
    }

    /// Encodes `record_batch`, with `metadata` on each of its record batch
    /// messages.
    fn encode_with_metadata(
        &mut self,
        record_batch: &RecordBatch,
        metadata: Option<&StreamMetadata>,
    ) -> Result<Vec<FlightData>, Status> {
        let app_metadata = metadata.map(StreamMetadata::to_bytes);
        let mut flights = Vec::new();
        let schema_changed = self
            .schema
            .as_ref()
            .is_none_or(|schema| schema.as_ref() != record_batch.schema().as_ref());

        if schema_changed {
            flights.push(FlightData::from(SchemaAsIpc::new(
                record_batch.schema().as_ref(),
                &self.write_options,
            )));
            self.schema = Some(record_batch.schema());
            self.tracker = DictionaryTracker::new(false);
        }

        // A large change batch goes out as several messages, each under a
        // client's default gRPC receive limit.
        for slice in arrow_tools::ipc::split_batch_for_flight(
            record_batch.clone(),
            arrow_tools::ipc::FLIGHT_TARGET_MESSAGE_BYTES,
        ) {
            let (flight_dictionaries, flight_batch) = self
                .encoder
                .encode(
                    &slice,
                    &mut self.tracker,
                    &self.write_options,
                    &mut self.compression_context,
                )
                .map_err(|source| Status::internal(format!("Unable to encode batch: {source}")))?;

            flights.extend(flight_dictionaries.into_iter().map(Into::into));
            let flight_batch: FlightData = flight_batch.into();
            flights.push(match &app_metadata {
                Some(app_metadata) => flight_batch.with_app_metadata(app_metadata.clone()),
                None => flight_batch,
            });
        }

        Ok(flights)
    }
}

pub(crate) async fn handle(
    flight_svc: &Service,
    request: Request<Streaming<FlightData>>,
) -> Result<Response<<Service as FlightService>::DoExchangeStream>, Status> {
    let _start = metrics::track_flight_request("do_exchange", None).await;
    let mut streaming_request = request.into_inner();
    let req = streaming_request.next().await;
    let Some(subscription_request) = req else {
        return Err(Status::invalid_argument(
            "Need to send a FlightData message with a FlightDescriptor to subscribe to",
        ));
    };

    let subscription_request = match subscription_request {
        Ok(subscription_request) => subscription_request,
        Err(e) => {
            return Err(Status::invalid_argument(format!(
                "Unable to read subscription request: {e}",
            )));
        }
    };

    // TODO: Support multiple flight descriptors to subscribe to multiple data sources
    let Some(flight_descriptor) = subscription_request.flight_descriptor else {
        return Err(Status::invalid_argument(
            "Flight descriptor required to indicate which data to subscribe to",
        ));
    };

    if flight_descriptor.path.is_empty() {
        return Err(Status::invalid_argument(
            "Flight descriptor needs to specify a path to indicate which data to subscribe to",
        ));
    }

    let context = RequestContext::current(AsyncMarker::new().await);
    let datafusion = get_current_datafusion(&context);
    let data_path = datafusion
        .normalize_table_reference(TableReference::parse_str(&flight_descriptor.path.join(".")));

    let Some(table_provider) = datafusion.get_table(&data_path).await else {
        return Err(Status::invalid_argument(format!(
            r#"Unknown dataset: "{data_path}""#,
        )));
    };

    Ok(Response::new(
        open_subscription(
            &flight_svc.data_update_broadcaster,
            &datafusion,
            table_provider,
            data_path,
        )
        .await?,
    ))
}

/// Opens an append-stream subscription to `data_path`: its truncate, snapshot,
/// end marker, and then the updates committed after the snapshot.
pub(crate) async fn open_subscription(
    broadcaster: &crate::dataupdate::DataUpdateBroadcaster,
    datafusion: &Arc<crate::datafusion::DataFusion>,
    table_provider: Arc<dyn TableProvider>,
    data_path: TableReference,
) -> Result<futures::stream::BoxStream<'static, Result<FlightData, Status>>, Status> {
    // The snapshot is a query of the whole dataset, so it lives as one does:
    // `runtime.query.timeout` runs from here, and the subscriber disconnecting
    // ends it. Every wait below is raced against that, so an expired or
    // abandoned snapshot gives back its query slot and the commit fence.
    let lifetime = SnapshotLifetime::start(&RequestContext::current(AsyncMarker::new().await));
    // It waits for a `runtime.query.max_concurrent_queries` slot like any
    // query that runs, and keeps it until the snapshot is sent or its lifetime
    // ends. It waits before taking the commit fence, so a full query runtime
    // never holds up the dataset's commits. A closed semaphore (shutdown only)
    // proceeds ungated, as a query does.
    let snapshot_admission = match datafusion.query_admission_semaphore() {
        Some(semaphore) => tokio::select! {
            biased;
            () = lifetime.token.cancelled() => return Err(lifetime.status(&data_path)),
            permit = semaphore.acquire_owned() => permit.ok(),
        },
        None => None,
    };
    // Subscribe and open the snapshot while no fenced commit runs, so the
    // snapshot holds exactly the commits up to the sequence number read, and
    // every later commit reaches the subscription.
    let (rx, snapshot_fence) = tokio::select! {
        biased;
        () = lifetime.token.cancelled() => return Err(lifetime.status(&data_path)),
        subscribed = broadcaster.subscribe_at_snapshot(&data_path) => subscribed,
    };
    let mut snapshot = tokio::select! {
        biased;
        () = lifetime.token.cancelled() => return Err(lifetime.status(&data_path)),
        snapshot = initial_snapshot_stream(datafusion, Arc::clone(&table_provider)) => snapshot?,
    };
    // A provider may defer its query to the first poll (DuckDB does), so the
    // snapshot is pinned only once its first batch is read: read it under the
    // fence too, bounded by the snapshot's lifetime so a slow source cannot
    // hold the fence past it.
    let first_batch = tokio::select! {
        biased;
        () = lifetime.token.cancelled() => return Err(lifetime.status(&data_path)),
        first_batch = snapshot.next() => first_batch,
    };
    let snapshot_schema = snapshot.schema();
    let snapshot: SendableRecordBatchStream = Box::pin(
        datafusion::physical_plan::stream::RecordBatchStreamAdapter::new(
            snapshot_schema,
            futures::stream::iter(first_batch).chain(snapshot),
        ),
    );
    let snapshot_position = SnapshotPosition {
        epoch: broadcaster.epoch().to_string(),
        sequence: snapshot_fence.sequence,
    };
    drop(snapshot_fence);

    Ok(do_exchange_response_stream(
        rx,
        BoundedSnapshot::new(snapshot, snapshot_admission, lifetime, data_path.clone()),
        snapshot_position,
        table_provider,
        data_path,
    ))
}

/// Where a subscription's snapshot stands in the producer's commits.
struct SnapshotPosition {
    epoch: String,
    /// The last commit the snapshot holds.
    sequence: u64,
}

/// A `DoExchange` snapshot's lifetime, as a query's: `runtime.query.timeout`
/// counts from the subscription, and the request's cancellation (the
/// subscriber disconnecting) ends it too. It bounds only the snapshot; the
/// live updates after it run no query.
struct SnapshotLifetime {
    token: CancellationToken,
    timeout: Option<Duration>,
    timed_out: Arc<AtomicBool>,
    timer: Option<tokio::task::JoinHandle<()>>,
}

impl SnapshotLifetime {
    fn start(context: &RequestContext) -> Self {
        let token = context.child_cancellation_token();
        let timeout = context.query_timeout();
        let timed_out = Arc::new(AtomicBool::new(false));
        let timer = timeout.map(|timeout| {
            let token = token.clone();
            let timed_out = Arc::clone(&timed_out);
            tokio::spawn(async move {
                tokio::select! {
                    biased;
                    () = token.cancelled() => {}
                    () = tokio::time::sleep(timeout) => {
                        // Marked before the cancel, so every observer of the
                        // cancelled token reports the timeout.
                        timed_out.store(true, Ordering::SeqCst);
                        token.cancel();
                    }
                }
            })
        });
        Self {
            token,
            timeout,
            timed_out,
            timer,
        }
    }

    /// A lifetime with no timeout, ended only by cancelling its token.
    #[cfg(test)]
    fn unbounded() -> Self {
        Self {
            token: CancellationToken::new(),
            timeout: None,
            timed_out: Arc::new(AtomicBool::new(false)),
            timer: None,
        }
    }

    /// Why the snapshot ended, once its token is cancelled.
    fn status(&self, dataset: &TableReference) -> Status {
        match self.timeout {
            Some(timeout) if self.timed_out.load(Ordering::SeqCst) => {
                Status::deadline_exceeded(format!(
                    "The DoExchange snapshot of dataset '{dataset}' exceeded the configured timeout of {timeout:?} and was cancelled. Increase 'runtime.query.timeout', or read the snapshot faster. See: https://spiceai.org/docs/reference/spicepod"
                ))
            }
            _ => Status::cancelled(format!(
                "The DoExchange snapshot of dataset '{dataset}' was cancelled"
            )),
        }
    }

    /// The snapshot is over: the timeout no longer applies.
    fn finish(&mut self) {
        if let Some(timer) = self.timer.take() {
            timer.abort();
        }
    }
}

impl Drop for SnapshotLifetime {
    fn drop(&mut self) {
        self.finish();
    }
}

/// The snapshot's stream and the query slot it holds.
type SnapshotSlot =
    Arc<tokio::sync::Mutex<Option<(SendableRecordBatchStream, Option<OwnedSemaphorePermit>)>>>;

/// A subscription's snapshot, bounded by its [`SnapshotLifetime`].
///
/// The snapshot's stream and query slot are held in a slot that a watcher
/// task empties as soon as the lifetime ends, also while nothing polls the
/// response: a subscriber that stops reading parks the response stream on
/// transport backpressure, and must not keep the plan, its memory or the
/// query slot past `runtime.query.timeout` by doing so. Both go back as soon
/// as the last batch is read, too.
struct BoundedSnapshot {
    slot: SnapshotSlot,
    schema: SchemaRef,
    lifetime: SnapshotLifetime,
    /// Wakes a poll waiting on the snapshot when the lifetime ends.
    on_cancel: Pin<Box<WaitForCancellationFutureOwned>>,
    dataset: TableReference,
    ended: bool,
    /// Dropped when the snapshot ends, which ends the watcher.
    watching: Option<tokio::sync::oneshot::Sender<()>>,
}

impl BoundedSnapshot {
    fn new(
        stream: SendableRecordBatchStream,
        admission: Option<OwnedSemaphorePermit>,
        lifetime: SnapshotLifetime,
        dataset: TableReference,
    ) -> Self {
        let schema = stream.schema();
        let slot: SnapshotSlot = Arc::new(tokio::sync::Mutex::new(Some((stream, admission))));
        let (watching, unwatched) = tokio::sync::oneshot::channel::<()>();
        let watched = Arc::downgrade(&slot);
        let watch_token = lifetime.token.clone();
        tokio::spawn(async move {
            tokio::select! {
                () = watch_token.cancelled() => {
                    if let Some(slot) = watched.upgrade() {
                        let snapshot = slot.lock().await.take();
                        drop(snapshot);
                    }
                }
                _ = unwatched => {}
            }
        });
        Self {
            slot,
            schema,
            on_cancel: Box::pin(lifetime.token.clone().cancelled_owned()),
            lifetime,
            dataset,
            ended: false,
            watching: Some(watching),
        }
    }

    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }

    /// Ends the snapshot: its stream and query slot go back, and its timeout
    /// stops. A locked slot means the watcher is releasing them.
    fn end(&mut self) {
        self.ended = true;
        self.watching = None;
        let snapshot = self.slot.try_lock().ok().and_then(|mut slot| slot.take());
        drop(snapshot);
        self.lifetime.finish();
    }

    /// Ends the snapshot with the reason its lifetime ended.
    fn cancelled(&mut self) -> Poll<Option<Result<RecordBatch, Status>>> {
        self.end();
        Poll::Ready(Some(Err(self.lifetime.status(&self.dataset))))
    }
}

impl futures::Stream for BoundedSnapshot {
    type Item = Result<RecordBatch, Status>;

    fn poll_next(
        self: Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();
        if this.ended {
            return Poll::Ready(None);
        }
        if this.lifetime.token.is_cancelled() {
            return this.cancelled();
        }
        // Only the watcher locks the slot from outside, once the lifetime has
        // ended: a locked or empty slot means the snapshot was released.
        let next = this.slot.try_lock().ok().and_then(|mut slot| {
            slot.as_mut()
                .map(|(stream, _admission)| stream.poll_next_unpin(cx))
        });
        let Some(next) = next else {
            return this.cancelled();
        };
        match next {
            Poll::Pending => {
                if std::future::Future::poll(this.on_cancel.as_mut(), cx).is_ready() {
                    return this.cancelled();
                }
                Poll::Pending
            }
            Poll::Ready(None) => {
                this.end();
                Poll::Ready(None)
            }
            Poll::Ready(Some(Err(source))) => {
                this.end();
                Poll::Ready(Some(Err(Status::internal(format!(
                    "Unable to stream initial snapshot: {source}"
                )))))
            }
            Poll::Ready(Some(Ok(batch))) => Poll::Ready(Some(Ok(batch))),
        }
    }
}

fn do_exchange_response_stream(
    mut rx: DataUpdateReceiver,
    mut initial_snapshot_stream: BoundedSnapshot,
    snapshot_position: SnapshotPosition,
    table_provider_stream: Arc<dyn TableProvider>,
    data_path_stream: TableReference,
) -> futures::stream::BoxStream<'static, Result<FlightData, Status>> {
    // The stream interleaves a fallible initial snapshot, broadcast updates, and IPC encoding without materializing the response.
    let response_stream = try_stream! {
        let mut encoder = ChangeFlightEncoder::default();
        enum InitialSnapshotEvent {
            DataUpdate(Result<SequencedDataUpdate, RecvError>),
            SnapshotBatch(Option<Result<RecordBatch, Status>>),
        }

        let snapshot_schema = initial_snapshot_stream.schema();
        let epoch = snapshot_position.epoch;

        let truncate_batch = truncate_change_batch(&snapshot_schema)?;
        let flights = encode_and_count(
            &mut encoder,
            &truncate_batch,
            Some(&StreamMetadata::begin(&epoch)),
        )?;
        for flight in flights {
            yield flight;
        }

        let mut pending_updates = PendingInitialSnapshotUpdates::default();

        loop {
            let event = tokio::select! {
                update = rx.recv_sequenced() => InitialSnapshotEvent::DataUpdate(update),
                batch = initial_snapshot_stream.next() => InitialSnapshotEvent::SnapshotBatch(batch),
            };

            match event {
                InitialSnapshotEvent::DataUpdate(Ok(data_update)) => {
                    if !pending_updates.push_back(data_update) {
                        tracing::warn!(
                            dataset = %data_path_stream,
                            max_pending_updates = MAX_PENDING_INITIAL_SNAPSHOT_UPDATES,
                            max_pending_batches = MAX_PENDING_INITIAL_SNAPSHOT_UPDATE_BATCHES,
                            max_pending_rows = MAX_PENDING_INITIAL_SNAPSHOT_UPDATE_ROWS,
                            max_pending_bytes = MAX_PENDING_INITIAL_SNAPSHOT_UPDATE_BYTES,
                            "DoExchange subscriber received too much buffered update data while streaming initial snapshot"
                        );
                        Err(Status::data_loss(format!(
                            "DoExchange subscriber missed data updates while receiving the initial snapshot for dataset {data_path_stream}; resubscribe and reconcile state"
                        )))?;
                    }
                }
                InitialSnapshotEvent::DataUpdate(Err(RecvError::Lagged(skipped_messages))) => {
                    pending_updates.clear();
                    tracing::warn!(
                        dataset = %data_path_stream,
                        skipped_messages,
                        "DoExchange subscriber lagged while streaming initial snapshot"
                    );
                    Err(Status::data_loss(format!(
                        "DoExchange subscriber missed {skipped_messages} update(s) while receiving the initial snapshot for dataset {data_path_stream}; resubscribe and reconcile state"
                    )))?;
                }
                InitialSnapshotEvent::DataUpdate(Err(RecvError::Closed)) => {
                    Err(Status::data_loss(format!(
                        "DoExchange subscriber update stream closed while receiving the initial snapshot for dataset {data_path_stream}; resubscribe and reconcile state"
                    )))?;
                }
                InitialSnapshotEvent::SnapshotBatch(Some(batch)) => {
                    let batch = batch?;
                    let change_batch = record_batch_to_change_batch(
                        &table_provider_stream,
                        &batch,
                    )?;
                    let flights = encode_and_count(&mut encoder, &change_batch, None)?;
                    for flight in flights {
                        yield flight;
                    }
                }
                InitialSnapshotEvent::SnapshotBatch(None) => break,
            }
        }
        // The snapshot is read, and its last read already gave its query slot
        // back: the stream waits on live updates, which run no query.
        drop(initial_snapshot_stream);

        // The snapshot is complete: mark its end with the last commit it holds.
        if let Some(flight) =
            encoder.marker(&StreamMetadata::end(&epoch, snapshot_position.sequence))
        {
            metrics::DO_EXCHANGE_DATA_UPDATES_SENT.add(1, &[]);
            yield flight;
        }

        while let Some(SequencedDataUpdate { sequence, update: data_update }) =
            pending_updates.pop_front()
        {
            if sequence <= snapshot_position.sequence {
                continue;
            }
            let metadata = StreamMetadata::update(&epoch, sequence);
            if data_update.update_type == UpdateType::Overwrite {
                let truncate_batch = truncate_change_batch(&data_update.schema)?;
                let flights = encode_and_count(&mut encoder, &truncate_batch, Some(&metadata))?;
                for flight in flights {
                    yield flight;
                }
            }

            for batch in &data_update.data {
                let batch = align_to_snapshot_schema(batch, &snapshot_schema);
                let change_batch = record_batch_to_change_batch(&table_provider_stream, &batch)?;
                let flights = encode_and_count(&mut encoder, &change_batch, Some(&metadata))?;
                for flight in flights {
                    yield flight;
                }
            }
        }

        loop {
            let (sequence, data_update) = match rx.recv_sequenced().await {
                Ok(SequencedDataUpdate { sequence, update }) => (sequence, update),
                Err(RecvError::Lagged(skipped_messages)) => {
                    Err(Status::data_loss(format!(
                        "DoExchange subscriber fell behind and missed {skipped_messages} update(s) for dataset {data_path_stream}; resubscribe and reconcile state"
                    )))?
                }
                Err(RecvError::Closed) => {
                    Err(Status::data_loss(format!(
                        "DoExchange subscriber update stream closed for dataset {data_path_stream}; resubscribe and reconcile state"
                    )))?
                }
            };
            if sequence <= snapshot_position.sequence {
                continue;
            }
            let metadata = StreamMetadata::update(&epoch, sequence);

            if data_update.update_type == UpdateType::Overwrite {
                let truncate_batch = truncate_change_batch(&data_update.schema)?;
                let flights = encode_and_count(&mut encoder, &truncate_batch, Some(&metadata))?;
                for flight in flights {
                    yield flight;
                }
            }

            for batch in &data_update.data {
                let batch = align_to_snapshot_schema(batch, &snapshot_schema);
                let change_batch = record_batch_to_change_batch(&table_provider_stream, &batch)?;
                let flights = encode_and_count(&mut encoder, &change_batch, Some(&metadata))?;
                for flight in flights {
                    yield flight;
                }
            }
        }
    };

    response_stream.boxed()
}

fn encode_and_count(
    encoder: &mut ChangeFlightEncoder,
    record_batch: &RecordBatch,
    metadata: Option<&StreamMetadata>,
) -> Result<Vec<FlightData>, Status> {
    let flights = encoder.encode_with_metadata(record_batch, metadata)?;
    metrics::DO_EXCHANGE_DATA_UPDATES_SENT.add(flights.len() as u64, &[]);
    Ok(flights)
}

/// Reads the whole of `table_provider` as the subscriber: in the session of the
/// request in scope, so the scan sees who is reading. Without it a caching
/// acceleration would read the subscriber as internal traffic and send it the
/// system cache namespace.
async fn initial_snapshot_stream(
    datafusion: &Arc<crate::datafusion::DataFusion>,
    table_provider: Arc<dyn TableProvider>,
) -> Result<SendableRecordBatchStream, Status> {
    let request_context = RequestContext::current(AsyncMarker::new().await);
    let session = request_session_state(datafusion, &request_context);
    let df = SessionContext::new_with_state(session)
        .read_table(table_provider)
        .map_err(|source| Status::internal(format!("Unable to read initial snapshot: {source}")))?;

    df.execute_stream().await.map_err(|source| {
        Status::internal(format!(
            "Unable to execute initial snapshot stream: {source}"
        ))
    })
}

fn record_batch_to_change_batch(
    table_provider: &Arc<dyn TableProvider>,
    batch: &RecordBatch,
) -> Result<RecordBatch, Status> {
    let schema = batch.schema();
    let row_count = batch.num_rows();
    let op_array = StringArray::from(vec!["r"; row_count]);
    let primary_keys = get_primary_keys_from_constraints(&schema, table_provider.constraints())?;
    let primary_keys_array = match primary_keys.as_ref() {
        Some(primary_keys) => get_primary_keys_array(primary_keys, row_count),
        // An empty key list per row, not a null one. Both mean "no keys", but
        // an older subscriber reads a batch of null lists as rows with
        // different keys and writes each row on its own.
        None => get_primary_keys_array(&[], row_count),
    };
    let data_array = StructArray::from(batch.clone());
    let change_schema = Arc::new(changes_schema(schema.as_ref()));

    RecordBatch::try_new(
        change_schema,
        vec![
            Arc::new(op_array),
            Arc::new(primary_keys_array),
            Arc::new(data_array),
        ],
    )
    .map_err(|source| {
        Status::internal(format!(
            "Unable to convert record batch into change event: {source}"
        ))
    })
}

/// `batch` in the schema the subscriber's initial snapshot used, when it can be
/// cast to it. A refresh publishes the rows it read from its source, whose
/// types the acceleration may store differently; a subscriber resolves its
/// schema from the first batch it receives, so later batches have to match it.
fn align_to_snapshot_schema(batch: &RecordBatch, snapshot_schema: &SchemaRef) -> RecordBatch {
    if batch.schema().fields() == snapshot_schema.fields() {
        return batch.clone();
    }
    match arrow_tools::record_batch::try_cast_to(batch.clone(), Arc::clone(snapshot_schema)) {
        Ok(aligned) => aligned,
        Err(error) => {
            tracing::debug!(
                "DoExchange data update does not cast to the initial snapshot schema, so it is sent as is: {error}"
            );
            batch.clone()
        }
    }
}

fn truncate_change_batch(schema: &SchemaRef) -> Result<RecordBatch, Status> {
    let change_schema = Arc::new(changes_schema(schema.as_ref()));
    let op_array = StringArray::from(vec!["t"]);
    let primary_keys_array =
        ListArray::new_null(Arc::new(Field::new("item", DataType::Utf8, false)), 1);
    let data_array = new_null_array(&DataType::Struct(schema.fields().clone()), 1);

    RecordBatch::try_new(
        change_schema,
        vec![Arc::new(op_array), Arc::new(primary_keys_array), data_array],
    )
    .map_err(|source| {
        Status::internal(format!(
            "Unable to create initial snapshot truncate event: {source}"
        ))
    })
}

fn get_primary_keys_from_constraints<'a>(
    schema: &'a SchemaRef,
    constraints: Option<&Constraints>,
) -> Result<Option<Vec<&'a str>>, Status> {
    let Some(primary_key_indices) = constraints.and_then(|constraints| {
        constraints.iter().find_map(|constraint| match constraint {
            Constraint::PrimaryKey(primary_key_indices) => Some(primary_key_indices.as_slice()),
            Constraint::Unique(_) => None,
        })
    }) else {
        return Ok(None);
    };

    let mut primary_keys = Vec::with_capacity(primary_key_indices.len());
    for primary_key_index in primary_key_indices {
        let Some(field) = schema.fields().get(*primary_key_index) else {
            return Err(Status::internal(format!(
                "Primary key index {primary_key_index} is not present in schema"
            )));
        };
        primary_keys.push(field.name().as_str());
    }

    Ok(Some(primary_keys))
}

fn get_primary_keys_array(primary_keys: &[&str], row_count: usize) -> ListArray {
    let mut list_builder = ListBuilder::new(StringBuilder::new()).with_field(Arc::new(Field::new(
        "item",
        DataType::Utf8,
        false,
    )));
    for _ in 0..row_count {
        for key in primary_keys {
            list_builder.values().append_value(key);
        }
        list_builder.append(true);
    }
    list_builder.finish()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::dataupdate::DataUpdate;
    use arrow::array::{Array, BooleanArray, Int32Array};
    use arrow::datatypes::{DataType, Field, Schema};

    fn test_schema() -> SchemaRef {
        Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]))
    }

    fn test_batch(values: Vec<i32>) -> RecordBatch {
        RecordBatch::try_new(test_schema(), vec![Arc::new(Int32Array::from(values))])
            .expect("test batch should be valid")
    }

    fn test_data_update(values: Vec<i32>, update_type: UpdateType) -> DataUpdate {
        let batch = test_batch(values);
        DataUpdate {
            schema: batch.schema(),
            data: vec![batch],
            update_type,
        }
    }

    fn sequenced(update: DataUpdate, sequence: u64) -> SequencedDataUpdate {
        SequencedDataUpdate { sequence, update }
    }

    /// A snapshot holding a query slot, whose stream never yields: a source
    /// that is still reading, or a response nothing polls.
    fn pending_snapshot(
        semaphore: &Arc<tokio::sync::Semaphore>,
        lifetime: SnapshotLifetime,
    ) -> BoundedSnapshot {
        let permit = Arc::clone(semaphore)
            .try_acquire_owned()
            .expect("the only query slot is free");
        let stream: SendableRecordBatchStream = Box::pin(
            datafusion::physical_plan::stream::RecordBatchStreamAdapter::new(
                test_schema(),
                futures::stream::pending::<datafusion::error::Result<RecordBatch>>(),
            ),
        );
        BoundedSnapshot::new(
            stream,
            Some(permit),
            lifetime,
            TableReference::bare("orders"),
        )
    }

    async fn wait_for_free_slot(semaphore: &tokio::sync::Semaphore) {
        tokio::time::timeout(Duration::from_secs(5), async {
            while semaphore.available_permits() == 0 {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("the snapshot's query slot is released");
    }

    /// A subscriber that disconnects gives the snapshot's query slot back
    /// although nothing polls the snapshot again.
    #[tokio::test]
    async fn cancelled_snapshot_releases_its_query_slot_without_a_poll() {
        let semaphore = Arc::new(tokio::sync::Semaphore::new(1));
        let lifetime = SnapshotLifetime::unbounded();
        let token = lifetime.token.clone();
        let mut snapshot = pending_snapshot(&semaphore, lifetime);
        assert_eq!(semaphore.available_permits(), 0);

        token.cancel();
        wait_for_free_slot(&semaphore).await;

        let status = snapshot
            .next()
            .await
            .expect("the snapshot reports why it ended")
            .expect_err("the snapshot was cancelled");
        assert_eq!(status.code(), tonic::Code::Cancelled);
        assert!(snapshot.next().await.is_none(), "the snapshot has ended");
    }

    /// `runtime.query.timeout` ends a snapshot that is not read in time and
    /// gives its query slot back without a poll, reporting the timeout.
    #[tokio::test]
    async fn timed_out_snapshot_releases_its_query_slot_without_a_poll() {
        let semaphore = Arc::new(tokio::sync::Semaphore::new(1));
        let context = runtime_request_context::RequestContextBuilder::new(
            runtime_request_context::Protocol::Flight,
        )
        .with_query_timeout(Some(Duration::from_millis(200)))
        .build();
        let mut snapshot = pending_snapshot(&semaphore, SnapshotLifetime::start(&context));
        assert_eq!(semaphore.available_permits(), 0);

        wait_for_free_slot(&semaphore).await;

        let status = snapshot
            .next()
            .await
            .expect("the snapshot reports why it ended")
            .expect_err("the snapshot timed out");
        assert_eq!(status.code(), tonic::Code::DeadlineExceeded);
        assert_eq!(
            status.message(),
            "The DoExchange snapshot of dataset 'orders' exceeded the configured timeout of 200ms and was cancelled. Increase 'runtime.query.timeout', or read the snapshot faster. See: https://spiceai.org/docs/reference/spicepod"
        );
        assert!(snapshot.next().await.is_none(), "the snapshot has ended");
    }

    /// A snapshot read to its end gives its query slot back at once, and its
    /// timeout no longer applies.
    #[tokio::test]
    async fn finished_snapshot_releases_its_query_slot() {
        let semaphore = Arc::new(tokio::sync::Semaphore::new(1));
        let permit = Arc::clone(&semaphore)
            .try_acquire_owned()
            .expect("the only query slot is free");
        let stream: SendableRecordBatchStream = Box::pin(
            datafusion::physical_plan::stream::RecordBatchStreamAdapter::new(
                test_schema(),
                futures::stream::iter(vec![Ok(test_batch(vec![1]))]),
            ),
        );
        let lifetime = SnapshotLifetime::unbounded();
        let token = lifetime.token.clone();
        let mut snapshot = BoundedSnapshot::new(
            stream,
            Some(permit),
            lifetime,
            TableReference::bare("orders"),
        );

        let batch = snapshot
            .next()
            .await
            .expect("the snapshot has a batch")
            .expect("the batch is read");
        assert_eq!(batch, test_batch(vec![1]));
        assert_eq!(semaphore.available_permits(), 0);
        assert!(snapshot.next().await.is_none(), "the snapshot has ended");
        assert_eq!(semaphore.available_permits(), 1);

        // Its lifetime ending later changes nothing.
        token.cancel();
        assert!(snapshot.next().await.is_none(), "the snapshot stays ended");
    }

    #[test]
    fn test_get_primary_keys_array_repeats_keys_for_each_row() {
        let primary_keys = get_primary_keys_array(&["tenant", "id"], 2);

        assert_eq!(primary_keys.len(), 2);
        assert_eq!(primary_keys.value_type(), DataType::Utf8);

        for row_index in 0..primary_keys.len() {
            let values = primary_keys.value(row_index);
            let values = values
                .as_any()
                .downcast_ref::<StringArray>()
                .expect("primary key list values should be strings");
            assert_eq!(values.len(), 2);
            assert_eq!(values.value(0), "tenant");
            assert_eq!(values.value(1), "id");
        }
    }

    /// A table without a primary key sends an empty key list per row, not a
    /// null one, so a subscriber writes a snapshot batch at once instead of one
    /// row at a time.
    #[test]
    fn test_keyless_change_batch_sends_empty_key_lists() {
        let table_provider: Arc<dyn TableProvider> = Arc::new(
            datafusion::datasource::MemTable::try_new(test_schema(), vec![vec![]])
                .expect("mem table should be created"),
        );
        let change_batch =
            record_batch_to_change_batch(&table_provider, &test_batch(vec![1, 2, 3]))
                .expect("change batch should be built");
        let keys = change_batch
            .column(1)
            .as_any()
            .downcast_ref::<ListArray>()
            .expect("primary keys should be a list");

        assert_eq!(keys.len(), 3);
        assert_eq!(keys.null_count(), 0, "no row has a null key list");
        assert!((0..keys.len()).all(|row| keys.value_length(row) == 0));
    }

    /// Rows a refresh publishes in its source's types go out in the types of
    /// the subscriber's initial snapshot.
    #[test]
    fn test_align_to_snapshot_schema_casts_published_rows() {
        let wide = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, true)]));
        let published = RecordBatch::try_new(
            Arc::clone(&wide),
            vec![Arc::new(arrow::array::Int64Array::from(vec![7, 8]))],
        )
        .expect("published batch should be valid");

        let aligned = align_to_snapshot_schema(&published, &test_schema());
        assert_eq!(aligned.schema().fields(), test_schema().fields());
        let ids = aligned
            .column(0)
            .as_any()
            .downcast_ref::<Int32Array>()
            .expect("aligned ids should be int32");
        assert_eq!(ids.values().to_vec(), vec![7, 8]);

        let unchanged = align_to_snapshot_schema(&test_batch(vec![1]), &test_schema());
        assert_eq!(unchanged.num_rows(), 1);
    }

    #[test]
    fn test_truncate_change_batch_emits_truncate_operation() {
        let batch = truncate_change_batch(&test_schema()).expect("truncate batch should be valid");
        let op_column = batch
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("op column should be a string array");

        assert_eq!(batch.num_rows(), 1);
        assert_eq!(op_column.value(0), "t");
    }

    #[test]
    fn test_pending_initial_snapshot_updates_preserves_order() {
        let mut pending_updates = PendingInitialSnapshotUpdates::default();
        assert!(
            pending_updates.push_back(sequenced(test_data_update(vec![1], UpdateType::Append), 1))
        );
        assert!(pending_updates.push_back(sequenced(
            test_data_update(vec![2], UpdateType::Overwrite),
            2
        )));

        let first_update = pending_updates
            .pop_front()
            .expect("first pending update should exist");
        let second_update = pending_updates
            .pop_front()
            .expect("second pending update should exist");

        assert_eq!(first_update.update.update_type, UpdateType::Append);
        assert_eq!(second_update.update.update_type, UpdateType::Overwrite);
        assert!(pending_updates.pop_front().is_none());
    }

    #[test]
    fn test_pending_initial_snapshot_updates_rejects_too_many_batches() {
        let batch = test_batch(vec![]);
        let update = DataUpdate {
            schema: batch.schema(),
            data: vec![batch; MAX_PENDING_INITIAL_SNAPSHOT_UPDATE_BATCHES + 1],
            update_type: UpdateType::Append,
        };
        let mut pending_updates = PendingInitialSnapshotUpdates::default();

        assert!(!pending_updates.push_back(sequenced(update, 1)));
        assert!(pending_updates.pop_front().is_none());
    }

    #[test]
    fn test_pending_initial_snapshot_updates_rejects_too_many_rows() {
        let batch = RecordBatch::try_new(
            test_schema(),
            vec![Arc::new(Int32Array::from(vec![
                0;
                MAX_PENDING_INITIAL_SNAPSHOT_UPDATE_ROWS
                    + 1
            ]))],
        )
        .expect("large test batch should be valid");
        let update = DataUpdate {
            schema: batch.schema(),
            data: vec![batch],
            update_type: UpdateType::Append,
        };
        let mut pending_updates = PendingInitialSnapshotUpdates::default();

        assert!(!pending_updates.push_back(sequenced(update, 1)));
        assert!(pending_updates.pop_front().is_none());
    }

    #[test]
    fn test_change_flight_encoder_resends_schema_when_schema_changes() {
        let mut encoder = ChangeFlightEncoder::default();
        let first_batch = test_batch(vec![1]);
        let second_batch = test_batch(vec![2]);
        let changed_schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("active", DataType::Boolean, false),
        ]));
        let changed_batch = RecordBatch::try_new(
            changed_schema,
            vec![
                Arc::new(Int32Array::from(vec![3])),
                Arc::new(BooleanArray::from(vec![true])),
            ],
        )
        .expect("changed schema batch should be valid");

        let first_flights = encoder
            .encode(&first_batch)
            .expect("first batch should encode");
        let second_flights = encoder
            .encode(&second_batch)
            .expect("same-schema batch should encode");
        let changed_flights = encoder
            .encode(&changed_batch)
            .expect("changed-schema batch should encode");

        assert_eq!(first_flights.len(), 2);
        assert_eq!(second_flights.len(), 1);
        assert_eq!(changed_flights.len(), 2);
    }

    #[tokio::test]
    async fn snapshot_releases_its_query_slot_on_completion_or_drop() {
        use super::super::append_stream::StreamMarker;
        use crate::{
            dataaccelerator::AcceleratorEngineRegistry, datafusion::builder::DataFusionBuilder,
            status::RuntimeStatus,
        };
        use datafusion::datasource::MemTable;
        use std::time::Duration;
        use tokio::runtime::Handle;

        let datafusion = Arc::new(
            DataFusionBuilder::new(
                RuntimeStatus::new(),
                Arc::new(AcceleratorEngineRegistry::new()),
                Handle::current(),
            )
            .max_concurrent_queries(Some(1))
            .build(),
        );
        let semaphore = datafusion
            .query_admission_semaphore()
            .expect("the runtime has one query slot");
        let busy_query = Arc::clone(&semaphore)
            .try_acquire_owned()
            .expect("a query occupies the only slot");
        let table_provider: Arc<dyn TableProvider> = Arc::new(
            MemTable::try_new(test_schema(), vec![vec![test_batch(vec![1])]])
                .expect("build a table for the snapshot"),
        );
        let data_path = TableReference::bare("orders");
        let broadcaster = crate::dataupdate::DataUpdateBroadcaster::new();
        let subscription = open_subscription(
            &broadcaster,
            &datafusion,
            Arc::clone(&table_provider),
            data_path.clone(),
        );
        tokio::pin!(subscription);
        assert!(futures::poll!(subscription.as_mut()).is_pending());
        drop(
            tokio::time::timeout(
                Duration::from_secs(5),
                broadcaster.subscribe_at_snapshot(&data_path),
            )
            .await
            .expect("the queued subscription leaves the snapshot fence available"),
        );

        drop(busy_query);
        let response = tokio::time::timeout(Duration::from_secs(5), subscription)
            .await
            .expect("the snapshot opens once the query releases its slot")
            .expect("open a subscription");
        assert_eq!(semaphore.available_permits(), 0);

        drop(response);
        assert_eq!(semaphore.available_permits(), 1);

        let mut response = tokio::time::timeout(
            Duration::from_secs(5),
            open_subscription(&broadcaster, &datafusion, table_provider, data_path),
        )
        .await
        .expect("a second subscription obtains the slot")
        .expect("open the second subscription");
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                assert_eq!(semaphore.available_permits(), 0);
                let message = response
                    .next()
                    .await
                    .expect("the subscription yields a snapshot message")
                    .expect("encode the snapshot message");
                if StreamMetadata::parse(&message.app_metadata)
                    .is_some_and(|metadata| metadata.marker == StreamMarker::End)
                {
                    return;
                }
            }
        })
        .await
        .expect("the subscription finishes its snapshot");
        assert_eq!(semaphore.available_permits(), 1);
        assert!(futures::poll!(response.next()).is_pending());
    }

    #[tokio::test]
    async fn test_do_exchange_response_stream_sends_snapshot_before_buffered_update() {
        use arrow_flight::{
            decode::{DecodedPayload, FlightDataDecoder},
            error::FlightError,
        };
        use datafusion::datasource::MemTable;
        use futures::TryStreamExt;
        use std::time::Duration;

        let runtime = crate::Runtime::builder().build().await;
        let datafusion = runtime.datafusion();
        let table_provider = Arc::new(
            MemTable::try_new(test_schema(), vec![vec![test_batch(vec![1])]])
                .expect("mem table should be created"),
        );
        let data_path = TableReference::bare("orders");
        let broadcaster = crate::dataupdate::DataUpdateBroadcaster::new();
        let (rx, fence) = broadcaster.subscribe_at_snapshot(&data_path).await;
        let snapshot = initial_snapshot_stream(&datafusion, Arc::clone(&table_provider) as _)
            .await
            .expect("snapshot stream");
        let position = SnapshotPosition {
            epoch: broadcaster.epoch().to_string(),
            sequence: fence.sequence,
        };
        drop(fence);
        let response_stream = do_exchange_response_stream(
            rx,
            BoundedSnapshot::new(
                snapshot,
                None,
                SnapshotLifetime::unbounded(),
                data_path.clone(),
            ),
            position,
            table_provider,
            data_path.clone(),
        )
        .map_err(|status| FlightError::Tonic(Box::new(status)));

        broadcaster
            .publish(&data_path, test_data_update(vec![2], UpdateType::Append))
            .await;

        let batches = tokio::time::timeout(Duration::from_secs(5), async {
            let mut decoder = FlightDataDecoder::new(response_stream);
            let mut batches = Vec::new();

            while batches.len() < 3 {
                let message = decoder
                    .try_next()
                    .await
                    .expect("flight data should decode")
                    .expect("stream should yield enough batches");
                if let DecodedPayload::RecordBatch(batch) = message.payload {
                    batches.push(batch);
                }
            }

            batches
        })
        .await
        .expect("snapshot and buffered update should be emitted");

        assert_eq!(change_op(&batches[0]), "t");
        assert_eq!(change_op(&batches[1]), "r");
        assert_eq!(change_data_id(&batches[1]), 1);
        assert_eq!(change_op(&batches[2]), "r");
        assert_eq!(change_data_id(&batches[2]), 2);
    }

    /// The truncate opening the snapshot carries `begin`, a schema message
    /// carrying `end` and the snapshot's sequence number follows the snapshot,
    /// and each later update carries its own sequence number.
    #[tokio::test]
    async fn test_do_exchange_response_stream_marks_snapshot_and_sequences_updates() {
        use super::super::append_stream::StreamMarker;
        use arrow_flight::{
            decode::{DecodedPayload, FlightDataDecoder},
            error::FlightError,
        };
        use datafusion::datasource::MemTable;
        use futures::TryStreamExt;
        use std::time::Duration;

        let runtime = crate::Runtime::builder().build().await;
        let datafusion = runtime.datafusion();
        let table_provider = Arc::new(
            MemTable::try_new(test_schema(), vec![vec![test_batch(vec![1])]])
                .expect("mem table should be created"),
        );
        let data_path = TableReference::bare("orders");
        let broadcaster = crate::dataupdate::DataUpdateBroadcaster::new();
        // One commit before the subscription: the snapshot holds it.
        let _earlier = broadcaster.subscribe(&data_path).await;
        broadcaster
            .publish(&data_path, test_data_update(vec![1], UpdateType::Append))
            .await;
        let (rx, fence) = broadcaster.subscribe_at_snapshot(&data_path).await;
        let snapshot = initial_snapshot_stream(&datafusion, Arc::clone(&table_provider) as _)
            .await
            .expect("snapshot stream");
        let position = SnapshotPosition {
            epoch: broadcaster.epoch().to_string(),
            sequence: fence.sequence,
        };
        drop(fence);
        let response_stream = do_exchange_response_stream(
            rx,
            BoundedSnapshot::new(
                snapshot,
                None,
                SnapshotLifetime::unbounded(),
                data_path.clone(),
            ),
            position,
            table_provider,
            data_path.clone(),
        )
        .map_err(|status| FlightError::Tonic(Box::new(status)));
        broadcaster
            .publish(&data_path, test_data_update(vec![2], UpdateType::Append))
            .await;

        let messages = tokio::time::timeout(Duration::from_secs(5), async {
            let mut decoder = FlightDataDecoder::new(response_stream);
            let mut messages = Vec::new();
            loop {
                let message = decoder
                    .try_next()
                    .await
                    .expect("flight data should decode")
                    .expect("stream should yield enough messages");
                let metadata = StreamMetadata::parse(&message.inner.app_metadata);
                let is_batch = matches!(message.payload, DecodedPayload::RecordBatch(_));
                let id = match &message.payload {
                    DecodedPayload::RecordBatch(batch) if change_op(batch) == "r" => {
                        Some(change_data_id(batch))
                    }
                    _ => None,
                };
                messages.push((is_batch, metadata, id));
                if id == Some(2) {
                    return messages;
                }
            }
        })
        .await
        .expect("snapshot, end marker and update should be emitted");

        let epoch = broadcaster.epoch().to_string();
        let marked: Vec<_> = messages
            .iter()
            .filter(|(_, metadata, _)| metadata.is_some())
            .collect();
        assert_eq!(marked.len(), 3, "{messages:?}");
        assert_eq!(marked[0].1, Some(StreamMetadata::begin(&epoch)));
        assert!(marked[0].0, "begin is on the truncate batch");
        assert_eq!(marked[1].1, Some(StreamMetadata::end(&epoch, 1)));
        assert!(!marked[1].0, "end is a schema message");
        let update = marked[2].1.as_ref().expect("update metadata");
        assert_eq!(update.marker, StreamMarker::Update);
        assert_eq!(update.sequence, Some(2));
        let snapshot_rows: Vec<_> = messages
            .iter()
            .filter_map(|(_, metadata, id)| metadata.is_none().then_some(*id).flatten())
            .collect();
        assert_eq!(snapshot_rows, vec![1], "the snapshot rows are unmarked");
    }

    fn change_op(batch: &RecordBatch) -> &str {
        batch
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("operation column should be strings")
            .value(0)
    }

    fn change_data_id(batch: &RecordBatch) -> i32 {
        let data = batch
            .column(2)
            .as_any()
            .downcast_ref::<arrow::array::StructArray>()
            .expect("data column should be a struct array");
        data.column_by_name("id")
            .expect("id field should exist")
            .as_any()
            .downcast_ref::<Int32Array>()
            .expect("id field should be int32")
            .value(0)
    }
}
