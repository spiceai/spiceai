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

use crate::Runtime;
use crate::auth::EndpointAuth;
use crate::datafusion::DataFusion;
use crate::datafusion::app_context_extension::AppContextExtension;
use crate::datafusion::error::{SpiceExternalError, find_datafusion_root};
use crate::datafusion::query::{self, QueryBuilder};
use crate::datafusion::sql_validator::{ReadOnlyCaller, validate_sql_query_read_only};
use crate::dataupdate::DataUpdateBroadcaster;
use crate::egress::EgressAccount;
use crate::opentelemetry::create_metrics_service;
use crate::opentelemetry_logs::create_logs_service;
use crate::opentelemetry_traces::create_traces_service;
use app::{App, spicepod::component::runtime::FlightIpcCompression};
use arrow::array::RecordBatch;
use arrow::datatypes::{DataType, Schema};
use arrow::error::ArrowError;
use arrow::ipc::writer::{DictionaryTracker, IpcDataGenerator, IpcWriteContext};
use arrow_flight::encode::FlightDataEncoderBuilder;
use arrow_flight::error::FlightError;
use arrow_flight::flight_service_server::FlightService;
use arrow_flight::{Action, ActionType, Criteria, IpcMessage, PollInfo, PutResult, SchemaResult};
use arrow_flight::{
    FlightData, FlightDescriptor, FlightInfo, HandshakeRequest, HandshakeResponse, SchemaAsIpc,
    Ticket, flight_service_server::FlightServiceServer,
};
use arrow_ipc::{CompressionType, writer::IpcWriteOptions};
use arrow_tools::ipc::{FLIGHT_TARGET_MESSAGE_BYTES, split_batch_for_flight};
use bytes::Bytes;
use cache::result::{
    CacheOutcome,
    query::{QueryResult, QueryResultSource, SendableCachedRawStream},
};
use datafusion::common::ParamValues;
use datafusion::error::DataFusionError;
use datafusion::execution::memory_pool::MemoryPool;
use datafusion::logical_expr::LogicalPlan;
use datafusion::sql::sqlparser::parser::ParserError;
use flight_client::Error as FlightClientError;
use futures::stream::{self, BoxStream, StreamExt};
use futures::{Stream, TryStreamExt};
use governor::{Quota, RateLimiter};
use metrics::track_flight_request;
use middleware::{FlightSessionLayer, RequestContextLayer, WriteRateLimitLayer};
use runtime_auth::{AuthRequestContext, FlightBasicAuth, layer::flight::BasicAuthLayer};
use runtime_request_context::{AsyncMarker, RequestContext};
use runtime_tls::TlsConfig;
use snafu::prelude::*;
use std::collections::VecDeque;
use std::future::Future;
use std::num::NonZeroU32;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::Poll;
use tokio::runtime::Handle;
use tokio::sync::mpsc;
use tokio::task::JoinHandle;
use tokio_stream::wrappers::ReceiverStream;
use tokio_util::sync::CancellationToken;
use tonic::transport::Server;
use tonic::{Request, Response, Status, Streaming};
use tracing::{Instrument, Span};

mod actions;
pub(crate) mod append_stream;
mod async_actions;
pub(crate) mod do_exchange;
mod do_get;
mod do_put;
mod flightsql;
mod get_flight_info;
mod get_schema;
mod handshake;
pub(crate) mod metrics;
pub mod middleware;
mod mtls;
pub mod server_timing;
mod session;
pub(crate) mod session_auth;
mod traced_ticket;
mod util;

pub use session::SessionStore;

/// Sentinel value in [`FlightData::app_metadata`] that marks a message as a
/// keepalive heartbeat. Write-through forwarding tasks send these periodically
/// to prevent the executor's `DoPut` idle timeout from firing on streams that
/// receive data in bursts with long idle gaps between them.
pub use runtime_cluster::flight_config::{
    ABANDON_APP_METADATA, KEEPALIVE_APP_METADATA, do_put_idle_timeout, keepalive,
};

pub struct Service {
    data_update_broadcaster: DataUpdateBroadcaster,
    basic_auth: Option<Arc<dyn FlightBasicAuth + Send + Sync>>,
    session_store: SessionStore,
}

impl Service {
    /// Creates a new Flight service using the shared data update broadcaster.
    #[must_use]
    pub fn new(
        basic_auth: Option<Arc<dyn FlightBasicAuth + Send + Sync>>,
        data_update_broadcaster: DataUpdateBroadcaster,
    ) -> Self {
        Self {
            data_update_broadcaster,
            basic_auth,
            session_store: SessionStore::new(),
        }
    }

    /// Returns a clone of the session store.
    #[must_use]
    pub fn session_store(&self) -> SessionStore {
        self.session_store.clone()
    }
}

/// The handler each RPC delegates to records its own `flight_requests` /
/// `flight_request_duration_ms` sample, so the sample carries a `command` label
/// and, where the response is a stream, spans the drain rather than the setup.
/// Starting a timer here as well would double every sample, so don't.
/// `list_flights` and `poll_flight_info` are the exceptions — they are
/// unimplemented, have no handler to delegate to, and record here.
#[tonic::async_trait]
impl FlightService for Service {
    type HandshakeStream = BoxStream<'static, Result<HandshakeResponse, Status>>;
    type ListFlightsStream = BoxStream<'static, Result<FlightInfo, Status>>;
    type DoGetStream = BoxStream<'static, Result<FlightData, Status>>;
    type DoPutStream = BoxStream<'static, Result<PutResult, Status>>;
    type DoActionStream = BoxStream<'static, Result<arrow_flight::Result, Status>>;
    type ListActionsStream = BoxStream<'static, Result<ActionType, Status>>;
    type DoExchangeStream = BoxStream<'static, Result<FlightData, Status>>;

    async fn handshake(
        &self,
        request: Request<Streaming<HandshakeRequest>>,
    ) -> Result<Response<Self::HandshakeStream>, Status> {
        let response = handshake::handle(
            request.metadata(),
            self.basic_auth.as_ref(),
            &self.session_store,
        )
        .await?;
        Ok(Self::wrap_response_stream_with_scope(response).await)
    }

    async fn list_flights(
        &self,
        _request: Request<Criteria>,
    ) -> Result<Response<Self::ListFlightsStream>, Status> {
        let _start = track_flight_request("list_flights", None).await;
        tracing::trace!("list_flights - unimplemented");
        Err(Status::unimplemented("Not yet implemented"))
    }

    async fn get_flight_info(
        &self,
        request: Request<FlightDescriptor>,
    ) -> Result<Response<FlightInfo>, Status> {
        Box::pin(get_flight_info::handle(request)).await
    }

    async fn poll_flight_info(
        &self,
        _request: Request<FlightDescriptor>,
    ) -> Result<Response<PollInfo>, Status> {
        let _start = track_flight_request("poll_flight_info", None).await;
        Err(Status::unimplemented("Not yet implemented"))
    }

    async fn get_schema(
        &self,
        request: Request<FlightDescriptor>,
    ) -> Result<Response<SchemaResult>, Status> {
        get_schema::handle(request).await
    }

    async fn do_get(
        &self,
        request: Request<Ticket>,
    ) -> Result<Response<Self::DoGetStream>, Status> {
        let response = Box::pin(do_get::handle(request)).await?;
        Ok(Self::wrap_response_stream_with_scope(response).await)
    }

    async fn do_put(
        &self,
        request: Request<Streaming<FlightData>>,
    ) -> Result<Response<Self::DoPutStream>, Status> {
        let response = do_put::handle(request).await?;
        Ok(Self::wrap_response_stream_with_scope(response).await)
    }

    async fn do_exchange(
        &self,
        request: Request<Streaming<FlightData>>,
    ) -> Result<Response<Self::DoExchangeStream>, Status> {
        let response = do_exchange::handle(self, request).await?;
        Ok(Self::wrap_response_stream_with_scope(response).await)
    }

    async fn do_action(
        &self,
        request: Request<Action>,
    ) -> Result<Response<Self::DoActionStream>, Status> {
        let response = Box::pin(actions::do_action(request)).await?;
        Ok(Self::wrap_response_stream_with_scope(response).await)
    }

    async fn list_actions(
        &self,
        _request: Request<arrow_flight::Empty>,
    ) -> Result<Response<Self::ListActionsStream>, Status> {
        let response = actions::list().await;
        Ok(Self::wrap_response_stream_with_scope(response).await)
    }
}

impl Service {
    async fn get_arrow_schema(
        datafusion: Arc<DataFusion>,
        sql: &str,
    ) -> Result<(Schema, Option<Schema>), Status> {
        Self::get_arrow_schema_with_params(datafusion, sql, None).await
    }

    /// Like [`Self::get_arrow_schema`], but binds `parameters` before deriving
    /// the schema so it matches what `do_get` streams for the same values.
    async fn get_arrow_schema_with_params(
        datafusion: Arc<DataFusion>,
        sql: &str,
        parameters: Option<datafusion::common::ParamValues>,
    ) -> Result<(Schema, Option<Schema>), Status> {
        let read_only = crate::auth::write_access::current_principal_requires_read_only().await;
        let query = QueryBuilder::new(sql, datafusion)
            .parameters(parameters)
            .read_only(read_only)
            .build();

        let (dataset_schema, parameter_schema) = query
            .get_schema()
            .await
            .map_err(|e| handle_datafusion_error(&e))?;

        // The logical plan may report Utf8View/BinaryView, but the physical
        // execution (with `expand_views_at_output = true`) will produce
        // LargeUtf8/LargeBinary.  Align the advertised schema so that
        // `get_flight_info` and `do_get` are consistent.
        let dataset_schema = arrow_tools::schema::expand_views_schema(&dataset_schema);

        Ok((dataset_schema, parameter_schema))
    }

    fn serialize_schema(schema: &Schema) -> Result<Bytes, Status> {
        let message: IpcMessage = SchemaAsIpc::new(schema, &IpcWriteOptions::default())
            .try_into()
            .map_err(to_tonic_err)?;
        let IpcMessage(schema_bytes) = message;

        Ok(schema_bytes)
    }

    /// Construct a stream of [`FlightData`] for a given sql statement.
    ///
    /// This function does not perform any read-only validation itself. Callers
    /// are responsible for gating access:
    /// - For read-only principals, callers must pre-validate the SQL via
    ///   [`check_read_only_sql`] and pass the resulting plan as `read_only_plan`.
    ///   The original `sql` is then used only for caching, tracing, and
    ///   observability.
    /// - When `read_only_plan` is `None`, `sql` is executed directly and may be a
    ///   DDL/DML statement. Only callers that have already determined the
    ///   request is allowed to execute write statements should use this path.
    async fn sql_to_flight_stream(
        datafusion: Arc<DataFusion>,
        sql: &str,
        parameters: Option<ParamValues>,
        read_only_plan: Option<LogicalPlan>,
    ) -> Result<(BoxStream<'static, Result<FlightData, Status>>, CacheOutcome), Status> {
        let query_builder = if let Some(plan) = read_only_plan {
            QueryBuilder::from_plan(plan, sql, Arc::clone(&datafusion))
        } else {
            QueryBuilder::new(sql, Arc::clone(&datafusion))
        };

        let query_result = query_builder
            .parameters(parameters)
            .build()
            .run()
            .await
            .map_err(handle_query_error)?;
        let context = RequestContext::current(AsyncMarker::new().await);
        let ipc_write_options = Self::ipc_write_options_for_context(&context)?;
        Ok(Self::query_result_to_flight_stream(
            query_result,
            ipc_write_options,
            datafusion.cpu_runtime().cloned(),
            &datafusion.ctx.runtime_env().memory_pool,
            context,
        ))
    }

    pub(crate) fn ipc_write_options_for_context(
        context: &RequestContext,
    ) -> Result<IpcWriteOptions, Status> {
        let ipc_compression = context
            .extension::<AppContextExtension>()
            .and_then(|app_ext| app_ext.app())
            .and_then(|app| {
                app.runtime
                    .flight
                    .as_ref()
                    .map(|flight| flight.ipc_compression)
            })
            .unwrap_or_default();

        Self::ipc_write_options(ipc_compression)
    }

    fn ipc_write_options(ipc_compression: FlightIpcCompression) -> Result<IpcWriteOptions, Status> {
        let compression = match ipc_compression {
            FlightIpcCompression::None => None,
            FlightIpcCompression::Lz4Frame => Some(CompressionType::LZ4_FRAME),
            FlightIpcCompression::Zstd => Some(CompressionType::ZSTD),
        };

        IpcWriteOptions::default()
            .try_with_compression(compression)
            .map_err(to_tonic_err)
    }

    fn query_result_to_flight_stream(
        query_result: QueryResult,
        ipc_write_options: IpcWriteOptions,
        cpu_runtime: Option<Handle>,
        memory_pool: &Arc<dyn MemoryPool>,
        request_context: Arc<RequestContext>,
    ) -> (BoxStream<'static, Result<FlightData, Status>>, CacheOutcome) {
        // Reuse the same options for all messages.
        let options = ipc_write_options;
        let cache_outcome = query_result.cache_outcome();
        let (raw_schema, data_stream) = match query_result.into_source() {
            QueryResultSource::CachedRaw { data, schema, .. } => {
                (schema, FlightBatchStream::Shared(data))
            }
            QueryResultSource::Stream { data, .. } => {
                (data.schema(), FlightBatchStream::Owned(data))
            }
        };

        let needs_view_cast = raw_schema
            .fields()
            .iter()
            .any(|field| matches!(field.data_type(), DataType::Utf8View | DataType::BinaryView));
        // Expand Utf8View → LargeUtf8 and BinaryView → LargeBinary so the
        // schema header matches what we advertise in GetFlightInfo and what
        // clients (e.g. ADBC) expect after seeing that advertisement.
        let schema = if needs_view_cast {
            Arc::new(arrow_tools::schema::expand_views_schema(&raw_schema))
        } else {
            raw_schema
        };

        // Pre-compute schema flight data once
        let mut dict_tracker = DictionaryTracker::new(true); // Set to true to handle dictionaries
        let compression_context = IpcWriteContext::default();
        let encoder = IpcDataGenerator::default();
        let data = IpcMessage(
            encoder
                .schema_to_bytes_with_dictionary_tracker(
                    schema.as_ref(),
                    &mut dict_tracker,
                    &options,
                )
                .ipc_message
                .into(),
        );
        let schema_flight_data = FlightData {
            data_header: data.0,
            ..Default::default()
        };

        // The schema is ready immediately. Batches are encoded as the Flight
        // response is polled so a ready result is never drained through `None`
        // at construction — that poll is what finishes query telemetry.
        // Charge the queued schema (and later each inline message) against the
        // query memory pool so the inline path is visible to
        // `runtime.query.memory_limit` the same way the encode-task path is.
        let account = EgressAccount::register(memory_pool, "flight_egress");
        account.reserve_now(flight_data_size(&schema_flight_data));
        let stream = InlineFlightStream {
            pending: VecDeque::from([Ok(schema_flight_data)]),
            data_stream: Some(data_stream),
            spawned: None,
            taken_bytes: 0,
            taken_batches: 0,
            account,
            encode: Some(FlightEncodeArgs {
                needs_view_cast,
                schema,
                encoder,
                dict_tracker,
                options,
                compression_context,
                cpu_runtime,
                request_context,
            }),
        };

        (stream.boxed(), cache_outcome)
    }

    async fn wrap_response_stream_with_scope<S>(
        response: Response<S>,
    ) -> Response<BoxStream<'static, S::Item>>
    where
        S: Stream + Send + 'static,
        S::Item: Send + 'static,
    {
        // Get request context once, avoid repeated lookups
        let request_context = RequestContext::current(AsyncMarker::new().await);
        let (metadata, stream, extensions) = response.into_parts();
        let scoped_stream = request_context.scope_stream(stream);
        Response::from_parts(metadata, scoped_stream.boxed(), extensions)
    }
}

/// Number of already-encoded `FlightData` messages buffered between the encode
/// task and the tonic response writer. Kept small so per-stream egress memory
/// stays bounded, while still letting the encode of batch N overlap the socket
/// write of batch N-1.
const FLIGHT_ENCODE_CHANNEL_CAPACITY: usize = 2;

/// How much Arrow data a Flight response encodes on the request's own task as
/// the client polls, instead of by an encode task. Small enough to encode —
/// even with `zstd` IPC compression — well within the time a task may run
/// without yielding.
const FLIGHT_INLINE_ENCODE_MAX_BYTES: usize = 16 * 1024;

/// Empty batches (especially with an empty schema) do not grow
/// [`FLIGHT_INLINE_ENCODE_MAX_BYTES`]. This batch-count cap is what stops an
/// unbounded ready stream from being encoded on the request runtime as it is
/// polled.
const FLIGHT_INLINE_ENCODE_MAX_BATCHES: usize = 16;

/// Whether inline Flight encoding should stop and fall back to the encode
/// task. Checked before each take so a stream that ends inside the budget is
/// still encoded inline as the response is consumed.
#[must_use]
fn inline_encode_budget_exhausted(taken_bytes: usize, taken_batches: usize) -> bool {
    taken_bytes > FLIGHT_INLINE_ENCODE_MAX_BYTES
        || taken_batches >= FLIGHT_INLINE_ENCODE_MAX_BATCHES
}

/// Encoder state and runtimes needed to continue a Flight response on the
/// encode task after the inline budget is exhausted.
struct FlightEncodeArgs {
    needs_view_cast: bool,
    schema: Arc<Schema>,
    encoder: IpcDataGenerator,
    dict_tracker: DictionaryTracker,
    options: IpcWriteOptions,
    compression_context: IpcWriteContext,
    cpu_runtime: Option<Handle>,
    request_context: Arc<RequestContext>,
}

enum ServedFlightBatch {
    Owned(RecordBatch),
    Shared(Arc<RecordBatch>),
}

impl ServedFlightBatch {
    fn as_record_batch(&self) -> &RecordBatch {
        match self {
            Self::Owned(batch) => batch,
            Self::Shared(batch) => batch,
        }
    }

    fn array_memory_size(&self) -> usize {
        self.as_record_batch().get_array_memory_size()
    }
}

enum FlightBatchStream {
    Owned(datafusion::execution::SendableRecordBatchStream),
    Shared(SendableCachedRawStream),
}

impl Stream for FlightBatchStream {
    type Item = Result<ServedFlightBatch, DataFusionError>;

    fn poll_next(
        self: Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> Poll<Option<Self::Item>> {
        match self.get_mut() {
            Self::Owned(stream) => Pin::new(stream)
                .poll_next(cx)
                .map(|item| item.map(|result| result.map(ServedFlightBatch::Owned))),
            Self::Shared(stream) => Pin::new(stream)
                .poll_next(cx)
                .map(|item| item.map(|result| result.map(ServedFlightBatch::Shared))),
        }
    }
}

/// Flight response that encodes ready batches on the request task as the
/// client polls, then hands any remainder to [`FlightEncodeStream`].
///
/// The record-batch stream is never polled through `None` until this stream
/// itself is polled: that is what keeps `finish_returned_output` on the
/// consume path. Queued `FlightData` (the schema at construction, then each
/// inline dictionary/batch) is charged against [`EgressAccount`] and released
/// when the message is handed to tonic — the same accounting as the spawned
/// encode path, including when this stream falls back to it.
struct InlineFlightStream {
    pending: VecDeque<Result<FlightData, Status>>,
    data_stream: Option<FlightBatchStream>,
    spawned: Option<FlightEncodeStream>,
    taken_bytes: usize,
    taken_batches: usize,
    account: Arc<EgressAccount>,
    encode: Option<FlightEncodeArgs>,
}

impl InlineFlightStream {
    fn queue_encoded(&mut self, flight_data: FlightData) {
        self.account.reserve_now(flight_data_size(&flight_data));
        self.pending.push_back(Ok(flight_data));
    }

    fn take_pending(&mut self) -> Option<Result<FlightData, Status>> {
        let message = self.pending.pop_front()?;
        if let Ok(flight_data) = &message {
            self.account.release(flight_data_size(flight_data));
        }
        Some(message)
    }

    fn spawn_remaining(&mut self, prepend: Option<ServedFlightBatch>) -> Result<(), Status> {
        let Some(data_stream) = self.data_stream.take() else {
            return Err(Status::internal(
                "Flight encode has no remaining record-batch stream to spawn",
            ));
        };
        let Some(args) = self.encode.take() else {
            return Err(Status::internal(
                "Flight encode has no encoder state to spawn",
            ));
        };
        let remaining = match prepend {
            Some(batch) => stream::once(std::future::ready(Ok(batch)))
                .chain(data_stream)
                .boxed(),
            None => data_stream.boxed(),
        };
        self.spawned = Some(spawn_flight_encode_stream(
            remaining,
            args,
            Arc::clone(&self.account),
        ));
        Ok(())
    }
}

impl Stream for InlineFlightStream {
    type Item = Result<FlightData, Status>;

    fn poll_next(
        self: Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();
        loop {
            if let Some(spawned) = this.spawned.as_mut() {
                return Pin::new(spawned).poll_next(cx);
            }
            if let Some(message) = this.take_pending() {
                return Poll::Ready(Some(message));
            }
            if inline_encode_budget_exhausted(this.taken_bytes, this.taken_batches) {
                if let Err(status) = this.spawn_remaining(None) {
                    return Poll::Ready(Some(Err(status)));
                }
                continue;
            }
            let Some(data_stream) = this.data_stream.as_mut() else {
                return Poll::Ready(None);
            };
            match Pin::new(data_stream).poll_next(cx) {
                Poll::Ready(Some(Ok(batch))) => {
                    this.taken_bytes += batch.array_memory_size();
                    this.taken_batches += 1;
                    if inline_encode_budget_exhausted(this.taken_bytes, this.taken_batches) {
                        if let Err(status) = this.spawn_remaining(Some(batch)) {
                            return Poll::Ready(Some(Err(status)));
                        }
                        continue;
                    }
                    let Some(args) = this.encode.as_mut() else {
                        this.data_stream = None;
                        return Poll::Ready(Some(Err(Status::internal(
                            "Flight encode has no encoder state for an inline batch",
                        ))));
                    };
                    match encode_flight_batch(
                        batch,
                        args.needs_view_cast,
                        &args.schema,
                        &args.encoder,
                        &mut args.dict_tracker,
                        &args.options,
                        &mut args.compression_context,
                    ) {
                        Ok(messages) => {
                            for message in messages {
                                this.queue_encoded(message);
                            }
                        }
                        Err(status) => {
                            // Drop the source so a later poll cannot encode the
                            // next batch after this error — the spawned path
                            // returns from the encode task for the same reason.
                            this.data_stream = None;
                            return Poll::Ready(Some(Err(status)));
                        }
                    }
                }
                Poll::Ready(Some(Err(e))) => {
                    this.data_stream = None;
                    return Poll::Ready(Some(Err(handle_datafusion_error(&find_datafusion_root(
                        e,
                    )))));
                }
                Poll::Ready(None) => {
                    this.data_stream = None;
                    return Poll::Ready(None);
                }
                // Only batches that are already there stay on the request task.
                // A pending source is the encode-task path: delayed compression
                // must not land on the I/O runtime.
                Poll::Pending => {
                    if let Err(status) = this.spawn_remaining(None) {
                        return Poll::Ready(Some(Err(status)));
                    }
                }
            }
        }
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        if let Some(spawned) = &self.spawned {
            return spawned.size_hint();
        }
        (self.pending.len(), None)
    }
}

/// Encode on the dedicated CPU runtime when one is configured, otherwise on
/// the current (IO) runtime — the fallback when
/// `runtime.params.dedicated_thread_pool=disabled`. Either way encoding runs
/// as a task feeding a small bounded channel: it never blocks the tonic
/// response writer inline, the channel back-pressures so egress memory stays
/// bounded (and a slow client stalls execution), and the encode of batch N
/// overlaps the socket write of batch N-1, reducing transfer time. With a
/// dedicated CPU runtime that overlap is free; on the shared IO-runtime
/// fallback the spawn costs one scheduling hop before the first byte.
fn spawn_flight_encode_stream(
    data_stream: BoxStream<'static, Result<ServedFlightBatch, DataFusionError>>,
    args: FlightEncodeArgs,
    account: Arc<EgressAccount>,
) -> FlightEncodeStream {
    let FlightEncodeArgs {
        needs_view_cast,
        schema,
        encoder,
        mut dict_tracker,
        options,
        mut compression_context,
        cpu_runtime,
        request_context,
    } = args;

    // Same `EgressAccount` as the inline encoder that handed this remainder
    // over, so schema/batch bytes already charged stay on one reservation
    // and messages this task queues are still visible to
    // `runtime.query.memory_limit`.
    let encode_runtime = cpu_runtime.unwrap_or_else(Handle::current);
    let (tx, rx) = mpsc::channel::<Result<FlightData, Status>>(FLIGHT_ENCODE_CHANNEL_CAPACITY);
    let span = Span::current();

    let encode_task = {
        let account = Arc::clone(&account);
        async move {
            let mut data_stream = data_stream.fuse();

            while let Some(batch_result) = data_stream.next().await {
                match batch_result {
                    Ok(batch) => match encode_flight_batch(
                        batch,
                        needs_view_cast,
                        &schema,
                        &encoder,
                        &mut dict_tracker,
                        &options,
                        &mut compression_context,
                    ) {
                        Ok(messages) => {
                            for message in messages {
                                account.reserve(flight_data_size(&message)).await;
                                if tx.send(Ok(message)).await.is_err() {
                                    return;
                                }
                            }
                        }
                        Err(status) => {
                            let _ = tx.send(Err(status)).await;
                            return;
                        }
                    },
                    Err(e) => {
                        let e = find_datafusion_root(e);
                        let _ = tx.send(Err(handle_datafusion_error(&e))).await;
                        return;
                    }
                }
            }
        }
    };

    let encode_handle = encode_runtime.spawn(request_context.scope(encode_task).instrument(span));

    FlightEncodeStream {
        receiver: ReceiverStream::new(rx),
        encode_handle: Some(encode_handle),
        account,
    }
}

/// Encode one served batch into its Flight dictionary + record-batch
/// messages, in send order, applying the `Utf8View`/`BinaryView` → `Large*`
/// cast when the advertised schema was expanded.
///
/// A batch over [`FLIGHT_TARGET_MESSAGE_BYTES`] is split into zero-copy row
/// slices first, each its own record-batch message, so one large batch (an
/// accelerator scan, a coalesced sort, an engine that returns its whole
/// result at once) never becomes a message over a client's gRPC receive
/// limit — 4 MiB by default in tonic, grpc-go and grpc-java.
///
/// [`ServedFlightBatch::Owned`] is moved into the cast so a non-cache Flight
/// query does not pay `RecordBatch::clone` before `cast_view_columns`.
/// [`ServedFlightBatch::Shared`] clones only when that cast is required.
fn encode_flight_batch(
    batch: ServedFlightBatch,
    needs_view_cast: bool,
    schema: &Arc<Schema>,
    encoder: &IpcDataGenerator,
    dict_tracker: &mut DictionaryTracker,
    options: &IpcWriteOptions,
    compression_context: &mut IpcWriteContext,
) -> Result<Vec<FlightData>, Status> {
    let cast;
    let batch = if needs_view_cast {
        let owned = match batch {
            ServedFlightBatch::Owned(batch) => batch,
            ServedFlightBatch::Shared(batch) => RecordBatch::clone(batch.as_ref()),
        };
        cast = arrow_tools::schema::cast_view_columns(owned, schema)
            .map_err(|e| Status::internal(e.to_string()))?;
        &cast
    } else {
        batch.as_record_batch()
    };

    // `RecordBatch::clone` is a handful of `Arc` bumps; the slices share the
    // batch's buffers.
    let slices = split_batch_for_flight(batch.clone(), FLIGHT_TARGET_MESSAGE_BYTES);
    let mut messages = Vec::with_capacity(slices.len());
    for slice in &slices {
        let (dicts, batch_data) = encoder
            .encode(slice, dict_tracker, options, compression_context)
            .map_err(|e| Status::internal(e.to_string()))?;
        messages.extend(dicts.into_iter().map(Into::into));
        messages.push(batch_data.into());
    }
    Ok(messages)
}

/// Heap/wire bytes a single [`FlightData`] message occupies while buffered for
/// send — used to charge egress against the query memory pool.
fn flight_data_size(flight_data: &FlightData) -> usize {
    flight_data.data_header.len() + flight_data.data_body.len() + flight_data.app_metadata.len()
}

/// Response stream for the Flight encode pipeline. Wraps the receiver of
/// already-encoded [`FlightData`] and owns the encode task's [`JoinHandle`] so
/// that:
///   1. buffered messages are drained first, then a panic — or an unexpected
///      cancellation (e.g. runtime shutdown) — of the encode task surfaces as a
///      stream error instead of a silent truncation (which would look like a
///      successful short result), and
///   2. dropping the response stream (client disconnect) aborts the encode task,
///      which in turn drops the upstream execution stream.
///
/// Uses the same join-handle-backed, drain-first approach as `RuntimeDriverStream`
/// (execution offload).
struct FlightEncodeStream {
    receiver: ReceiverStream<Result<FlightData, Status>>,
    encode_handle: Option<JoinHandle<()>>,
    /// Egress reservation shared with the encode task. The encode task reserves
    /// each message's bytes before it enters the channel; we release them here
    /// as each message is handed to tonic. Dropping this (client disconnect)
    /// frees any still-buffered bytes via the reservation's `Drop`.
    account: Arc<EgressAccount>,
}

impl Stream for FlightEncodeStream {
    type Item = Result<FlightData, Status>;

    fn poll_next(
        self: Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();

        // Drain already-encoded messages first, so a panic/cancellation surfaces
        // only after the client has received everything the encode task sent.
        if let Some(item) = std::task::ready!(Pin::new(&mut this.receiver).poll_next(cx)) {
            if let Ok(flight_data) = &item {
                // Message handed to tonic — release its egress reservation.
                this.account.release(flight_data_size(flight_data));
            }
            return Poll::Ready(Some(item));
        }

        // Channel closed: the encode task has ended. Surface a panic — or an
        // unexpected cancellation that we did not trigger via `Drop::abort` (e.g.
        // runtime shutdown) — as a stream error rather than a silent end-of-stream
        // that would look like a successful short result. While the channel is
        // closed but the handle has not resolved yet, `ready!` yields `Pending` so
        // a panic is still reported instead of ending silently.
        let Some(handle) = this.encode_handle.as_mut() else {
            return Poll::Ready(None);
        };
        let result = std::task::ready!(Future::poll(Pin::new(handle), cx));
        this.encode_handle = None;
        match result {
            Ok(()) => Poll::Ready(None),
            Err(err) if err.is_panic() => Poll::Ready(Some(Err(Status::internal(format!(
                "Flight encode task panicked: {err}"
            ))))),
            Err(_) => Poll::Ready(Some(Err(Status::internal(
                "Flight encode task was cancelled before completing",
            )))),
        }
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        self.receiver.size_hint()
    }
}

impl Drop for FlightEncodeStream {
    fn drop(&mut self) {
        if let Some(handle) = self.encode_handle.take()
            && !handle.is_finished()
        {
            handle.abort();
        }
    }
}

pub(crate) fn record_batches_to_flight_stream(
    record_batches: Vec<RecordBatch>,
) -> impl Stream<Item = Result<FlightData, Status>> {
    FlightDataEncoderBuilder::new()
        .build(stream::iter(record_batches.into_iter().map(Ok)))
        .map_err(to_tonic_err)
}

/// Streams a committed transaction's final result, holding its memory
/// reservation until the stream is dropped.
pub(crate) fn transaction_outcome_to_flight_stream(
    outcome: query::TransactionOutcome,
) -> impl Stream<Item = Result<FlightData, Status>> {
    let query::TransactionOutcome {
        result,
        reservation,
    } = outcome;
    let batches = result.map_or_default(|(batches, _)| batches);
    record_batches_to_flight_stream(batches).map(move |item| {
        let _held = &reservation;
        item
    })
}

/// Returns `true` when the request may only read: its principal lacks write permission
/// (`"write"` or `"read_write"` group), or it has none and
/// [`crate::cluster::peer::request_without_credentials_is_read_only`] says so. A request
/// without credentials has no principal unless it is the local operator, on a loopback-only
/// listener of a runtime without `runtime.auth` (see `runtime_auth::anonymous`).
pub(crate) fn is_auth_read_only(context: &RequestContext) -> bool {
    match context.auth_principal() {
        Some(principal) => !runtime_auth::principal_has_write_access(principal),
        None => crate::cluster::peer::request_without_credentials_is_read_only(context),
    }
}

/// Why `context` may not write, for a Flight call that changes data: `read_only_key` for a
/// principal without write access, or the refusal of a request without credentials that may
/// only read ([`crate::cluster::peer::request_without_credentials_is_read_only`]). `None` when
/// it may write.
pub(crate) fn write_access_refusal(
    context: &RequestContext,
    read_only_key: &str,
) -> Option<String> {
    match context.auth_principal() {
        Some(principal) if runtime_auth::principal_has_write_access(principal) => None,
        Some(_) => Some(read_only_key.to_string()),
        None if crate::cluster::peer::request_without_credentials_is_read_only(context) => {
            Some(runtime_auth::anonymous::write_route_refusal())
        }
        None => None,
    }
}

/// The refusal of a Flight write (a `DoPut` or a statement update) that arrives without
/// credentials and that the scheduler did not forward.
///
/// On an executor's Flight server it came from another cluster node, which the executor does
/// not take writes from: it is refused as unauthenticated. On any other listener it reached
/// Spice over the network or through a proxy, which a runtime without `runtime.auth` serves
/// read-only (`runtime.auth` refuses a request without credentials before it gets here).
pub(crate) fn write_without_credentials_refusal(context: &RequestContext) -> Status {
    if crate::cluster::peer::cluster_peer_role(context).is_some() {
        Status::unauthenticated(
            "Flight DoPut requires authentication.\nFor auth details, visit https://spiceai.org/docs/api/auth",
        )
    } else {
        Status::permission_denied(runtime_auth::anonymous::write_route_refusal())
    }
}

/// If the current principal is read-only, validates that `sql` does not contain
/// any write operations (DDL, DML, COPY, write-capable extensions) and returns
/// the parsed [`LogicalPlan`] with parameters bound so callers can reuse it
/// without re-parsing.
///
/// Unlike `QueryBuilder::read_only`, this check does NOT disable the results cache —
/// read-only principals still benefit from cached SELECT results.
///
/// If the `sql` is guaranteed to be a write-based, [`is_auth_read_only`] is more efficient.
///
/// Returns:
/// - `Ok(Some(plan))` — principal is read-only, SQL is safe (plan reusable, params bound)
/// - `Ok(None)`       — principal has write access; no plan was parsed
/// - `Err(_)`         — principal is read-only and SQL contains a write operation
pub(crate) async fn check_read_only_sql(
    context: &RequestContext,
    datafusion: &Arc<DataFusion>,
    sql: &str,
    parameters: Option<&datafusion::common::ParamValues>,
) -> Result<Option<LogicalPlan>, Status> {
    if !is_auth_read_only(context) {
        return Ok(None);
    }
    let session = datafusion.ctx.state();
    let (plan, _) = datafusion
        .create_logical_plan(&session, sql, parameters)
        .await
        .map_err(|e| Status::invalid_argument(format!("Failed to parse SQL: {e}")))?;
    // Bind parameters to the plan so the returned plan is fully resolved.
    let plan = if let Some(params) = parameters {
        plan.with_param_values(params.clone())
            .map_err(|e| Status::invalid_argument(format!("Failed to bind parameters: {e}")))?
    } else {
        plan
    };
    if let Err(e) = validate_sql_query_read_only(&plan, ReadOnlyCaller::of(context)) {
        return Err(Status::permission_denied(format!(
            "Write access denied. {e}"
        )));
    }
    Ok(Some(plan))
}

fn to_tonic_err<E>(e: E) -> Status
where
    E: std::fmt::Display + 'static,
{
    // Avoid cloning Status if already a Status
    if let Some(status) = (&e as &dyn std::any::Any).downcast_ref::<Status>() {
        // Create a new Status with the same code and message to avoid cloning the entire Status struct
        return Status::new(status.code(), status.message());
    }
    if let Some(FlightError::Tonic(status)) =
        (&e as &dyn std::any::Any).downcast_ref::<FlightError>()
    {
        return Status::new(status.code(), status.message());
    }
    Status::internal(format!("{e}"))
}

fn handle_query_error(e: query::Error) -> Status {
    if let query::Error::BindingParameters { source }
    | query::Error::UnableToExecuteQuery { source }
    | query::Error::UnableToCreateMemoryStream { source }
    | query::Error::UnableToCollectResults { source } = &e
        && let Some(changed) = runtime_datafusion::error::schema_changed_while_planning(source)
    {
        return Status::aborted(changed.to_string());
    }
    match e {
        query::Error::BindingParameters { source }
        | query::Error::UnableToExecuteQuery { source } => handle_datafusion_error(&source),
        query::Error::QueryCancelled { .. } => Status::cancelled(e.to_string()),
        query::Error::QueryTimedOut { .. } => Status::deadline_exceeded(e.to_string()),
        query::Error::NotCached => Status::failed_precondition(e.to_string()),
        _ => to_tonic_err(e),
    }
}

/// Map a shared-orchestrator [`TransactionError`](query::TransactionError) to the
/// gRPC `Status` the `FlightSQL` transaction path returns. A `Conflict` is a
/// retryable optimistic-concurrency loss (`Aborted`).
pub(crate) fn transaction_error_to_status(error: query::TransactionError) -> Status {
    use query::TransactionError;
    match error {
        TransactionError::Rejected(message) => Status::invalid_argument(message),
        TransactionError::Plan(e)
        | TransactionError::Stream(e)
        | TransactionError::ResultTooLarge(e) => handle_datafusion_error(&e),
        TransactionError::Query(e) => handle_query_error(e),
        TransactionError::Conflict { table } => Status::aborted(format!(
            "transaction write conflict on '{table}': a participant table changed since the transaction started; retry"
        )),
        TransactionError::Publish(message) => {
            Status::internal(format!("transaction publish failed: {message}"))
        }
    }
}

/// A failure caused by the query or by the values it computes is a client error;
/// `Internal` is kept for failures of the runtime itself.
pub(crate) fn handle_datafusion_error(e: &DataFusionError) -> Status {
    if query::is_cancellation_error(e) {
        return Status::cancelled(e.to_string());
    }
    if query::is_timeout_error(e) {
        return Status::deadline_exceeded(e.to_string());
    }
    // A table the query reads changed schema while it was planned: nothing ran, and the
    // query planned again can succeed, so a client retries on the code, as on another
    // optimistic-concurrency conflict.
    if let Some(changed) = runtime_datafusion::error::schema_changed_while_planning(e) {
        return Status::aborted(changed.to_string());
    }
    match e {
        DataFusionError::Plan(err_msg) | DataFusionError::Execution(err_msg) => {
            Status::invalid_argument(err_msg)
        }
        DataFusionError::SQL(sql_err, _) => match sql_err.as_ref() {
            ParserError::RecursionLimitExceeded => {
                Status::invalid_argument("Recursion limit exceeded")
            }
            ParserError::ParserError(err_msg) | ParserError::TokenizerError(err_msg) => {
                Status::invalid_argument(err_msg)
            }
        },
        DataFusionError::SchemaError(schema_err, _) => {
            Status::invalid_argument(format!("{schema_err}"))
        }
        // Data a connector refused as a compression bomb: the query is the client's to
        // change, so a client error, as `/v1/sql` answers it.
        DataFusionError::External(e)
            if data_components::refusal::is_compression_refusal(e.as_ref())
                || data_components::refusal::is_request_bound_refusal(e.as_ref()) =>
        {
            Status::invalid_argument(e.to_string())
        }
        DataFusionError::External(e) => {
            if let Some(e) = e.downcast_ref::<SpiceExternalError>() {
                match e {
                    SpiceExternalError::AccelerationNotReady { dataset_name } => {
                        // Pre-format message to avoid repeated allocation
                        Status::unavailable(format!(
                            "Acceleration not ready; loading initial data for {dataset_name}"
                        ))
                    }
                    SpiceExternalError::PartitionsUnavailable { message } => {
                        Status::unavailable(message)
                    }
                }
            } else if let Some(err) = e.downcast_ref::<FlightClientError>() {
                match err {
                    FlightClientError::ConnectionReset { source } => {
                        let mut error = Status::invalid_argument(source.to_string());
                        error.metadata_mut().insert("spiceai-retryable", 1.into());
                        error
                    }
                    _ => Status::internal(e.to_string()),
                }
            } else if let Some(err) = e.downcast_ref::<llms::embeddings::Error>() {
                match err {
                    llms::embeddings::Error::RateLimited { .. } => {
                        Status::unavailable(err.to_string())
                    }
                    _ => Status::internal(e.to_string()),
                }
            } else {
                Status::internal(e.to_string())
            }
        }
        DataFusionError::ResourcesExhausted(source) => Status::resource_exhausted(source),
        DataFusionError::Diagnostic(_, source) | DataFusionError::Context(_, source) => {
            handle_datafusion_error(source)
        }
        // `RepartitionExec` and joins share one input failure with every consuming
        // partition, so the wrapped error decides the status.
        DataFusionError::Shared(source) => handle_datafusion_error(source),
        DataFusionError::Collection(sources) => match sources.first() {
            Some(first_error) => handle_datafusion_error(first_error),
            None => {
                Status::internal("Several DataFusion errors occurred, but no details available")
            }
        },
        DataFusionError::NotImplemented(message) => {
            Status::invalid_argument(format!("Unsupported Query. {message}"))
        }
        DataFusionError::ArrowError(source, _) if is_query_arrow_error(source) => {
            Status::invalid_argument(source.to_string())
        }
        DataFusionError::Internal(_)
        | DataFusionError::ArrowError(..)
        | DataFusionError::IoError(_)
        | DataFusionError::ObjectStore(_)
        | DataFusionError::ParquetError(_)
        | DataFusionError::Substrait(_)
        | DataFusionError::Configuration(_)
        | DataFusionError::Ffi(_)
        | DataFusionError::ExecutionJoin(_) => Status::internal(e.to_string()),
    }
}

/// Whether a compute kernel rejected the values the query asked it to compute — a
/// cast the data cannot satisfy, a division by zero, an overflow, an unparsable
/// string — rather than failing on runtime state.
fn is_query_arrow_error(e: &ArrowError) -> bool {
    matches!(
        e,
        ArrowError::CastError(_)
            | ArrowError::DivideByZero
            | ArrowError::ArithmeticOverflow(_)
            | ArrowError::ParseError(_)
    )
}

#[derive(Debug, Snafu)]
pub enum Error {
    #[snafu(display("Unable to register parquet file: {source}"))]
    RegisterParquet {
        // `datafusion::Error` alone is over clippy's `result_large_err` limit.
        #[snafu(source(from(crate::datafusion::Error, Box::new)))]
        source: Box<crate::datafusion::Error>,
    },

    #[snafu(display("{source}"))]
    DataFusion {
        source: datafusion::error::DataFusionError,
    },

    #[snafu(display("Unable to start Flight server: {source}"))]
    UnableToStartFlightServer { source: tonic::transport::Error },

    #[snafu(display("Unable to configure TLS on the Flight server: {source}"))]
    UnableToConfigureTls { source: tonic::transport::Error },

    #[snafu(display("Unable to bind Flight TCP listener: {source}"))]
    UnableToBindFlightListener { source: std::io::Error },

    #[snafu(display("Unable to bind cluster TCP listener: {source}"))]
    UnableToBindClusterListener { source: std::io::Error },

    #[snafu(display(
        "Address {addr} is already in use by another process. Either stop the existing process or change the address: https://spiceai.org/docs/cli/reference/run"
    ))]
    AddressAlreadyInUse { addr: String },

    #[snafu(display(
        "The cluster scheduler is not initialized, preventing the flight service from starting."
    ))]
    ClusterSchedulerNotInitialized {},

    #[snafu(display(
        "The cluster executor is not initialized, preventing the flight service from starting."
    ))]
    ClusterExecutorNotInitialized {},

    #[snafu(display("Unable to start internal cluster server: {source}"))]
    UnableToStartClusterServer { source: tonic::transport::Error },

    #[snafu(display("The flight service has an insecure configuration: {message}"))]
    InsecureConfiguration { message: String },
}

type Result<T, E = Error> = std::result::Result<T, E>;

pub(crate) fn is_address_in_use_error(err: &tonic::transport::Error) -> bool {
    let mut source: Option<&dyn std::error::Error> = Some(err);
    while let Some(e) = source {
        if let Some(io_err) = e.downcast_ref::<std::io::Error>() {
            return io_err.kind() == std::io::ErrorKind::AddrInUse;
        }
        source = e.source();
    }
    false
}

/// Starts the Flight server.
///
/// # Errors
///
/// Returns an error if the server fails to bind to the specified address or if there are issues
/// with TLS setup.
///
/// # Panics
/// If running in clustered mode, will panic unless TLS is configured or user manually overrides
/// this safety check, as RPC will transmit sensitive information to executors.
pub async fn start(
    bind_address: std::net::SocketAddr,
    app: Option<Arc<App>>,
    rt: Arc<Runtime>,
    tls_config: Option<Arc<TlsConfig>>,
    endpoint_auth: EndpointAuth,
    rate_limits: Arc<RateLimits>,
    shutdown_signal: Option<CancellationToken>,
) -> Result<()> {
    if matches!(
        rt.df.cluster_config.effective_role(),
        Some(crate::config::ClusterRole::Executor)
    ) {
        return Err(Error::InsecureConfiguration {
            message:
                "Executor flight server must be started via cluster::start_executor_flight_server"
                    .to_string(),
        });
    }

    let service = Service::new(
        endpoint_auth.flight_basic_auth.as_ref().map(Arc::clone),
        rt.datafusion().data_update_broadcaster(),
    );
    let session_store = service.session_store.clone();

    let flight_message_size = app
        .as_ref()
        .and_then(|a| a.runtime.flight.clone())
        .and_then(|f| f.max_message_size_bytes().transpose())
        .transpose()
        .map_err(|e| Error::InsecureConfiguration {
            message: format!(
                "Failed to parse spicepod value 'runtime.flight.max_message_size': {e}"
            ),
        })?;

    let spice_flight_service = FlightServiceServer::new(service)
        .max_decoding_message_size(
            flight_message_size.unwrap_or(flight_client::MAX_DECODING_MESSAGE_SIZE),
        )
        .max_encoding_message_size(
            flight_message_size.unwrap_or(flight_client::MAX_ENCODING_MESSAGE_SIZE),
        );

    let server = configure_flight_server_transport(Server::builder());
    let auth_configured = endpoint_auth.flight_basic_auth.is_some();
    // Without `runtime.auth` and a required client certificate, a request may arrive without
    // credentials; this listener's bind address decides how it is served.
    let serves_anonymous_requests = !auth_configured
        && !tls_config.as_ref().is_some_and(|tls| {
            matches!(
                tls.client_auth,
                runtime_tls::ClientAuthEnforcement::Required
            )
        });
    let anonymous_access =
        (!auth_configured).then(|| runtime_auth::AnonymousAccess::of_listener(&bind_address));
    let session_aware_auth = session_auth::with_session_awareness(
        endpoint_auth.flight_basic_auth,
        session_store.clone(),
    );
    let identity_source = endpoint_auth.identity_source;
    let auth_layer = tower::ServiceBuilder::new()
        .layer(BasicAuthLayer::new(session_aware_auth))
        .into_inner();

    // Create the OpenTelemetry MetricsService, LogsService and TraceService. Pass a weak
    // runtime handle so ingest finds the datasets that store each signal, and can evolve an
    // accelerated metric table's schema in place when new dimensions arrive.
    let query_engine: Arc<dyn runtime_query_engine::query_engine::QueryEngine> = rt.datafusion();
    let otel_logs_service =
        create_logs_service(Arc::clone(&query_engine), Some(Arc::downgrade(&rt)));
    let otel_traces_service =
        create_traces_service(Arc::clone(&query_engine), Some(Arc::downgrade(&rt)));
    let otel_service = create_metrics_service(query_engine, Some(Arc::downgrade(&rt)));

    // Shared job executor slot (cluster scheduler only). The scheduler fills it after this
    // server starts, so the middleware resolves it per request instead of copying it here.
    let job_executor = rt.job_executor_handle();
    let flight_write_rate_limit_enabled = rt.flight_write_rate_limit_enabled();

    let mut server = server
        .layer(
            RequestContextLayer::new(rt.app(), rt.datafusion(), rt.secrets())
                .with_job_executor(job_executor),
        )
        // mTLS principal injection runs *after* RequestContextLayer
        // (which sets up the AuthRequestContext extension) and
        // *before* BasicAuthLayer (which short-circuits when a
        // principal is already present).
        .layer(mtls::MtlsLayer::new(identity_source))
        .layer(auth_layer)
        .layer(middleware::AnonymousAccessLayer::new(anonymous_access))
        .layer(FlightSessionLayer::new(
            rt.datafusion(),
            session_store,
            auth_configured,
        ))
        .layer(WriteRateLimitLayer::new(
            RateLimiter::direct(rate_limits.flight_write_limit),
            flight_write_rate_limit_enabled,
        ));

    let server = server
        .add_service(spice_flight_service)
        .add_service(otel_service)
        .add_service(otel_logs_service)
        .add_service(otel_traces_service);

    let serve_result = if let Some(ref tls_config) = tls_config {
        // TLS path: bind a TCP listener ourselves, run tokio-rustls per
        // connection so we can hot-swap the cert via the resolver, and feed
        // the resulting TlsStreams into tonic via serve_with_incoming. This
        // replaces the legacy `Server::tls_config(ServerTlsConfig::new()...)`
        // approach which baked the cert in once at startup.
        let listener = tokio::net::TcpListener::bind(bind_address)
            .await
            .map_err(|source| {
                if source.kind() == std::io::ErrorKind::AddrInUse {
                    Error::AddressAlreadyInUse {
                        addr: bind_address.to_string(),
                    }
                } else {
                    Error::UnableToBindFlightListener { source }
                }
            })?;
        // Bind succeeded; emit the started log + metric now so a failed
        // bind doesn't show up as a phantom "Flight listening" line.
        tracing::info!("Spice Runtime Flight listening on {bind_address}");
        if serves_anonymous_requests {
            crate::http_server::log_anonymous_access("Flight", &bind_address);
        }
        runtime_metrics::spiced_runtime::FLIGHT_SERVER_START.add(1, &[]);
        let incoming = runtime_tls::flight_incoming::tls_incoming(
            listener,
            Arc::clone(&tls_config.flight_server_config),
        );
        if let Some(token) = shutdown_signal {
            server
                .serve_with_incoming_shutdown(incoming, token.cancelled())
                .await
        } else {
            server.serve_with_incoming(incoming).await
        }
    } else if let Some(token) = shutdown_signal {
        // Plain (no-TLS) path: tonic binds internally so we can't gate
        // the log on a successful bind without a refactor; the
        // is_address_in_use_error mapping below still surfaces
        // bind-time failures to the caller.
        tracing::info!("Spice Runtime Flight listening on {bind_address}");
        if serves_anonymous_requests {
            crate::http_server::log_anonymous_access("Flight", &bind_address);
        }
        runtime_metrics::spiced_runtime::FLIGHT_SERVER_START.add(1, &[]);
        server
            .serve_with_shutdown(bind_address, token.cancelled())
            .await
    } else {
        tracing::info!("Spice Runtime Flight listening on {bind_address}");
        if serves_anonymous_requests {
            crate::http_server::log_anonymous_access("Flight", &bind_address);
        }
        runtime_metrics::spiced_runtime::FLIGHT_SERVER_START.add(1, &[]);
        server.serve(bind_address).await
    };

    serve_result.map_err(|e| {
        if is_address_in_use_error(&e) {
            return Error::AddressAlreadyInUse {
                addr: bind_address.to_string(),
            };
        }
        Error::UnableToStartFlightServer { source: e }
    })?;

    tracing::debug!("Spice Runtime Flight stopped");

    Ok(())
}

pub(crate) fn configure_flight_server_transport(server: Server) -> Server {
    server
        .initial_stream_window_size(flight_client::HTTP2_INITIAL_STREAM_WINDOW_SIZE)
        .initial_connection_window_size(flight_client::HTTP2_INITIAL_CONNECTION_WINDOW_SIZE)
}

pub struct RateLimits {
    pub flight_write_limit: Quota,
    /// Whether write rate limiting is enabled. When `false`, the rate limiter
    /// layer is still present but the check function always succeeds.
    flight_write_enabled: AtomicBool,
    /// Rate limit applied to the `/metrics` HTTP endpoint's scrapes of this
    /// instance. It is independent of the data-path write limit so that clients
    /// can still retrieve observability data even when their data requests are
    /// rate-limited.
    pub metrics_endpoint_limit: Quota,
    /// Rate limit applied to `/metrics?scope=cluster`, where each request fans
    /// out to the cluster's nodes.
    pub cluster_metrics_limit: Quota,
}

impl RateLimits {
    #[must_use]
    pub fn new() -> Self {
        RateLimits::default()
    }

    #[must_use]
    pub fn with_flight_write_limit(mut self, rate_limit: Quota) -> Self {
        self.flight_write_limit = rate_limit;
        self
    }

    #[must_use]
    pub fn with_flight_write_enabled(mut self, enabled: bool) -> Self {
        self.flight_write_enabled = AtomicBool::new(enabled);
        self
    }

    #[must_use]
    pub fn with_metrics_endpoint_limit(mut self, rate_limit: Quota) -> Self {
        self.metrics_endpoint_limit = rate_limit;
        self
    }

    #[must_use]
    pub fn flight_write_enabled(&self) -> bool {
        self.flight_write_enabled.load(Ordering::Acquire)
    }

    pub fn set_flight_write_enabled(&self, enabled: bool) {
        self.flight_write_enabled.store(enabled, Ordering::Release);
    }
}

impl Default for RateLimits {
    fn default() -> Self {
        Self {
            // Allow 100 Flight DoPut requests every 60 seconds by default
            flight_write_limit: Quota::per_minute(
                NonZeroU32::new(100).unwrap_or_else(|| unreachable!("100 is always non-zero")),
            ),
            flight_write_enabled: AtomicBool::new(true),
            // Allow 1,200 /metrics HTTP requests every 60 seconds by default, in
            // bursts of at most 100
            metrics_endpoint_limit: Quota::per_minute(
                NonZeroU32::new(1_200).unwrap_or_else(|| unreachable!("1,200 is always non-zero")),
            )
            .allow_burst(
                NonZeroU32::new(100).unwrap_or_else(|| unreachable!("100 is always non-zero")),
            ),
            // Allow 100 /metrics?scope=cluster HTTP requests every 60 seconds by default
            cluster_metrics_limit: Quota::per_minute(
                NonZeroU32::new(100).unwrap_or_else(|| unreachable!("100 is always non-zero")),
            ),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::{
        Array, ArrayRef, DictionaryArray, Int64Array, StringArray, StringViewArray, StructArray,
    };
    use arrow::datatypes::{Field, Fields, Int32Type, SchemaRef};
    use cache::result::CacheStatus;
    use datafusion::execution::SendableRecordBatchStream;
    use datafusion::execution::memory_pool::UnboundedMemoryPool;
    use datafusion::physical_plan::RecordBatchStream;
    use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
    use futures::FutureExt;
    use runtime_request_context::Protocol;

    /// Data refused as a compression bomb is a client error with the refusal's own
    /// message, however it was wrapped; text alone does not make an error one.
    #[test]
    fn a_compression_refusal_is_a_client_error_by_its_type() {
        let refusal = http_body_limit::Error::CompressionRatio {
            codec: http_body_limit::Codec::Gzip,
            input: http_body_limit::Input::File,
            decoded: 67_200_000,
            received: 33_600,
        };
        let typed =
            http_body_limit::CompressionRefusal::new("a reworded refusal".to_string(), &refusal)
                .expect("a compression refusal");
        let error = DataFusionError::Context(
            "scan".to_string(),
            Box::new(DataFusionError::External(Box::new(typed))),
        );
        let status = handle_datafusion_error(&error);
        assert_eq!(status.code(), tonic::Code::InvalidArgument);
        assert_eq!(status.message(), "a reworded refusal");

        let text_only = DataFusionError::External(Box::new(std::io::Error::other(
            "the response was refused as a compression bomb",
        )));
        assert_eq!(
            handle_datafusion_error(&text_only).code(),
            tonic::Code::Internal
        );
    }

    /// A query over an HTTP dataset's request bound is a client error with the
    /// refusal's own message, however it was wrapped; text alone does not make an
    /// error one.
    #[test]
    fn a_request_bound_refusal_is_a_client_error_by_its_type() {
        let error = DataFusionError::Context(
            "scan".to_string(),
            Box::new(DataFusionError::External(Box::new(
                data_components::http::provider::Error::TooManyRequests {
                    message: "a reworded request-bound refusal".to_string(),
                },
            ))),
        );
        let status = handle_datafusion_error(&error);
        assert_eq!(status.code(), tonic::Code::InvalidArgument);
        assert_eq!(status.message(), "a reworded request-bound refusal");

        let text_only = DataFusionError::External(Box::new(std::io::Error::other(
            "set `max_request_partitions` on the dataset",
        )));
        assert_eq!(
            handle_datafusion_error(&text_only).code(),
            tonic::Code::Internal
        );
    }

    /// The messages a Flight response sent, and the failure that ended it, if any.
    type Sent = (Vec<FlightData>, Option<(tonic::Code, String)>);

    /// The response for `items`, with every batch ready when asked for, or each one
    /// having to be waited for.
    fn respond(
        schema: &SchemaRef,
        items: Vec<Result<RecordBatch, DataFusionError>>,
        ready: bool,
    ) -> BoxStream<'static, Result<FlightData, Status>> {
        let items = stream::iter(items);
        let data: SendableRecordBatchStream = if ready {
            Box::pin(RecordBatchStreamAdapter::new(Arc::clone(schema), items))
        } else {
            Box::pin(RecordBatchStreamAdapter::new(
                Arc::clone(schema),
                items.then(|item| async move {
                    tokio::task::yield_now().await;
                    item
                }),
            ))
        };
        let pool: Arc<dyn MemoryPool> = Arc::new(UnboundedMemoryPool::default());
        let (response, _) = Service::query_result_to_flight_stream(
            QueryResult::new(data, CacheStatus::CacheHit),
            IpcWriteOptions::default(),
            None,
            &pool,
            Arc::new(RequestContext::builder(Protocol::FlightSQL).build()),
        );
        response
    }

    /// Same as [`respond`], but the batches arrive as a Raw cache hit.
    fn respond_cached_raw(
        schema: &SchemaRef,
        batches: Vec<RecordBatch>,
    ) -> BoxStream<'static, Result<FlightData, Status>> {
        use cache::result::query::wrap_raw_batches;

        let pool: Arc<dyn MemoryPool> = Arc::new(UnboundedMemoryPool::default());
        let (response, _) = Service::query_result_to_flight_stream(
            QueryResult::from_cached_raw(
                wrap_raw_batches(batches),
                Arc::clone(schema),
                CacheStatus::CacheHit,
            ),
            IpcWriteOptions::default(),
            None,
            &pool,
            Arc::new(RequestContext::builder(Protocol::FlightSQL).build()),
        );
        response
    }

    async fn sent(mut response: BoxStream<'static, Result<FlightData, Status>>) -> Sent {
        let mut messages = Vec::new();
        while let Some(item) = response.next().await {
            match item {
                Ok(message) => messages.push(message),
                Err(status) => {
                    return (
                        messages,
                        Some((status.code(), status.message().to_string())),
                    );
                }
            }
        }
        (messages, None)
    }

    fn batch(schema: &SchemaRef, columns: Vec<ArrayRef>) -> RecordBatch {
        RecordBatch::try_new(Arc::clone(schema), columns).expect("record batch")
    }

    /// One batch whose single message would be over a gRPC client's default 4 MiB
    /// receive limit — the ~7.6 MB message an accelerated `SELECT *` sent — must go
    /// out as several messages under it, on the inline, encode-task and cached-raw
    /// paths alike, with every row arriving in order.
    #[tokio::test]
    async fn a_large_batch_is_sent_as_messages_under_the_client_receive_limit() {
        const CLIENT_DEFAULT_DECODE_LIMIT: usize = 4 * 1024 * 1024;
        let schema: SchemaRef = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("js", DataType::Utf8View, false),
        ]));
        let rows = 32_768_i64;
        let pad = "x".repeat(231);
        let ids: Vec<i64> = (0..rows).collect();
        let large = batch(
            &schema,
            vec![
                Arc::new(Int64Array::from(ids.clone())) as ArrayRef,
                Arc::new(StringViewArray::from_iter_values(
                    ids.iter().map(|i| format!("{i:09}{pad}")),
                )) as ArrayRef,
            ],
        );
        assert!(large.get_array_memory_size() > CLIENT_DEFAULT_DECODE_LIMIT);

        for (path, response) in [
            ("inline", respond(&schema, vec![Ok(large.clone())], true)),
            (
                "encode task",
                respond(&schema, vec![Ok(large.clone())], false),
            ),
            (
                "cached raw",
                respond_cached_raw(&schema, vec![large.clone()]),
            ),
        ] {
            let (messages, failure) = sent(response).await;
            assert_eq!(failure, None, "{path}");
            for message in &messages {
                let bytes = message.data_header.len() + message.data_body.len();
                assert!(
                    bytes <= CLIENT_DEFAULT_DECODE_LIMIT,
                    "{path}: a {bytes}-byte message exceeds the client limit"
                );
            }
            let decoded =
                arrow_flight::utils::flight_data_to_batches(&messages).expect("decode messages");
            assert!(decoded.len() > 1, "{path}: the batch was not split");
            let decoded_ids: Vec<i64> = decoded
                .iter()
                .flat_map(|b| {
                    b.column(0)
                        .as_any()
                        .downcast_ref::<Int64Array>()
                        .expect("id column")
                        .values()
                        .to_vec()
                })
                .collect();
            assert_eq!(decoded_ids, ids, "{path}");
            let last = decoded.last().expect("a batch");
            let js = arrow::compute::cast(last.column(1), &DataType::Utf8).expect("cast js");
            let js = js
                .as_any()
                .downcast_ref::<StringArray>()
                .expect("js column");
            assert_eq!(
                js.value(js.len() - 1),
                format!("{:09}{pad}", rows - 1),
                "{path}"
            );
        }
    }

    /// A result encoded on the request's task must send exactly the messages the
    /// encode task sends for it: the schema, dictionaries, batches, and the failure
    /// that ends it.
    #[tokio::test]
    async fn a_ready_result_sends_what_the_encode_task_sends() {
        let plain: SchemaRef = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, true),
            Field::new("name", DataType::Utf8, true),
        ]));
        let views: SchemaRef = Arc::new(Schema::new(vec![Field::new(
            "name",
            DataType::Utf8View,
            true,
        )]));
        let dictionary: SchemaRef = Arc::new(Schema::new(vec![Field::new(
            "vendor",
            DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8)),
            true,
        )]));
        let rows = |ids: Vec<Option<i64>>, names: Vec<Option<&str>>| {
            batch(
                &plain,
                vec![
                    Arc::new(Int64Array::from(ids)) as ArrayRef,
                    Arc::new(StringArray::from(names)) as ArrayRef,
                ],
            )
        };
        let ids: Vec<Option<i64>> = (0..5_000).map(Some).collect();
        let names = vec![Some("a name long enough to pass the inline budget"); ids.len()];
        let large = rows(ids, names);

        let cases: Vec<(&str, &SchemaRef, Vec<RecordBatch>, bool)> = vec![
            (
                "several batches, one empty, with NULLs",
                &plain,
                vec![
                    rows(vec![Some(1), None], vec![Some("a"), None]),
                    rows(vec![], vec![]),
                    rows(vec![Some(3)], vec![Some("c")]),
                ],
                false,
            ),
            ("an empty result", &plain, vec![], false),
            (
                "view columns cast to the advertised types",
                &views,
                vec![batch(
                    &views,
                    vec![Arc::new(StringViewArray::from(vec![
                        Some("x"),
                        None,
                        Some("a string longer than twelve bytes"),
                    ])) as ArrayRef],
                )],
                false,
            ),
            (
                "a dictionary column",
                &dictionary,
                vec![batch(
                    &dictionary,
                    vec![Arc::new(DictionaryArray::<Int32Type>::from_iter([
                        Some("alpha"),
                        None,
                        Some("alpha"),
                        Some("bravo"),
                    ])) as ArrayRef],
                )],
                false,
            ),
            (
                "a result larger than the inline budget",
                &plain,
                vec![rows(vec![Some(1)], vec![Some("a")]), large.clone(), large],
                false,
            ),
            (
                "a failure after the first batch",
                &plain,
                vec![rows(vec![Some(1)], vec![Some("a")])],
                true,
            ),
        ];

        for (case, schema, batches, fails) in cases {
            let items = || {
                let mut items: Vec<Result<RecordBatch, DataFusionError>> =
                    batches.iter().cloned().map(Ok).collect();
                if fails {
                    items.push(Err(DataFusionError::Execution(
                        "the source failed".to_string(),
                    )));
                }
                items
            };
            let inline = sent(respond(schema, items(), true)).await;
            let spawned = sent(respond(schema, items(), false)).await;
            assert!(!inline.0.is_empty(), "{case}: the schema is always sent");
            assert_eq!(inline, spawned, "{case}");
        }
    }

    /// Events a Flight stream produced, including one extra poll after the first
    /// error so a leak of later `FlightData` is visible.
    async fn events_including_poll_after_error(
        mut response: BoxStream<'static, Result<FlightData, Status>>,
    ) -> Vec<String> {
        let mut events = Vec::new();
        while let Some(item) = response.next().await {
            match item {
                Ok(_) => events.push("Ok(FlightData)".to_string()),
                Err(status) => {
                    events.push(format!("Err({:?})", status.code()));
                    match response.next().await {
                        Some(Ok(_)) => events.push("Ok(FlightData)".to_string()),
                        Some(Err(status)) => events.push(format!("Err({:?})", status.code())),
                        None => {}
                    }
                    break;
                }
            }
        }
        events
    }

    /// An inline `encode_flight_batch` failure must end the response. Returning
    /// `Err` without dropping `data_stream` lets a later poll encode the next
    /// batch; the spawned path already stops after sending the error.
    #[tokio::test]
    async fn an_inline_encode_failure_ends_the_response() {
        let views: SchemaRef = Arc::new(Schema::new(vec![Field::new(
            "name",
            DataType::Utf8View,
            true,
        )]));
        // A struct cannot be cast to LargeUtf8. Int64 can (Arrow stringifies
        // it), so that mismatch would encode successfully and never hit the
        // error arm this test is guarding.
        let nested_fields = Fields::from(vec![Field::new("x", DataType::Int64, true)]);
        let nested: SchemaRef = Arc::new(Schema::new(vec![Field::new(
            "name",
            DataType::Struct(nested_fields.clone()),
            true,
        )]));
        let view_batch = || {
            batch(
                &views,
                vec![Arc::new(StringViewArray::from(vec![Some("ok")])) as ArrayRef],
            )
        };
        let nested_batch = batch(
            &nested,
            vec![Arc::new(StructArray::new(
                nested_fields,
                vec![Arc::new(Int64Array::from(vec![Some(1)])) as ArrayRef],
                None,
            )) as ArrayRef],
        );
        // Stream schema is Utf8View so the encoder casts to LargeUtf8. The
        // struct batch cannot be cast, so `encode_flight_batch` returns
        // INTERNAL. A following Utf8View batch is what a later poll would leak.
        let items = || vec![Ok(view_batch()), Ok(nested_batch.clone()), Ok(view_batch())];
        let inline = events_including_poll_after_error(respond(&views, items(), true)).await;
        let spawned = events_including_poll_after_error(respond(&views, items(), false)).await;

        assert!(
            inline.iter().any(|event| event.starts_with("Err(")),
            "the un-castable batch must fail encoding: {inline:?}"
        );
        assert_eq!(
            inline, spawned,
            "inline and spawned must both stop after the encode error"
        );
        let error_at = inline
            .iter()
            .position(|event| event.starts_with("Err("))
            .expect("the un-castable batch must fail encoding");
        assert!(
            inline[error_at + 1..]
                .iter()
                .all(|event| event.starts_with("Err(")),
            "a later poll must not send FlightData after the encode error: {inline:?}"
        );
    }

    /// A small result whose batches are all there is sent without waiting on any
    /// other task.
    #[tokio::test]
    async fn a_small_ready_result_is_sent_without_another_task() {
        let schema: SchemaRef =
            Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, true)]));
        let items = vec![Ok(batch(
            &schema,
            vec![Arc::new(Int64Array::from(vec![Some(1), Some(2)])) as ArrayRef],
        ))];
        let mut response = respond(&schema, items, true);

        // On this single-threaded runtime, a spawned encode task cannot have run yet.
        let mut messages = Vec::new();
        while let Some(Some(message)) = response.next().now_or_never() {
            messages.push(message.expect("a message"));
        }
        assert_eq!(
            messages.len(),
            2,
            "the schema and the one batch must both be sent without waiting"
        );
        assert!(
            response
                .next()
                .now_or_never()
                .is_some_and(|end| end.is_none()),
            "the response must end without waiting"
        );
    }

    /// A result whose first batch is not ready must not keep encoding on the
    /// request task. After the schema, the remainder goes to the encode task,
    /// which cannot have run yet on this current-thread runtime.
    #[tokio::test]
    async fn a_not_ready_result_is_handed_to_the_encode_task() {
        let schema: SchemaRef =
            Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, true)]));
        let items = vec![Ok(batch(
            &schema,
            vec![Arc::new(Int64Array::from(vec![Some(1)])) as ArrayRef],
        ))];
        let mut response = respond(&schema, items, false);

        let schema_message = response
            .next()
            .now_or_never()
            .expect("schema is ready")
            .expect("schema is a message")
            .expect("schema encodes");
        let _ = schema_message;
        assert!(
            response.next().now_or_never().is_none(),
            "a pending batch must spawn the encode task, so no further message is ready on this current-thread runtime"
        );
    }

    /// Empty batches do not grow the byte budget. The batch-count cap must
    /// therefore stop encoding them on the request task and hand the rest to
    /// the encode task. Immediate messages are only the schema plus at most
    /// the batch cap — never the whole ready stream.
    #[tokio::test]
    async fn empty_ready_batches_do_not_encode_inline_without_a_bound() {
        let schema: SchemaRef = Arc::new(Schema::empty());
        let items = (0..1_000)
            .map(|_| Ok(RecordBatch::new_empty(Arc::clone(&schema))))
            .collect();
        let mut response = respond(&schema, items, true);

        let mut messages = Vec::new();
        while let Some(Some(message)) = response.next().now_or_never() {
            messages.push(message.expect("a message"));
        }
        assert!(
            !messages.is_empty(),
            "the schema is sent on the first poll without waiting"
        );
        assert!(
            messages.len() <= 1 + FLIGHT_INLINE_ENCODE_MAX_BATCHES,
            "a long ready stream of empty batches must stop inline encode at the batch cap; got {}",
            messages.len()
        );
        let (rest, error) = sent(response).await;
        assert!(
            error.is_none(),
            "the remainder must complete on the encode task: {error:?}"
        );
        assert_eq!(
            messages.len() + rest.len(),
            1 + 1_000,
            "schema plus every empty batch must still be sent"
        );
    }

    /// Construction and a schema-only poll must not drain a ready result
    /// through `None`. That poll finishes query telemetry.
    #[tokio::test]
    async fn inline_encode_does_not_finish_the_result_before_the_response_is_consumed() {
        let schema: SchemaRef =
            Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, true)]));
        let batches = vec![
            batch(
                &schema,
                vec![Arc::new(Int64Array::from(vec![Some(1)])) as ArrayRef],
            ),
            batch(
                &schema,
                vec![Arc::new(Int64Array::from(vec![Some(2)])) as ArrayRef],
            ),
        ];
        let ended = Arc::new(AtomicBool::new(false));
        let data: SendableRecordBatchStream = Box::pin(EndFlagStream {
            schema: Arc::clone(&schema),
            batches: batches.into_iter(),
            ended: Arc::clone(&ended),
        });
        let pool: Arc<dyn MemoryPool> = Arc::new(UnboundedMemoryPool::default());
        let (mut response, _) = Service::query_result_to_flight_stream(
            QueryResult::new(data, CacheStatus::CacheHit),
            IpcWriteOptions::default(),
            None,
            &pool,
            Arc::new(RequestContext::builder(Protocol::FlightSQL).build()),
        );

        assert!(
            !ended.load(Ordering::SeqCst),
            "converting the result must not poll the record-batch stream through None"
        );

        response
            .next()
            .now_or_never()
            .expect("schema is ready")
            .expect("schema is a message")
            .expect("schema encodes");
        assert!(
            !ended.load(Ordering::SeqCst),
            "polling only the schema must not finish the record-batch stream"
        );

        let (messages, error) = sent(response).await;
        assert!(
            error.is_none(),
            "the remaining batches must encode: {error:?}"
        );
        assert_eq!(messages.len(), 2, "two batches follow the schema");
        assert!(
            ended.load(Ordering::SeqCst),
            "full Flight consumption finishes the record-batch stream"
        );
    }

    struct EndFlagStream {
        schema: SchemaRef,
        batches: std::vec::IntoIter<RecordBatch>,
        ended: Arc<AtomicBool>,
    }

    impl Stream for EndFlagStream {
        type Item = Result<RecordBatch, DataFusionError>;

        fn poll_next(
            mut self: Pin<&mut Self>,
            _cx: &mut std::task::Context<'_>,
        ) -> Poll<Option<Self::Item>> {
            if let Some(next_batch) = self.batches.next() {
                Poll::Ready(Some(Ok(next_batch)))
            } else {
                self.ended.store(true, Ordering::SeqCst);
                Poll::Ready(None)
            }
        }
    }

    impl RecordBatchStream for EndFlagStream {
        fn schema(&self) -> SchemaRef {
            Arc::clone(&self.schema)
        }
    }

    /// One million zero-byte ready batches must stop at the batch-count cap.
    /// The byte budget stays 0: empty batches never grow it.
    #[test]
    fn empty_batches_exhaust_the_inline_encode_budget() {
        let taken_bytes = 0;
        let mut taken_batches = 0;
        for _ in 0..1_000_000 {
            if inline_encode_budget_exhausted(taken_bytes, taken_batches) {
                break;
            }
            taken_batches += 1;
        }
        assert_eq!(taken_batches, FLIGHT_INLINE_ENCODE_MAX_BATCHES);
        assert_eq!(taken_bytes, 0);
        assert!(inline_encode_budget_exhausted(taken_bytes, taken_batches));
    }

    /// The inline Flight path must charge queued schema/batch messages against
    /// the query memory pool — the same `runtime.query.memory_limit` the encode
    /// task already reserved against — and release them when the response is
    /// consumed or dropped.
    #[tokio::test]
    async fn inline_flight_charges_queued_messages_against_the_memory_pool() {
        use datafusion::execution::memory_pool::GreedyMemoryPool;

        let schema: SchemaRef =
            Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, true)]));
        let items = vec![Ok(batch(
            &schema,
            vec![Arc::new(Int64Array::from(vec![Some(1), Some(2)])) as ArrayRef],
        ))];
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(8 * 1024 * 1024));
        let data: SendableRecordBatchStream = Box::pin(RecordBatchStreamAdapter::new(
            Arc::clone(&schema),
            stream::iter(items),
        ));
        let (response, _) = Service::query_result_to_flight_stream(
            QueryResult::new(data, CacheStatus::CacheHit),
            IpcWriteOptions::default(),
            None,
            &pool,
            Arc::new(RequestContext::builder(Protocol::FlightSQL).build()),
        );

        assert!(
            pool.reserved() > 0,
            "the schema queued at construction must be charged against runtime.query.memory_limit"
        );

        let (messages, error) = sent(response).await;
        assert!(error.is_none(), "the inline result must encode: {error:?}");
        assert!(
            messages.len() >= 2,
            "schema plus at least one batch must be sent"
        );
        assert_eq!(
            pool.reserved(),
            0,
            "every queued FlightData reservation must be released once the response is consumed"
        );
    }

    #[tokio::test]
    async fn dropping_an_unconsumed_inline_flight_stream_releases_egress() {
        use datafusion::execution::memory_pool::GreedyMemoryPool;

        let schema: SchemaRef =
            Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, true)]));
        let items = vec![Ok(batch(
            &schema,
            vec![Arc::new(Int64Array::from(vec![Some(1)])) as ArrayRef],
        ))];
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(8 * 1024 * 1024));
        let data: SendableRecordBatchStream = Box::pin(RecordBatchStreamAdapter::new(
            Arc::clone(&schema),
            stream::iter(items),
        ));
        let (response, _) = Service::query_result_to_flight_stream(
            QueryResult::new(data, CacheStatus::CacheHit),
            IpcWriteOptions::default(),
            None,
            &pool,
            Arc::new(RequestContext::builder(Protocol::FlightSQL).build()),
        );

        assert!(pool.reserved() > 0);
        drop(response);
        assert_eq!(
            pool.reserved(),
            0,
            "dropping the response must free the schema reservation"
        );
    }

    #[tokio::test]
    async fn spawned_flight_encode_shares_the_inline_egress_account() {
        use datafusion::execution::memory_pool::GreedyMemoryPool;

        let schema: SchemaRef =
            Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, true)]));
        let items = vec![Ok(batch(
            &schema,
            vec![Arc::new(Int64Array::from(vec![Some(1)])) as ArrayRef],
        ))];
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(8 * 1024 * 1024));
        let data: SendableRecordBatchStream = Box::pin(RecordBatchStreamAdapter::new(
            Arc::clone(&schema),
            stream::iter(items).then(|item| async move {
                tokio::task::yield_now().await;
                item
            }),
        ));
        let (response, _) = Service::query_result_to_flight_stream(
            QueryResult::new(data, CacheStatus::CacheHit),
            IpcWriteOptions::default(),
            None,
            &pool,
            Arc::new(RequestContext::builder(Protocol::FlightSQL).build()),
        );

        assert!(
            pool.reserved() > 0,
            "the schema is charged before the encode task runs"
        );
        let (messages, error) = sent(response).await;
        assert!(error.is_none(), "{error:?}");
        assert_ne!(messages, [] as [FlightData; 0]);
        assert_eq!(pool.reserved(), 0);
    }

    /// A Raw cache hit must produce the same Flight messages as the owned
    /// stream for the success cases the encode path already covers.
    #[tokio::test]
    async fn cached_raw_flight_sends_what_the_owned_stream_sends() {
        let plain: SchemaRef = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, true),
            Field::new("name", DataType::Utf8, true),
        ]));
        let views: SchemaRef = Arc::new(Schema::new(vec![Field::new(
            "name",
            DataType::Utf8View,
            true,
        )]));
        let dictionary: SchemaRef = Arc::new(Schema::new(vec![Field::new(
            "vendor",
            DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8)),
            true,
        )]));
        let rows = |ids: Vec<Option<i64>>, names: Vec<Option<&str>>| {
            batch(
                &plain,
                vec![
                    Arc::new(Int64Array::from(ids)) as ArrayRef,
                    Arc::new(StringArray::from(names)) as ArrayRef,
                ],
            )
        };

        let cases: Vec<(&str, &SchemaRef, Vec<RecordBatch>)> = vec![
            (
                "several batches, one empty, with NULLs",
                &plain,
                vec![
                    rows(vec![Some(1), None], vec![Some("a"), None]),
                    rows(vec![], vec![]),
                    rows(vec![Some(3)], vec![Some("c")]),
                ],
            ),
            ("an empty result", &plain, vec![]),
            (
                "view columns cast to the advertised types",
                &views,
                vec![batch(
                    &views,
                    vec![Arc::new(StringViewArray::from(vec![
                        Some("x"),
                        None,
                        Some("a string longer than twelve bytes"),
                    ])) as ArrayRef],
                )],
            ),
            (
                "a dictionary column",
                &dictionary,
                vec![batch(
                    &dictionary,
                    vec![Arc::new(DictionaryArray::<Int32Type>::from_iter([
                        Some("alpha"),
                        None,
                        Some("alpha"),
                        Some("bravo"),
                    ])) as ArrayRef],
                )],
            ),
        ];

        for (case, schema, batches) in cases {
            let owned_items: Vec<Result<RecordBatch, DataFusionError>> =
                batches.iter().cloned().map(Ok).collect();
            let owned = sent(respond(schema, owned_items, true)).await;
            let cached = sent(respond_cached_raw(schema, batches)).await;
            assert!(!owned.0.is_empty(), "{case}: the schema is always sent");
            assert_eq!(owned, cached, "{case}");
        }
    }

    #[tokio::test]
    async fn cached_raw_inline_flight_charges_queued_messages_against_the_memory_pool() {
        use cache::result::query::wrap_raw_batches;
        use datafusion::execution::memory_pool::GreedyMemoryPool;

        let schema: SchemaRef =
            Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, true)]));
        let batches = vec![batch(
            &schema,
            vec![Arc::new(Int64Array::from(vec![Some(1), Some(2)])) as ArrayRef],
        )];
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(8 * 1024 * 1024));
        let (response, _) = Service::query_result_to_flight_stream(
            QueryResult::from_cached_raw(
                wrap_raw_batches(batches),
                Arc::clone(&schema),
                CacheStatus::CacheHit,
            ),
            IpcWriteOptions::default(),
            None,
            &pool,
            Arc::new(RequestContext::builder(Protocol::FlightSQL).build()),
        );

        assert!(
            pool.reserved() > 0,
            "the schema queued at construction must be charged against runtime.query.memory_limit"
        );

        let (messages, error) = sent(response).await;
        assert!(
            error.is_none(),
            "the cached-raw result must encode: {error:?}"
        );
        assert!(
            messages.len() >= 2,
            "schema plus at least one batch must be sent"
        );
        assert_eq!(
            pool.reserved(),
            0,
            "every queued FlightData reservation must be released once the response is consumed"
        );
    }

    /// A failure `RepartitionExec` shared with its output partitions keeps the status
    /// of the failure it wraps: an HTTP origin's 404 is the query's problem, a
    /// runtime bug stays a runtime bug.
    #[test]
    fn a_shared_failure_takes_the_status_of_its_cause() {
        let origin_404 =
            "Failed to fetch http://127.0.0.1 for dataset 'origin': the origin answered 404";
        let status = handle_datafusion_error(&DataFusionError::Shared(Arc::new(
            DataFusionError::Plan(origin_404.to_string()),
        )));
        assert_eq!(
            (status.code(), status.message()),
            (tonic::Code::InvalidArgument, origin_404)
        );

        let status = handle_datafusion_error(&DataFusionError::Shared(Arc::new(
            DataFusionError::Internal("bug".to_string()),
        )));
        assert_eq!(status.code(), tonic::Code::Internal);
        assert!(
            status.message().starts_with("Internal error: bug"),
            "{}",
            status.message()
        );
    }

    /// A table that changed schema while the query was planned is `Aborted` with the
    /// refusal's own message, as another optimistic-concurrency conflict, whether the
    /// planner's check or a scan found the change and whatever wraps it, so a client
    /// retries on the code.
    #[test]
    fn a_schema_change_while_planning_is_aborted_with_its_own_message() {
        use arrow_schema::{DataType, TimeUnit};
        use runtime_datafusion::error::{
            PlannedColumnChange, PlannedSchemaChanged, ScanSchemaChanged,
        };
        let expected = "Failed to run the query on dataset 'ev', so it returned no rows. Cause: column 'ts' changed from `Timestamp(µs)` to `Timestamp(µs, \"UTC\")` while the query was planned. Retry the query: it is planned again with the dataset's current columns. See https://spiceai.org/docs/reference/spicepod/datasets#on_schema_change";
        let naive = DataType::Timestamp(TimeUnit::Microsecond, None);
        let utc = DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()));
        let planned = || {
            DataFusionError::Context(
                "physical planning".to_string(),
                Box::new(DataFusionError::External(Box::new(PlannedSchemaChanged {
                    table: "ev".to_string(),
                    column: "ts".to_string(),
                    change: PlannedColumnChange::Retyped {
                        old_type: naive.clone(),
                        old_nullable: true,
                        new_type: utc.clone(),
                        new_nullable: true,
                    },
                }))),
            )
        };
        let scanned = || {
            DataFusionError::External(Box::new(ScanSchemaChanged {
                table: "ev".to_string(),
                column: "ts".to_string(),
                old_type: naive.clone(),
                new_type: utc.clone(),
                old_nullable: true,
                new_nullable: true,
                planned: Arc::new(arrow_schema::Schema::empty()),
                captured: Arc::new(arrow_schema::Schema::empty()),
                origin: None,
            }))
        };
        for error in [planned(), scanned()] {
            let status = handle_datafusion_error(&error);
            assert_eq!(
                (status.code(), status.message()),
                (tonic::Code::Aborted, expected)
            );
            let status = handle_query_error(query::Error::UnableToCollectResults { source: error });
            assert_eq!(
                (status.code(), status.message()),
                (tonic::Code::Aborted, expected)
            );
        }
        // Its text alone is no refusal: only the typed error is `Aborted`.
        let status = handle_datafusion_error(&DataFusionError::Plan(expected.to_string()));
        assert_eq!(status.code(), tonic::Code::InvalidArgument);
    }

    /// A query a cluster scheduler cannot route yet is `Unavailable`, which
    /// clients retry, also when the planner wraps the error.
    #[test]
    fn unavailable_partitions_are_unavailable() {
        let message =
            "Cannot query t: no ready executor serves 1 of its 2 partitions; retry the query";
        let status = handle_datafusion_error(&DataFusionError::Context(
            "partitioned_table_scan_rewrite".to_string(),
            Box::new(DataFusionError::External(
                SpiceExternalError::partitions_unavailable(message.to_string()),
            )),
        ));
        assert_eq!(
            (status.code(), status.message()),
            (tonic::Code::Unavailable, message)
        );
    }

    /// Only an Arrow failure on the values the query computes is the client's; one
    /// raised by the runtime's own buffers stays `Internal`.
    #[test]
    fn arrow_failures_outside_the_computed_values_stay_internal() {
        let status = handle_datafusion_error(&DataFusionError::ArrowError(
            Box::new(ArrowError::ArithmeticOverflow(
                "Overflow happened on: 9223372036854775807 + 1".to_string(),
            )),
            None,
        ));
        assert_eq!(
            (status.code(), status.message()),
            (
                tonic::Code::InvalidArgument,
                "Arithmetic overflow: Overflow happened on: 9223372036854775807 + 1"
            )
        );

        let status = handle_datafusion_error(&DataFusionError::ArrowError(
            Box::new(ArrowError::MemoryError("buffer too small".to_string())),
            None,
        ));
        assert_eq!(
            (status.code(), status.message()),
            (
                tonic::Code::Internal,
                "Arrow error: Memory error: buffer too small"
            )
        );
    }

    /// A transaction result's reservation is held until its Flight stream is
    /// dropped, not released when the stream is built.
    #[tokio::test]
    async fn transaction_stream_holds_its_reservation() {
        use datafusion::execution::memory_pool::MemoryConsumer;

        let pool: Arc<dyn MemoryPool> = Arc::new(UnboundedMemoryPool::default());
        let reservation = MemoryConsumer::new("transaction_result").register(&pool);
        reservation.grow(1024);
        let batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new("v", DataType::Int64, false)])),
            vec![Arc::new(Int64Array::from(vec![1, 2])) as ArrayRef],
        )
        .expect("record batch");
        let outcome = query::TransactionOutcome {
            result: Some((vec![batch], cache::result::CacheStatus::CacheMiss.into())),
            reservation,
        };

        let mut stream = Box::pin(transaction_outcome_to_flight_stream(outcome));
        assert_eq!(pool.reserved(), 1024);
        while let Some(item) = stream.next().await {
            item.expect("flight data");
            assert_eq!(pool.reserved(), 1024);
        }
        drop(stream);
        assert_eq!(pool.reserved(), 0);
    }
}
