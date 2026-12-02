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

//! Forwarding writes to the instance that writes a shared acceleration.
//!
//! Several instances share an acceleration through one state location, and
//! only the instance holding its writer lease may change it. A SQL write or a
//! push-CDC request that reaches another instance is sent, as the request
//! itself, to that writer, which runs it through the same entry point as a
//! direct call: authentication with the caller's own credential, authorization,
//! planning, gates and commit. Its result comes back as the answer.
//!
//! The answer is always one of: the writer's definite result (success, or its
//! own error), *not sent* (nothing reached a writer, so the change can be
//! retried), or *outcome unknown* (the request reached the writer and no answer
//! came back, so it may or may not have been saved). A forward is retried only
//! when the writer says it ran nothing because it is not the writer.
//!
//! The transport is one Flight action ([`ACTION`]) on the writer's Flight
//! endpoint, which its writer lease names. A forwarded request is never
//! forwarded again.

use std::{sync::Arc, time::Duration};

use arrow::{array::RecordBatch, datatypes::Schema};
use arrow_flight::{Action, flight_service_client::FlightServiceClient};
use datafusion::{
    common::{ParamValues, TableReference, metadata::FieldMetadata, metadata::ScalarAndMetadata},
    scalar::ScalarValue,
};
use futures::TryStreamExt;
use runtime_request_context::{AsyncMarker, Extension, RequestContext};
use serde::{Deserialize, Serialize};
use snafu::prelude::*;
use util::instance_id::WriterInstance;

use crate::datafusion::{
    DataFusion, SPICE_DEFAULT_CATALOG, SPICE_DEFAULT_SCHEMA, query::QueryBuilder,
    request_context_extension::get_current_datafusion,
};

/// The Flight action a forwarded write is sent as. Internal: only Spice
/// instances send it, each with the caller's own credential.
pub(crate) const ACTION: &str = "ForwardWrite";

/// The wire format of [`ACTION`]'s request and reply.
const FORMAT_VERSION: u32 = 1;

/// How long a forward waits for a writer: one default writer-lease duration,
/// so a writer that stopped without handing over is replaced within it.
const WRITER_WAIT: Duration = Duration::from_secs(30);

/// How often a forward waiting for a writer looks at the writer leases again.
const WRITER_POLL: Duration = Duration::from_millis(200);

const CONNECT_TIMEOUT: Duration = Duration::from_secs(5);
const KEEPALIVE_INTERVAL: Duration = Duration::from_secs(10);
const KEEPALIVE_TIMEOUT: Duration = Duration::from_secs(20);

/// Large enough for any result a write returns; a reply is one message.
const MAX_MESSAGE_BYTES: usize = 256 * 1024 * 1024;

const OUTCOME_DOCS: &str = "https://spiceai.org/docs/components/data-accelerators/cayenne";

#[derive(Debug, Snafu)]
pub enum Error {
    /// Nothing reached a writer: the change was not made, and may be retried.
    #[snafu(display(
        "Failed to write {subject} (cayenne): its writer could not be reached, so the change was not sent. Retry once its writer is available. Cause: {cause}"
    ))]
    NotSent { subject: String, cause: String },

    /// The request reached the writer and no answer came back.
    #[snafu(display(
        "The outcome of this change to {subject} (cayenne) is unknown: Spice could not confirm whether it was saved, so check whether its rows are visible before retrying it. See: {OUTCOME_DOCS}"
    ))]
    OutcomeUnknown { subject: String },

    /// The writer ran the request and answered with this error.
    #[snafu(display("{message}"))]
    Writer { message: String, code: ReplyCode },

    /// A transaction writes datasets that different instances write.
    #[snafu(display(
        "Failed to commit the transaction across {subject} (cayenne): they are written by different Spice instances ({writers}), so the transaction was not sent. Write each dataset in its own statement or transaction."
    ))]
    SplitWriters { subject: String, writers: String },

    /// The caller's identity is its TLS client certificate, which cannot be
    /// presented to another instance.
    #[snafu(display(
        "Failed to write {subject} (cayenne): another Spice instance writes it, and a write authenticated by a TLS client certificate cannot be sent there, so the change was not sent. Send the write with an API key, or to the instance that writes the dataset."
    ))]
    CertificateIdentity { subject: String },
}

pub type Result<T, E = Error> = std::result::Result<T, E>;

impl Error {
    /// Whether the change certainly was not made.
    #[must_use]
    pub fn not_sent(&self) -> bool {
        matches!(
            self,
            Self::NotSent { .. } | Self::SplitWriters { .. } | Self::CertificateIdentity { .. }
        )
    }

    /// The HTTP status this error is answered with.
    #[must_use]
    pub fn http_status(&self) -> http::StatusCode {
        match self {
            Self::NotSent { .. } => http::StatusCode::SERVICE_UNAVAILABLE,
            Self::OutcomeUnknown { .. } => http::StatusCode::GATEWAY_TIMEOUT,
            Self::SplitWriters { .. } | Self::CertificateIdentity { .. } => {
                http::StatusCode::BAD_REQUEST
            }
            Self::Writer { code, .. } => code.http_status(),
        }
    }

    /// The gRPC status this error is answered with. *Outcome unknown* is never
    /// `UNAVAILABLE`, which clients treat as safe to retry.
    #[must_use]
    pub fn to_status(&self) -> tonic::Status {
        let message = self.to_string();
        match self {
            Self::NotSent { .. } => tonic::Status::unavailable(message),
            Self::OutcomeUnknown { .. } => tonic::Status::unknown(message),
            Self::SplitWriters { .. } | Self::CertificateIdentity { .. } => {
                tonic::Status::failed_precondition(message)
            }
            Self::Writer { code, .. } => code.to_status(message),
        }
    }
}

/// How the writer classified its own error, so the receiving instance answers
/// with the status the writer would have.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ReplyCode {
    /// The caller may not make the change.
    PermissionDenied,
    /// The caller presented no valid credential.
    Unauthenticated,
    /// The request is invalid: it fails to parse, plan or decode.
    Invalid,
    /// The dataset is not ready to accept the change; nothing was applied.
    Unavailable,
    /// An optimistic-concurrency conflict: nothing was applied, and a retry
    /// runs at the newest committed state.
    Conflict,
    /// Any other failure, as the writer reported it.
    Failed,
}

impl ReplyCode {
    fn http_status(self) -> http::StatusCode {
        match self {
            Self::PermissionDenied => http::StatusCode::FORBIDDEN,
            Self::Unauthenticated => http::StatusCode::UNAUTHORIZED,
            Self::Invalid | Self::Failed => http::StatusCode::BAD_REQUEST,
            Self::Unavailable => http::StatusCode::SERVICE_UNAVAILABLE,
            Self::Conflict => http::StatusCode::CONFLICT,
        }
    }

    fn to_status(self, message: String) -> tonic::Status {
        match self {
            Self::PermissionDenied => tonic::Status::permission_denied(message),
            Self::Unauthenticated => tonic::Status::unauthenticated(message),
            Self::Invalid => tonic::Status::invalid_argument(message),
            Self::Unavailable => tonic::Status::unavailable(message),
            Self::Conflict => tonic::Status::aborted(message),
            Self::Failed => tonic::Status::internal(message),
        }
    }
}

/// Marks a request as one another instance forwarded here: it runs here or
/// fails, and is never forwarded again.
#[derive(Clone, Copy, Debug)]
pub(crate) struct ForwardedWrite;

impl Extension for ForwardedWrite {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
}

/// `dataset 'a'`, or `datasets 'a' and 'b'`, for messages.
fn subject(datasets: &[TableReference]) -> String {
    let names: Vec<String> = datasets.iter().map(|d| format!("'{d}'")).collect();
    match names.as_slice() {
        [one] => format!("dataset {one}"),
        [init @ .., last] => format!("datasets {} and {last}", init.join(", ")),
        [] => "the dataset".to_string(),
    }
}

fn resolved(table: &TableReference) -> datafusion::common::ResolvedTableReference {
    table
        .clone()
        .resolve(SPICE_DEFAULT_CATALOG, SPICE_DEFAULT_SCHEMA)
}

/// Where a write to some datasets runs.
#[derive(Debug)]
pub(crate) enum Route {
    /// Here: this instance writes every one, or none is shared.
    Local,
    /// At this instance, which writes every one.
    Writer(WriterInstance),
}

/// The writer role this instance holds for `table`, when the dataset is
/// shared with other instances.
/// A loaded dataset whose acceleration is shared with other instances: its
/// writer role, and whether its table here was built to write it. A table
/// built as a replica refuses writes until the reload that follows a
/// takeover replaces it, even once this instance holds the writer lease.
#[derive(Clone, Debug)]
pub(crate) struct SharedWriter {
    pub role: data_accelerator_api::WriterRole,
    pub built_as_writer: bool,
}

impl SharedWriter {
    /// Whether a write to the dataset runs here now.
    fn writes_here(&self) -> bool {
        self.built_as_writer && *self.role.writes.borrow()
    }
}

fn shared_role(df: &DataFusion, table: &TableReference) -> Option<SharedWriter> {
    if let Some(role) = df.shared_writers.get(table) {
        return Some(role.clone());
    }
    let wanted = resolved(table);
    df.shared_writers
        .iter()
        .find(|entry| resolved(entry.key()) == wanted)
        .map(|entry| entry.value().clone())
}

/// What the leases say right now about where a write to `datasets` runs.
enum RouteNow {
    Decided(Route),
    /// Some dataset's writer is not known, or names no endpoint, yet.
    Waiting(String),
}

fn route_now(df: &DataFusion, datasets: &[TableReference]) -> Result<RouteNow> {
    let own = util::instance_id::instance_id();
    let mut local = false;
    let mut remote: Option<WriterInstance> = None;
    let mut writers: Vec<String> = Vec::new();
    for table in datasets {
        let Some(shared) = shared_role(df, table) else {
            local = true;
            continue;
        };
        if shared.writes_here() {
            local = true;
            continue;
        }
        if *shared.role.writes.borrow() {
            // Its lease is this instance's, and its table is reloading to
            // write it.
            return Ok(RouteNow::Waiting(
                "this instance is taking its writing over".to_string(),
            ));
        }
        let writer = shared.role.writer.borrow().clone().map(|id| WriterInstance {
            endpoint: shared.role.endpoints.get(&id),
            id,
        });
        match writer {
            Some(writer) if &*writer.id != own => {
                if writer.endpoint.is_none() {
                    return Ok(RouteNow::Waiting(format!(
                        "its writer '{}' does not name an address other instances reach it at",
                        writer.id
                    )));
                }
                if !writers.iter().any(|id| **id == *writer.id) {
                    writers.push(writer.id.to_string());
                }
                remote = Some(writer);
            }
            // Named as this instance, which does not write it (yet): a takeover
            // or a handoff is under way.
            Some(_) => {
                return Ok(RouteNow::Waiting(
                    "this instance is taking its writing over".to_string(),
                ));
            }
            None => {
                return Ok(RouteNow::Waiting(
                    "no instance holds its writer lease".to_string(),
                ));
            }
        }
    }
    match remote {
        None => Ok(RouteNow::Decided(Route::Local)),
        Some(writer) if !local && writers.len() == 1 => Ok(RouteNow::Decided(Route::Writer(writer))),
        Some(_) => {
            if local {
                writers.insert(0, own.to_string());
            }
            SplitWritersSnafu {
                subject: subject(datasets),
                writers: writers
                    .iter()
                    .map(|w| format!("'{w}'"))
                    .collect::<Vec<_>>()
                    .join(", "),
            }
            .fail()
        }
    }
}

/// Where a write to `datasets` runs, waiting up to `deadline` for a writer to
/// be known.
async fn route_until(
    df: &DataFusion,
    datasets: &[TableReference],
    deadline: tokio::time::Instant,
) -> Result<Route> {
    loop {
        match route_now(df, datasets)? {
            RouteNow::Decided(route) => return Ok(route),
            RouteNow::Waiting(cause) => {
                if tokio::time::Instant::now() + WRITER_POLL > deadline {
                    return NotSentSnafu {
                        subject: subject(datasets),
                        cause,
                    }
                    .fail();
                }
                tokio::time::sleep(WRITER_POLL).await;
            }
        }
    }
}

/// Whether the current request must run where it arrived: it was forwarded
/// here, or no dataset is shared with another instance.
async fn runs_here(df: &DataFusion) -> Option<Arc<RequestContext>> {
    if df.shared_writers.is_empty() {
        return None;
    }
    let context = RequestContext::current(AsyncMarker::new().await);
    if context.extension::<ForwardedWrite>().is_some() {
        return None;
    }
    Some(context)
}

/// Whether `sql` may be a write, judged from its first word, so that reads pay
/// no parse. Anything the first word does not settle answers `true`.
fn may_write(sql: &str) -> bool {
    let sql = sql.trim_start();
    let Some(first) = sql.bytes().next() else {
        return false;
    };
    if !first.is_ascii_alphabetic() {
        return true;
    }
    let len = sql
        .bytes()
        .take_while(|b| b.is_ascii_alphanumeric() || *b == b'_')
        .count();
    let word = sql.get(..len).unwrap_or_default();
    ["insert", "update", "delete", "merge", "with", "replace"]
        .iter()
        .any(|w| word.eq_ignore_ascii_case(w))
}

/// The dataset a single SQL statement writes, when it is a write.
async fn statement_target(df: &DataFusion, sql: &str) -> Option<TableReference> {
    if !may_write(sql) {
        return None;
    }
    let plan = df.ctx.state().create_logical_plan(sql).await.ok()?;
    crate::datafusion::query::extract_dml_target_table(&plan)
}

/// Forward a single SQL statement when it writes a dataset another instance
/// writes. `None` when it runs here.
pub(crate) async fn forward_statement(
    df: &Arc<DataFusion>,
    sql: &str,
    parameters: Option<&ParamValues>,
) -> Option<Result<Vec<RecordBatch>>> {
    let context = runs_here(df).await?;
    let target = statement_target(df, sql).await?;
    forward_sql(df, &context, sql, parameters, vec![target]).await
}

/// Forward a `BEGIN … COMMIT` body whose `written` datasets another instance
/// writes. `None` when it runs here.
pub(crate) async fn forward_transaction(
    df: &Arc<DataFusion>,
    statements: &[String],
    parameters: Option<&ParamValues>,
    written: Vec<TableReference>,
) -> Option<Result<Vec<RecordBatch>>> {
    let context = runs_here(df).await?;
    let body = format!("BEGIN; {}; COMMIT;", statements.join("; "));
    forward_sql(df, &context, &body, parameters, written).await
}

async fn forward_sql(
    df: &Arc<DataFusion>,
    context: &Arc<RequestContext>,
    sql: &str,
    parameters: Option<&ParamValues>,
    datasets: Vec<TableReference>,
) -> Option<Result<Vec<RecordBatch>>> {
    let deadline = tokio::time::Instant::now() + WRITER_WAIT;
    let writer = match route_until(df, &datasets, deadline).await {
        Ok(Route::Local) => return None,
        Ok(Route::Writer(writer)) => writer,
        Err(error) => return Some(Err(error)),
    };
    let request = Request {
        sql: Some(sql.to_string()),
        parameters: parameters.map(ParamKind::of),
        ..Request::new(&datasets)
    };
    let payload = match parameters.map(encode_parameters).transpose() {
        Ok(payload) => payload.unwrap_or_default(),
        Err(cause) => {
            return Some(
                NotSentSnafu {
                    subject: subject(&datasets),
                    cause,
                }
                .fail(),
            );
        }
    };
    let reply = match send_until(df, context, writer, &datasets, &request, &payload, deadline).await
    {
        Ok(Some(reply)) => reply,
        // This instance took writing over; the statement runs here.
        Ok(None) => return None,
        Err(error) => return Some(Err(error)),
    };
    let batches = decode_batches(&reply.batches).unwrap_or_else(|cause| {
        // The writer saved the change; only its result could not be read.
        tracing::warn!(
            "{} (cayenne) was changed by its writer, whose result for the change could not be read, so the client gets no rows back. Cause: {cause}",
            capitalize(&subject(&datasets))
        );
        Vec::new()
    });
    Some(Ok(batches))
}

fn capitalize(text: &str) -> String {
    let mut chars = text.chars();
    match chars.next() {
        Some(first) => first.to_uppercase().chain(chars).collect(),
        None => String::new(),
    }
}

/// The answer to a push-CDC request forwarded to the dataset's writer.
pub(crate) struct CdcReply {
    pub applied: usize,
}

/// Forward a push-CDC request when another instance writes `dataset`. `None`
/// when it runs here.
pub(crate) async fn forward_cdc(
    df: &Arc<DataFusion>,
    dataset: &str,
    content_type: Option<&str>,
    avro_schema: Option<&str>,
    body: &[u8],
) -> Option<Result<CdcReply>> {
    let context = runs_here(df).await?;
    let table = TableReference::parse_str(dataset);
    let datasets = vec![table];
    let deadline = tokio::time::Instant::now() + WRITER_WAIT;
    let writer = match route_until(df, &datasets, deadline).await {
        Ok(Route::Local) => return None,
        Ok(Route::Writer(writer)) => writer,
        Err(error) => return Some(Err(error)),
    };
    let request = Request {
        cdc_dataset: Some(dataset.to_string()),
        content_type: content_type.map(str::to_string),
        avro_schema: avro_schema.map(str::to_string),
        ..Request::new(&datasets)
    };
    let reply = match send_until(df, &context, writer, &datasets, &request, body, deadline).await {
        Ok(Some(reply)) => reply,
        Ok(None) => return None,
        Err(error) => return Some(Err(error)),
    };
    Some(Ok(CdcReply {
        applied: reply.applied.unwrap_or_default(),
    }))
}

/// A forwarded request's header. The payload after it is the parameters (an
/// Arrow IPC stream of one row) for SQL, or the request body for push CDC.
#[derive(Debug, Default, Serialize, Deserialize)]
struct Request {
    version: u32,
    /// The instance that forwarded it.
    sender: String,
    /// The datasets it writes, which the receiver must write.
    datasets: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    sql: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    parameters: Option<ParamKind>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    cdc_dataset: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    content_type: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    avro_schema: Option<String>,
}

impl Request {
    fn new(datasets: &[TableReference]) -> Self {
        Self {
            version: FORMAT_VERSION,
            sender: util::instance_id::instance_id().to_string(),
            datasets: datasets.iter().map(ToString::to_string).collect(),
            ..Self::default()
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum ParamKind {
    /// Positional: the columns are `$1`, `$2`, … in order.
    List,
    /// Named: each column is named for its parameter.
    Map,
}

impl ParamKind {
    fn of(parameters: &ParamValues) -> Self {
        match parameters {
            ParamValues::List(_) => Self::List,
            ParamValues::Map(_) => Self::Map,
        }
    }
}

/// The writer's answer header. Result batches, as one Arrow IPC stream, follow
/// it in the next message.
#[derive(Debug, Default, Serialize, Deserialize)]
struct Reply {
    version: u32,
    outcome: Outcome,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    message: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    code: Option<ReplyCode>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    applied: Option<usize>,
    #[serde(skip)]
    batches: Vec<u8>,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum Outcome {
    /// Done; the result follows.
    Done,
    /// The receiver does not write every dataset, and ran nothing.
    NotWriter,
    /// The receiver ran the request and it failed.
    #[default]
    Failed,
}

fn frame(header: &[u8], payload: &[u8]) -> Vec<u8> {
    let len = u32::try_from(header.len()).unwrap_or(u32::MAX);
    let mut body = Vec::with_capacity(4 + header.len() + payload.len());
    body.extend_from_slice(&len.to_be_bytes());
    body.extend_from_slice(header);
    body.extend_from_slice(payload);
    body
}

fn unframe(body: &[u8]) -> Option<(&[u8], &[u8])> {
    let len = usize::try_from(u32::from_be_bytes(body.get(..4)?.try_into().ok()?)).ok()?;
    let header = body.get(4..4 + len)?;
    Some((header, body.get(4 + len..)?))
}

/// Send `request` to `writer`, and again to the writer the leases name
/// while the one asked answers that it does not write the datasets (so it ran
/// nothing), until `deadline`. `None` when this instance became the writer
/// meanwhile, so the request runs here.
async fn send_until(
    df: &DataFusion,
    context: &RequestContext,
    mut writer: WriterInstance,
    datasets: &[TableReference],
    request: &Request,
    payload: &[u8],
    deadline: tokio::time::Instant,
) -> Result<Option<Reply>> {
    let credential = match forwardable_credential(context) {
        Some(credential) => Some(credential),
        None if runtime_auth::AuthRequestContext::auth_principal(context).is_some() => {
            return CertificateIdentitySnafu {
                subject: subject(datasets),
            }
            .fail();
        }
        None => None,
    };
    let header = serde_json::to_vec(request).map_err(|e| Error::NotSent {
        subject: subject(datasets),
        cause: e.to_string(),
    })?;
    let body = frame(&header, payload);
    loop {
        let reply = send(&writer, datasets, credential.as_deref(), &body).await?;
        match reply.outcome {
            Outcome::Done => return Ok(Some(reply)),
            Outcome::Failed => {
                return WriterSnafu {
                    message: reply.message.unwrap_or_default(),
                    code: reply.code.unwrap_or(ReplyCode::Failed),
                }
                .fail();
            }
            Outcome::NotWriter => {
                // It ran nothing, so sending again is safe: to whichever
                // instance the leases name once it can write, the same one
                // included.
                if tokio::time::Instant::now() + WRITER_POLL > deadline {
                    return NotSentSnafu {
                        subject: subject(datasets),
                        cause: format!(
                            "instance '{}' does not write it, and no instance took writing over in time",
                            writer.id
                        ),
                    }
                    .fail();
                }
                tokio::time::sleep(WRITER_POLL).await;
                match route_until(df, datasets, deadline).await? {
                    Route::Local => return Ok(None),
                    Route::Writer(next) => writer = next,
                }
            }
        }
    }
}

/// The caller's credential as another instance verifies it. A Flight session
/// token is known only to the instance that issued it, so the API key the
/// session was opened with is sent instead.
fn forwardable_credential(context: &RequestContext) -> Option<String> {
    if let Some(SessionCredential(key)) = context.extension::<SessionCredential>() {
        return Some(format!("Bearer {key}"));
    }
    context.forwardable_credential()
}

/// The API key a Flight request's session token stands for, recorded by the
/// session layer so a forwarded write presents the key itself.
#[derive(Clone)]
pub(crate) struct SessionCredential(pub String);

impl Extension for SessionCredential {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
}

/// Send one framed request to `writer`.
async fn send(
    writer: &WriterInstance,
    datasets: &[TableReference],
    credential: Option<&str>,
    body: &[u8],
) -> Result<Reply> {
    let not_sent = |cause: String| Error::NotSent {
        subject: subject(datasets),
        cause,
    };
    let unknown = |cause: String| {
        tracing::warn!(
            "{} (cayenne): a change sent to its writer '{}' got no answer, so the client is told its outcome is unknown. Cause: {cause}",
            capitalize(&subject(datasets)),
            writer.id
        );
        Error::OutcomeUnknown {
            subject: subject(datasets),
        }
    };
    let Some(url) = writer.endpoint.as_deref() else {
        return Err(not_sent(format!(
            "its writer '{}' does not name an address other instances reach it at",
            writer.id
        )));
    };
    let mut endpoint = tonic::transport::Endpoint::from_shared(url.to_string())
        .map_err(|e| not_sent(format!("its writer's address '{url}' is invalid: {e}")))?
        .connect_timeout(CONNECT_TIMEOUT)
        .http2_keep_alive_interval(KEEPALIVE_INTERVAL)
        .keep_alive_timeout(KEEPALIVE_TIMEOUT)
        .keep_alive_while_idle(true);
    if url.starts_with("https://") {
        endpoint = endpoint
            .tls_config(tonic::transport::ClientTlsConfig::new().with_native_roots())
            .map_err(|e| not_sent(format!("TLS to its writer at '{url}' failed: {e}")))?;
    }
    // Connected before anything is sent: a failure here sent nothing.
    let channel = endpoint
        .connect()
        .await
        .map_err(|e| not_sent(format!("connecting to its writer '{}' at '{url}' failed: {e}", writer.id)))?;
    let mut client = FlightServiceClient::new(channel)
        .max_decoding_message_size(MAX_MESSAGE_BYTES)
        .max_encoding_message_size(MAX_MESSAGE_BYTES);
    let mut request = tonic::Request::new(Action {
        r#type: ACTION.to_string(),
        body: body.to_vec().into(),
    });
    if let Some(credential) = credential {
        let value = credential
            .parse()
            .map_err(|_| not_sent("the caller's credential is not a valid header value".to_string()))?;
        request.metadata_mut().insert("authorization", value);
    }
    let response = match client.do_action(request).await {
        Ok(response) => response,
        // Refused by the writer's authentication or request checks, before it
        // ran anything.
        Err(status)
            if matches!(
                status.code(),
                tonic::Code::Unauthenticated
                    | tonic::Code::PermissionDenied
                    | tonic::Code::InvalidArgument
                    | tonic::Code::ResourceExhausted
            ) =>
        {
            let code = match status.code() {
                tonic::Code::Unauthenticated => ReplyCode::Unauthenticated,
                tonic::Code::PermissionDenied => ReplyCode::PermissionDenied,
                tonic::Code::ResourceExhausted => ReplyCode::Unavailable,
                _ => ReplyCode::Invalid,
            };
            return WriterSnafu {
                message: status.message().to_string(),
                code,
            }
            .fail();
        }
        Err(status) => return Err(unknown(status.to_string())),
    };
    let messages: Vec<arrow_flight::Result> = response
        .into_inner()
        .try_collect()
        .await
        .map_err(|status| unknown(status.to_string()))?;
    let mut messages = messages.into_iter();
    let Some(first) = messages.next() else {
        return Err(unknown("the writer's answer was empty".to_string()));
    };
    let mut reply: Reply = serde_json::from_slice(&first.body)
        .map_err(|e| unknown(format!("the writer's answer could not be read: {e}")))?;
    if let Some(batches) = messages.next() {
        reply.batches = batches.body.to_vec();
    }
    Ok(reply)
}

fn encode_parameters(parameters: &ParamValues) -> std::result::Result<Vec<u8>, String> {
    let named: Vec<(String, &ScalarAndMetadata)> = match parameters {
        ParamValues::List(values) => values
            .iter()
            .enumerate()
            .map(|(i, v)| (format!("${}", i + 1), v))
            .collect(),
        ParamValues::Map(values) => values.iter().map(|(k, v)| (k.clone(), v)).collect(),
    };
    let mut fields = Vec::with_capacity(named.len());
    let mut columns = Vec::with_capacity(named.len());
    for (name, value) in named {
        let array = value.value().to_array().map_err(|e| e.to_string())?;
        let field = arrow::datatypes::Field::new(name, array.data_type().clone(), true);
        let field = match value.metadata() {
            Some(metadata) => metadata.add_to_field(field),
            None => field,
        };
        fields.push(field);
        columns.push(array);
    }
    let schema = Arc::new(Schema::new(fields));
    let batch = RecordBatch::try_new_with_options(
        Arc::clone(&schema),
        columns,
        &arrow::array::RecordBatchOptions::new().with_row_count(Some(1)),
    )
    .map_err(|e| e.to_string())?;
    encode_batches(&schema, &[batch])
}

fn decode_parameters(kind: ParamKind, bytes: &[u8]) -> std::result::Result<ParamValues, String> {
    let batches = decode_batches(bytes)?;
    let Some(batch) = batches.first() else {
        return Err("the parameters carry no row".to_string());
    };
    let mut values = Vec::with_capacity(batch.num_columns());
    for (field, column) in batch.schema().fields().iter().zip(batch.columns()) {
        let value = ScalarValue::try_from_array(column, 0).map_err(|e| e.to_string())?;
        let metadata = (!field.metadata().is_empty()).then(|| FieldMetadata::from(field.as_ref()));
        values.push((field.name().clone(), ScalarAndMetadata::new(value, metadata)));
    }
    Ok(match kind {
        ParamKind::List => ParamValues::List(values.into_iter().map(|(_, v)| v).collect()),
        ParamKind::Map => ParamValues::Map(values.into_iter().collect()),
    })
}

fn encode_batches(schema: &Schema, batches: &[RecordBatch]) -> std::result::Result<Vec<u8>, String> {
    let mut bytes = Vec::new();
    let mut writer =
        arrow::ipc::writer::StreamWriter::try_new(&mut bytes, schema).map_err(|e| e.to_string())?;
    for batch in batches {
        writer.write(batch).map_err(|e| e.to_string())?;
    }
    writer.finish().map_err(|e| e.to_string())?;
    drop(writer);
    Ok(bytes)
}

fn decode_batches(bytes: &[u8]) -> std::result::Result<Vec<RecordBatch>, String> {
    if bytes.is_empty() {
        return Ok(Vec::new());
    }
    arrow::ipc::reader::StreamReader::try_new(std::io::Cursor::new(bytes), None)
        .map_err(|e| e.to_string())?
        .collect::<std::result::Result<Vec<_>, _>>()
        .map_err(|e| e.to_string())
}

/// Run a forwarded request on this instance, the writer, and answer with its
/// outcome. Errors are for a request that cannot be read at all.
pub(crate) async fn handle(body: &[u8]) -> std::result::Result<Vec<arrow_flight::Result>, tonic::Status> {
    let (header, payload) =
        unframe(body).ok_or_else(|| tonic::Status::invalid_argument("malformed forwarded write"))?;
    let request: Request = serde_json::from_slice(header)
        .map_err(|e| tonic::Status::invalid_argument(format!("malformed forwarded write: {e}")))?;
    if request.version != FORMAT_VERSION {
        return Err(tonic::Status::invalid_argument(format!(
            "forwarded write format {} is not supported by this instance; finish upgrading every instance",
            request.version
        )));
    }
    let context = RequestContext::current(AsyncMarker::new().await);
    context.insert_extension(ForwardedWrite);
    let df = get_current_datafusion(&context);

    // Run nothing unless this instance writes every dataset the sender found
    // written elsewhere; the sender then looks for the writer again.
    let datasets: Vec<TableReference> = request
        .datasets
        .iter()
        .map(|d| TableReference::parse_str(d))
        .collect();
    let writes_all = datasets
        .iter()
        .all(|table| shared_role(&df, table).is_some_and(|shared| shared.writes_here()));
    if !writes_all {
        return Ok(reply(Reply {
            outcome: Outcome::NotWriter,
            ..Reply::default()
        }));
    }

    let reply_message = if let Some(sql) = &request.sql {
        run_sql(&df, &context, sql, request.parameters, payload).await
    } else if let Some(dataset) = &request.cdc_dataset {
        run_cdc(dataset, &request, payload).await
    } else {
        return Err(tonic::Status::invalid_argument(
            "forwarded write carries neither SQL nor change events",
        ));
    };
    Ok(reply(reply_message))
}

fn reply(mut reply: Reply) -> Vec<arrow_flight::Result> {
    reply.version = FORMAT_VERSION;
    let batches = std::mem::take(&mut reply.batches);
    // A header that cannot be written leaves the answer empty, which the
    // sender reports as an unknown outcome.
    let Ok(header) = serde_json::to_vec(&reply) else {
        return Vec::new();
    };
    let mut messages = vec![arrow_flight::Result {
        body: header.into(),
    }];
    if !batches.is_empty() {
        messages.push(arrow_flight::Result {
            body: batches.into(),
        });
    }
    messages
}

async fn run_sql(
    df: &Arc<DataFusion>,
    context: &Arc<RequestContext>,
    sql: &str,
    kind: Option<ParamKind>,
    payload: &[u8],
) -> Reply {
    let failed = |message: String, code: ReplyCode| Reply {
        version: FORMAT_VERSION,
        outcome: Outcome::Failed,
        message: Some(message),
        code: Some(code),
        ..Reply::default()
    };
    let parameters = match kind {
        Some(kind) => match decode_parameters(kind, payload) {
            Ok(parameters) => Some(parameters),
            Err(e) => return failed(format!("Failed to read the parameters of a forwarded write: {e}"), ReplyCode::Invalid),
        },
        None => None,
    };
    let read_only = crate::flight::is_auth_read_only(context);
    let batches = if let Some(statements) =
        crate::datafusion::query::transaction::transaction_statements(sql)
    {
        match crate::datafusion::query::transaction::run_transaction(
            df,
            &statements,
            parameters,
            read_only,
            |_| 0,
        )
        .await
        {
            Ok(outcome) => outcome.result.map(|(batches, _)| batches).unwrap_or_default(),
            Err(error) => {
                let (message, code) = crate::datafusion::query::transaction::describe(&error);
                return failed(message, code);
            }
        }
    } else {
        let result = QueryBuilder::new(sql, Arc::clone(df))
            .parameters(parameters)
            .read_only(read_only)
            .build()
            .run()
            .await;
        let result = match result {
            Ok(result) => result,
            Err(error) => {
                let message = error.to_string();
                let code = if message.contains("read-only SQL context") {
                    ReplyCode::PermissionDenied
                } else {
                    ReplyCode::Failed
                };
                return failed(message, code);
            }
        };
        match result.data.try_collect::<Vec<_>>().await {
            Ok(batches) => batches,
            Err(error) => return failed(error.to_string(), ReplyCode::Failed),
        }
    };
    let encoded = match batches.first() {
        Some(first) => encode_batches(&first.schema(), &batches),
        None => Ok(Vec::new()),
    };
    match encoded {
        Ok(bytes) => Reply {
            version: FORMAT_VERSION,
            outcome: Outcome::Done,
            batches: bytes,
            ..Reply::default()
        },
        // The change was made; only its result cannot be sent.
        Err(e) => Reply {
            version: FORMAT_VERSION,
            outcome: Outcome::Done,
            message: Some(e),
            ..Reply::default()
        },
    }
}

#[cfg(feature = "debezium")]
async fn run_cdc(dataset: &str, request: &Request, payload: &[u8]) -> Reply {
    use crate::dataconnector::cdc_ingest::{self, Error as IngestError};
    match cdc_ingest::ingest_http_body(
        dataset,
        request.content_type.as_deref(),
        payload,
        request.avro_schema.clone(),
    )
    .await
    {
        Ok(applied) => Reply {
            version: FORMAT_VERSION,
            outcome: Outcome::Done,
            applied: Some(applied),
            ..Reply::default()
        },
        Err(error) => {
            let code = match &error {
                IngestError::UnsupportedFormat { .. } | IngestError::Decode { .. } => {
                    ReplyCode::Invalid
                }
                IngestError::NotRegistered { .. } | IngestError::ChannelClosed { .. } => {
                    ReplyCode::Unavailable
                }
                IngestError::ApplyFailed { .. } | IngestError::ApplyTimeout { .. } => {
                    ReplyCode::Failed
                }
            };
            Reply {
                version: FORMAT_VERSION,
                outcome: Outcome::Failed,
                message: Some(error.to_string()),
                code: Some(code),
                ..Reply::default()
            }
        }
    }
}

#[cfg(not(feature = "debezium"))]
async fn run_cdc(_dataset: &str, _request: &Request, _payload: &[u8]) -> Reply {
    Reply {
        version: FORMAT_VERSION,
        outcome: Outcome::Failed,
        message: Some(
            "CDC ingest requires the debezium feature to be enabled in this spiced build"
                .to_string(),
        ),
        code: Some(ReplyCode::Failed),
        ..Reply::default()
    }
}

/// Where other instances reach this one: its Flight endpoint as a URL, from
/// the cluster advertise host, else the Flight bind address when it names one
/// interface, else the address this host's name resolves to. `None` when
/// none is usable.
#[must_use]
pub fn instance_endpoint(
    flight_bind: std::net::SocketAddr,
    tls: bool,
    advertise_host: Option<&str>,
) -> Option<String> {
    let scheme = if tls { "https" } else { "http" };
    let port = flight_bind.port();
    if let Some(host) = advertise_host.filter(|h| !h.is_empty()) {
        return Some(format!("{scheme}://{}:{port}", bracket(host)));
    }
    let ip = flight_bind.ip();
    if !ip.is_unspecified() {
        return Some(format!("{scheme}://{}", std::net::SocketAddr::new(ip, port)));
    }
    let host = gethostname::gethostname().to_string_lossy().into_owned();
    let resolved = std::net::ToSocketAddrs::to_socket_addrs(&(host.as_str(), port))
        .ok()?
        .find(|addr| !addr.ip().is_loopback() && !addr.ip().is_unspecified())?;
    Some(format!("{scheme}://{resolved}"))
}

fn bracket(host: &str) -> String {
    if host.contains(':') && !host.starts_with('[') {
        format!("[{host}]")
    } else {
        host.to_string()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn may_write_reads_only_the_first_word() {
        assert!(may_write("INSERT INTO t VALUES (1)"));
        assert!(may_write("  update t set a = 1"));
        assert!(may_write("DELETE FROM t"));
        assert!(may_write("WITH x AS (SELECT 1) INSERT INTO t SELECT * FROM x"));
        assert!(may_write("/* c */ INSERT INTO t VALUES (1)"));
        assert!(!may_write("SELECT * FROM t"));
        assert!(!may_write("select 1"));
        assert!(!may_write(""));
        assert!(!may_write("inserted"));
    }

    #[test]
    fn subject_names_every_dataset() {
        assert_eq!(subject(&[TableReference::bare("a")]), "dataset 'a'");
        assert_eq!(
            subject(&[TableReference::bare("a"), TableReference::bare("b")]),
            "datasets 'a' and 'b'"
        );
        assert_eq!(
            subject(&[
                TableReference::bare("a"),
                TableReference::bare("b"),
                TableReference::bare("c")
            ]),
            "datasets 'a', 'b' and 'c'"
        );
    }

    #[test]
    fn statement_errors_match_the_enhancement() {
        let datasets = [TableReference::bare("orders")];
        assert_eq!(
            Error::NotSent {
                subject: subject(&datasets),
                cause: "connection refused".to_string()
            }
            .to_string(),
            "Failed to write dataset 'orders' (cayenne): its writer could not be reached, so the change was not sent. Retry once its writer is available. Cause: connection refused"
        );
        assert_eq!(
            Error::OutcomeUnknown {
                subject: subject(&datasets)
            }
            .to_string(),
            "The outcome of this change to dataset 'orders' (cayenne) is unknown: Spice could not confirm whether it was saved, so check whether its rows are visible before retrying it. See: https://spiceai.org/docs/components/data-accelerators/cayenne"
        );
    }

    #[test]
    fn outcome_unknown_is_never_a_retryable_status() {
        let error = Error::OutcomeUnknown {
            subject: "dataset 'a'".to_string(),
        };
        assert_eq!(error.to_status().code(), tonic::Code::Unknown);
        assert_eq!(error.http_status(), http::StatusCode::GATEWAY_TIMEOUT);
        assert!(!error.not_sent());
    }

    #[test]
    fn parameters_round_trip_with_their_types() {
        let list = ParamValues::List(vec![
            ScalarAndMetadata::from(ScalarValue::Int64(Some(7))),
            ScalarAndMetadata::from(ScalarValue::Utf8(None)),
            ScalarAndMetadata::from(ScalarValue::Decimal128(Some(12345), 10, 2)),
        ]);
        let bytes = encode_parameters(&list).expect("encode");
        let ParamValues::List(values) = decode_parameters(ParamKind::List, &bytes).expect("decode")
        else {
            panic!("expected positional parameters");
        };
        let values: Vec<ScalarValue> = values.into_iter().map(|v| v.into_inner().0).collect();
        assert_eq!(
            values,
            vec![
                ScalarValue::Int64(Some(7)),
                ScalarValue::Utf8(None),
                ScalarValue::Decimal128(Some(12345), 10, 2)
            ]
        );
    }

    #[test]
    fn frames_round_trip() {
        let body = frame(b"{\"a\":1}", b"payload");
        assert_eq!(unframe(&body), Some((&b"{\"a\":1}"[..], &b"payload"[..])));
        assert_eq!(unframe(&body[..3]), None);
        assert_eq!(unframe(&[0, 0, 0, 9, 1]), None);
    }

    #[test]
    fn endpoint_prefers_the_advertise_host_then_a_specific_bind_address() {
        let any: std::net::SocketAddr = "0.0.0.0:50051".parse().expect("addr");
        let local: std::net::SocketAddr = "127.0.0.1:50052".parse().expect("addr");
        assert_eq!(
            instance_endpoint(any, false, Some("spice-0.spice")).as_deref(),
            Some("http://spice-0.spice:50051")
        );
        assert_eq!(
            instance_endpoint(local, true, None).as_deref(),
            Some("https://127.0.0.1:50052")
        );
        assert_eq!(
            instance_endpoint(any, false, Some("fd00::1")).as_deref(),
            Some("http://[fd00::1]:50051")
        );
    }
}
