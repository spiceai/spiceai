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

//! The OTLP profiles store: one Cayenne table with a narrow, fixed schema that holds every
//! sample observation of an export (OTLP Profiles development version 1).
//!
//! A `from: otlp:profiles` dataset stores them ([`crate::otlp_datasets`]). The rows of an
//! export, and which of its profiles are stored, are [`otlp_profiles::store`]'s: each
//! observation of a sample is one row, and a profile whose references its export does not
//! hold is rejected whole and counted in the response's partial success. The rows of an
//! export share one copy of each text they hold, such as a stack, so what is written is the
//! size of the export's distinct text and not that text once per row. This module is the
//! receiver: the bounds of an export, what a sender is told, and the write to the datasets.
//!
//! Like logs and spans, samples are appended without deduplicating: OTLP delivery is at
//! least once, so a retried export is stored again.

use std::sync::{Arc, LazyLock, Weak};

use arrow::error::ArrowError;
use axum::http::{HeaderMap, HeaderValue};
use datafusion::common::TableReference;
use opentelemetry::KeyValue as MetricLabel;
use opentelemetry::metrics::Counter;
use opentelemetry_proto::tonic::collector::profiles::v1development::profiles_service_server::ProfilesService;
use opentelemetry_proto::tonic::collector::profiles::v1development::{
    ExportProfilesPartialSuccess, ExportProfilesServiceRequest, ExportProfilesServiceResponse,
};
use otlp_profiles::store::{
    Batches, Limits, Rejection, StoreError, export_to_batches, profile_count,
};
use otlp_profiles::version::{GRPC_METADATA, HTTP_HEADER, VersionError, check_development_version};
use runtime_query_engine::query_engine::QueryEngine;
use tonic::{Request, Response, Status, async_trait};

use crate::Runtime;
use crate::opentelemetry_logs::{MAX_LOGS_MESSAGE_BYTES, METER, now_unix_nanos, run_batch_builder};
use crate::otlp_datasets::{OTLP_DOCS, OtlpSignal, SignalStore};

/// The fixed schema of the OTLP profiles store table, and its time column: when the sample
/// was observed.
pub use otlp_profiles::store::{
    SCHEMA as PROFILES_STORE_SCHEMA, TIME_COLUMN as PROFILES_TIME_COLUMN,
};

/// Rows per profiles store batch.
pub const MAX_PROFILES_BATCH_ROWS: usize = 8192;

/// Bytes of text one profiles export may take: what its stacks, the frames of its locations,
/// its attributes and its ids render to, each counted once however many rows hold it, and
/// what its batches hold of every text column. An export names a string, a location or a
/// stack by index as often as it likes, so a few bytes can describe text of any size; the
/// bound is checked while the text is written.
const MAX_PROFILES_EXPORT_TEXT_BYTES: usize = 4 * MAX_PROFILES_MESSAGE_BYTES;

/// Sample observations one profiles export may hold: the rows it would be stored as, those
/// of a rejected profile too. A row takes memory of its own, and one sample can list
/// millions of values in a few megabytes.
const MAX_PROFILES_EXPORT_ROWS: usize = 1024 * 1024;

/// Largest OTLP profiles message the gRPC receiver accepts: the logs receiver's bound, which
/// is also the bound on an OTLP/HTTP body.
pub const MAX_PROFILES_MESSAGE_BYTES: usize = MAX_LOGS_MESSAGE_BYTES;

/// The bounds of one export's rows.
const LIMITS: Limits = Limits {
    batch_rows: MAX_PROFILES_BATCH_ROWS,
    export_rows: MAX_PROFILES_EXPORT_ROWS,
    export_string_bytes: MAX_PROFILES_EXPORT_TEXT_BYTES,
};

/// Sample observations committed to each profiles store dataset. Ingest throughput is its
/// rate.
static SAMPLES_WRITTEN: LazyLock<Counter<u64>> = LazyLock::new(|| {
    METER
        .u64_counter("otlp_profile_samples_written")
        .with_description(
            "Cumulative number of OpenTelemetry profile sample observations written to each profiles dataset.",
        )
        .build()
});

/// Publishes `otlp_profile_samples_written` as 0 for the profiles dataset `table`, once
/// its table is registered and takes writes. No sample is written yet, and a series that
/// is absent until the first export leaves a dashboard empty and an alert on the rate
/// nothing to read. The count is the process's: a dataset that is loaded again goes on
/// from what it had.
pub(crate) fn publish_no_samples_written(table: &TableReference) {
    SAMPLES_WRITTEN.add(0, &[MetricLabel::new("dataset", table.to_string())]);
}

/// P2: the partial-success message for the profiles of an export that were not stored.
/// `rejection` is why the first of them was not.
#[must_use]
pub fn rejected_profiles_message(rejected: usize, rejection: &Rejection) -> String {
    let profiles = if rejected == 1 {
        "1 profile was"
    } else {
        &format!("{rejected} profiles were")
    };
    format!("{profiles} rejected and not stored. The first rejected profile: {rejection}.")
}

/// What an export is told when none of its profiles was stored.
#[must_use]
pub fn all_profiles_rejected_message(rejected: usize, rejection: &Rejection) -> String {
    let profiles = if rejected == 1 {
        "The export's profile was"
    } else {
        &format!("All {rejected} profiles of the export were")
    };
    format!("{profiles} rejected and not stored. The first rejected profile: {rejection}.")
}

/// What an export is told when none of it can be stored: its dictionary cannot be read, or
/// it takes more text or holds more sample observations than an export may. `None` for an
/// error that is not the export's.
#[must_use]
pub fn refused_export_message(error: &StoreError) -> Option<String> {
    match error {
        StoreError::UnreadableDictionary { source } => Some(format!(
            "The OpenTelemetry profiles export was not stored: its {source}, so no index in the export can be read. Send an OTLP Profiles development version 1 export. See: {OTLP_DOCS}"
        )),
        StoreError::ExportTooLarge { limit } => Some(format!(
            "The OpenTelemetry profiles export was not stored: the text of its rows, such as their stacks and attributes, is more than {limit} bytes. Send its profiles in smaller exports. See: {OTLP_DOCS}"
        )),
        StoreError::TooManyRows { limit } => Some(format!(
            "The OpenTelemetry profiles export was not stored: it holds more than {limit} sample observations. Send its profiles in smaller exports. See: {OTLP_DOCS}"
        )),
        StoreError::Batch { .. } => None,
    }
}

/// The error of an export as [`run_batch_builder`] answers it: `INVALID_ARGUMENT`, with what
/// the sender can change, for an export refused for what it holds, and `INTERNAL` for a
/// failure to assemble its batches, whatever kind of error Arrow reports that as. The
/// export is not at fault for the second, and its sender is not told that it is.
fn export_error(error: &StoreError) -> ArrowError {
    match refused_export_message(error) {
        Some(message) => ArrowError::InvalidArgumentError(message),
        None => ArrowError::ComputeError(error.to_string()),
    }
}

/// The batches of `request`, or its error as [`export_error`] gives it.
fn build_batches(
    request: &ExportProfilesServiceRequest,
    received_unix_nano: u64,
    limits: &Limits,
) -> Result<Batches, ArrowError> {
    export_to_batches(request, received_unix_nano, limits).map_err(|error| export_error(&error))
}

/// Most development versions whose refusal is logged. Each is logged once, and a sender
/// chooses the version it declares, so the count is bounded.
const MAX_WARNED_VERSIONS: usize = 8;

/// The refusals already logged: the declared versions, and whether a repeated and a malformed
/// declaration were.
#[derive(Default)]
struct WarnedRefusals {
    versions: Vec<String>,
    repeated: bool,
    malformed: bool,
}

static WARNED_REFUSALS: LazyLock<parking_lot::Mutex<WarnedRefusals>> =
    LazyLock::new(parking_lot::Mutex::default);

impl WarnedRefusals {
    /// Whether `error` is logged now: the first time for its version, up to
    /// [`MAX_WARNED_VERSIONS`] versions, or for its kind.
    fn first(&mut self, error: &VersionError) -> bool {
        match error {
            VersionError::Unsupported { version } => {
                if self.versions.len() >= MAX_WARNED_VERSIONS || self.versions.contains(version) {
                    return false;
                }
                self.versions.push(version.clone());
                true
            }
            VersionError::Repeated { .. } => !std::mem::replace(&mut self.repeated, true),
            VersionError::Malformed { .. } => !std::mem::replace(&mut self.malformed, true),
        }
    }
}

/// P1: what an export is told when the OTLP Profiles development version it declares stops
/// Spice from reading it. Exporters do not retry the refusal.
#[must_use]
pub fn development_version_refusal_message(error: &VersionError) -> String {
    let supported = otlp_profiles::version::SUPPORTED_VERSION;
    match error {
        VersionError::Unsupported { version } => format!(
            "This export declares OTLP Profiles development version {version}, and this version of Spice reads version {supported}, so the export was not stored. Upgrade Spice, or send version {supported}. See: {OTLP_DOCS}"
        ),
        VersionError::Malformed { value } => format!(
            "This export's `{HTTP_HEADER}` header is '{value}', which is not a development version, so the export was not stored. Send `{HTTP_HEADER}: {supported}`, or leave the header out. See: {OTLP_DOCS}"
        ),
        VersionError::Repeated { count } => format!(
            "This export sends the `{HTTP_HEADER}` header {count} times, so its development version is unknown and the export was not stored. Send the header once, or leave it out. See: {OTLP_DOCS}"
        ),
    }
}

/// W1: the warning for the first export refused for `error`. The sender drops what was
/// refused, so the operator must learn of it from Spice.
#[must_use]
pub fn development_version_warning(error: &VersionError) -> String {
    let supported = otlp_profiles::version::SUPPORTED_VERSION;
    match error {
        VersionError::Unsupported { version } => format!(
            "OpenTelemetry profiles exports that declare development version {version} are refused, and their profiles are lost: this version of Spice reads version {supported}. Upgrade Spice. See: {OTLP_DOCS}"
        ),
        VersionError::Malformed { .. } | VersionError::Repeated { .. } => format!(
            "OpenTelemetry profiles exports whose `{HTTP_HEADER}` header is not one development version are refused, and their profiles are lost. Send `{HTTP_HEADER}: {supported}`, or leave the header out. See: {OTLP_DOCS}"
        ),
    }
}

/// The refusal of an export for the OTLP Profiles development version its request headers
/// (gRPC metadata) declare, or `None` when Spice reads it: an export that declares none is
/// version 1. Checked before any of the export is decoded, as OTLP requires.
#[must_use]
pub fn development_version_refusal(headers: &HeaderMap) -> Option<String> {
    let values = headers
        .get_all(GRPC_METADATA)
        .iter()
        .map(HeaderValue::as_bytes);
    let error = check_development_version(values).err()?;
    if WARNED_REFUSALS.lock().first(&error) {
        tracing::warn!("{}", development_version_warning(&error));
    }
    Some(development_version_refusal_message(&error))
}

/// The OpenTelemetry profiles ingest service (the `ProfilesService::export` handler).
pub struct ProfilesIngestService {
    /// The `from: otlp:profiles` datasets every export is stored in.
    pub(crate) store: SignalStore,
    /// The bounds of one export's rows: [`LIMITS`], but in a test of a bound.
    pub(crate) limits: Limits,
}

#[async_trait]
impl ProfilesService for ProfilesIngestService {
    async fn export(
        &self,
        request: Request<ExportProfilesServiceRequest>,
    ) -> std::result::Result<Response<ExportProfilesServiceResponse>, Status> {
        crate::auth::write_access::ensure_otlp_grpc_write_access().await?;
        let request = request.into_inner();
        let profiles = profile_count(&request);
        if profiles == 0 {
            return Ok(Response::new(ExportProfilesServiceResponse::default()));
        }
        let targets = self.store.ready_targets().await?;
        // Built on the rayon pool: an export can hold hundreds of thousands of samples, and
        // converting them on the gRPC or HTTP runtime would stall every other request it
        // serves, including `/health`.
        let received_unix_nano = now_unix_nanos();
        let limits = self.limits;
        let Batches {
            batches,
            rows,
            rejected,
            first_rejection,
        } = run_batch_builder(OtlpSignal::Profiles, request, move |request| {
            build_batches(request, received_unix_nano, &limits)
        })
        .await?;
        let rejection = first_rejection.filter(|_| rejected > 0);
        if batches.is_empty() {
            // Nothing to store: every profile was rejected, or the stored ones hold no sample.
            return match rejection {
                Some(rejection) if rejected == profiles => Err(Status::invalid_argument(
                    all_profiles_rejected_message(rejected, &rejection),
                )),
                rejection => Ok(Response::new(response(rejected, rejection.as_ref()))),
            };
        }
        self.store.store(&targets, &batches, rows).await?;
        Ok(Response::new(response(rejected, rejection.as_ref())))
    }
}

/// The response to an export of which `rejected` profiles were not stored.
fn response(rejected: usize, rejection: Option<&Rejection>) -> ExportProfilesServiceResponse {
    ExportProfilesServiceResponse {
        partial_success: rejection.map(|rejection| ExportProfilesPartialSuccess {
            rejected_profiles: i64::try_from(rejected).unwrap_or(i64::MAX),
            error_message: rejected_profiles_message(rejected, rejection),
        }),
    }
}

/// Builds the OpenTelemetry profiles ingest service.
///
/// Exposed so the handler can be driven directly (e.g. in tests) without a gRPC transport;
/// production wiring goes through `create_profiles_service`.
#[must_use]
pub fn build_profiles_service(
    datafusion: Arc<dyn QueryEngine>,
    runtime: Option<Weak<Runtime>>,
) -> ProfilesIngestService {
    crate::otlp_staging::check_settings();
    ProfilesIngestService {
        store: SignalStore::new(OtlpSignal::Profiles, datafusion, runtime, &SAMPLES_WRITTEN),
        limits: LIMITS,
    }
}

/// Creates the OpenTelemetry `ProfilesService` server for the Flight gRPC port.
#[must_use]
pub(crate) fn create_profiles_service(
    datafusion: Arc<dyn QueryEngine>,
    runtime: Option<Weak<Runtime>>,
) -> crate::otlp_receiver::GrpcService<ProfilesIngestService> {
    grpc_service(build_profiles_service(datafusion, runtime))
}

/// `service` as the Flight gRPC port serves it, with the bound of one message.
fn grpc_service(
    service: ProfilesIngestService,
) -> crate::otlp_receiver::GrpcService<ProfilesIngestService> {
    crate::otlp_receiver::GrpcService::new(service, Some(MAX_PROFILES_MESSAGE_BYTES))
}

#[cfg(test)]
mod tests;
