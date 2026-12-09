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

//! Sends the spans of the tasks `runtime.task_history` records to an
//! OpenTelemetry endpoint over OTLP, when
//! `runtime.telemetry.otel_exporter.signals` includes `traces`.
//!
//! The span exporter is part of the tracer provider, which is built before it
//! can send anything: a cluster executor learns its settings from the scheduler
//! after the subscriber exists. Until a [`TracesSink`] is armed, the spans
//! handed to it are dropped.

use std::collections::HashMap;
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use futures::future::Either;
use opentelemetry_sdk::{
    Resource,
    error::OTelSdkResult,
    trace::{SpanData, SpanExporter},
};
use runtime::otel_push_exporter::{self, OtelExporterConfig, OtlpTraceExporter};

/// Where task spans are sent once [`start`] arms it.
#[derive(Clone, Default)]
pub struct TracesSink(Arc<OnceLock<OtlpTraceExporter>>);

impl TracesSink {
    /// Sends every span exported from now on through `exporter`.
    ///
    /// Returns `false`, and keeps the exporter it has, when already armed.
    #[must_use]
    pub fn arm(&self, exporter: OtlpTraceExporter) -> bool {
        self.0.set(exporter).is_ok()
    }

    /// The span exporter that sends through this sink.
    #[must_use]
    pub fn exporter(&self) -> SinkExporter {
        SinkExporter(self.clone())
    }
}

/// A span exporter that sends through a [`TracesSink`], and drops what it is
/// given while the sink is unarmed.
pub struct SinkExporter(TracesSink);

impl std::fmt::Debug for SinkExporter {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SinkExporter")
            .field("armed", &self.0.0.get().is_some())
            .finish()
    }
}

impl SpanExporter for SinkExporter {
    fn export(&self, batch: Vec<SpanData>) -> impl Future<Output = OTelSdkResult> + Send {
        match self.0.0.get() {
            Some(exporter) => Either::Left(exporter.export(batch)),
            None => Either::Right(std::future::ready(Ok(()))),
        }
    }

    fn shutdown_with_timeout(&self, timeout: Duration) -> OTelSdkResult {
        self.0
            .0
            .get()
            .map_or(Ok(()), |exporter| exporter.shutdown_with_timeout(timeout))
    }

    fn shutdown(&self) -> OTelSdkResult {
        self.0.0.get().map_or(Ok(()), SpanExporter::shutdown)
    }

    fn force_flush(&self) -> OTelSdkResult {
        self.0.0.get().map_or(Ok(()), SpanExporter::force_flush)
    }

    /// Ignored: the armed exporter sends under the resource [`start`] gives it,
    /// the one exported logs and metrics carry, not the tracer provider's.
    fn set_resource(&mut self, _resource: &Resource) {}
}

/// Creates the exporter that sends to `config.endpoint` under `resource`, and
/// arms `sink` with it. `headers` must already have secret templates resolved.
///
/// Call it inside a Tokio runtime: the gRPC channel's connection worker is
/// spawned on it.
///
/// # Errors
///
/// Returns an error, and leaves `sink` unarmed, if the exporter cannot be
/// created.
pub fn start(
    sink: &TracesSink,
    config: &OtelExporterConfig,
    headers: HashMap<String, String>,
    resource: &Resource,
) -> Result<(), otel_push_exporter::Error> {
    let exporter = otel_push_exporter::create_otel_span_exporter(config, headers, resource)?;
    // An already armed sink keeps the exporter it has.
    let _ = sink.arm(exporter);
    Ok(())
}
