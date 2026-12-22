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

#![cfg(target_os = "linux")]

use opentelemetry_sdk::metrics::SdkMeterProvider;
use prometheus::{Registry, TextEncoder};
use runtime_async::ManagedTokioRuntime;

// This test has its own process because registration uses the global meter.
#[test]
fn scrape_reports_runtime_cpu_and_wait() {
    let registry = Registry::new();
    let exporter = opentelemetry_prometheus::exporter()
        .with_registry(registry.clone())
        .without_scope_info()
        .without_units()
        .without_counter_suffixes()
        .without_target_info()
        .build()
        .expect("register Prometheus exporter");
    let provider = SdkMeterProvider::builder().with_reader(exporter).build();
    opentelemetry::global::set_meter_provider(provider);

    let runtimes = [
        ("otlp_ingest", "otlp-ingest"),
        ("interactive", "query-interactive"),
    ]
    .map(|(label, name)| {
        let runtime = ManagedTokioRuntime::builder()
            .with_thread_name(name)
            .with_worker_threads(1)
            .build()
            .expect("start dedicated runtime");
        // Wait for the worker to exist in procfs before collecting.
        let handle = runtime.handle();
        handle
            .block_on(handle.spawn(async {}))
            .expect("start worker");
        (label, runtime)
    });
    telemetry::register_tokio_runtime_metrics(
        runtimes
            .iter()
            .map(|(label, rt)| (*label, rt.handle().clone()))
            .collect(),
    );

    let text = TextEncoder::new()
        .encode_to_string(&registry.gather())
        .expect("encode Prometheus text");
    for (name, kind) in [
        ("tokio_runtime_cpu_seconds", "counter"),
        ("tokio_runtime_cpu_wait_seconds", "counter"),
        ("tokio_runtime_workers", "gauge"),
        ("tokio_runtime_alive_tasks", "gauge"),
        ("tokio_runtime_global_queue_depth", "gauge"),
    ] {
        assert!(text.contains(&format!("# TYPE {name} {kind}\n")), "{text}");
        for label in ["otlp_ingest", "interactive"] {
            let prefix = format!("{name}{{runtime=\"{label}\"}} ");
            assert!(text.lines().any(|line| line.starts_with(&prefix)), "{text}");
        }
    }
}
