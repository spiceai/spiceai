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

//! OTLP metrics ingest and query benchmark against a running `spiced`.
//!
//! Concurrent writers send OTLP/gRPC metric exports over a fixed set of series, each
//! point a new `(time_unix_nano, series)` key, while query clients run metrics
//! queries over HTTP. After the writers stop, the run waits until the table holds
//! exactly the acknowledged points, then times each query family on a quiet table.

use std::{
    collections::BTreeMap,
    path::PathBuf,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use anyhow::{Context, Result, bail, ensure};
use clap::Parser;
use opentelemetry_proto::tonic::{
    collector::metrics::v1::{
        ExportMetricsServiceRequest, metrics_service_client::MetricsServiceClient,
    },
    common::v1::{AnyValue, InstrumentationScope, KeyValue, any_value::Value},
    metrics::v1::{
        AggregationTemporality, Gauge, Metric, NumberDataPoint, ResourceMetrics, ScopeMetrics, Sum,
        metric::Data, number_data_point,
    },
    resource::v1::Resource,
};
use serde::Serialize;
use tokio::sync::Mutex;
use tonic::transport::{Channel, Endpoint};

const NANOS_PER_SEC: u64 = 1_000_000_000;
/// How far back from the newest point the windowed query families look.
const WINDOW_NANOS: u64 = 15 * 60 * NANOS_PER_SEC;

#[derive(Parser, Debug, Clone, Serialize)]
#[command(about = "OTLP metrics ingest and query benchmark against a running spiced")]
struct Args {
    /// OTLP/gRPC endpoint of the instance under test (`spiced` serves it on its Flight port).
    #[arg(long, default_value = "http://127.0.0.1:50051")]
    grpc: String,
    /// HTTP endpoint of the instance under test, for `/v1/sql`.
    #[arg(long, default_value = "http://127.0.0.1:8090")]
    http: String,
    /// The dataset the metrics land in.
    #[arg(long, default_value = "otel_metrics")]
    dataset: String,
    /// Concurrent export writers, each with its own gRPC connection.
    #[arg(long, default_value_t = 16)]
    writers: usize,
    /// Distinct series.
    #[arg(long, default_value_t = 50_000)]
    series: u64,
    /// Distinct metric names; series are spread over them.
    #[arg(long, default_value_t = 200)]
    metrics: u64,
    /// Distinct `service.name` resources; series are spread over them.
    #[arg(long, default_value_t = 50)]
    services: u64,
    /// Data points per export.
    #[arg(long, default_value_t = 2_000)]
    points_per_export: u64,
    /// Seconds of series time between one series' consecutive points.
    #[arg(long, default_value_t = 10)]
    step_secs: u64,
    /// Seconds the writers run.
    #[arg(long, default_value_t = 120)]
    duration_secs: u64,
    /// Offered load in points per second, shared by the writers: each export is
    /// sent when its points are due, and its latency counts from then, so a
    /// backlog shows in the latencies rather than lowering the rate. 0: each
    /// writer sends its next export as soon as the last one returns.
    #[arg(long, default_value_t = 0)]
    rate: u64,
    /// Stop once this many distinct points have been sent, if sooner than
    /// `--duration-secs`, so runs being compared query tables of one size. 0: no cap.
    #[arg(long, default_value_t = 0)]
    max_points: u64,
    /// Seconds one export may wait for its reply before it counts as failed.
    #[arg(long, default_value_t = 60)]
    export_timeout_secs: u64,
    /// Out of every 1,000 acknowledged exports, how many are sent again unchanged, as a
    /// collector retry does. A resent point replaces the stored one.
    #[arg(long, default_value_t = 0)]
    resend_per_mille: u64,
    /// Query clients while the writers run.
    #[arg(long, default_value_t = 2)]
    query_clients: usize,
    /// Queries of each family after the writers stop.
    #[arg(long, default_value_t = 1_000)]
    quiet_queries: usize,
    /// Seconds to wait after the writers stop for the table to hold every acknowledged point.
    #[arg(long, default_value_t = 300)]
    drain_timeout_secs: u64,
    /// Seed for point values and resend choices.
    #[arg(long, default_value_t = 42)]
    seed: u64,
    /// Where to write the JSON result.
    #[arg(long)]
    out: Option<PathBuf>,
}

/// A deterministic 64-bit mix (`SplitMix64`'s finalizer).
fn mix(mut x: u64) -> u64 {
    x = x.wrapping_add(0x9E37_79B9_7F4A_7C15);
    x = (x ^ (x >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    x = (x ^ (x >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    x ^ (x >> 31)
}

fn string_attr(key: &str, value: String) -> KeyValue {
    KeyValue {
        key: key.to_string(),
        value: Some(AnyValue {
            value: Some(Value::StringValue(value)),
        }),
        ..Default::default()
    }
}

fn metric_name(metric: u64) -> String {
    format!("bench.metric.{metric}")
}

/// The point time of series slot `slot`: each pass over every series advances one step.
fn slot_time(args: &Args, start_ns: u64, slot: u64) -> u64 {
    start_ns + (slot / args.series) * args.step_secs * NANOS_PER_SEC
}

/// One export of the slots `[first, first + n)`, grouped by service, then metric.
fn build_export(args: &Args, start_ns: u64, first: u64, n: u64) -> ExportMetricsServiceRequest {
    let mut by_service: BTreeMap<u64, BTreeMap<u64, Vec<NumberDataPoint>>> = BTreeMap::new();
    for slot in first..first + n {
        let series = slot % args.series;
        let metric = series % args.metrics;
        let service = series % args.services;
        let time = slot_time(args, start_ns, slot);
        let value = mix(args.seed ^ slot);
        let point = NumberDataPoint {
            attributes: vec![
                string_attr("series", series.to_string()),
                string_attr("host", format!("host-{}", series % (args.services * 10))),
            ],
            start_time_unix_nano: start_ns,
            time_unix_nano: time,
            value: Some(if metric.is_multiple_of(2) {
                number_data_point::Value::AsDouble(
                    f64::from(u32::try_from(value >> 40).unwrap_or(0)) / 16.0,
                )
            } else {
                number_data_point::Value::AsInt(i64::try_from(value >> 16).unwrap_or(0))
            }),
            ..Default::default()
        };
        by_service
            .entry(service)
            .or_default()
            .entry(metric)
            .or_default()
            .push(point);
    }
    let resource_metrics = by_service
        .into_iter()
        .map(|(service, metrics)| ResourceMetrics {
            resource: Some(Resource {
                attributes: vec![string_attr("service.name", format!("svc-{service}"))],
                ..Default::default()
            }),
            scope_metrics: vec![ScopeMetrics {
                scope: Some(InstrumentationScope {
                    name: "otlp-metrics-bench".to_string(),
                    version: "1".to_string(),
                    ..Default::default()
                }),
                metrics: metrics
                    .into_iter()
                    .map(|(metric, data_points)| Metric {
                        name: metric_name(metric),
                        unit: "1".to_string(),
                        data: Some(if metric % 2 == 0 {
                            Data::Gauge(Gauge { data_points })
                        } else {
                            Data::Sum(Sum {
                                data_points,
                                aggregation_temporality: AggregationTemporality::Cumulative.into(),
                                is_monotonic: true,
                            })
                        }),
                        ..Default::default()
                    })
                    .collect(),
                ..Default::default()
            }],
            ..Default::default()
        })
        .collect();
    ExportMetricsServiceRequest { resource_metrics }
}

#[derive(Default)]
struct Samples(Vec<f64>);

#[derive(Serialize)]
struct Latency {
    label: String,
    samples: usize,
    /// `None` below 1,000 samples, where a P99 has fewer than 10 samples beyond it.
    p99_ms: Option<f64>,
    /// `None` below 10,000 samples.
    p999_ms: Option<f64>,
    max_ms: f64,
}

impl Samples {
    fn summarize(&self, label: &str) -> Latency {
        let mut sorted = self.0.clone();
        sorted.sort_by(f64::total_cmp);
        let n = sorted.len();
        let rank = |q: f64, min: usize| -> Option<f64> {
            if n < min {
                return None;
            }
            #[expect(
                clippy::cast_precision_loss,
                clippy::cast_possible_truncation,
                clippy::cast_sign_loss,
                reason = "a sample count far below 2^52, and a rank inside it"
            )]
            let index = ((q * n as f64).ceil() as usize).clamp(1, n) - 1;
            sorted.get(index).copied()
        };
        Latency {
            label: label.to_string(),
            samples: n,
            p99_ms: rank(0.99, 1_000),
            p999_ms: rank(0.999, 10_000),
            max_ms: sorted.last().copied().unwrap_or(0.0),
        }
    }
}

fn millis(elapsed: Duration) -> f64 {
    elapsed.as_secs_f64() * 1_000.0
}

struct Shared {
    args: Args,
    start_ns: u64,
    /// When the writers start; `--rate` schedules exports from here.
    started: Instant,
    cursor: AtomicU64,
    stop: AtomicBool,
    acked_points: AtomicU64,
    resent_exports: AtomicU64,
    failed_exports: AtomicU64,
    rejected_points: AtomicU64,
    export_latency: Mutex<Samples>,
}

async fn connect(grpc: &str) -> Result<MetricsServiceClient<Channel>> {
    let channel = Endpoint::from_shared(grpc.to_string())?
        .connect_timeout(Duration::from_secs(10))
        .connect()
        .await
        .with_context(|| format!("connect to OTLP/gRPC at {grpc}"))?;
    Ok(MetricsServiceClient::new(channel)
        .max_decoding_message_size(64 << 20)
        .max_encoding_message_size(64 << 20))
}

/// Sends one export; the points the server acknowledged, or `None` when it failed.
async fn send(
    shared: &Shared,
    client: &mut MetricsServiceClient<Channel>,
    request: ExportMetricsServiceRequest,
    points: u64,
    due: Instant,
) -> Option<u64> {
    let started = Instant::now();
    let outcome = tokio::time::timeout(
        Duration::from_secs(shared.args.export_timeout_secs),
        client.export(request),
    )
    .await;
    let elapsed = started.elapsed();
    shared
        .export_latency
        .lock()
        .await
        .0
        .push(millis(due.elapsed()));
    match outcome {
        Ok(Ok(response)) => {
            let rejected = response.into_inner().partial_success.map_or(0, |partial| {
                u64::try_from(partial.rejected_data_points).unwrap_or(0)
            });
            shared
                .rejected_points
                .fetch_add(rejected, Ordering::Relaxed);
            Some(points.saturating_sub(rejected))
        }
        Ok(Err(status)) => {
            eprintln!("export failed: {status}");
            shared.failed_exports.fetch_add(1, Ordering::Relaxed);
            None
        }
        Err(_) => {
            eprintln!("export timed out after {elapsed:?}");
            shared.failed_exports.fetch_add(1, Ordering::Relaxed);
            None
        }
    }
}

async fn writer(shared: Arc<Shared>) -> Result<()> {
    let mut client = connect(&shared.args.grpc).await?;
    let n = shared.args.points_per_export;
    while !shared.stop.load(Ordering::Relaxed) {
        let first = shared.cursor.fetch_add(n, Ordering::Relaxed);
        let max = shared.args.max_points;
        if max != 0 && first.saturating_add(n) > max {
            break;
        }
        let due = if shared.args.rate == 0 {
            Instant::now()
        } else {
            let nanos =
                u128::from(first) * u128::from(NANOS_PER_SEC) / u128::from(shared.args.rate);
            let due =
                shared.started + Duration::from_nanos(u64::try_from(nanos).unwrap_or(u64::MAX));
            tokio::time::sleep_until(due.into()).await;
            due
        };
        let request = build_export(&shared.args, shared.start_ns, first, n);
        let Some(acked) = send(&shared, &mut client, request, n, due).await else {
            // A failed export's points are not acknowledged; reconnect, as a collector does.
            client = connect(&shared.args.grpc).await?;
            continue;
        };
        shared.acked_points.fetch_add(acked, Ordering::Relaxed);
        if mix(shared.args.seed ^ first ^ 0x5EED) % 1_000 < shared.args.resend_per_mille {
            let again = build_export(&shared.args, shared.start_ns, first, n);
            if let Some(again_acked) = send(&shared, &mut client, again, n, Instant::now()).await {
                shared.resent_exports.fetch_add(1, Ordering::Relaxed);
                // The same points again: the export has stored as many distinct
                // points as the send that accepted the most.
                shared
                    .acked_points
                    .fetch_add(again_acked.saturating_sub(acked), Ordering::Relaxed);
            }
        }
    }
    Ok(())
}

struct Sql {
    http: reqwest::Client,
    url: String,
}

impl Sql {
    async fn rows(&self, sql: &str) -> Result<Vec<serde_json::Value>> {
        let response = self
            .http
            .post(&self.url)
            .header("Content-Type", "text/plain")
            .header("Accept", "application/json")
            .header("Cache-Control", "no-cache")
            .body(sql.to_string())
            .send()
            .await?;
        let status = response.status();
        let body = response.text().await?;
        ensure!(
            status.is_success(),
            "query failed ({status}): {sql}: {body}"
        );
        serde_json::from_str::<Vec<serde_json::Value>>(&body)
            .with_context(|| format!("parse the answer to {sql}"))
    }

    async fn count(&self, dataset: &str) -> Result<u64> {
        self.count_of(&format!("SELECT count(*) AS n FROM {dataset}"))
            .await
    }

    /// Distinct `(time_unix_nano, series_hash)` keys: one per acknowledged point
    /// when nothing is lost, whether or not resent points were stored twice.
    async fn distinct_points(&self, dataset: &str) -> Result<u64> {
        self.count_of(&format!(
            "SELECT count(*) AS n FROM (SELECT DISTINCT time_unix_nano, series_hash FROM {dataset})"
        ))
        .await
    }

    async fn count_of(&self, query: &str) -> Result<u64> {
        let rows = self.rows(query).await?;
        rows.first()
            .and_then(|row| row.get("n"))
            .and_then(serde_json::Value::as_u64)
            .context("count(*) returned no `n`")
    }
}

/// Keys of stored points, for the point and series query families.
async fn sample_keys(sql: &Sql, dataset: &str) -> Result<Vec<(u64, u64)>> {
    for _ in 0..600 {
        let Ok(rows) = sql
            .rows(&format!(
                "SELECT series_hash, time_unix_nano FROM {dataset} LIMIT 256"
            ))
            .await
        else {
            tokio::time::sleep(Duration::from_millis(100)).await;
            continue;
        };
        let keys: Vec<(u64, u64)> = rows
            .iter()
            .filter_map(|row| {
                Some((
                    row.get("series_hash")?.as_u64()?,
                    row.get("time_unix_nano")?.as_u64()?,
                ))
            })
            .collect();
        if !keys.is_empty() {
            return Ok(keys);
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    bail!("no stored points to sample keys from")
}

const FAMILIES: [&str; 4] = [
    "pk_point",
    "series_recent",
    "metric_window",
    "service_rollup",
];

/// The `i`th query of `family`. A `pk_point` query must find its row.
fn query(shared: &Shared, keys: &[(u64, u64)], family: &str, i: u64) -> String {
    let args = &shared.args;
    let dataset = &args.dataset;
    let pick = mix(args.seed ^ i);
    #[expect(
        clippy::cast_possible_truncation,
        reason = "the remainder of a division by the key count fits in usize"
    )]
    let (series_hash, time) = keys[(pick % keys.len() as u64) as usize];
    let head = slot_time(args, shared.start_ns, shared.cursor.load(Ordering::Relaxed));
    let since = head.saturating_sub(WINDOW_NANOS);
    match family {
        "pk_point" => format!(
            "SELECT value_double, value_int FROM {dataset} WHERE series_hash = {series_hash} AND time_unix_nano = {time}"
        ),
        "series_recent" => format!(
            "SELECT time_unix_nano, value_double, value_int FROM {dataset} WHERE series_hash = {series_hash} ORDER BY time_unix_nano DESC LIMIT 10"
        ),
        "metric_window" => format!(
            "SELECT count(*) AS n, avg(coalesce(value_double, CAST(value_int AS DOUBLE))) AS mean FROM {dataset} WHERE metric_name = '{}' AND time_unix_nano >= {since}",
            metric_name(pick % args.metrics)
        ),
        _ => format!(
            "SELECT metric_name, count(*) AS n FROM {dataset} WHERE resource_attributes LIKE '%\"svc-{}\"%' AND time_unix_nano >= {since} GROUP BY metric_name",
            pick % args.services
        ),
    }
}

/// Runs `family`'s `i`th query; its latency, and whether a `pk_point` query found its row.
async fn run_query(
    sql: &Sql,
    shared: &Shared,
    keys: &[(u64, u64)],
    family: &str,
    i: u64,
) -> Result<(f64, bool)> {
    let text = query(shared, keys, family, i);
    let started = Instant::now();
    let rows = sql.rows(&text).await?;
    Ok((
        millis(started.elapsed()),
        family != "pk_point" || rows.len() == 1,
    ))
}

#[derive(Default)]
struct QueryTally {
    latency: BTreeMap<&'static str, Samples>,
    missing_pk_rows: u64,
}

async fn query_client(
    shared: Arc<Shared>,
    sql: Arc<Sql>,
    keys: Arc<Vec<(u64, u64)>>,
    client: u64,
) -> Result<QueryTally> {
    let mut tally = QueryTally::default();
    let mut i = client << 32;
    while !shared.stop.load(Ordering::Relaxed) {
        for family in FAMILIES {
            let (ms, found) = run_query(&sql, &shared, &keys, family, i).await?;
            tally.latency.entry(family).or_default().0.push(ms);
            tally.missing_pk_rows += u64::from(!found);
            i += 1;
        }
    }
    Ok(tally)
}

#[derive(Serialize)]
struct Report {
    args: Args,
    exports: usize,
    failed_exports: u64,
    resent_exports: u64,
    rejected_points: u64,
    acked_points: u64,
    ingest_s: f64,
    points_per_s: f64,
    drain_s: f64,
    stored_points: u64,
    distinct_points: u64,
    missing_pk_rows: u64,
    latencies: Vec<Latency>,
}

#[tokio::main]
async fn main() -> Result<()> {
    let args = Args::parse();
    ensure!(
        args.series > 0 && args.metrics > 0 && args.services > 0,
        "series, metrics and services must be positive"
    );
    let sql = Arc::new(Sql {
        http: reqwest::Client::builder()
            .timeout(Duration::from_secs(120))
            .build()?,
        url: format!("{}/v1/sql", args.http.trim_end_matches('/')),
    });
    // An OTLP dataset registers its table at the first export it takes.
    if let Ok(before) = sql.count(&args.dataset).await {
        ensure!(
            before == 0,
            "dataset '{}' already holds {before} rows; start from an empty one",
            args.dataset
        );
    }

    let start_ns = u64::try_from(SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos())?;
    let shared = Arc::new(Shared {
        args: args.clone(),
        start_ns,
        started: Instant::now(),
        cursor: AtomicU64::new(0),
        stop: AtomicBool::new(false),
        acked_points: AtomicU64::new(0),
        resent_exports: AtomicU64::new(0),
        failed_exports: AtomicU64::new(0),
        rejected_points: AtomicU64::new(0),
        export_latency: Mutex::new(Samples::default()),
    });

    let started = shared.started;
    let writers: Vec<_> = (0..args.writers)
        .map(|_| tokio::spawn(writer(Arc::clone(&shared))))
        .collect();
    let keys = Arc::new(sample_keys(&sql, &args.dataset).await?);
    let clients: Vec<_> = (0..args.query_clients as u64)
        .map(|client| {
            tokio::spawn(query_client(
                Arc::clone(&shared),
                Arc::clone(&sql),
                Arc::clone(&keys),
                client,
            ))
        })
        .collect();

    let duration = Duration::from_secs(args.duration_secs);
    while started.elapsed() < duration && !writers.iter().all(tokio::task::JoinHandle::is_finished)
    {
        tokio::time::sleep(
            Duration::from_millis(100).min(duration.saturating_sub(started.elapsed())),
        )
        .await;
    }
    shared.stop.store(true, Ordering::Relaxed);
    for writer in writers {
        writer.await??;
    }
    let ingest_s = started.elapsed().as_secs_f64();
    let mut concurrent = QueryTally::default();
    for client in clients {
        let tally = client.await??;
        concurrent.missing_pk_rows += tally.missing_pk_rows;
        for (family, samples) in tally.latency {
            concurrent
                .latency
                .entry(family)
                .or_default()
                .0
                .extend(samples.0);
        }
    }

    // Every acknowledged point is a distinct key, and a resent one replaces itself.
    let acked = shared.acked_points.load(Ordering::Relaxed);
    let drain_started = Instant::now();
    let mut stored = sql.count(&args.dataset).await?;
    while stored != acked && drain_started.elapsed() < Duration::from_secs(args.drain_timeout_secs)
    {
        tokio::time::sleep(Duration::from_millis(250)).await;
        stored = sql.count(&args.dataset).await?;
    }
    let drain_s = drain_started.elapsed().as_secs_f64();
    let distinct = sql.distinct_points(&args.dataset).await?;

    let keys = Arc::new(sample_keys(&sql, &args.dataset).await?);
    let mut quiet = QueryTally::default();
    for family in FAMILIES {
        for i in 0..args.quiet_queries as u64 {
            let (ms, found) = run_query(&sql, &shared, &keys, family, (1 << 48) | i).await?;
            quiet.latency.entry(family).or_default().0.push(ms);
            quiet.missing_pk_rows += u64::from(!found);
        }
    }

    let export_latency = shared.export_latency.lock().await;
    let mut latencies = vec![export_latency.summarize("export")];
    for (phase, tally) in [("concurrent", &concurrent), ("quiet", &quiet)] {
        for (family, samples) in &tally.latency {
            latencies.push(samples.summarize(&format!("{phase}_{family}")));
        }
    }
    #[expect(clippy::cast_precision_loss, reason = "a point count far below 2^52")]
    let points_per_s = acked as f64 / ingest_s;
    let report = Report {
        args: args.clone(),
        exports: export_latency.0.len(),
        failed_exports: shared.failed_exports.load(Ordering::Relaxed),
        resent_exports: shared.resent_exports.load(Ordering::Relaxed),
        rejected_points: shared.rejected_points.load(Ordering::Relaxed),
        acked_points: acked,
        ingest_s,
        points_per_s,
        drain_s,
        stored_points: stored,
        distinct_points: distinct,
        missing_pk_rows: concurrent.missing_pk_rows + quiet.missing_pk_rows,
        latencies,
    };
    drop(export_latency);

    println!(
        "throughput writers={} series={} points_per_export={} exports={} failed_exports={} resent_exports={} rejected_points={} acked_points={} ingest_s={:.3} points_per_s={:.1}",
        args.writers,
        args.series,
        args.points_per_export,
        report.exports,
        report.failed_exports,
        report.resent_exports,
        report.rejected_points,
        report.acked_points,
        report.ingest_s,
        report.points_per_s,
    );
    for latency in &report.latencies {
        println!(
            "latency label={} samples={} p99_ms={:?} p999_ms={:?} max_ms={:.3}",
            latency.label, latency.samples, latency.p99_ms, latency.p999_ms, latency.max_ms
        );
    }
    // Equal totals alone would pass a lost point offset by a duplicate one.
    let complete = stored == acked && distinct == acked && report.missing_pk_rows == 0;
    println!(
        "rowcheck acked_points={acked} stored_points={stored} distinct_points={distinct} missing_pk_rows={} drain_s={drain_s:.3} complete={complete}",
        report.missing_pk_rows
    );
    if let Some(out) = &args.out {
        std::fs::write(out, serde_json::to_vec_pretty(&report)?)?;
    }
    ensure!(
        complete,
        "the table does not hold exactly the acknowledged points"
    );
    Ok(())
}
