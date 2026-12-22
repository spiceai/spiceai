/*
Copyright 2026 The Spice.ai OSS Authors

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

use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::time::Duration;

/// Fixed reference targets where each sub-score equals 100 pts (no upper ceiling).
pub const REF_INGEST_ROWS_PER_SEC: f64 = 100_000.0;
pub const REF_INGEST_ROWS_PER_SEC_PER_CORE: f64 = 10_000.0;
pub const REF_INGEST_LATENCY_MS: f64 = 250.0;
pub const REF_QUERY_GEOMEAN_MS: f64 = 200.0;
pub const REF_FRESHNESS_LAG_MS: f64 = 1_000.0;
pub const REF_S3_OPS_PER_1M_ROWS: f64 = 500.0;

pub const WEIGHT_INGEST_THROUGHPUT: f64 = 0.30;
pub const WEIGHT_INGEST_LATENCY: f64 = 0.20;
pub const WEIGHT_QUERY_SEARCH: f64 = 0.25;
pub const WEIGHT_FRESHNESS: f64 = 0.15;
pub const WEIGHT_S3_EFFICIENCY: f64 = 0.10;

pub const MAX_ALLOWED_ERROR_RATE_PCT: f64 = 1.0;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LatencySummary {
    pub count: usize,
    pub min_ms: f64,
    pub p50_ms: f64,
    /// Statistically populated only when `count >= 1000`.
    pub p99_ms: Option<f64>,
    /// Statistically populated only when `count >= 10_000`.
    pub p999_ms: Option<f64>,
    pub max_ms: f64,
}

impl LatencySummary {
    #[must_use]
    pub fn from_durations(samples: &[Duration]) -> Self {
        Self::from_millis(
            &samples
                .iter()
                .map(|d| d.as_secs_f64() * 1000.0)
                .collect::<Vec<_>>(),
        )
    }

    #[must_use]
    pub fn from_millis(samples: &[f64]) -> Self {
        if samples.is_empty() {
            return Self {
                count: 0,
                min_ms: 0.0,
                p50_ms: 0.0,
                p99_ms: None,
                p999_ms: None,
                max_ms: 0.0,
            };
        }
        let mut sorted: Vec<f64> = samples.to_vec();
        sorted.sort_by(f64::total_cmp);
        let n = sorted.len();
        let pct = |p: f64| -> f64 {
            #[expect(
                clippy::cast_precision_loss,
                clippy::cast_possible_truncation,
                clippy::cast_sign_loss,
                reason = "sample counts are bounded in memory and p is in (0, 1)"
            )]
            let idx = ((p * (n as f64)).ceil() as usize)
                .saturating_sub(1)
                .min(n - 1);
            sorted[idx]
        };
        Self {
            count: n,
            min_ms: sorted[0],
            p50_ms: pct(0.50),
            p99_ms: (n >= 1000).then(|| pct(0.99)),
            p999_ms: (n >= 10_000).then(|| pct(0.999)),
            max_ms: sorted[n - 1],
        }
    }

    /// Primary headline tail latency: P99 when `count >= 1000`, otherwise `max`.
    #[must_use]
    pub fn headline_tail_ms(&self) -> f64 {
        self.p99_ms.unwrap_or(self.max_ms)
    }

    #[must_use]
    pub fn headline_tail_label(&self) -> &'static str {
        if self.p99_ms.is_some() { "P99" } else { "max" }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ScoreBreakdown {
    pub valid: bool,
    pub invalid_reason: Option<String>,
    pub overall_pts: f64,
    /// Per-core efficiency score: same weighted geometric mean with throughput normalized per CPU core.
    pub per_core_pts: f64,
    pub total_cores: usize,
    pub rows_per_sec_per_core: f64,
    pub ingest_throughput_pts: f64,
    pub ingest_per_core_pts: f64,
    pub ingest_latency_pts: f64,
    pub query_search_pts: f64,
    pub query_geomean_ms: f64,
    pub freshness_pts: f64,
    pub s3_efficiency_pts: f64,
}

/// Names a row-count mismatch. The run stays invalid either way, but when every node's surplus
/// fits in the rows of exports that got no reply, the likely cause is lost replies, not lost data.
fn row_count_mismatch_reason(ingest: &IngestMetrics, correctness: &CorrectnessMetrics) -> String {
    let expected = correctness.expected_rows;
    let surplus_within_timed_out_rows = ingest.timed_out_rows > 0
        && correctness.nodes.iter().all(|node| {
            node.observed_rows.is_some_and(|observed| {
                observed >= expected && observed - expected <= ingest.timed_out_rows
            })
        });
    if surplus_within_timed_out_rows {
        format!(
            "row count mismatch: nodes hold up to {} more rows than the {expected} acknowledged, \
             within the {} rows of exports that got no reply",
            correctness
                .nodes
                .iter()
                .filter_map(|node| node.observed_rows)
                .max()
                .map_or(0, |max| max - expected),
            ingest.timed_out_rows
        )
    } else {
        "row count mismatch".to_string()
    }
}

impl ScoreBreakdown {
    #[must_use]
    pub fn compute(
        ingest: &IngestMetrics,
        freshness: &FreshnessMetrics,
        queries: &[QueryMetric],
        storage: &StorageMetrics,
        correctness: &CorrectnessMetrics,
        total_cores: usize,
    ) -> Self {
        let mut invalid_reasons = Vec::new();
        if !correctness.all_nodes_match {
            invalid_reasons.push(row_count_mismatch_reason(ingest, correctness));
        }
        if ingest.acked_rows == 0 {
            invalid_reasons.push("zero rows ingested".to_string());
        }
        if ingest.error_rate_pct >= MAX_ALLOWED_ERROR_RATE_PCT {
            invalid_reasons.push(if ingest.timed_out_exports > 0 {
                format!(
                    "error rate {:.2}% >= 1% ({} exports got no reply in time)",
                    ingest.error_rate_pct, ingest.timed_out_exports
                )
            } else {
                format!("error rate {:.2}% >= 1%", ingest.error_rate_pct)
            });
        }
        if queries.iter().any(|q| q.post_ingest.count == 0) {
            invalid_reasons.push("query suite incomplete".to_string());
        }

        let cores = total_cores.max(1);
        #[expect(clippy::cast_precision_loss, reason = "core count fits in f64")]
        let rows_per_sec_per_core = ingest.sustained_rows_per_sec / cores as f64;

        let ingest_throughput_pts =
            100.0 * (ingest.sustained_rows_per_sec / REF_INGEST_ROWS_PER_SEC).max(0.001);
        let ingest_per_core_pts =
            100.0 * (rows_per_sec_per_core / REF_INGEST_ROWS_PER_SEC_PER_CORE).max(0.001);

        let export_tail = ingest.export_latency.headline_tail_ms().max(0.1);
        let ingest_latency_pts = 100.0 * (REF_INGEST_LATENCY_MS / export_tail);

        let query_tails: Vec<f64> = queries
            .iter()
            .filter(|q| q.post_ingest.count > 0)
            .map(|q| q.post_ingest.headline_tail_ms().max(0.1))
            .collect();
        let query_geomean_ms = if query_tails.is_empty() {
            0.0
        } else {
            #[expect(clippy::cast_precision_loss, reason = "small query count")]
            let mean_ln =
                query_tails.iter().map(|v| v.ln()).sum::<f64>() / query_tails.len() as f64;
            mean_ln.exp()
        };
        let query_search_pts = if query_geomean_ms > 0.0 {
            100.0 * (REF_QUERY_GEOMEAN_MS / query_geomean_ms)
        } else {
            0.1
        };

        let freshness_pts = if freshness.probe_latency.count > 0 {
            let lag = freshness.probe_latency.headline_tail_ms().max(1.0);
            100.0 * (REF_FRESHNESS_LAG_MS / lag)
        } else {
            // If probes were disabled or none completed, penalize conservatively.
            10.0
        };

        let s3_efficiency_pts = if storage.ops_per_1m_rows > 0.0 {
            100.0 * (REF_S3_OPS_PER_1M_ROWS / storage.ops_per_1m_rows.max(1.0))
        } else {
            // Local filesystem backend has no S3 proxy ops; keep neutral 100 pts.
            100.0
        };

        let shared_tail = (ingest_latency_pts / 100.0).powf(WEIGHT_INGEST_LATENCY)
            * (query_search_pts / 100.0).powf(WEIGHT_QUERY_SEARCH)
            * (freshness_pts / 100.0).powf(WEIGHT_FRESHNESS)
            * (s3_efficiency_pts / 100.0).powf(WEIGHT_S3_EFFICIENCY)
            * 100.0;

        let overall_pts =
            (ingest_throughput_pts / 100.0).powf(WEIGHT_INGEST_THROUGHPUT) * shared_tail;
        let per_core_pts =
            (ingest_per_core_pts / 100.0).powf(WEIGHT_INGEST_THROUGHPUT) * shared_tail;

        let valid = invalid_reasons.is_empty();
        let invalid_reason = (!valid).then(|| invalid_reasons.join("; "));

        Self {
            valid,
            invalid_reason,
            overall_pts,
            per_core_pts,
            total_cores: cores,
            rows_per_sec_per_core,
            ingest_throughput_pts,
            ingest_per_core_pts,
            ingest_latency_pts,
            query_search_pts,
            query_geomean_ms,
            freshness_pts,
            s3_efficiency_pts,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RunMetadata {
    pub run_id: String,
    pub timestamp_utc: String,
    pub label: String,
    pub spiced_path: String,
    pub spiced_version: String,
    pub git_sha: Option<String>,
    pub backend: String,
    pub s3_latency: String,
    pub nodes: usize,
    pub write_mode: String,
    pub writers: usize,
    pub batch_size: usize,
    pub duration_secs: u64,
    pub services: usize,
    pub seed: u64,
    pub partition_by: Vec<String>,
    /// HTTP/2 keepalive interval on the OTLP gRPC connections, when enabled.
    #[serde(default)]
    pub grpc_keepalive_secs: Option<u64>,
    /// Optional `runtime.query.memory_limit` configured in the generated Spicepod.
    #[serde(default)]
    pub memory_limit: Option<String>,
    pub cpu_per_node: Option<usize>,
    pub total_cores: usize,
    pub host_os: String,
    pub host_cpus: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct IngestMetrics {
    pub elapsed_secs: f64,
    pub acked_exports: u64,
    /// Writer and freshness-probe exports that returned an error or got no reply within the
    /// export timeout. `error_rate_pct` divides it by all writer and probe export attempts.
    pub failed_exports: u64,
    /// The part of `failed_exports` that got no reply within the export timeout, from writers
    /// and from the freshness probe.
    #[serde(default)]
    pub timed_out_exports: u64,
    /// Rows carried by the timed-out exports. The server may have stored them, so the observed
    /// row count may exceed the acknowledged count by up to this many.
    #[serde(default)]
    pub timed_out_rows: u64,
    /// Failed connection attempts by writers and the freshness probe, each retried.
    #[serde(default)]
    pub connect_failures: u64,
    pub acked_rows: u64,
    pub probe_rows: u64,
    pub raw_bytes: u64,
    pub sustained_rows_per_sec: f64,
    pub sustained_raw_mib_per_sec: f64,
    pub error_rate_pct: f64,
    pub export_latency: LatencySummary,
    /// Every acknowledged export, so a report can draw latency distributions
    /// and throughput over time. Grouped by writer, not in time order: sort by
    /// `sent_at_secs` for a timeline. Empty in results written before it was
    /// recorded.
    #[serde(default)]
    pub export_samples: Vec<ExportSample>,
    /// Every export that failed, with how long it took to fail (for example a
    /// connection whose HTTP/2 PING went unanswered), grouped as above. Its
    /// records may still have been stored: a failure is not a known rejection.
    #[serde(default)]
    pub failed_export_samples: Vec<ExportSample>,
}

/// One export: when it was sent, and how long it took to be answered.
#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
pub struct ExportSample {
    /// When it was sent, in seconds after the timed ingest began.
    pub sent_at_secs: f64,
    /// How long it took to be answered, in milliseconds.
    pub latency_ms: f64,
    /// Which of the nodes taking writes it was sent to, by index: always 0
    /// when only the writer takes them.
    pub node: usize,
    /// Log records it carried.
    pub rows: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FreshnessMetrics {
    pub probe_latency: LatencySummary,
    pub timed_out_probes: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct QueryMetric {
    pub id: String,
    pub name: String,
    pub sql: String,
    pub during_ingest: LatencySummary,
    pub post_ingest: LatencySummary,
    pub post_ingest_rows: Option<u64>,
    pub files_scanned: Option<usize>,
    pub failures: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StorageMetrics {
    pub tracked_s3: bool,
    pub put_ops: u64,
    pub get_ops: u64,
    pub head_ops: u64,
    pub delete_ops: u64,
    pub list_ops: u64,
    pub conflicts_412: u64,
    pub ops_per_1m_rows: f64,
    pub puts_per_1m_rows: f64,
    /// Estimated AWS S3 Standard API cost (USD) per 1 TB of raw ingested logs
    /// ($0.005 / 1k PUT/POST/LIST, $0.0004 / 1k GET/HEAD).
    pub est_s3_usd_per_tb: Option<f64>,
    pub live_data_files: usize,
    pub median_file_bytes: u64,
    pub total_vortex_bytes: u64,
    pub storage_ratio: Option<f64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NodeCorrectness {
    pub node_id: String,
    pub observed_rows: Option<u64>,
    pub matches_expected: bool,
    pub peak_rss_mib: f64,
    #[serde(default)]
    pub avg_cpu_cores: f64,
    pub is_writer: Option<bool>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CorrectnessMetrics {
    pub expected_rows: u64,
    pub all_nodes_match: bool,
    pub failover_gap_secs: Option<f64>,
    pub nodes: Vec<NodeCorrectness>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BenchResult {
    pub metadata: RunMetadata,
    pub score: ScoreBreakdown,
    pub ingest: IngestMetrics,
    pub freshness: FreshnessMetrics,
    pub queries: Vec<QueryMetric>,
    pub fts_status: String,
    pub storage: StorageMetrics,
    pub correctness: CorrectnessMetrics,
    /// Non-zero deltas of Prometheus `cayenne_compaction_*` series across the timed workload
    /// (summed over all nodes; excludes histogram `_bucket` and summary `quantile=` series).
    /// `None` when they were not recorded: a node's `/metrics` could not be read before or
    /// after the workload, or the result file has no such field.
    #[serde(default)]
    pub compaction_metrics: Option<BTreeMap<String, f64>>,
}

/// Sums the `cayenne_compaction_*` series of every node's `/metrics`. Fails when any node cannot
/// be read: a sum that leaves a node out makes the deltas wrong.
pub async fn scrape_compaction_metrics(
    http: &reqwest::Client,
    metrics_urls: &[String],
) -> Result<BTreeMap<String, f64>> {
    let mut totals = BTreeMap::new();
    for url in metrics_urls {
        let text = http
            .get(url)
            .send()
            .await
            .and_then(reqwest::Response::error_for_status)
            .with_context(|| format!("Failed to scrape {url}"))?
            .text()
            .await
            .with_context(|| format!("Failed to read the scrape of {url}"))?;
        for (series, val) in parse_compaction_metrics(&text) {
            *totals.entry(series).or_insert(0.0) += val;
        }
    }
    Ok(totals)
}

/// Parses Prometheus exposition text and returns all `cayenne_compaction_*` series
/// (excluding histogram `_bucket` and summary `quantile=` lines).
#[must_use]
pub fn parse_compaction_metrics(text: &str) -> BTreeMap<String, f64> {
    let mut out = BTreeMap::new();
    for line in text.lines() {
        let line = line.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        let Some((series, rest)) = line.split_once(char::is_whitespace) else {
            continue;
        };
        let metric_name = series.split('{').next().unwrap_or(series);
        if !metric_name.starts_with("cayenne_compaction_")
            || metric_name.ends_with("_bucket")
            || series.contains("quantile=")
        {
            continue;
        }
        let Some(value_str) = rest.split_whitespace().next() else {
            continue;
        };
        if let Ok(value) = value_str.parse::<f64>()
            && value.is_finite()
        {
            *out.entry(series.to_string()).or_insert(0.0) += value;
        }
    }
    out
}

/// Computes non-zero `after - before` deltas for every series in `after`.
#[must_use]
pub fn compaction_metric_deltas(
    before: &BTreeMap<String, f64>,
    after: &BTreeMap<String, f64>,
) -> BTreeMap<String, f64> {
    let mut out = BTreeMap::new();
    for (series, &after_val) in after {
        let before_val = before.get(series).copied().unwrap_or(0.0);
        let delta = after_val - before_val;
        if delta.abs() > 0.0 {
            out.insert(series.clone(), delta);
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    fn correctness(expected_rows: u64, observed: &[Option<u64>]) -> CorrectnessMetrics {
        CorrectnessMetrics {
            expected_rows,
            all_nodes_match: observed.iter().all(|o| *o == Some(expected_rows)),
            failover_gap_secs: None,
            nodes: observed
                .iter()
                .enumerate()
                .map(|(i, o)| NodeCorrectness {
                    node_id: format!("node-{i}"),
                    observed_rows: *o,
                    matches_expected: *o == Some(expected_rows),
                    peak_rss_mib: 0.0,
                    avg_cpu_cores: 0.0,
                    is_writer: None,
                })
                .collect(),
        }
    }

    fn ingest_with_timed_out_rows(timed_out_rows: u64) -> IngestMetrics {
        IngestMetrics {
            elapsed_secs: 1.0,
            acked_exports: 1,
            failed_exports: 0,
            timed_out_exports: u64::from(timed_out_rows > 0),
            timed_out_rows,
            connect_failures: 0,
            acked_rows: 1,
            probe_rows: 0,
            raw_bytes: 1,
            sustained_rows_per_sec: 1.0,
            sustained_raw_mib_per_sec: 1.0,
            error_rate_pct: 0.0,
            export_latency: LatencySummary::from_durations(&[]),
            export_samples: Vec::new(),
            failed_export_samples: Vec::new(),
        }
    }

    #[test]
    fn row_count_mismatch_names_lost_replies_only_when_every_surplus_fits_in_them() {
        // Surplus of 400 and 1000 rows, both within 1000 timed-out rows.
        assert_eq!(
            row_count_mismatch_reason(
                &ingest_with_timed_out_rows(1000),
                &correctness(5000, &[Some(5400), Some(6000)])
            ),
            "row count mismatch: nodes hold up to 1000 more rows than the 5000 acknowledged, \
             within the 1000 rows of exports that got no reply"
        );
        // One node beyond the timed-out rows, one node short, one unreadable, no timeouts.
        for (timed_out_rows, observed) in [
            (1000, [Some(5400), Some(6001)]),
            (1000, [Some(5400), Some(4999)]),
            (1000, [Some(5400), None]),
            (0, [Some(5400), Some(5400)]),
        ] {
            assert_eq!(
                row_count_mismatch_reason(
                    &ingest_with_timed_out_rows(timed_out_rows),
                    &correctness(5000, &observed)
                ),
                "row count mismatch",
                "timed_out_rows={timed_out_rows} observed={observed:?}"
            );
        }
    }

    /// Two nodes, one of which answers its scrape with an error status.
    #[tokio::test]
    async fn compaction_scrape_fails_when_a_node_cannot_be_read() {
        async fn serve(app: axum::Router) -> (String, tokio::task::JoinHandle<()>) {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
                .await
                .expect("bind a stub node");
            let addr = listener.local_addr().expect("stub node address");
            let task = tokio::spawn(async move {
                let _ = axum::serve(listener, app).await;
            });
            (format!("http://{addr}/metrics"), task)
        }
        let series = "cayenne_compaction_outcome_total{outcome=\"committed\"}";
        let (healthy, t1) = serve(axum::Router::new().fallback(move || async move {
            format!("{series} 10\ncayenne_read_bytes{{tier=\"hot\"}} 5\n")
        }))
        .await;
        let (second, t2) =
            serve(axum::Router::new().fallback(move || async move { format!("{series} 20\n") }))
                .await;
        let (broken, t3) = serve(
            axum::Router::new()
                .fallback(|| async { (axum::http::StatusCode::SERVICE_UNAVAILABLE, "starting") }),
        )
        .await;
        let http = reqwest::Client::new();

        let both = scrape_compaction_metrics(&http, &[healthy.clone(), second])
            .await
            .expect("both nodes answer");
        assert_eq!(both, BTreeMap::from([(series.to_string(), 30.0)]));

        let err = scrape_compaction_metrics(&http, &[healthy, broken.clone()])
            .await
            .expect_err("a node that answers 503 fails the scrape");
        assert!(
            format!("{err:#}").starts_with(&format!("Failed to scrape {broken}")),
            "{err:#}"
        );
        for task in [t1, t2, t3] {
            task.abort();
        }
    }

    #[test]
    fn parse_and_diff_cayenne_compaction_metrics() {
        let before = parse_compaction_metrics(
            "\
# HELP cayenne_compaction_outcome_total Compaction outcomes
cayenne_compaction_outcome_total{kind=\"subset_current\",outcome=\"committed\",table=\"otel_logs\"} 1
cayenne_compaction_duration_ms_bucket{kind=\"subset_current\",le=\"100\"} 1
cayenne_compaction_duration_ms_count{kind=\"subset_current\",table=\"otel_logs\"} 1
cayenne_compaction_duration_ms_sum{kind=\"subset_current\",table=\"otel_logs\"} 42.5
cayenne_read_bytes{tier=\"hot\"} 999
",
        );
        let after = parse_compaction_metrics(
            "\
cayenne_compaction_outcome_total{kind=\"subset_current\",outcome=\"committed\",table=\"otel_logs\"} 4
cayenne_compaction_outcome_total{kind=\"full\",outcome=\"failed\",table=\"otel_logs\"} 2
cayenne_compaction_duration_ms_bucket{kind=\"subset_current\",le=\"100\"} 4
cayenne_compaction_duration_ms_count{kind=\"subset_current\",table=\"otel_logs\"} 4
cayenne_compaction_duration_ms_sum{kind=\"subset_current\",table=\"otel_logs\"} 210.0
cayenne_compaction_merged_bytes_sum{kind=\"subset_current\",table=\"otel_logs\"} 524288000
cayenne_compaction_duration_ms_summary{kind=\"subset_current\",quantile=\"0.99\"} 55.0
cayenne_read_bytes{tier=\"hot\"} 5000
",
        );
        let deltas = compaction_metric_deltas(&before, &after);
        assert_eq!(
            deltas.get(
                "cayenne_compaction_outcome_total{kind=\"subset_current\",outcome=\"committed\",table=\"otel_logs\"}"
            ),
            Some(&3.0)
        );
        assert_eq!(
            deltas.get(
                "cayenne_compaction_outcome_total{kind=\"full\",outcome=\"failed\",table=\"otel_logs\"}"
            ),
            Some(&2.0)
        );
        assert_eq!(
            deltas.get(
                "cayenne_compaction_duration_ms_sum{kind=\"subset_current\",table=\"otel_logs\"}"
            ),
            Some(&167.5)
        );
        assert_eq!(
            deltas.get(
                "cayenne_compaction_merged_bytes_sum{kind=\"subset_current\",table=\"otel_logs\"}"
            ),
            Some(&524_288_000.0)
        );
        assert_eq!(deltas.len(), 5);
    }

    #[test]
    fn geomean_at_reference_equals_100() {
        let ingest = IngestMetrics {
            elapsed_secs: 30.0,
            acked_exports: 3000,
            failed_exports: 0,
            timed_out_exports: 0,
            timed_out_rows: 0,
            connect_failures: 0,
            acked_rows: 3_000_000,
            probe_rows: 0,
            raw_bytes: 600_000_000,
            sustained_rows_per_sec: REF_INGEST_ROWS_PER_SEC,
            sustained_raw_mib_per_sec: 20.0,
            error_rate_pct: 0.0,
            export_latency: LatencySummary {
                count: 3000,
                min_ms: 100.0,
                p50_ms: 150.0,
                p99_ms: Some(REF_INGEST_LATENCY_MS),
                p999_ms: None,
                max_ms: 300.0,
            },
            export_samples: Vec::new(),
            failed_export_samples: Vec::new(),
        };
        let freshness = FreshnessMetrics {
            probe_latency: LatencySummary {
                count: 25,
                min_ms: 200.0,
                p50_ms: 500.0,
                p99_ms: None,
                p999_ms: None,
                max_ms: REF_FRESHNESS_LAG_MS,
            },
            timed_out_probes: 0,
        };
        let queries = vec![QueryMetric {
            id: "Q1".into(),
            name: "test".into(),
            sql: "SELECT 1".into(),
            during_ingest: LatencySummary::from_durations(&[]),
            post_ingest: LatencySummary {
                count: 20,
                min_ms: 100.0,
                p50_ms: 150.0,
                p99_ms: None,
                p999_ms: None,
                max_ms: REF_QUERY_GEOMEAN_MS,
            },
            post_ingest_rows: Some(1),
            files_scanned: Some(1),
            failures: 0,
        }];
        let storage = StorageMetrics {
            tracked_s3: true,
            put_ops: 1000,
            get_ops: 300,
            head_ops: 200,
            delete_ops: 0,
            list_ops: 0,
            conflicts_412: 0,
            ops_per_1m_rows: REF_S3_OPS_PER_1M_ROWS,
            puts_per_1m_rows: 333.0,
            est_s3_usd_per_tb: Some(6.0),
            live_data_files: 10,
            median_file_bytes: 1_000_000,
            total_vortex_bytes: 10_000_000,
            storage_ratio: Some(0.3),
        };
        let correctness = CorrectnessMetrics {
            expected_rows: 3_000_000,
            all_nodes_match: true,
            failover_gap_secs: None,
            nodes: vec![],
        };
        let score =
            ScoreBreakdown::compute(&ingest, &freshness, &queries, &storage, &correctness, 10);
        assert!(score.valid);
        assert!((score.overall_pts - 100.0).abs() < 1e-6);
        assert!((score.per_core_pts - 100.0).abs() < 1e-6);
    }
}
