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

use crate::metrics::{
    BenchResult, CorrectnessMetrics, FreshnessMetrics, IngestMetrics, LatencySummary,
    NodeCorrectness, QueryMetric, RunMetadata, ScoreBreakdown, StorageMetrics,
};
use std::fmt::Write as _;

const WIDTH: usize = 74;
const INNER: usize = WIDTH - 4;

#[derive(Clone, Copy)]
struct Palette {
    color: bool,
}

impl Palette {
    fn wrap(self, code: &str, text: &str) -> String {
        if self.color {
            format!("\x1b[{code}m{text}\x1b[0m")
        } else {
            text.to_string()
        }
    }

    fn border(self, s: &str) -> String {
        self.wrap("38;5;67", s)
    }

    fn title(self, s: &str) -> String {
        self.wrap("1;38;5;81", s)
    }

    fn dim(self, s: &str) -> String {
        self.wrap("38;5;245", s)
    }

    fn bold_white(self, s: &str) -> String {
        self.wrap("1;97", s)
    }

    fn white(self, s: &str) -> String {
        self.wrap("97", s)
    }

    fn cyan(self, s: &str) -> String {
        self.wrap("1;38;5;117", s)
    }

    fn amber(self, s: &str) -> String {
        self.wrap("38;5;214", s)
    }

    fn pass_pill(self) -> String {
        if self.color {
            "\x1b[1;30;48;5;78m  PASS  \x1b[0m".to_string()
        } else {
            "[ PASS ]".to_string()
        }
    }

    fn fail_pill(self) -> String {
        if self.color {
            "\x1b[1;97;48;5;196m  FAIL  \x1b[0m".to_string()
        } else {
            "[ FAIL ]".to_string()
        }
    }

    fn score_code(pts: f64) -> &'static str {
        if pts >= 100.0 {
            "1;38;5;78" // emerald
        } else if pts >= 60.0 {
            "1;38;5;220" // gold
        } else {
            "1;38;5;203" // coral
        }
    }

    fn score_text(self, pts: f64, text: &str) -> String {
        self.wrap(Self::score_code(pts), text)
    }

    fn good(self, s: &str) -> String {
        self.wrap("1;38;5;78", s)
    }

    fn bad(self, s: &str) -> String {
        self.wrap("1;38;5;203", s)
    }

    fn top(self, title: &str) -> String {
        let label = format!(" {title} ");
        let rem = WIDTH.saturating_sub(3 + visible_len(&label));
        format!(
            "{}{}{}",
            self.border("╭─"),
            self.title(&label),
            self.border(&format!("{}╮", "─".repeat(rem)))
        )
    }

    fn mid(self, title: &str) -> String {
        if title.is_empty() {
            return self.border(&format!("├{}┤", "─".repeat(WIDTH - 2)));
        }
        let label = format!(" {title} ");
        let rem = WIDTH.saturating_sub(3 + visible_len(&label));
        format!(
            "{}{}{}",
            self.border("├─"),
            self.title(&label),
            self.border(&format!("{}┤", "─".repeat(rem)))
        )
    }

    fn bot(self) -> String {
        self.border(&format!("╰{}╯", "─".repeat(WIDTH - 2)))
    }

    fn row(self, content: &str) -> String {
        let vis = visible_len(content);
        let pad = INNER.saturating_sub(vis);
        format!(
            "{} {}{} {}",
            self.border("│"),
            content,
            " ".repeat(pad),
            self.border("│")
        )
    }
}

fn visible_len(s: &str) -> usize {
    let mut len = 0;
    let mut chars = s.chars().peekable();
    while let Some(c) = chars.next() {
        if c == '\x1b' && chars.peek() == Some(&'[') {
            chars.next();
            for next in chars.by_ref() {
                if next == 'm' {
                    break;
                }
            }
        } else {
            len += 1;
        }
    }
    len
}

#[must_use]
pub fn render_single(res: &BenchResult, color: bool) -> String {
    let p = Palette { color };
    let mut out = String::new();

    let sha = res.metadata.git_sha.as_deref().unwrap_or("unknown");
    let header = format!("SPICE LOGS · {} ({sha})", res.metadata.label);
    let _ = writeln!(out, "{}", p.top(&header));

    let node_word = if res.metadata.nodes == 1 {
        "node"
    } else {
        "nodes"
    };
    let _ = writeln!(
        out,
        "{}",
        p.row(&p.dim(&format!(
            "{} {node_word} · {} cores · {} · {}w x {} · {}s · {}",
            res.metadata.nodes,
            res.score.total_cores,
            res.metadata.s3_latency,
            res.metadata.writers,
            fmt_int(res.metadata.batch_size as u64),
            res.metadata.duration_secs,
            res.metadata.host_os,
        )))
    );

    // SCORE + PER-CORE
    let _ = writeln!(out, "{}", p.mid("SCORE"));
    let pill = if res.score.valid {
        p.pass_pill()
    } else {
        p.fail_pill()
    };
    let (score_num, per_core_num) = if res.score.valid {
        (
            p.score_text(
                res.score.overall_pts,
                &format!("{:.0}", res.score.overall_pts),
            ),
            p.cyan(&format!("{:.0}", res.score.per_core_pts)),
        )
    } else {
        (p.bad("INVALID"), p.bad("INVALID"))
    };
    let left = format!(
        "  {}  {}     {}  {}",
        p.bold_white("SCORE"),
        score_num,
        p.bold_white("PER-CORE"),
        per_core_num,
    );
    let gap = INNER.saturating_sub(visible_len(&left) + visible_len(&pill));
    let _ = writeln!(
        out,
        "{}",
        p.row(&format!("{left}{}{pill}", " ".repeat(gap)))
    );

    if let Some(reason) = &res.score.invalid_reason {
        let _ = writeln!(out, "{}", p.row(&format!("  {}", p.bad(reason))));
    }
    let _ = writeln!(out, "{}", p.row(""));

    let components: [(&str, String); 5] = [
        (
            "Ingest   ",
            format!(
                "{} {}",
                p.bold_white(&format!(
                    "{:.1}k rows/s",
                    res.ingest.sustained_rows_per_sec / 1000.0
                )),
                p.dim(&format!(
                    "({:.1}k/core · {:.1} MiB/s)",
                    res.score.rows_per_sec_per_core / 1000.0,
                    res.ingest.sustained_raw_mib_per_sec
                ))
            ),
        ),
        (
            "Latency  ",
            format!(
                "{} {}",
                p.bold_white(&fmt_ms(res.ingest.export_latency.headline_tail_ms())),
                p.dim(&format!(
                    "{} (n={})",
                    res.ingest.export_latency.headline_tail_label(),
                    fmt_int(res.ingest.export_latency.count as u64)
                ))
            ),
        ),
        (
            "Query    ",
            format!(
                "{} {}",
                p.bold_white(&fmt_ms(res.score.query_geomean_ms)),
                p.dim("geomean")
            ),
        ),
        (
            "Freshness",
            if res.freshness.probe_latency.count > 0 {
                format!(
                    "{} {}",
                    p.bold_white(&fmt_ms(res.freshness.probe_latency.headline_tail_ms())),
                    p.dim(res.freshness.probe_latency.headline_tail_label())
                )
            } else {
                p.dim("n/a")
            },
        ),
        (
            "S3 Cost  ",
            if res.storage.tracked_s3 {
                let usd_part = res
                    .storage
                    .est_s3_usd_per_tb
                    .map_or_else(String::new, |u| format!("${u:.2}/TB · "));
                format!(
                    "{} {}",
                    p.bold_white(&format!(
                        "{} ops/1M",
                        fmt_int(round_u64(res.storage.ops_per_1m_rows))
                    )),
                    p.dim(&format!("({usd_part}412s: {})", res.storage.conflicts_412))
                )
            } else {
                p.dim("local fs")
            },
        ),
    ];

    for (name, detail) in components {
        let _ = writeln!(out, "{}", p.row(&format!("  {}   {detail}", p.white(name))));
    }

    // QUERIES
    let _ = writeln!(out, "{}", p.mid("QUERIES (cache off)"));
    for q in &res.queries {
        let post = if q.post_ingest.count > 0 {
            format!(
                "{:>8} {}",
                fmt_ms(q.post_ingest.headline_tail_ms()),
                q.post_ingest.headline_tail_label()
            )
        } else {
            "  FAILED".into()
        };
        let during = if q.during_ingest.count > 0 {
            format!("during {}", fmt_ms(q.during_ingest.headline_tail_ms()))
        } else {
            String::new()
        };
        let files = q
            .files_scanned
            .map_or_else(|| "-".into(), |f| format!("{f} files"));
        let label = format!("{} {:<20}", q.id, q.name);
        let _ = writeln!(
            out,
            "{}",
            p.row(&format!(
                "  {}  {}  {:>10}  {}",
                p.white(&label),
                p.bold_white(&post),
                p.dim(&files),
                p.dim(&during)
            ))
        );
    }
    let _ = writeln!(
        out,
        "{}",
        p.row(&format!("  {}", p.amber(&format!("* {}", res.fts_status))))
    );

    // HEALTH
    let _ = writeln!(out, "{}", p.mid("HEALTH"));
    let ratio = res
        .storage
        .storage_ratio
        .map_or_else(|| "n/a".into(), |r| format!("{r:.2}x"));
    let max_rss = res
        .correctness
        .nodes
        .iter()
        .map(|n| n.peak_rss_mib)
        .fold(0.0_f64, f64::max);
    let total_cpu_cores: f64 = res.correctness.nodes.iter().map(|n| n.avg_cpu_cores).sum();
    #[expect(clippy::cast_precision_loss, reason = "core count fits in f64")]
    let cpu_util_pct = if res.score.total_cores > 0 {
        (total_cpu_cores / res.score.total_cores as f64 * 100.0).clamp(0.0, 100.0)
    } else {
        0.0
    };
    let _ = writeln!(
        out,
        "{}",
        p.row(&format!(
            "  {} {} · {} {:.0}% · {} {:.0} MiB",
            p.dim("Files:"),
            p.white(&format!(
                "{} .vortex ({}, {ratio})",
                res.storage.live_data_files,
                fmt_bytes(res.storage.median_file_bytes)
            )),
            p.dim("CPU:"),
            cpu_util_pct,
            p.dim("RSS:"),
            max_rss,
        ))
    );

    if res.compaction_metrics.is_none() {
        let _ = writeln!(out, "{}", p.mid("COMPACTION"));
        let _ = writeln!(out, "{}", p.row(&format!("  {}", p.dim("not recorded"))));
    }
    if let Some(compaction) = res.compaction_metrics.as_ref().filter(|m| !m.is_empty()) {
        let _ = writeln!(out, "{}", p.mid("COMPACTION"));
        for (series, delta) in compaction {
            let short = series.strip_prefix("cayenne_compaction_").unwrap_or(series);
            let value = if (delta.fract()).abs() < 1e-9 {
                format!("{delta:.0}")
            } else {
                format!("{delta:.1}")
            };
            let max_label = INNER.saturating_sub(value.len() + 4);
            let label = if short.chars().count() > max_label {
                let prefix: String = short.chars().take(max_label.saturating_sub(3)).collect();
                format!("{prefix}...")
            } else {
                short.to_string()
            };
            let _ = writeln!(
                out,
                "{}",
                p.row(&format!("  {} {}", p.dim(&label), p.white(&value)))
            );
        }
    }

    let _ = writeln!(out, "{}", p.bot());
    out
}

#[must_use]
pub fn render_compare(base: &BenchResult, cand: &BenchResult, color: bool) -> String {
    let p = Palette { color };
    let mut out = String::new();

    let b_sha = base.metadata.git_sha.as_deref().unwrap_or("unknown");
    let c_sha = cand.metadata.git_sha.as_deref().unwrap_or("unknown");
    let title = format!(
        "COMPARE · {} ({b_sha}) vs {} ({c_sha})",
        base.metadata.label, cand.metadata.label
    );
    let _ = writeln!(out, "{}", p.top(&title));
    let _ = writeln!(
        out,
        "{}",
        p.row(&p.dim("Metric                    Baseline       Candidate      Delta"))
    );
    let _ = writeln!(out, "{}", p.mid(""));

    let rows: Vec<(&str, String, String, String)> = vec![
        (
            "SCORE",
            format!("{:.0}", base.score.overall_pts),
            format!("{:.0}", cand.score.overall_pts),
            fmt_delta(base.score.overall_pts, cand.score.overall_pts, true, p),
        ),
        (
            "PER-CORE",
            format!("{:.0}", base.score.per_core_pts),
            format!("{:.0}", cand.score.per_core_pts),
            fmt_delta(base.score.per_core_pts, cand.score.per_core_pts, true, p),
        ),
        (
            "Ingest",
            format!("{:.1}k/s", base.ingest.sustained_rows_per_sec / 1000.0),
            format!("{:.1}k/s", cand.ingest.sustained_rows_per_sec / 1000.0),
            fmt_delta(
                base.ingest.sustained_rows_per_sec,
                cand.ingest.sustained_rows_per_sec,
                true,
                p,
            ),
        ),
        (
            "Ingest / Core",
            format!("{:.1}k/s", base.score.rows_per_sec_per_core / 1000.0),
            format!("{:.1}k/s", cand.score.rows_per_sec_per_core / 1000.0),
            fmt_delta(
                base.score.rows_per_sec_per_core,
                cand.score.rows_per_sec_per_core,
                true,
                p,
            ),
        ),
        (
            "Latency (tail)",
            fmt_ms(base.ingest.export_latency.headline_tail_ms()),
            fmt_ms(cand.ingest.export_latency.headline_tail_ms()),
            fmt_delta(
                base.ingest.export_latency.headline_tail_ms(),
                cand.ingest.export_latency.headline_tail_ms(),
                false,
                p,
            ),
        ),
        (
            "Query (geomean)",
            fmt_ms(base.score.query_geomean_ms),
            fmt_ms(cand.score.query_geomean_ms),
            fmt_delta(
                base.score.query_geomean_ms,
                cand.score.query_geomean_ms,
                false,
                p,
            ),
        ),
        (
            "Freshness",
            fmt_ms(base.freshness.probe_latency.headline_tail_ms()),
            fmt_ms(cand.freshness.probe_latency.headline_tail_ms()),
            fmt_delta(
                base.freshness.probe_latency.headline_tail_ms(),
                cand.freshness.probe_latency.headline_tail_ms(),
                false,
                p,
            ),
        ),
        (
            "S3 Ops / 1M",
            fmt_int(round_u64(base.storage.ops_per_1m_rows)),
            fmt_int(round_u64(cand.storage.ops_per_1m_rows)),
            fmt_delta(
                base.storage.ops_per_1m_rows,
                cand.storage.ops_per_1m_rows,
                false,
                p,
            ),
        ),
        (
            "S3 $/TB",
            base.storage
                .est_s3_usd_per_tb
                .map_or_else(|| "n/a".into(), |u| format!("${u:.2}")),
            cand.storage
                .est_s3_usd_per_tb
                .map_or_else(|| "n/a".into(), |u| format!("${u:.2}")),
            match (
                base.storage.est_s3_usd_per_tb,
                cand.storage.est_s3_usd_per_tb,
            ) {
                (Some(b), Some(c)) => fmt_delta(b, c, false, p),
                _ => p.dim("n/a"),
            },
        ),
        (
            "Live Files",
            base.storage.live_data_files.to_string(),
            cand.storage.live_data_files.to_string(),
            #[expect(clippy::cast_precision_loss, reason = "small file count")]
            fmt_delta(
                base.storage.live_data_files as f64,
                cand.storage.live_data_files as f64,
                false,
                p,
            ),
        ),
    ];

    for (idx, (metric, bval, cval, delta)) in rows.into_iter().enumerate() {
        if idx == 2 {
            let _ = writeln!(out, "{}", p.mid(""));
        }
        let styled_name = if metric == "SCORE" || metric == "PER-CORE" {
            p.bold_white(metric)
        } else {
            p.white(metric)
        };
        let npad = 22usize.saturating_sub(metric.len());
        let bpad = 12usize.saturating_sub(bval.len());
        let cpad = 14usize.saturating_sub(cval.len());
        let _ = writeln!(
            out,
            "{}",
            p.row(&format!(
                "{styled_name}{}  {}{bval}  {}{cval}   {delta}",
                " ".repeat(npad),
                " ".repeat(bpad),
                " ".repeat(cpad),
            ))
        );
    }

    let keys: std::collections::BTreeSet<&String> =
        [&base.compaction_metrics, &cand.compaction_metrics]
            .into_iter()
            .flatten()
            .flat_map(std::collections::BTreeMap::keys)
            .collect();
    // With no series to list, a side that recorded no compaction metrics still has to differ
    // from one that recorded none above zero.
    let not_recorded = match (&base.compaction_metrics, &cand.compaction_metrics) {
        (None, None) => Some("not recorded in either run"),
        (None, Some(_)) => Some("not recorded in the baseline"),
        (Some(_), None) => Some("not recorded in the candidate"),
        (Some(_), Some(_)) => None,
    };
    if let Some(note) = not_recorded.filter(|_| keys.is_empty()) {
        let _ = writeln!(out, "{}", p.mid("COMPACTION"));
        let _ = writeln!(out, "{}", p.row(&format!("  {}", p.dim(note))));
    }
    if !keys.is_empty() {
        let _ = writeln!(out, "{}", p.mid("COMPACTION"));
        // A side that recorded no compaction metrics shows `n/a`, not `0`.
        let value_of = |side: &Option<std::collections::BTreeMap<String, f64>>, key: &String| {
            side.as_ref().map_or_else(
                || "n/a".to_string(),
                |m| {
                    let v = m.get(key).copied().unwrap_or(0.0);
                    if v.fract().abs() < 1e-9 {
                        format!("{v:.0}")
                    } else {
                        format!("{v:.1}")
                    }
                },
            )
        };
        for key in keys {
            let short = key.strip_prefix("cayenne_compaction_").unwrap_or(key);
            let vals = format!(
                "{} -> {}",
                value_of(&base.compaction_metrics, key),
                value_of(&cand.compaction_metrics, key)
            );
            let max_label = INNER.saturating_sub(vals.len() + 4);
            let label = if short.chars().count() > max_label {
                let prefix: String = short.chars().take(max_label.saturating_sub(3)).collect();
                format!("{prefix}...")
            } else {
                short.to_string()
            };
            let _ = writeln!(
                out,
                "{}",
                p.row(&format!("  {} {}", p.dim(&label), p.white(&vals)))
            );
        }
    }

    let _ = writeln!(out, "{}", p.bot());
    out
}

fn fmt_delta(base: f64, cand: f64, higher_is_better: bool, p: Palette) -> String {
    if base <= 0.0 || cand <= 0.0 {
        return p.dim("n/a");
    }
    let ratio = cand / base;
    let pct = (ratio - 1.0) * 100.0;
    if pct.abs() < 2.0 {
        return p.dim(&format!("{pct:+.1}% ·"));
    }
    let improved = if higher_is_better {
        cand > base
    } else {
        cand < base
    };
    let text = if higher_is_better && ratio >= 2.0 {
        format!("+{ratio:.2}x ▲")
    } else if improved {
        format!("{pct:+.1}% ▲")
    } else {
        format!("{pct:+.1}% ▼")
    };
    if improved {
        p.good(&text)
    } else {
        p.bad(&text)
    }
}

fn fmt_ms(ms: f64) -> String {
    if ms >= 1000.0 {
        format!("{:.2} s", ms / 1000.0)
    } else if ms >= 10.0 {
        format!("{ms:.0} ms")
    } else {
        format!("{ms:.1} ms")
    }
}

fn fmt_bytes(bytes: u64) -> String {
    #[expect(clippy::cast_precision_loss, reason = "file size formatting")]
    let b = bytes as f64;
    if b >= 1024.0 * 1024.0 * 1024.0 {
        format!("{:.2} GiB", b / (1024.0 * 1024.0 * 1024.0))
    } else if b >= 1024.0 * 1024.0 {
        format!("{:.1} MiB", b / (1024.0 * 1024.0))
    } else if b >= 1024.0 {
        format!("{:.1} KiB", b / 1024.0)
    } else {
        format!("{bytes} B")
    }
}

fn fmt_int(n: u64) -> String {
    let s = n.to_string();
    let mut out = String::with_capacity(s.len() + s.len() / 3);
    for (i, ch) in s.chars().rev().enumerate() {
        if i > 0 && i % 3 == 0 {
            out.push(',');
        }
        out.push(ch);
    }
    out.chars().rev().collect()
}

fn round_u64(v: f64) -> u64 {
    #[expect(
        clippy::cast_possible_truncation,
        clippy::cast_sign_loss,
        reason = "clamped non-negative"
    )]
    {
        v.max(0.0).round() as u64
    }
}

#[must_use]
pub fn sample_preview_results() -> (BenchResult, BenchResult) {
    let base = make_mock(
        "MOCK-trunk",
        1,
        4,
        42_800.0,
        612.0,
        [145.0, 890.0, 118.0, 310.0],
        1_180.0,
        1_420.0,
        128,
    );
    let cand = make_mock(
        "MOCK-3nodes",
        3,
        12,
        285_000.0,
        142.0,
        [68.0, 410.0, 52.0, 180.0],
        490.0,
        210.0,
        34,
    );
    (base, cand)
}

#[expect(clippy::too_many_arguments, reason = "preview fixture helper")]
fn make_mock(
    label: &str,
    nodes: usize,
    total_cores: usize,
    rps: f64,
    export_p99: f64,
    q_ms: [f64; 4],
    fresh_max: f64,
    s3_ops: f64,
    files: usize,
) -> BenchResult {
    #[expect(
        clippy::cast_possible_truncation,
        clippy::cast_sign_loss,
        reason = "mock values"
    )]
    let acked = (rps * 30.0) as u64;
    let ingest = IngestMetrics {
        elapsed_secs: 30.0,
        acked_exports: acked / 1000,
        failed_exports: 0,
        timed_out_exports: 0,
        timed_out_rows: 0,
        connect_failures: 0,
        acked_rows: acked,
        probe_rows: 29,
        raw_bytes: acked * 280,
        sustained_rows_per_sec: rps,
        sustained_raw_mib_per_sec: (rps * 280.0) / (1024.0 * 1024.0),
        error_rate_pct: 0.0,
        export_latency: LatencySummary {
            count: usize::try_from(acked / 1000).unwrap_or(1000),
            min_ms: export_p99 * 0.25,
            p50_ms: export_p99 * 0.55,
            p99_ms: Some(export_p99),
            p999_ms: None,
            max_ms: export_p99 * 1.45,
        },
        export_samples: Vec::new(),
        failed_export_samples: Vec::new(),
    };
    let freshness = FreshnessMetrics {
        probe_latency: LatencySummary {
            count: 29,
            min_ms: fresh_max * 0.2,
            p50_ms: fresh_max * 0.5,
            p99_ms: None,
            p999_ms: None,
            max_ms: fresh_max,
        },
        timed_out_probes: 0,
    };
    let q_names = [
        ("Q1", "Recent Errors (5m)", 50),
        ("Q2", "Body Search (LIKE)", 12),
        ("Q3", "Trace Lookup (=)", 1),
        ("Q4", "Service Aggregation", 192),
    ];
    let queries: Vec<QueryMetric> = q_names
        .iter()
        .zip(q_ms)
        .map(|((id, name, rows), ms)| QueryMetric {
            id: (*id).into(),
            name: (*name).into(),
            sql: String::new(),
            during_ingest: LatencySummary {
                count: 15,
                min_ms: ms * 0.6,
                p50_ms: ms * 0.9,
                p99_ms: None,
                p999_ms: None,
                max_ms: ms * 1.2,
            },
            post_ingest: LatencySummary {
                count: 20,
                min_ms: ms * 0.5,
                p50_ms: ms * 0.8,
                p99_ms: None,
                p999_ms: None,
                max_ms: ms,
            },
            post_ingest_rows: Some(*rows),
            files_scanned: Some(files),
            failures: 0,
        })
        .collect();
    let storage = StorageMetrics {
        tracked_s3: true,
        put_ops: round_u64(s3_ops * 0.68),
        get_ops: round_u64(s3_ops * 0.20),
        head_ops: round_u64(s3_ops * 0.12),
        delete_ops: 0,
        list_ops: 0,
        conflicts_412: 0,
        ops_per_1m_rows: s3_ops,
        puts_per_1m_rows: s3_ops * 0.68,
        est_s3_usd_per_tb: Some((s3_ops * 0.68 * 5e-6 + s3_ops * 0.32 * 4e-7) / 0.00028),
        live_data_files: files,
        median_file_bytes: 1_900_000,
        total_vortex_bytes: (files as u64) * 1_900_000,
        storage_ratio: Some(0.34),
    };
    let correctness = CorrectnessMetrics {
        expected_rows: acked + 29,
        all_nodes_match: true,
        failover_gap_secs: None,
        nodes: (0..nodes)
            .map(|i| NodeCorrectness {
                node_id: format!("node-{}", i + 1),
                observed_rows: Some(acked + 29),
                matches_expected: true,
                peak_rss_mib: 412.0,
                avg_cpu_cores: 1.8,
                is_writer: Some(i == 0),
            })
            .collect(),
    };
    let score = ScoreBreakdown::compute(
        &ingest,
        &freshness,
        &queries,
        &storage,
        &correctness,
        total_cores,
    );
    BenchResult {
        metadata: RunMetadata {
            run_id: "20261208-000000".into(),
            timestamp_utc: "2026-12-08T00:00:00Z".into(),
            label: label.into(),
            spiced_path: "target/release/spiced".into(),
            spiced_version: "v2.5.0".into(),
            git_sha: Some("e97c439b".into()),
            backend: "s3".into(),
            s3_latency: "s3-standard".into(),
            nodes,
            write_mode: if nodes == 1 {
                "writer-only".into()
            } else {
                "all-nodes".into()
            },
            writers: 16,
            batch_size: 1000,
            duration_secs: 30,
            services: 64,
            seed: 42,
            partition_by: vec![],
            grpc_keepalive_secs: None,
            memory_limit: None,
            cpu_per_node: Some(total_cores / nodes.max(1)),
            total_cores,
            host_os: format!("{} {}", std::env::consts::OS, std::env::consts::ARCH),
            host_cpus: usize::try_from(cpu_budget::cpu_budget().millicores().div_ceil(1000))
                .unwrap_or(1)
                .max(1),
        },
        score,
        ingest,
        freshness,
        queries,
        fts_status: "FTS: omitted".into(),
        storage,
        correctness,
        compaction_metrics: Some(std::collections::BTreeMap::new()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn result_with(compaction: Option<&[(&str, f64)]>) -> BenchResult {
        let mut res = make_mock("mock", 1, 4, 1000.0, 10.0, [1.0; 4], 1.0, 1.0, 1);
        res.compaction_metrics = compaction.map(|series| {
            series
                .iter()
                .map(|(name, delta)| ((*name).to_string(), *delta))
                .collect()
        });
        res
    }

    #[test]
    fn compaction_metrics_that_were_not_recorded_are_not_shown_as_zero() {
        let series = "cayenne_compaction_outcome_total{outcome=\"committed\"}";
        let recorded = result_with(Some(&[(series, 7.0)]));
        let not_recorded = result_with(None);

        let compare = render_compare(&not_recorded, &recorded, false);
        assert!(compare.contains("n/a -> 7"), "{compare}");
        let no_series = result_with(Some(&[]));
        let compare = render_compare(&recorded, &no_series, false);
        assert!(compare.contains("7 -> 0"), "{compare}");

        // No series on either side: a run that recorded nothing still differs from one that
        // recorded no compaction.
        let compare = render_compare(&no_series, &no_series, false);
        assert!(!compare.contains("COMPACTION"), "{compare}");
        let compare = render_compare(&no_series, &not_recorded, false);
        assert!(
            compare.contains("not recorded in the candidate"),
            "{compare}"
        );
        let compare = render_compare(&not_recorded, &no_series, false);
        assert!(
            compare.contains("not recorded in the baseline"),
            "{compare}"
        );
        let compare = render_compare(&not_recorded, &not_recorded, false);
        assert!(compare.contains("not recorded in either run"), "{compare}");

        let single = render_single(&not_recorded, false);
        assert!(single.contains("COMPACTION"), "{single}");
        assert!(single.contains("not recorded"), "{single}");
        let single = render_single(&recorded, false);
        assert!(single.contains("outcome_total"), "{single}");
        let single = render_single(&result_with(Some(&[])), false);
        assert!(!single.contains("COMPACTION"), "{single}");
    }
}
