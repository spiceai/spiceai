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

//! `cache-bench report <dir|file.jsonl>...`: Markdown tables of a results
//! directory (or result files): the source snapshot check, then per workload,
//! phase and request class the tail latency of every arm per repetition with
//! its counters, and each arm compared with the reference arm. A metric
//! differs only when every repetition of the arm lies outside the range of the
//! reference's repetitions, with at least `MIN_REPS` of each: for identical
//! arms that happens by chance in 2 of C(10, 5) orderings, 0.8 % per row.
//! Overlapping ranges are inconclusive, not "no change". Failure
//! counts (timeouts, errors, panics, unfinished requests, undrained phases)
//! are flagged whenever either arm has any. The A/A differences are printed
//! for reference only. Two lines for one arm, repetition and phase (two runs
//! into one results file) stop the report. `a14` lines get a table of their own.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Write as _;
use std::path::{Path, PathBuf};

use anyhow::{Context, Result};
use serde_json::Value;

use crate::sources;

/// One result line.
struct Row {
    v: Value,
}

impl Row {
    fn s(&self, k: &str) -> &str {
        self.v.get(k).and_then(Value::as_str).unwrap_or("")
    }
    fn u(&self, k: &str) -> u64 {
        self.v.get(k).and_then(Value::as_u64).unwrap_or(0)
    }
    /// The arm as tables show it: an A/A copy is told apart from the arm.
    fn arm(&self) -> String {
        let mut a = match self.s("name") {
            "" => self.s("arm").to_string(),
            n => n.to_string(),
        };
        if self.s("tag") == "aa" {
            a.push_str(" (A/A)");
        }
        a
    }
    fn rep(&self) -> String {
        self.s("label").to_string()
    }
    fn group(&self) -> String {
        format!(
            "{}: store {}, profile {}, disk budget {} MiB",
            self.s("kind"),
            self.s("store"),
            self.s("profile"),
            self.u("disk_mb")
        )
    }
}

fn ms(v: Option<f64>) -> String {
    match v {
        None => "–".to_string(),
        Some(v) if v >= 100.0 => format!("{v:.0}"),
        Some(v) => format!("{v:.2}"),
    }
}

#[expect(clippy::cast_precision_loss, reason = "byte counts as MiB for display")]
fn mib(v: u64) -> f64 {
    v as f64 / f64::from(1u32 << 20)
}

fn load_rows(paths: &[PathBuf]) -> Result<(Vec<Row>, Vec<PathBuf>)> {
    let mut files = Vec::new();
    let mut dirs = Vec::new();
    for p in paths {
        if p.is_dir() {
            dirs.push(p.clone());
            let mut found: Vec<PathBuf> = std::fs::read_dir(p)?
                .filter_map(|e| e.ok().map(|e| e.path()))
                .filter(|f| f.extension().is_some_and(|x| x == "jsonl"))
                .collect();
            found.sort();
            files.extend(found);
        } else {
            if let Some(parent) = p.parent() {
                dirs.push(parent.to_path_buf());
            }
            files.push(p.clone());
        }
    }
    let mut rows = Vec::new();
    for f in &files {
        let text =
            std::fs::read_to_string(f).with_context(|| format!("reading {}", f.display()))?;
        for (i, line) in text
            .lines()
            .enumerate()
            .filter(|(_, l)| l.trim_start().starts_with('{'))
        {
            let v: Value =
                serde_json::from_str(line).with_context(|| format!("{}:{}", f.display(), i + 1))?;
            rows.push(Row { v });
        }
    }
    Ok((rows, dirs))
}

/// Median of the per-repetition values.
fn median(mut v: Vec<f64>) -> Option<f64> {
    v.sort_by(f64::total_cmp);
    let n = v.len();
    match n {
        0 => None,
        _ if n % 2 == 1 => Some(v[n / 2]),
        _ => Some(f64::midpoint(v[n / 2 - 1], v[n / 2])),
    }
}

fn range(v: &[f64]) -> Option<(f64, f64)> {
    let lo = v.iter().copied().reduce(f64::min)?;
    let hi = v.iter().copied().reduce(f64::max)?;
    Some((lo, hi))
}

/// Fewer repetitions per arm than this give no verdict: with 5, identical arms
/// read "differs" 2 / C(10, 5) = 0.8 % of the time.
const MIN_REPS: usize = 5;

/// How a metric is compared.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Kind {
    /// Latency from completed requests: timed-out requests are not in it, so
    /// the verdict names them.
    Latency,
    /// Counters per phase.
    Counter,
    /// Counts that should be 0: any is reported.
    Failure,
}

/// The metrics compared between arms. P50 is a sensitivity row (does the
/// suite see the effect at all), not a tail-latency result.
const METRICS: &[(&str, Kind)] = &[
    ("P99 ms", Kind::Latency),
    ("P99.9 ms", Kind::Latency),
    ("max ms", Kind::Latency),
    ("refetched MiB", Kind::Counter),
    ("store GETs", Kind::Counter),
    ("P50 ms (sensitivity)", Kind::Latency),
    ("timeouts", Kind::Failure),
    ("errors: not found", Kind::Failure),
    ("errors: other", Kind::Failure),
    ("panicked", Kind::Failure),
    ("unfinished", Kind::Failure),
    ("undrained phases", Kind::Failure),
];
const TIMEOUTS: &str = "timeouts";

fn kind_of(metric: &str) -> Kind {
    METRICS
        .iter()
        .find(|(m, _)| *m == metric)
        .map_or(Kind::Counter, |(_, k)| *k)
}

/// Per (group, phase, class), per metric, per arm: per-repetition values.
type Values = BTreeMap<
    (String, String, String),
    BTreeMap<&'static str, BTreeMap<String, BTreeMap<String, f64>>>,
>;

/// The report, and what makes its results unusable though it could be
/// written (wrong reads, arms without results): the caller writes the report,
/// then fails on any problem.
#[derive(Debug)]
pub struct Rendered {
    pub text: String,
    pub problems: Vec<String>,
}

/// `arms`: every arm the results must hold (from `suite.toml`), A/A copies
/// as `<arm> (A/A)`.
pub fn render(
    paths: &[PathBuf],
    reference: Option<&str>,
    arms: Option<&[String]>,
) -> Result<Rendered> {
    let mut problems: Vec<String> = Vec::new();
    let (rows, dirs) = load_rows(paths)?;
    let mut o = String::new();
    writeln!(o, "# cache-bench report\n")?;
    writeln!(
        o,
        "{} result lines from {}.\n",
        rows.len(),
        paths
            .iter()
            .map(|p| format!("`{}`", p.display()))
            .collect::<Vec<_>>()
            .join(", ")
    )?;
    sources_section(&mut o, &rows, &dirs)?;

    let work: Vec<&Row> = rows.iter().filter(|r| !r.s("kind").is_empty()).collect();
    let present: BTreeSet<String> = work.iter().map(|r| r.arm()).collect();
    let reference = reference.map_or_else(
        || present.iter().next().cloned().unwrap_or_default(),
        str::to_string,
    );
    if let Some(expected) = arms {
        // An arm counts as present with a line that has request classes, or
        // an `a14` line.
        let with_results: BTreeSet<String> = rows
            .iter()
            .filter(|r| {
                !r.s("cell").is_empty()
                    || r.v
                        .get("classes")
                        .and_then(Value::as_object)
                        .is_some_and(|c| !c.is_empty())
            })
            .map(Row::arm)
            .collect();
        let mut expected: Vec<&String> = expected.iter().collect();
        expected.sort();
        expected.dedup();
        for a in expected {
            if !with_results.contains(a) {
                problems.push(format!("arm '{a}' named by the suite has no results"));
            }
        }
    }
    // `run_wrong_reads` is run-wide so far: the largest line of a run is its
    // total, and runs add up.
    let mut per_run: BTreeMap<String, u64> = BTreeMap::new();
    for r in &rows {
        let w = r.u("run_wrong_reads").max(r.u("wrong_reads"));
        let run = format!("{} {} {}", r.s("run_id"), r.arm(), r.rep());
        let e = per_run.entry(run).or_default();
        *e = (*e).max(w);
    }
    let wrong: u64 = per_run.values().sum();
    if wrong > 0 {
        problems.push(format!(
            "{wrong} reads returned bytes that differ from the object's"
        ));
    }
    problems.extend(a14_digest_mismatches(&rows));
    writeln!(
        o,
        "Reads whose bytes differed from the object's: {wrong}{}.\n",
        if wrong > 0 {
            " — RESULTS ARE INVALID"
        } else {
            ""
        }
    )?;

    refuse_duplicates(&rows)?;
    let mut values: Values = BTreeMap::new();
    let mut groups: BTreeMap<String, Vec<&Row>> = BTreeMap::new();
    for r in &work {
        groups.entry(r.group()).or_default().push(r);
    }
    writeln!(o, "## Tail latency and counters\n")?;
    writeln!(
        o,
        "Per arm and repetition: P99 and P99.9 (nearest rank, only with 10 samples beyond: n ≥ 1,000 and ≥ 10,000), n, max, \
         errors and timeouts. Counters are per phase: store GETs, refetched MiB, block hit ratio, inserted MiB by cause (read, write), evicted MiB.\n"
    )?;
    for (g, rs) in &groups {
        writeln!(o, "### {g}\n")?;
        writeln!(
            o,
            "| phase | class | arm | rep | n | P50 ms | P99 ms | P99.9 ms | max ms | err/timeout | offered/achieved rps | store GETs | refetched MiB | hit ratio | inserted MiB r/w | evicted MiB |"
        )?;
        writeln!(o, "|{}", "---|".repeat(16))?;
        let mut sorted: Vec<&&Row> = rs.iter().collect();
        sorted.sort_by_key(|r| (r.s("phase").to_string(), r.arm(), r.rep()));
        for r in sorted {
            let cache = r.v.get("cache").filter(|c| !c.is_null());
            let cu = |k: &str| {
                cache
                    .and_then(|c| c.get(k))
                    .and_then(Value::as_u64)
                    .unwrap_or(0)
            };
            let hit = cache
                .and_then(|c| c.get("hit_ratio"))
                .and_then(Value::as_f64)
                .map_or("–".to_string(), |h| format!("{h:.4}"));
            let Some(classes) = r.v.get("classes").and_then(Value::as_object) else {
                continue;
            };
            for (c, cv) in classes {
                let fv = |k: &str| cv.get(k).and_then(Value::as_f64);
                let uv = |k: &str| cv.get(k).and_then(Value::as_u64).unwrap_or(0);
                writeln!(
                    o,
                    "| {} | {c} | {} | {} | {} | {} | {} | {} | {} | {}/{} | {:.0}/{:.0} | {} | {:.1} | {hit} | {:.0}/{:.0} | {:.0} |",
                    r.s("phase"),
                    r.arm(),
                    r.rep(),
                    uv("n"),
                    ms(fv("p50_ms")),
                    ms(fv("p99_ms")),
                    ms(fv("p999_ms")),
                    ms(fv("max_ms")),
                    uv("errors"),
                    uv("timeouts"),
                    fv("offered_rps").unwrap_or(0.0),
                    fv("achieved_rps").unwrap_or(0.0),
                    r.u("store_gets"),
                    mib(r.u("refetched_bytes")),
                    mib(cu("inserted_read_bytes")),
                    mib(cu("inserted_write_bytes")),
                    mib(cu("evicted_size_bytes") + cu("evicted_unreferenced_bytes")),
                )?;
                let key = (g.clone(), r.s("phase").to_string(), c.clone());
                let m = values.entry(key).or_default();
                let errors = uv("errors");
                let not_found = uv("errors_not_found");
                #[expect(clippy::cast_precision_loss, reason = "request counts")]
                let per_metric = [
                    fv("p99_ms"),
                    fv("p999_ms"),
                    fv("max_ms"),
                    Some(mib(r.u("refetched_bytes"))),
                    Some(r.u("store_gets") as f64),
                    fv("p50_ms"),
                    Some(uv("timeouts") as f64),
                    Some(not_found as f64),
                    Some(errors.saturating_sub(not_found) as f64),
                    Some(uv("panicked") as f64),
                    Some(uv("unfinished") as f64),
                    Some(
                        if r.v.get("drained").and_then(Value::as_bool) == Some(false) {
                            1.0
                        } else {
                            0.0
                        },
                    ),
                ];
                for ((metric, _), v) in METRICS.iter().zip(per_metric) {
                    if let Some(v) = v {
                        m.entry(*metric)
                            .or_default()
                            .entry(r.arm())
                            .or_default()
                            .insert(r.rep(), v);
                    }
                }
            }
        }
        writeln!(o)?;
    }
    let mut reps: BTreeMap<(String, String), BTreeSet<String>> = BTreeMap::new();
    for r in &work {
        reps.entry((r.group(), r.arm()))
            .or_default()
            .insert(r.rep());
    }
    compare_section(&mut o, &values, &reference, &reps)?;
    a14_section(&mut o, &rows)?;
    if !problems.is_empty() {
        writeln!(o, "## PROBLEMS: these results are not usable\n")?;
        for p in &problems {
            writeln!(o, "- {p}")?;
        }
        writeln!(o)?;
    }
    Ok(Rendered { text: o, problems })
}

/// The source check: every result line names the source hash it was built
/// from, every hash has its snapshot next to the results and recomputes to
/// itself, and the build knew whether its tree was dirty. Any of these
/// failing, or one arm's lines coming from two builds, stops the report.
fn sources_section(o: &mut String, rows: &[Row], dirs: &[PathBuf]) -> Result<()> {
    let mut problems = Vec::new();
    let mut hashes: BTreeSet<String> = BTreeSet::new();
    let mut per_arm: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
    let mut unhashed = 0;
    for r in rows {
        let arm = if !r.s("kind").is_empty() {
            format!("{}, arm '{}'", r.group(), r.arm())
        } else if !r.s("cell").is_empty() {
            format!("a14 cell '{}', arm '{}'", r.s("cell"), r.arm())
        } else {
            continue;
        };
        match r.s("src") {
            "" => unhashed += 1,
            h => {
                hashes.insert(h.to_string());
                per_arm.entry(arm).or_default().insert(h.to_string());
            }
        }
    }
    if unhashed > 0 {
        problems.push(format!(
            "{unhashed} result lines carry no source hash (`src`)"
        ));
    }
    for (arm, hs) in &per_arm {
        if hs.len() > 1 {
            problems.push(format!(
                "{arm} has lines from {} builds ({})",
                hs.len(),
                hs.iter().cloned().collect::<Vec<_>>().join(", ")
            ));
        }
    }
    let commits: BTreeSet<&str> = rows
        .iter()
        .map(|r| r.s("git"))
        .filter(|g| !g.is_empty())
        .collect();
    writeln!(
        o,
        "Commits: {}.\n",
        commits.into_iter().collect::<Vec<_>>().join(", ")
    )?;
    writeln!(o, "## Sources\n")?;
    writeln!(
        o,
        "| source hash in results | snapshot | recomputed hash | uncommitted changes | build settings | check |"
    )?;
    writeln!(o, "|---|---|---|---|---|---|")?;
    let mut per_build: Vec<BTreeMap<String, String>> = Vec::new();
    for h in &hashes {
        let found = dirs
            .iter()
            .map(|d| d.join(format!("src-{h}")))
            .find(|d| d.is_dir());
        let Some(d) = found else {
            writeln!(o, "| {h} | MISSING | – | – | – | NOT CHECKED |")?;
            problems.push(format!("no snapshot src-{h} next to the results"));
            continue;
        };
        let got = sources::hash_dir(&d)?;
        if &got != h {
            problems.push(format!("snapshot {} hashes to {got}, not {h}", d.display()));
        }
        let build = std::fs::read_to_string(d.join("BUILD")).unwrap_or_default();
        let fields: BTreeMap<&str, &str> =
            build.lines().filter_map(|l| l.split_once('=')).collect();
        let dirty = fields
            .get("dirty")
            .copied()
            .unwrap_or("unknown")
            .to_string();
        // Everything but the commit and dirty state: how it was compiled.
        let compiled: BTreeMap<&str, &str> = fields
            .iter()
            .filter(|(k, _)| !matches!(**k, "git_head" | "dirty"))
            .map(|(k, v)| (*k, *v))
            .collect();
        per_build.push(
            compiled
                .iter()
                .map(|(k, v)| ((*k).to_string(), (*v).to_string()))
                .collect(),
        );
        let shown = compiled
            .iter()
            .map(|(k, v)| format!("{k}={v}"))
            .collect::<Vec<_>>()
            .join(" ");
        if dirty != "yes" && dirty != "no" {
            problems.push(format!(
                "the build of {h} does not know whether its tree had uncommitted changes"
            ));
        }
        let ok = if &got == h { "matches" } else { "MISMATCH" };
        writeln!(
            o,
            "| {h} | `{}` | {got} | {dirty} | {shown} | {ok} |",
            d.display()
        )?;
    }
    writeln!(o)?;
    let keys: BTreeSet<&String> = per_build.iter().flat_map(BTreeMap::keys).collect();
    let differ: Vec<String> = keys
        .into_iter()
        .map(|k| {
            let values: BTreeSet<&str> = per_build
                .iter()
                .map(|b| b.get(k).map_or("–", String::as_str))
                .collect();
            (k, values)
        })
        .filter(|(_, v)| v.len() > 1)
        .map(|(k, v)| format!("{k} ({})", v.into_iter().collect::<Vec<_>>().join(", ")))
        .collect();
    if !differ.is_empty() {
        writeln!(
            o,
            "BUILD SETTINGS DIFFER between arms: {}. Compare such arms only when these are what \
             the comparison is about.\n",
            differ.join("; ")
        )?;
    }
    anyhow::ensure!(
        problems.is_empty(),
        "the results cannot be tied to the sources that produced them: {}",
        problems.join("; ")
    );
    Ok(())
}

/// Stops on two lines for one arm, repetition and phase (or `a14` open): two
/// runs written to one results file would otherwise replace each other.
fn refuse_duplicates(rows: &[Row]) -> Result<()> {
    let mut seen: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
    let mut dups = BTreeSet::new();
    for r in rows {
        let key = if !r.s("kind").is_empty() {
            format!(
                "{}, phase '{}', arm '{}', repetition '{}'",
                r.group(),
                r.s("phase"),
                r.arm(),
                r.rep()
            )
        } else if !r.s("cell").is_empty() {
            format!(
                "a14 cell '{}', arm '{}', repetition '{}', open {}",
                r.s("cell"),
                r.arm(),
                r.rep(),
                r.u("open")
            )
        } else {
            continue;
        };
        let runs = seen.entry(key.clone()).or_default();
        let id = match r.s("run_id") {
            "" => "(no run id)".to_string(),
            id => id.to_string(),
        };
        if !runs.insert(id) || runs.len() > 1 {
            dups.insert(key);
        }
    }
    if let Some(first) = dups.iter().next() {
        anyhow::bail!(
            "{} result keys appear more than once, first: {first} (runs: {}). Two runs were \
             written to one results file with the same arm and label; give each run its own \
             --out or --label",
            dups.len(),
            seen[first].iter().cloned().collect::<Vec<_>>().join(", ")
        );
    }
    Ok(())
}

/// The verdict for one metric of one arm against the reference, from their
/// per-repetition values; `timeouts` are the two arms' timed-out requests in
/// the same phase, which latency percentiles leave out.
fn verdict(kind: Kind, arm: &[f64], reference: &[f64], timeouts: (f64, f64)) -> String {
    let insufficient = (arm.len() < MIN_REPS || reference.len() < MIN_REPS).then(|| {
        format!(
            "insufficient repetitions ({} and {}; a verdict needs {MIN_REPS} of each)",
            arm.len(),
            reference.len()
        )
    });
    if kind == Kind::Failure {
        // Per run, so arms with different run counts compare.
        #[expect(clippy::cast_precision_loss, reason = "repetition counts")]
        let per_run = |v: &[f64]| v.iter().sum::<f64>() / v.len().max(1) as f64;
        let (ra, rr) = (per_run(arm), per_run(reference));
        let none = ra == 0.0 && rr == 0.0;
        return match insufficient {
            Some(i) if none => i,
            Some(i) => format!("{i}; failures present: {ra:.2} vs {rr:.2} per run"),
            None if none => "no change (none in either)".to_string(),
            None if ra > rr => format!("MORE: {ra:.2} vs {rr:.2} per run, inspect the runs"),
            None if ra < rr => format!("fewer: {ra:.2} vs {rr:.2} per run, inspect the runs"),
            None => format!("same rate ({ra:.2} per run), present in both: inspect the runs"),
        };
    }
    let mut v = if let Some(i) = insufficient {
        i
    } else {
        match (
            range(arm),
            range(reference),
            median(arm.to_vec()),
            median(reference.to_vec()),
        ) {
            (Some((lo, hi)), Some((rlo, rhi)), Some(m), Some(rm)) => {
                let delta = m - rm;
                let change = format!(
                    "{delta:+.2}{}",
                    if rm == 0.0 {
                        String::new()
                    } else {
                        format!(", {:+.0} %", 100.0 * delta / rm)
                    }
                );
                if [hi, rlo, rhi].iter().all(|v| v.total_cmp(&lo).is_eq()) {
                    "no change: the same value in every repetition".to_string()
                } else if hi < rlo || lo > rhi {
                    format!(
                        "{} ({change}): every repetition outside the reference's range",
                        if delta < 0.0 { "LOWER" } else { "HIGHER" },
                    )
                } else {
                    format!("inconclusive: ranges overlap (median {change})")
                }
            }
            _ => "inconclusive: no values".to_string(),
        }
    };
    if kind == Kind::Latency && (timeouts.0 > 0.0 || timeouts.1 > 0.0) {
        let _ = write!(
            v,
            "; percentiles leave out {} timed-out requests in the arm and {} in the reference",
            timeouts.0, timeouts.1
        );
    }
    v
}

/// Each arm against the reference, and the A/A differences for reference.
/// `reps`: per (group, arm), the repetitions with any line; a metric with
/// fewer values than that dropped some and gets no verdict.
fn compare_section(
    o: &mut String,
    values: &Values,
    reference: &str,
    reps: &BTreeMap<(String, String), BTreeSet<String>>,
) -> Result<()> {
    let mut noise = String::new();
    let mut cmp = String::new();
    // Every arm seen in a group: an arm with no value for a metric in a phase
    // (no lines, or every repetition under the sample gate) gets a row too.
    let mut group_arms: BTreeMap<&str, BTreeSet<&str>> = BTreeMap::new();
    for ((g, _, _), metrics) in values {
        for arms in metrics.values() {
            group_arms
                .entry(g.as_str())
                .or_default()
                .extend(arms.keys().map(String::as_str));
        }
    }
    for ((g, phase, class), metrics) in values {
        let timeouts_of = |arm: &str| -> f64 {
            metrics
                .get(TIMEOUTS)
                .and_then(|a| a.get(arm))
                .map_or(0.0, |r| r.values().sum())
        };
        for (metric, _) in METRICS {
            let empty = BTreeMap::new();
            let arms = metrics.get(metric).unwrap_or(&empty);
            let kind = kind_of(metric);
            let missing = |arm: &str| -> Option<String> {
                let reps = arms.get(arm).map_or(0, BTreeMap::len);
                let reference_reps = arms.get(reference).map_or(0, BTreeMap::len);
                match (reps, reference_reps) {
                    // Neither arm has it (such as P99.9 under the sample
                    // gate): nothing to compare.
                    (0, 0) => None,
                    (0, _) => Some(format!("MISSING in {arm}")),
                    (_, 0) => Some(format!("MISSING in {reference}")),
                    _ => None,
                }
            };
            for arm in group_arms.get(g.as_str()).into_iter().flatten() {
                if *arm == reference {
                    continue;
                }
                if let Some(m) = missing(arm) {
                    writeln!(
                        cmp,
                        "| {g} | {phase} | {class} | {metric} | {arm} vs {reference} | – | – | – | {m} |"
                    )?;
                }
            }
            for (arm, per_rep) in arms {
                let Some(base) = arm.strip_suffix(" (A/A)") else {
                    continue;
                };
                let Some(a) = arms.get(base) else {
                    continue;
                };
                let diffs: Vec<f64> = per_rep
                    .iter()
                    .filter_map(|(rep, v2)| a.get(rep).map(|v1| (v1 - v2).abs()))
                    .collect();
                if let (Some(med), Some((_, hi))) = (median(diffs.clone()), range(&diffs)) {
                    writeln!(
                        noise,
                        "| {g} | {phase} | {class} | {metric} | {base} | {} | {med:.2} | {hi:.2} |",
                        diffs.len()
                    )?;
                }
            }
            let Some(refv) = arms.get(reference).filter(|r| !r.is_empty()) else {
                continue;
            };
            let ref_vals: Vec<f64> = refv.values().copied().collect();
            let expected = |arm: &str| {
                reps.get(&(g.clone(), arm.to_string()))
                    .map_or(0, BTreeSet::len)
            };
            for (arm, per_rep) in arms {
                if arm == reference {
                    continue;
                }
                let vals: Vec<f64> = per_rep.values().copied().collect();
                let (Some(m), Some(rm)) = (median(vals.clone()), median(ref_vals.clone())) else {
                    continue;
                };
                let (n, rn) = (expected(arm), expected(reference));
                let v = if vals.len() < n {
                    format!("INCOMPLETE: {} of {n} repetitions have a value", vals.len())
                } else if ref_vals.len() < rn {
                    format!(
                        "INCOMPLETE in {reference}: {} of {rn} repetitions have a value",
                        ref_vals.len()
                    )
                } else {
                    verdict(
                        kind,
                        &vals,
                        &ref_vals,
                        (timeouts_of(arm), timeouts_of(reference)),
                    )
                };
                let fmt_range = |v: &[f64]| {
                    range(v).map_or("–".to_string(), |(lo, hi)| format!("{lo:.2}–{hi:.2}"))
                };
                writeln!(
                    cmp,
                    "| {g} | {phase} | {class} | {metric} | {arm} vs {reference} | {}/{n} | {m:.2} ({}) | {rm:.2} ({}) | {v} |",
                    vals.len(),
                    fmt_range(&vals),
                    fmt_range(&ref_vals),
                )?;
            }
        }
    }
    writeln!(o, "## Comparisons with `{reference}`\n")?;
    if cmp.is_empty() {
        writeln!(o, "Nothing to compare.\n")?;
    } else {
        writeln!(
            o,
            "Median over repetitions (range in brackets). HIGHER or LOWER only when every repetition of the arm lies \
             outside the reference's range, with at least {MIN_REPS} repetitions of each; otherwise \"inconclusive\", with \
             the change of the medians. \"No change\" only for values equal in every repetition. Identical arms read \
             HIGHER or LOWER 0.8 % of the time per row, so a report of many rows can show one by chance: trust a \
             difference that is consistent across related rows (phases, percentiles, counters) and absent from the A/A \
             copy's rows. Failure counts are flagged whenever either arm has any. Latency percentiles come from completed \
             requests only: a row names the timed-out requests they leave out. MISSING: an arm has no value (no lines, or \
             every repetition under the sample gate).\n"
        )?;
        writeln!(
            o,
            "| group | phase | class | metric | comparison | reps with a value / run | arm | reference | verdict |"
        )?;
        writeln!(o, "|---|---|---|---|---|---|---|---|---|")?;
        writeln!(o, "{cmp}")?;
    }
    writeln!(o, "## A/A differences (reference only)\n")?;
    if noise.is_empty() {
        writeln!(o, "No A/A pair in these results.\n")?;
    } else {
        writeln!(
            o,
            "Difference between an arm and its second run in the same repetition. Not used for verdicts: \
             a floor this small flags identical arms a quarter of the time.\n"
        )?;
        writeln!(
            o,
            "| group | phase | class | metric | arm | pairs | median | largest |"
        )?;
        writeln!(o, "|---|---|---|---|---|---|---|---|")?;
        writeln!(o, "{noise}")?;
    }
    Ok(())
}

/// `a14` opens of one cell with one seed read the same bytes in every arm and
/// repetition; differing digests mean some arm read wrong bytes.
fn a14_digest_mismatches(rows: &[Row]) -> Vec<String> {
    let mut digests: BTreeMap<(String, u64, u64), BTreeSet<String>> = BTreeMap::new();
    for r in rows.iter().filter(|r| !r.s("cell").is_empty()) {
        digests
            .entry((r.s("cell").to_string(), r.u("seed"), r.u("open")))
            .or_default()
            .insert(r.s("digest").to_string());
    }
    digests
        .into_iter()
        .filter(|(_, d)| d.len() > 1)
        .map(|((cell, seed, open), d)| {
            format!(
                "a14 cell '{cell}', seed {seed}, open {open}: the arms read different bytes (digests {})",
                d.into_iter().collect::<Vec<_>>().join(", ")
            )
        })
        .collect()
}

fn a14_section(o: &mut String, rows: &[Row]) -> Result<()> {
    let mut cells: BTreeMap<(String, String), Vec<&Row>> = BTreeMap::new();
    for r in rows.iter().filter(|r| !r.s("cell").is_empty()) {
        cells
            .entry((r.s("cell").to_string(), r.arm()))
            .or_default()
            .push(r);
    }
    if cells.is_empty() {
        return Ok(());
    }
    writeln!(o, "## a14 cold opens\n")?;
    writeln!(
        o,
        "| cell | arm | opens | ready ms min–max | total ms min–max | GETs/open |"
    )?;
    writeln!(o, "|---|---|---|---|---|---|")?;
    for ((cell, arm), rs) in &cells {
        let f = |k: &str| -> Vec<f64> {
            rs.iter()
                .filter_map(|r| r.v.get(k).and_then(Value::as_f64))
                .collect()
        };
        let fmt = |v: Vec<f64>| {
            range(&v).map_or("–".to_string(), |(lo, hi)| {
                format!("{} – {}", ms(Some(lo)), ms(Some(hi)))
            })
        };
        let gets: u64 = rs.iter().map(|r| r.u("gets")).sum();
        #[expect(clippy::cast_precision_loss, reason = "request counts")]
        let per = gets as f64 / rs.len().max(1) as f64;
        writeln!(
            o,
            "| {cell} | {arm} | {} | {} | {} | {per:.1} |",
            rs.len(),
            fmt(f("ready_ms")),
            fmt(f("total_ms"))
        )?;
    }
    writeln!(o)?;
    Ok(())
}

/// The suite in a results directory (`suite.toml`), if any.
pub fn suite_of(paths: &[PathBuf]) -> Result<Option<crate::suite::Suite>> {
    paths
        .iter()
        .map(|p| Path::new(p).join("suite.toml"))
        .find(|p| p.is_file())
        .map(|p| crate::suite::Suite::load(&p))
        .transpose()
}

#[cfg(test)]
mod tests {
    use super::*;
    use rand::rngs::StdRng;
    use rand::{RngExt, SeedableRng};
    use serde_json::json;

    /// Identical arms (all draws from one distribution) read "differs" at the
    /// rate the ordering argument gives, 2 / C(10, 5) = 0.794 %, not the
    /// quarter of the time a median A/A floor gives.
    #[test]
    fn identical_arms_rarely_differ() {
        let seed = 7;
        let mut rng = StdRng::seed_from_u64(seed);
        let trials = 50_000;
        let mut flagged = 0;
        for _ in 0..trials {
            let mut draw = || {
                (0..MIN_REPS)
                    .map(|_| rng.random::<f64>())
                    .collect::<Vec<_>>()
            };
            let (arm, reference) = (draw(), draw());
            let v = verdict(Kind::Latency, &arm, &reference, (0.0, 0.0));
            if v.starts_with("HIGHER") || v.starts_with("LOWER") {
                flagged += 1;
            }
        }
        let rate = f64::from(flagged) / f64::from(trials);
        assert!(
            (0.0065..0.0095).contains(&rate),
            "seed {seed}: identical arms flagged {rate}, expected 0.00794"
        );
    }

    #[test]
    fn verdict_rules() {
        let five = [1.0, 2.0, 3.0, 4.0, 5.0];
        let above = [6.0, 7.0, 8.0, 9.0, 10.0];
        assert_eq!(
            verdict(Kind::Latency, &five, &five, (0.0, 0.0)),
            "inconclusive: ranges overlap (median +0.00, +0 %)"
        );
        assert_eq!(
            verdict(Kind::Counter, &above, &five, (0.0, 0.0)),
            "HIGHER (+5.00, +167 %): every repetition outside the reference's range"
        );
        assert_eq!(
            verdict(Kind::Counter, &five, &above, (0.0, 0.0)),
            "LOWER (-5.00, -62 %): every repetition outside the reference's range"
        );
        // Touching ranges overlap: the arm's highest equals the reference's lowest.
        assert_eq!(
            verdict(
                Kind::Counter,
                &[1.0, 2.0, 3.0, 4.0, 6.0],
                &above,
                (0.0, 0.0)
            ),
            "inconclusive: ranges overlap (median -5.00, -62 %)"
        );
        assert_eq!(
            verdict(Kind::Counter, &[20.0; 5], &[20.0; 5], (0.0, 0.0)),
            "no change: the same value in every repetition"
        );
        assert_eq!(
            verdict(Kind::Latency, &above, &five[..4], (0.0, 0.0)),
            "insufficient repetitions (5 and 4; a verdict needs 5 of each)"
        );
        assert_eq!(
            verdict(Kind::Latency, &above[..4], &five, (0.0, 0.0)),
            "insufficient repetitions (4 and 5; a verdict needs 5 of each)"
        );
        assert_eq!(
            verdict(Kind::Latency, &five, &five, (2.0, 0.0)),
            "inconclusive: ranges overlap (median +0.00, +0 %); percentiles leave out 2 timed-out requests in the arm and 0 in the reference"
        );
        assert_eq!(
            verdict(
                Kind::Failure,
                &[0.0, 0.0, 0.0, 0.0, 1.0],
                &[0.0; 5],
                (0.0, 0.0)
            ),
            "MORE: 0.20 vs 0.00 per run, inspect the runs"
        );
        assert_eq!(
            verdict(Kind::Failure, &[0.0; 5], &[0.0; 5], (0.0, 0.0)),
            "no change (none in either)"
        );
    }

    fn line(name: &str, tag: &str, rep: usize, run: &str, p99: f64, timeouts: u64) -> String {
        line_in("warm", name, tag, rep, run, p99, timeouts)
    }

    fn line_in(
        phase: &str,
        name: &str,
        tag: &str,
        rep: usize,
        run: &str,
        p99: f64,
        timeouts: u64,
    ) -> String {
        json!({
            "kind": "lookup", "store": "mem", "profile": "s3", "disk_mb": 256,
            "name": name, "arm": "disk", "tag": tag, "label": format!("rep{rep}"), "run_id": run,
            "phase": phase, "store_gets": 0, "refetched_bytes": 0, "drained": true,
            "classes": {"lookup": {
                "n": 20_000, "p50_ms": 0.3, "p99_ms": p99, "p999_ms": p99 * 2.0, "max_ms": p99 * 3.0,
                "errors": 0, "errors_not_found": 0, "timeouts": timeouts, "panicked": 0, "unfinished": 0,
            }},
        })
        .to_string()
    }

    const BUILD: &str = "git_head=x\ndirty=no\nprofile=release\n";

    /// Writes a source snapshot into `dir` as a build would; returns its hash.
    fn snapshot(dir: &Path) -> String {
        snapshot_with(dir, BUILD)
    }

    fn snapshot_with(dir: &Path, build: &str) -> String {
        let mut files = vec![("BUILD".to_string(), build.as_bytes().to_vec())];
        let hash = sources::hash_files(&mut files);
        let snap = dir.join(format!("src-{hash}"));
        std::fs::create_dir_all(&snap).expect("snapshot dir");
        std::fs::write(snap.join("BUILD"), &files[0].1).expect("write BUILD");
        hash
    }

    /// Renders lines each built as its `BUILD` text says, one snapshot per
    /// distinct text, with the suite's `arms` if given.
    fn render_builds(lines: &[(String, &str)], arms: Option<&[String]>) -> Result<Rendered> {
        let dir = tempfile::tempdir().expect("temp dir");
        let lines: Vec<String> = lines
            .iter()
            .map(|(l, build)| {
                let hash = snapshot_with(dir.path(), build);
                let mut v: Value = serde_json::from_str(l).expect("test line");
                v["src"] = json!(hash);
                v.to_string()
            })
            .collect();
        std::fs::write(dir.path().join("results.jsonl"), lines.join("\n")).expect("write results");
        render(&[dir.path().to_path_buf()], Some("base"), arms)
    }

    /// Renders `lines` from a results directory with a matching snapshot;
    /// `tamper` changes the snapshot after its hash was taken.
    fn render_in_dir(lines: &[String], tamper: bool) -> Result<String> {
        let dir = tempfile::tempdir().expect("temp dir");
        let hash = snapshot(dir.path());
        if tamper {
            std::fs::write(dir.path().join(format!("src-{hash}/extra")), "x").expect("tamper");
        }
        let lines: Vec<String> = lines
            .iter()
            .map(|l| {
                let mut v: Value = serde_json::from_str(l).expect("test line");
                v["src"] = json!(hash);
                v.to_string()
            })
            .collect();
        std::fs::write(dir.path().join("results.jsonl"), lines.join("\n")).expect("write results");
        render(&[dir.path().to_path_buf()], Some("base"), None).map(|r| r.text)
    }

    fn render_lines(lines: &[String]) -> Result<String> {
        render_in_dir(lines, false)
    }

    /// An A/A suite: the reference, its A/A copy and a second arm whose
    /// repetitions interleave with the reference's are never HIGHER or LOWER.
    /// A floor at the median A/A difference (0.02 here) would call the second
    /// arm's median, 0.05 above the reference's, higher.
    #[test]
    fn overlapping_arms_are_never_flagged() {
        let base = [1.0, 1.4, 1.2, 1.1, 1.3];
        let aa = [1.02, 1.38, 1.22, 1.12, 1.27];
        let canary = [1.25, 1.15, 1.35, 1.05, 1.3];
        let mut lines = Vec::new();
        for rep in 0..MIN_REPS {
            lines.push(line("base", "", rep, "a", base[rep], 0));
            lines.push(line("base", "aa", rep, "a", aa[rep], 0));
            lines.push(line("canary", "", rep, "a", canary[rep], 0));
        }
        let report = render_lines(&lines).expect("render");
        let verdicts: Vec<&str> = report
            .lines()
            .filter(|l| l.contains(" vs base |"))
            .collect();
        assert_eq!(verdicts.len(), 2 * METRICS.len(), "{report}");
        for v in &verdicts {
            assert!(
                v.contains("| inconclusive: ranges overlap (median ")
                    || v.ends_with("| no change: the same value in every repetition |")
                    || v.ends_with("| no change (none in either) |"),
                "{v}"
            );
        }
    }

    /// A timeout in the arm is flagged even though its percentiles match.
    #[test]
    fn timeouts_are_flagged_beside_percentiles() {
        let mut lines = Vec::new();
        for rep in 0..MIN_REPS {
            lines.push(line("base", "", rep, "a", 1.0, 0));
            lines.push(line("canary", "", rep, "a", 1.0, u64::from(rep == 0)));
        }
        let report = render_lines(&lines).expect("render");
        let row = |metric: &str| {
            report
                .lines()
                .find(|l| l.contains(&format!("| {metric} | canary vs base |")))
                .unwrap_or_default()
                .to_string()
        };
        assert!(
            row("timeouts").ends_with("| MORE: 0.20 vs 0.00 per run, inspect the runs |"),
            "{report}"
        );
        assert!(
            row("P99 ms").ends_with(
                "percentiles leave out 1 timed-out requests in the arm and 0 in the reference |"
            ),
            "{report}"
        );
    }

    /// Two runs written to one results file with the same arm and label stop
    /// the report instead of replacing each other.
    #[test]
    fn duplicate_runs_are_refused() {
        let lines = [
            line("base", "", 0, "a", 1.0, 0),
            line("base", "", 0, "b", 1.1, 0),
        ];
        let err = render_lines(&lines)
            .expect_err("duplicates must fail")
            .to_string();
        assert!(err.contains("(runs: a, b)"), "{err}");
    }

    /// The same run id twice for one arm, repetition and phase (one run
    /// writing a phase twice) is refused too.
    #[test]
    fn duplicate_lines_of_one_run_are_refused() {
        let lines = [
            line("base", "", 0, "a", 1.0, 0),
            line("base", "", 0, "a", 1.0, 0),
        ];
        let err = render_lines(&lines)
            .expect_err("duplicates must fail")
            .to_string();
        assert!(err.contains("(runs: a)"), "{err}");
    }

    /// A metric with no value in one arm (here P99.9, under the sample gate
    /// in every repetition) gets a MISSING row instead of no row.
    #[test]
    fn metric_missing_in_one_arm_is_shown() {
        let mut lines = Vec::new();
        for rep in 0..MIN_REPS {
            lines.push(line("base", "", rep, "a", 1.0, 0));
            let mut v: Value =
                serde_json::from_str(&line("canary", "", rep, "a", 1.0, 0)).expect("test line");
            v["classes"]["lookup"]["p999_ms"] = Value::Null;
            lines.push(v.to_string());
        }
        let report = render_lines(&lines).expect("render");
        assert!(
            report.contains("| P99.9 ms | canary vs base | – | – | – | MISSING in canary |"),
            "{report}"
        );
    }

    /// A snapshot that does not hash to the results' source hash, a missing
    /// snapshot and lines without a source hash each stop the report.
    #[test]
    fn source_check_failures_stop_the_report() {
        let lines = [line("base", "", 0, "a", 1.0, 0)];
        let err = render_in_dir(&lines, true)
            .expect_err("a tampered snapshot must fail")
            .to_string();
        assert!(err.contains("hashes to"), "{err}");

        let dir = tempfile::tempdir().expect("temp dir");
        let mut v: Value = serde_json::from_str(&lines[0]).expect("test line");
        v["src"] = json!("0badc0de");
        std::fs::write(dir.path().join("results.jsonl"), v.to_string()).expect("write");
        let err = render(&[dir.path().to_path_buf()], Some("base"), None)
            .expect_err("a missing snapshot must fail")
            .to_string();
        assert!(err.contains("no snapshot src-0badc0de"), "{err}");

        std::fs::write(dir.path().join("results.jsonl"), &lines[0]).expect("write");
        let err = render(&[dir.path().to_path_buf()], Some("base"), None)
            .expect_err("lines without src must fail")
            .to_string();
        assert!(err.contains("1 result lines carry no source hash"), "{err}");
    }

    fn problems(lines: &[String], arms: Option<&[String]>) -> Vec<String> {
        let with_build: Vec<(String, &str)> = lines.iter().map(|l| (l.clone(), BUILD)).collect();
        render_builds(&with_build, arms).expect("render").problems
    }

    /// A wrong read in any line, or two arms reading different bytes in the
    /// same `a14` open, makes the results unusable.
    #[test]
    fn wrong_reads_are_problems() {
        let mut v: Value = serde_json::from_str(&line("base", "", 0, "a", 1.0, 0)).expect("line");
        v["run_wrong_reads"] = json!(1);
        let p = problems(&[v.to_string()], None);
        assert_eq!(p, ["1 reads returned bytes that differ from the object's"]);

        let a14 = |arm: &str, digest: &str| {
            json!({"cell": "c", "arm": arm, "label": "rep0", "run_id": arm, "open": 0, "seed": 7,
                   "digest": digest, "ready_ms": 1.0, "total_ms": 2.0, "gets": 1})
            .to_string()
        };
        let p = problems(&[a14("modeled", "00ff"), a14("disk", "00fe")], None);
        assert_eq!(
            p,
            ["a14 cell 'c', seed 7, open 0: the arms read different bytes (digests 00fe, 00ff)"]
        );
        assert_eq!(
            problems(&[a14("modeled", "00ff"), a14("disk", "00ff")], None),
            Vec::<String>::new()
        );
    }

    /// Every arm the suite names must have result lines; one without is a
    /// problem, not a missing row.
    #[test]
    fn suite_arm_without_lines_is_a_problem() {
        let mut lines = Vec::new();
        for rep in 0..MIN_REPS {
            lines.push(line("base", "", rep, "a", 1.0, 0));
            let mut v: Value =
                serde_json::from_str(&line("classless", "", rep, "a", 1.0, 0)).expect("line");
            v.as_object_mut().expect("object").remove("classes");
            lines.push(v.to_string());
        }
        let arms = [
            "base".to_string(),
            "classless".to_string(),
            "absent".to_string(),
        ];
        let p = problems(&lines, Some(&arms));
        assert_eq!(
            p,
            [
                "arm 'absent' named by the suite has no results",
                "arm 'classless' named by the suite has no results"
            ]
        );
    }

    /// A repetition that dropped out of one metric (under the sample gate, or
    /// its line missing) leaves no verdict, even with enough survivors.
    #[test]
    fn partial_repetition_drop_gives_no_verdict() {
        let mut lines = Vec::new();
        for rep in 0..=MIN_REPS {
            #[expect(clippy::cast_precision_loss, reason = "small test values")]
            lines.push(line("base", "", rep, "a", 2.0 + rep as f64 / 10.0, 0));
            let mut v: Value =
                serde_json::from_str(&line("canary", "", rep, "a", 1.0, 0)).expect("line");
            if rep == MIN_REPS {
                v["classes"]["lookup"]["p99_ms"] = Value::Null;
            }
            lines.push(v.to_string());
        }
        let report = render_lines(&lines).expect("render");
        let row = report
            .lines()
            .find(|l| l.contains("| P99 ms | canary vs base |"))
            .unwrap_or_default();
        assert!(
            row.ends_with("| INCOMPLETE: 5 of 6 repetitions have a value |"),
            "{report}"
        );
        assert!(row.contains("| 5/6 |"), "{row}");
    }

    /// Failure counts need the same repetitions as any metric, and compare
    /// per run, not totals over unequal run counts.
    #[test]
    fn failure_counts_are_gated_and_per_run() {
        assert_eq!(
            verdict(Kind::Failure, &[0.0, 0.0, 1.0], &[0.0; 5], (0.0, 0.0)),
            "insufficient repetitions (3 and 5; a verdict needs 5 of each); failures present: 0.33 vs 0.00 per run"
        );
        assert_eq!(
            verdict(
                Kind::Failure,
                &[0.0, 0.0, 0.0, 0.0, 1.0],
                &[1.0, 0.0, 0.0, 0.0, 0.0, 0.0],
                (0.0, 0.0)
            ),
            "MORE: 0.20 vs 0.17 per run, inspect the runs"
        );
    }

    /// No lines for a phase in one arm, and no value in the reference, each
    /// give a MISSING row.
    #[test]
    fn missing_phase_and_missing_reference_rows() {
        let mut lines = Vec::new();
        for rep in 0..MIN_REPS {
            lines.push(line_in("cold", "base", "", rep, "a", 1.0, 0));
            lines.push(line("base", "", rep, "a", 1.0, 0));
            let mut v: Value =
                serde_json::from_str(&line("canary", "", rep, "a", 1.0, 0)).expect("line");
            lines.push(v.to_string());
            v["phase"] = json!("restart");
            lines.push(v.to_string());
        }
        let report = render_lines(&lines).expect("render");
        assert!(
            report.contains(
                "| cold | lookup | P99 ms | canary vs base | – | – | – | MISSING in canary |"
            ),
            "{report}"
        );
        assert!(
            report.contains(
                "| restart | lookup | P99 ms | canary vs base | – | – | – | MISSING in base |"
            ),
            "{report}"
        );
    }

    /// A build that did not know whether its tree was dirty, and one arm
    /// built from two sources, stop the report; differing build settings
    /// between arms are flagged.
    #[test]
    fn build_provenance_checks() {
        let l = line("base", "", 0, "a", 1.0, 0);
        let err = render_builds(&[(l.clone(), "git_head=x\ndirty=unknown\n")], None)
            .expect_err("dirty=unknown must fail")
            .to_string();
        assert!(err.contains("does not know whether its tree"), "{err}");

        let other = "git_head=y\ndirty=no\nprofile=release\n";
        let err = render_builds(
            &[(l, BUILD), (line("base", "", 1, "b", 1.0, 0), other)],
            None,
        )
        .expect_err("two builds in one arm must fail")
        .to_string();
        assert!(err.contains("arm 'base' has lines from 2 builds"), "{err}");

        let debug = "git_head=x\ndirty=no\nprofile=debug\n";
        let report = render_builds(
            &[
                (line("base", "", 0, "a", 1.0, 0), BUILD),
                (line("canary", "", 0, "a", 1.0, 0), debug),
            ],
            None,
        )
        .expect("render")
        .text;
        assert!(
            report.contains("BUILD SETTINGS DIFFER between arms: profile (debug, release)"),
            "{report}"
        );
    }
}
