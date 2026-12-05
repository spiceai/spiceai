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
//! directory (or result files): the source snapshot check, the digest check,
//! tail latencies per arm and repetition, the A/A noise floor, and each arm
//! compared with the reference arm, "no change" when the difference is inside
//! the noise floor.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Write as _;
use std::path::{Path, PathBuf};

use anyhow::{Context, Result};
use serde_json::Value;

use crate::sources;

const PHASE_ORDER: &[&str] = &[
    "first",
    "cold",
    "warm",
    "scan",
    "hot2",
    "maint",
    "hot3",
    "restart",
    "restart-fresh",
];

/// Workload, table, phase, seed, clients: runs with the same key must return
/// the same rows.
type SeededPhase = (String, String, String, u64, u64);

/// One result line.
struct Row {
    v: Value,
}

impl Row {
    fn s(&self, k: &str) -> &str {
        self.v.get(k).and_then(Value::as_str).unwrap_or("")
    }
    fn f(&self, k: &str) -> Option<f64> {
        self.v.get(k).and_then(Value::as_f64)
    }
    fn u(&self, k: &str) -> u64 {
        self.v.get(k).and_then(Value::as_u64).unwrap_or(0)
    }
    /// The arm as tables show it: an A/A copy is told apart from the arm.
    fn arm(&self) -> String {
        let mut a = self.s("arm").to_string();
        if self.s("tag") == "aa" {
            a.push_str(" (A/A)");
        }
        a
    }
    fn rep(&self) -> String {
        self.s("label").split('@').next().unwrap_or("").to_string()
    }
    fn src(&self) -> String {
        match self.v.get("src").and_then(Value::as_str) {
            Some(s) => s.to_string(),
            None => self
                .s("label")
                .rsplit("+src")
                .next()
                .unwrap_or("")
                .to_string(),
        }
    }
    fn table(&self) -> String {
        let t = self.s("table");
        if t.is_empty() {
            "lineitem".to_string()
        } else {
            t.to_string()
        }
    }
    fn store(&self) -> String {
        let t = self.s("store");
        if t.is_empty() {
            "dir".to_string()
        } else {
            t.to_string()
        }
    }
    fn concurrency(&self) -> u64 {
        self.u("concurrency").max(1)
    }
    fn n(&self) -> u64 {
        self.u("n")
    }
    fn lat(&self) -> Vec<f64> {
        self.v
            .get("lat_ms")
            .and_then(Value::as_array)
            .map(|a| a.iter().filter_map(Value::as_f64).collect())
            .unwrap_or_default()
    }
    fn group(&self) -> Group {
        Group {
            profile: self.s("profile").to_string(),
            store: self.store(),
            workload: self.s("workload").to_string(),
            table: self.table(),
            disk_mb: self.u("disk_mb"),
            concurrency: self.concurrency(),
        }
    }
}

#[derive(Clone, PartialEq, Eq, PartialOrd, Ord)]
struct Group {
    profile: String,
    store: String,
    workload: String,
    table: String,
    disk_mb: u64,
    concurrency: u64,
}

impl Group {
    fn title(&self) -> String {
        let mut t = format!("{}: profile {}", self.workload, self.profile);
        if self.store != "dir" {
            let _ = write!(t, ", store {}", self.store);
        }
        if self.table != "lineitem" {
            let _ = write!(t, ", table {}", self.table);
        }
        if self.disk_mb > 0 {
            let _ = write!(t, ", disk budget {} MiB", self.disk_mb);
        }
        if self.concurrency > 1 {
            let _ = write!(t, ", {} clients", self.concurrency);
        }
        t
    }
}

fn ms(v: Option<f64>) -> String {
    match v {
        None => "–".to_string(),
        Some(v) if v >= 100.0 => format!("{v:.0}"),
        Some(v) => format!("{v:.1}"),
    }
}

#[expect(clippy::cast_precision_loss, reason = "byte counts as MiB for display")]
fn mib(v: u64) -> f64 {
    v as f64 / f64::from(1u32 << 20)
}

fn phase_rank(p: &str) -> usize {
    PHASE_ORDER
        .iter()
        .position(|x| *x == p)
        .unwrap_or(PHASE_ORDER.len())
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
            .filter(|(_, l)| !l.trim().is_empty())
        {
            let v: Value =
                serde_json::from_str(line).with_context(|| format!("{}:{}", f.display(), i + 1))?;
            rows.push(Row { v });
        }
    }
    Ok((rows, dirs))
}

/// Median of the per-repetition values (the middle one, or the mean of the
/// two middle ones).
fn median(mut v: Vec<f64>) -> Option<f64> {
    v.sort_by(f64::total_cmp);
    let n = v.len();
    match n {
        0 => None,
        _ if n % 2 == 1 => Some(v[n / 2]),
        _ => Some(f64::midpoint(v[n / 2 - 1], v[n / 2])),
    }
}

/// The report as Markdown. `reference`: the arm the others are compared with
/// (default: `mem` when present, else the first arm by name).
#[expect(clippy::cast_precision_loss, reason = "counts as averages for display")]
pub fn render(paths: &[PathBuf], reference: Option<&str>) -> Result<String> {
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

    // Sources: every hash in the results has a snapshot whose files hash to it.
    let hashes: BTreeSet<String> = rows
        .iter()
        .map(Row::src)
        .filter(|h| !h.is_empty())
        .collect();
    writeln!(o, "## Sources\n")?;
    writeln!(
        o,
        "| source hash in results | snapshot | recomputed hash | check |"
    )?;
    writeln!(o, "|---|---|---|---|")?;
    for h in &hashes {
        let found = dirs
            .iter()
            .map(|d| d.join(format!("src-{h}")))
            .find(|d| d.is_dir());
        match found {
            Some(d) => {
                let got = sources::hash_dir(&d)?;
                let ok = if &got == h { "matches" } else { "MISMATCH" };
                writeln!(o, "| {h} | `{}` | {got} | {ok} |", d.display())?;
            }
            None => writeln!(o, "| {h} | missing | – | no snapshot next to the results |")?,
        }
    }
    writeln!(o)?;

    // Digests: every run of the same seeded phase must return the same rows.
    let mut by_q: BTreeMap<SeededPhase, BTreeMap<String, BTreeSet<String>>> = BTreeMap::new();
    for r in &rows {
        by_q.entry((
            r.s("workload").to_string(),
            r.table(),
            r.s("phase").to_string(),
            r.u("seed"),
            r.concurrency(),
        ))
        .or_default()
        .entry(r.arm())
        .or_default()
        .insert(r.s("digest").to_string());
    }
    let compared = by_q
        .values()
        .filter(|v| v.len() > 1 || v.values().any(|d| d.len() > 1))
        .count();
    let differ: Vec<_> = by_q
        .iter()
        .filter(|(_, v)| v.values().flatten().collect::<BTreeSet<_>>().len() > 1)
        .collect();
    writeln!(o, "## Result digests\n")?;
    writeln!(
        o,
        "{compared} seeded phases ran more than once (on several arms or repetitions); {} differ.\n",
        differ.len()
    )?;
    for ((wl, table, phase, seed, conc), v) in &differ {
        writeln!(
            o,
            "- DIFFER {wl} {table} {phase} seed {seed} clients {conc}: {v:?}"
        )?;
    }
    if !differ.is_empty() {
        writeln!(o)?;
    }

    // Latency tables per group, phase and arm.
    let mut groups: BTreeMap<Group, Vec<&Row>> = BTreeMap::new();
    for r in rows.iter().filter(|r| r.s("phase") != "first") {
        groups.entry(r.group()).or_default().push(r);
    }
    let arm_names: BTreeSet<String> = rows.iter().map(|r| r.s("arm").to_string()).collect();
    let reference = reference.map_or_else(
        || {
            if arm_names.contains("mem") {
                "mem".to_string()
            } else {
                arm_names.iter().next().cloned().unwrap_or_default()
            }
        },
        str::to_string,
    );
    let mut noise_rows = String::new();
    let mut compare_rows = String::new();
    let mut client_rows = String::new();
    writeln!(o, "## Tail latency\n")?;
    writeln!(
        o,
        "P99 and P99.9 per repetition (nearest rank, shown only with at least 10 samples beyond; P90 where P99 lacks them). \
         \">20 ms\": queries slower than 20 ms per repetition.\n"
    )?;
    for (g, rs) in &groups {
        let reps: Vec<String> = rs
            .iter()
            .map(|r| r.rep())
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect();
        writeln!(o, "### {}\n", g.title())?;
        let mut head = "| arm | phase | n/rep |".to_string();
        for x in &reps {
            let _ = write!(head, " P99 ms {x} |");
        }
        for x in &reps {
            let _ = write!(head, " P99.9 ms {x} |");
        }
        head.push_str(" max ms (all) | >20 ms per rep | GETs/query | GET MiB/query | disk hit MiB/query | disk entries | disk MiB |");
        writeln!(o, "{head}")?;
        writeln!(o, "|{}", "---|".repeat(head.matches('|').count() - 1))?;
        let mut cells: BTreeMap<(usize, String, String), Vec<&Row>> = BTreeMap::new();
        for r in rs {
            cells
                .entry((phase_rank(r.s("phase")), r.s("phase").to_string(), r.arm()))
                .or_default()
                .push(r);
        }
        // Per phase: arm -> per-rep P99, for the noise floor and comparisons.
        let mut p99s: BTreeMap<String, BTreeMap<String, BTreeMap<String, Option<f64>>>> =
            BTreeMap::new();
        for ((_, phase, arm), c) in &cells {
            let by_rep: BTreeMap<String, &Row> = c.iter().map(|r| (r.rep(), *r)).collect();
            let n = c[0].n();
            let mut p99: Vec<String> = reps
                .iter()
                .map(|x| by_rep.get(x).map_or("–".to_string(), |r| ms(r.f("p99_ms"))))
                .collect();
            if p99.iter().all(|v| v == "–") {
                p99 = reps
                    .iter()
                    .map(|x| {
                        by_rep.get(x).map_or("–".to_string(), |r| {
                            format!("{} (P90)", ms(r.f("p90_ms")))
                        })
                    })
                    .collect();
            }
            let tail999: Vec<String> = reps
                .iter()
                .map(|x| {
                    by_rep
                        .get(x)
                        .map_or("–".to_string(), |r| ms(r.f("p999_ms")))
                })
                .collect();
            let tot_n: u64 = c.iter().map(|r| r.n()).sum::<u64>().max(1);
            let gets = c.iter().map(|r| r.u("remote_gets")).sum::<u64>() as f64 / tot_n as f64;
            let gmib = mib(c.iter().map(|r| r.u("remote_get_bytes")).sum::<u64>()) / tot_n as f64;
            let hit = mib(c.iter().map(|r| r.u("disk_hit_bytes")).sum::<u64>()) / tot_n as f64;
            let mx = c
                .iter()
                .filter_map(|r| r.f("max_ms"))
                .fold(None, |m: Option<f64>, x| Some(m.map_or(x, |m| m.max(x))));
            let ents = c
                .iter()
                .filter_map(|r| r.v.get("disk_entries").and_then(Value::as_u64))
                .max();
            let resident = c
                .iter()
                .filter_map(|r| r.v.get("disk_resident_bytes").and_then(Value::as_u64))
                .max();
            let slow: Vec<String> = reps
                .iter()
                .map(|x| {
                    by_rep.get(x).map_or("–".to_string(), |r| {
                        r.lat().iter().filter(|v| **v > 20.0).count().to_string()
                    })
                })
                .collect();
            writeln!(
                o,
                "| {arm} | {phase} | {n} | {} | {} | {} | {} | {gets:.1} | {} | {hit:.2} | {} | {} |",
                p99.join(" | "),
                tail999.join(" | "),
                ms(mx),
                slow.join("/"),
                if gmib >= 1.0 {
                    format!("{gmib:.0}")
                } else {
                    format!("{gmib:.2}")
                },
                ents.map_or("–".to_string(), |e| e.to_string()),
                resident.map_or("–".to_string(), |b| format!("{:.0}", mib(b))),
            )?;
            let entry = p99s
                .entry(phase.clone())
                .or_default()
                .entry(arm.clone())
                .or_default();
            for (rep, r) in &by_rep {
                entry.insert(rep.clone(), r.f("p99_ms"));
                if let Some(clients) = r.v.get("clients").and_then(Value::as_array) {
                    let cp: Vec<f64> = clients
                        .iter()
                        .filter_map(|c| c.get("p99_ms").and_then(Value::as_f64))
                        .collect();
                    let lo = cp
                        .iter()
                        .copied()
                        .fold(None, |m: Option<f64>, x| Some(m.map_or(x, |m| m.min(x))));
                    let hi = cp
                        .iter()
                        .copied()
                        .fold(None, |m: Option<f64>, x| Some(m.map_or(x, |m| m.max(x))));
                    let _ = writeln!(
                        client_rows,
                        "| {} | {phase} | {arm} | {rep} | {} | {} | {} | {} |",
                        g.title(),
                        clients.len(),
                        ms(r.f("p99_ms")),
                        ms(lo),
                        ms(hi)
                    );
                }
            }
        }
        writeln!(o)?;

        for (phase, arms) in &p99s {
            // Noise floor: the largest P99 difference between an arm and its
            // A/A copy in the same repetition.
            let mut floor: Option<f64> = None;
            for (arm, per_rep) in arms {
                let Some(base) = arm.strip_suffix(" (A/A)") else {
                    continue;
                };
                let Some(a) = arms.get(base) else {
                    continue;
                };
                let mut diffs = Vec::new();
                let mut pairs = Vec::new();
                for (rep, v2) in per_rep {
                    if let (Some(Some(v1)), Some(v2)) = (a.get(rep), v2) {
                        diffs.push((v1 - v2).abs());
                        pairs.push(format!("{rep}: {} / {}", ms(Some(*v1)), ms(Some(*v2))));
                    }
                }
                let f = diffs
                    .iter()
                    .copied()
                    .fold(None, |m: Option<f64>, x| Some(m.map_or(x, |m| m.max(x))));
                if let Some(f) = f {
                    floor = Some(floor.map_or(f, |m| m.max(f)));
                }
                let _ = writeln!(
                    noise_rows,
                    "| {} | {phase} | {base} | {} | {} |",
                    g.title(),
                    if pairs.is_empty() {
                        "insufficient samples for P99".to_string()
                    } else {
                        pairs.join("; ")
                    },
                    ms(f)
                );
            }
            let Some(ref_rep) = arms.get(&reference) else {
                continue;
            };
            let ref_vals: Vec<f64> = ref_rep.values().filter_map(|v| *v).collect();
            for (arm, per_rep) in arms {
                if *arm == reference || arm.ends_with(" (A/A)") {
                    continue;
                }
                let vals: Vec<f64> = per_rep.values().filter_map(|v| *v).collect();
                let verdict = match (median(vals.clone()), median(ref_vals.clone()), floor) {
                    (Some(arm_p99), Some(ref_p99), Some(noise)) => {
                        let delta = arm_p99 - ref_p99;
                        if delta.abs() <= noise {
                            format!("no change ({delta:+.1} ms, inside ±{noise:.1})")
                        } else {
                            format!(
                                "{} by {:.1} ms ({:+.0}%)",
                                if delta < 0.0 { "lower" } else { "higher" },
                                delta.abs(),
                                100.0 * delta / ref_p99
                            )
                        }
                    }
                    (Some(arm_p99), Some(ref_p99), None) => {
                        format!("{:+.1} ms; no A/A pair, no noise floor", arm_p99 - ref_p99)
                    }
                    _ => "insufficient samples for P99".to_string(),
                };
                let _ = writeln!(
                    compare_rows,
                    "| {} | {phase} | {arm} vs {reference} | {} | {} | {verdict} |",
                    g.title(),
                    ms(median(vals)),
                    ms(median(ref_vals.clone())),
                );
            }
        }
    }

    writeln!(o, "## Noise floor (A/A)\n")?;
    if noise_rows.is_empty() {
        writeln!(o, "No A/A pair in these results.\n")?;
    } else {
        writeln!(
            o,
            "Largest P99 difference between an arm and its second run in the same repetition.\n"
        )?;
        writeln!(
            o,
            "| group | phase | arm | P99 ms, A / A' per repetition | noise floor ms |"
        )?;
        writeln!(o, "|---|---|---|---|---|")?;
        writeln!(o, "{noise_rows}")?;
    }
    writeln!(o, "## Comparisons with `{reference}`\n")?;
    if compare_rows.is_empty() {
        writeln!(o, "Nothing to compare.\n")?;
    } else {
        writeln!(
            o,
            "Median over repetitions of each repetition's P99; \"no change\" when the difference is inside the cell's A/A noise floor.\n"
        )?;
        writeln!(
            o,
            "| group | phase | comparison | P99 ms | reference P99 ms | verdict |"
        )?;
        writeln!(o, "|---|---|---|---|---|---|")?;
        writeln!(o, "{compare_rows}")?;
    }
    if !client_rows.is_empty() {
        writeln!(o, "## Per-client P99\n")?;
        writeln!(
            o,
            "| group | phase | arm | rep | clients | overall P99 ms | lowest client P99 ms | highest client P99 ms |"
        )?;
        writeln!(o, "|---|---|---|---|---|---|---|---|")?;
        writeln!(o, "{client_rows}")?;
    }

    // First query from empty caches: one fresh process per sample.
    let mut first: BTreeMap<(String, String), Vec<&Row>> = BTreeMap::new();
    for r in rows.iter().filter(|r| r.s("phase") == "first") {
        first
            .entry((r.s("workload").to_string(), r.arm()))
            .or_default()
            .push(r);
    }
    if !first.is_empty() {
        writeln!(
            o,
            "## First query from empty caches (one fresh process per sample)\n"
        )?;
        writeln!(
            o,
            "| workload | arm | n | min ms | max ms | GETs/query | GET MiB/query |"
        )?;
        writeln!(o, "|---|---|---|---|---|---|---|")?;
        for ((wl, arm), c) in &first {
            let mut lat: Vec<f64> = c.iter().filter_map(|r| r.f("first_ms")).collect();
            lat.sort_by(f64::total_cmp);
            let gets = c.iter().map(|r| r.u("remote_gets")).sum::<u64>() as f64 / c.len() as f64;
            let gmib = mib(c.iter().map(|r| r.u("remote_get_bytes")).sum::<u64>()) / c.len() as f64;
            writeln!(
                o,
                "| {wl} | {arm} | {} | {} | {} | {gets:.1} | {gmib:.1} |",
                c.len(),
                ms(lat.first().copied()),
                ms(lat.last().copied())
            )?;
        }
        writeln!(o)?;
    }

    let opens: Vec<&Row> = rows
        .iter()
        .filter(|r| r.f("open_secs").is_some() && r.s("phase").starts_with("restart"))
        .collect();
    if !opens.is_empty() {
        writeln!(o, "## Cache index rebuild on restart\n")?;
        writeln!(o, "| arm | phase | rep | entries' MiB | open s |")?;
        writeln!(o, "|---|---|---|---|---|")?;
        for r in opens {
            writeln!(
                o,
                "| {} | {} | {} | {:.0} | {:.3} |",
                r.arm(),
                r.s("phase"),
                r.rep(),
                mib(r.u("disk_resident_bytes")),
                r.f("open_secs").unwrap_or(0.0)
            )?;
        }
        writeln!(o)?;
    }
    Ok(o)
}

/// Reads the reference arm from a results directory's `suite.toml`, if any.
pub fn suite_reference(paths: &[PathBuf]) -> Option<String> {
    paths
        .iter()
        .map(|p| Path::new(p).join("suite.toml"))
        .find(|p| p.is_file())
        .and_then(|p| crate::suite::Suite::load(&p).ok())
        .and_then(|s| s.reference_arm().ok())
}
