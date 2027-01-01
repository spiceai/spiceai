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

//! Assertions about a running instance: dataset status, its log, its files
//! and its metrics.

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::time::{Duration, Instant};

use anyhow::{Context, Result, ensure};
use serde_json::Value;

use crate::script::{ExecutorLogs, LogStep, MetricCondition, MetricWait, StatusStep};

use super::{Instance, POLL, Sources, namespace, one_line, settled};

/// Every file under an instance's directory at a `mark-files`, by its path
/// relative to the directory: its size and a digest of its contents.
pub(super) type FileMarks = BTreeMap<String, (u64, u64)>;

/// Files the harness itself writes in an instance's directory, which
/// `mark-files` leaves out.
const HARNESS_WRITTEN: &[&str] = &["spicepod.yaml", "spiced.log"];

/// The paths in `dir`, a directory under `root`. None when `dir` is gone: a
/// running instance removes directories while the tree is read.
fn list_dir(dir: &std::path::Path, root: &std::path::Path) -> Result<Vec<std::path::PathBuf>> {
    let list = || -> std::io::Result<Vec<std::path::PathBuf>> {
        std::fs::read_dir(dir)?
            .map(|entry| Ok(entry?.path()))
            .collect()
    };
    match list() {
        Err(error) if error.kind() == std::io::ErrorKind::NotFound && dir != root => Ok(Vec::new()),
        listed => listed.with_context(|| format!("Failed to list {}", dir.display())),
    }
}

/// The size and digest of the file at `path`, or `None` when it is gone: a
/// running instance renames and removes files after they were listed.
fn mark_file(path: &std::path::Path) -> Result<Option<(u64, u64)>> {
    use std::hash::{DefaultHasher, Hasher};
    let contents = match std::fs::read(path) {
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        read => read.with_context(|| format!("Failed to read {}", path.display()))?,
    };
    let mut hasher = DefaultHasher::new();
    hasher.write(&contents);
    Ok(Some((contents.len() as u64, hasher.finish())))
}

/// The size and digest of every file under `dir`, but the harness's own.
pub(super) fn mark_files(dir: &std::path::Path) -> Result<FileMarks> {
    let mut marks = FileMarks::new();
    let mut pending = vec![dir.to_path_buf()];
    while let Some(next) = pending.pop() {
        for path in list_dir(&next, dir)? {
            if path.is_dir() {
                pending.push(path);
                continue;
            }
            let Ok(relative) = path.strip_prefix(dir) else {
                continue;
            };
            let relative = relative.to_string_lossy().into_owned();
            if HARNESS_WRITTEN.contains(&relative.as_str()) {
                continue;
            }
            if let Some(mark) = mark_file(&path)? {
                marks.insert(relative, mark);
            }
        }
    }
    Ok(marks)
}

/// Checks the files under `dir` by their paths relative to it: each
/// `contains` pattern matches one, no `lacks` pattern matches any, and each
/// file of `unchanged` is still there with the size and digest it had then.
pub(super) fn assert_files(
    dir: &std::path::Path,
    contains: &[regex::Regex],
    lacks: &[regex::Regex],
    lacks_dirs: &[regex::Regex],
    unchanged: Option<&FileMarks>,
) -> Result<String> {
    let mut files = Vec::new();
    // Directories, empty ones included, as `<relative path>/`.
    let mut dirs = Vec::new();
    let mut pending = vec![dir.to_path_buf()];
    while let Some(next) = pending.pop() {
        for path in list_dir(&next, dir)? {
            if path.is_dir() {
                if let Ok(relative) = path.strip_prefix(dir) {
                    dirs.push(format!("{}/", relative.to_string_lossy()));
                }
                pending.push(path);
            } else if let Ok(relative) = path.strip_prefix(dir) {
                files.push(relative.to_string_lossy().into_owned());
            }
        }
    }
    let mut problems = Vec::new();
    for pattern in contains {
        if !files.iter().any(|f| pattern.is_match(f)) {
            problems.push(format!("no file matches /{pattern}/"));
        }
    }
    for pattern in lacks {
        for file in files.iter().filter(|f| pattern.is_match(f)) {
            problems.push(format!("/{pattern}/ matches {file}"));
        }
    }
    for pattern in lacks_dirs {
        for found in dirs.iter().filter(|d| pattern.is_match(d)) {
            problems.push(format!("/{pattern}/ matches directory {found}"));
        }
    }
    if let Some(marked) = unchanged {
        for (file, then) in marked {
            match mark_file(&dir.join(file))? {
                None => problems.push(format!("{file} is gone")),
                Some(current) if current != *then => {
                    problems.push(format!(
                        "{file} changed ({} bytes, then {})",
                        current.0, then.0
                    ));
                }
                Some(_) => {}
            }
        }
    }
    // The directory goes after ` --- `, which an expected failure's signature
    // leaves out, since it differs between runs and machines.
    ensure!(
        problems.is_empty(),
        "{} --- under {}",
        problems.join("; "),
        dir.display()
    );
    Ok(format!("{} files", files.len()))
}

/// Checks `spiced.log` against `step`, retrying as its timing asks; with
/// `executors`, the executors' logs as well or instead.
pub(super) async fn assert_log(instance: &Instance, step: &LogStep) -> Result<String> {
    let executor_logs = || -> Result<Vec<std::path::PathBuf>> {
        ensure!(
            !instance.executors.is_empty(),
            "`assert-log` on executors' logs needs a cluster (`defaults.cluster`)"
        );
        Ok(instance
            .executors
            .iter()
            .map(crate::spiced::Spiced::log_path)
            .collect())
    };
    let (paths, together) = match &step.executors {
        ExecutorLogs::None => (vec![instance.spiced.log_path()], false),
        ExecutorLogs::Each => {
            let mut paths = vec![instance.spiced.log_path()];
            paths.extend(executor_logs()?);
            (paths, false)
        }
        ExecutorLogs::Sum => (executor_logs()?, true),
        ExecutorLogs::One(r) => {
            let n = super::executors::resolve(instance, r).await?;
            (vec![instance.executors[n].log_path()], false)
        }
    };
    let started = Instant::now();
    loop {
        let result = if together {
            check_logs_together(&paths, step)
        } else {
            paths
                .iter()
                .map(|path| check_log(path, step))
                .collect::<Result<Vec<_>>>()
                .map(|shown| shown.join(", "))
        };
        if let Some(outcome) = settled(step.timing, started, result) {
            return outcome;
        }
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
}

/// Checks the lines of every log in `paths` as one log.
fn check_logs_together(paths: &[std::path::PathBuf], step: &LogStep) -> Result<String> {
    let mut text = String::new();
    for path in paths {
        text.push_str(
            &std::fs::read_to_string(path)
                .with_context(|| format!("Failed to read {}", path.display()))?,
        );
        if !text.ends_with('\n') {
            text.push('\n');
        }
    }
    let shown: Vec<String> = paths.iter().map(|p| p.display().to_string()).collect();
    check_text(
        &text,
        &format!("the executors' logs ({})", shown.join(", ")),
        step,
    )
}

/// The most matched lines a failed log check lists.
const LISTED_LINES: usize = 20;

/// One log problem followed by the lines it matched, indented, so a ledger
/// entry's `with` can read which datasets or keys they name. Still one problem.
fn with_listed(problem: String, matched: &[&str]) -> String {
    let mut text = problem;
    // Whole lines: a value a ledger entry's `with` reads may lie anywhere in one.
    for line in matched.iter().take(LISTED_LINES) {
        text.push_str("\n  ");
        text.push_str(&one_line(line, usize::MAX));
    }
    if matched.len() > LISTED_LINES {
        let _ = write!(
            text,
            "\n  … and {} {}",
            matched.len() - LISTED_LINES,
            crate::ledger::UNLISTED_LINES
        );
    }
    text
}

pub(super) fn check_log(path: &std::path::Path, step: &LogStep) -> Result<String> {
    let raw = std::fs::read_to_string(path)
        .with_context(|| format!("Failed to read {}", path.display()))?;
    check_text(&raw, &path.display().to_string(), step)
}

/// Checks a log's text, `raw`, named `name` in a failure.
fn check_text(raw: &str, name: &str, step: &LogStep) -> Result<String> {
    // `spiced` colors its log; patterns are written against the plain text.
    let text = strip_ansi(raw);
    let lines: Vec<&str> = text.lines().collect();
    let mut problems = Vec::new();
    if step.clean {
        problems.extend(
            lines
                .iter()
                .filter(|l| reports_problem(l) && !step.allow.iter().any(|a| a.is_match(l)))
                .map(|l| format!("unexpected: {}", one_line(l, 300))),
        );
    }
    for pattern in &step.contains {
        if !lines.iter().any(|l| pattern.is_match(l)) {
            problems.push(format!("no line matches /{pattern}/"));
        }
    }
    for pattern in &step.lacks {
        let matched: Vec<&str> = lines
            .iter()
            .copied()
            .filter(|l| pattern.is_match(l))
            .collect();
        if !matched.is_empty() {
            problems.push(with_listed(format!("/{pattern}/ matched:"), &matched));
        }
    }
    for (pattern, count) in &step.count {
        let matched: Vec<&str> = lines
            .iter()
            .copied()
            .filter(|l| pattern.is_match(l))
            .collect();
        if !count.holds(matched.len()) {
            problems.push(with_listed(
                format!(
                    "/{pattern}/ matched {} lines, expected {count}",
                    matched.len()
                ),
                &matched,
            ));
        }
    }
    ensure!(
        problems.is_empty(),
        "{} in {}:\n{}",
        if problems.len() == 1 {
            "1 log problem".to_string()
        } else {
            format!("{} log problems", problems.len())
        },
        name,
        problems.join("\n")
    );
    Ok(format!("{} lines", lines.len()))
}

/// A log line that reports an error or a failure, the way `check-spice-log`
/// reads one.
pub(super) fn reports_problem(line: &str) -> bool {
    let line = line.to_ascii_lowercase();
    line.contains("error") || line.contains("failed")
}

/// Removes ANSI color sequences (`ESC [ … m`).
pub(super) fn strip_ansi(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    let mut chars = text.chars().peekable();
    while let Some(c) = chars.next() {
        if c == '\u{1b}' && chars.peek() == Some(&'[') {
            for c in chars.by_ref() {
                if c.is_ascii_alphabetic() {
                    break;
                }
            }
        } else {
            out.push(c);
        }
    }
    out
}

/// The sum of the series named `name` whose labels include `labels`, from a
/// Prometheus exposition; `None` when no series matches.
pub(super) fn metric_value(
    text: &str,
    name: &str,
    labels: &BTreeMap<String, String>,
) -> Option<f64> {
    let mut sum = None;
    for line in text
        .lines()
        .filter(|l| !l.trim().is_empty() && !l.starts_with('#'))
    {
        let Some((series_name, series_labels, value)) = parse_sample(line) else {
            continue;
        };
        if series_name == name
            && labels.iter().all(|(k, v)| series_labels.get(k) == Some(v))
            && let Ok(v) = value.parse::<f64>()
        {
            *sum.get_or_insert(0.0) += v;
        }
    }
    sum
}

/// One exposition line, `name{key="value",…} value [timestamp]`: a label value
/// is quoted and may hold commas and the escapes `\\`, `\"` and `\n`.
fn parse_sample(line: &str) -> Option<(&str, BTreeMap<String, String>, &str)> {
    let end = line.find(['{', ' ']).unwrap_or(line.len());
    let (name, mut rest) = line.split_at(end);
    let mut labels = BTreeMap::new();
    if let Some(body) = rest.strip_prefix('{') {
        let mut chars = body.char_indices().peekable();
        loop {
            while chars
                .next_if(|(_, c)| *c == ',' || c.is_whitespace())
                .is_some()
            {}
            if let Some((i, '}')) = chars.peek().copied() {
                rest = &body[i + 1..];
                break;
            }
            let mut key = String::new();
            for (_, c) in chars.by_ref() {
                if c == '=' {
                    break;
                }
                key.push(c);
            }
            if chars.next()?.1 != '"' {
                return None;
            }
            let mut value = String::new();
            loop {
                match chars.next()?.1 {
                    '\\' => match chars.next()?.1 {
                        'n' => value.push('\n'),
                        other => value.push(other),
                    },
                    '"' => break,
                    c => value.push(c),
                }
            }
            labels.insert(key.trim().to_string(), value);
        }
    }
    let value = rest.split_whitespace().next()?;
    Some((name, labels, value))
}

/// The scheduler's cluster scrape when the step names an executor, else `/metrics`.
async fn scrape(instance: &Instance, cluster: bool) -> Result<String> {
    if cluster {
        instance.spiced.cluster_metrics().await
    } else {
        instance.spiced.metrics().await
    }
}

/// Polls `/metrics` until the condition holds. With `drive`, writes new data
/// to the source each round, and gives up after the rounds rather than a time.
pub(super) async fn wait_metric(
    instance: &mut Instance,
    w: &MetricWait,
    sources: &Sources,
) -> Result<String> {
    let started = Instant::now();
    let mut labels = w.labels.clone();
    // Executor series are only in the scheduler's cluster scrape, labelled
    // with the executor's instance identity.
    let cluster = match &w.executor {
        Some(r) => {
            let n = super::executors::resolve(instance, r).await?;
            let node = instance.executors[n]
                .instance_id()
                .with_context(|| format!("executor {n} has no `SPICE_INSTANCE_ID`"))?
                .to_string();
            labels.insert("node_id".into(), node);
            labels.insert("node_role".into(), "executor".into());
            true
        }
        None => false,
    };
    let labels = labels;
    let read = |text: &str, name: &str| metric_value(text, name, &labels);
    let (rise, since) = rise_since(&w.condition);
    let baseline = match since {
        Some(mark) if cluster => mark_baseline(
            &instance.metric_marks,
            &super::steps::cluster_mark(mark),
            &w.name,
            &labels,
        )
        .with_context(|| format!("no `mark-metrics: {mark}` with executors before this step"))?,
        Some(mark) => mark_baseline(&instance.metric_marks, mark, &w.name, &labels)?,
        None => read(&scrape(instance, cluster).await?, &w.name).unwrap_or(0.0),
    };
    let mut round = 0u32;
    let mut last_drive = Instant::now();
    loop {
        if let Some(drive) = &w.drive
            && (round == 0 || last_drive.elapsed() >= drive.every)
        {
            ensure!(
                round < drive.rounds,
                "{:?} not met after {} rounds of `{}` ({:.0}s)",
                w.condition,
                drive.rounds,
                one_line(&drive.sql, 80),
                started.elapsed().as_secs_f64()
            );
            round += 1;
            let sql = instance.sql(&drive.sql.replace("${round}", &round.to_string()))?;
            let namespace = namespace(instance, &drive.source)?;
            sources.get(&drive.source)?.exec(&namespace, &sql).await?;
            last_drive = Instant::now();
        }
        let text = scrape(instance, cluster).await?;
        let value = read(&text, &w.name);
        let met = match (&w.condition, value) {
            (MetricCondition::IncreasedAtMost { amount, since }, v) => {
                rose_at_most(&w.name, v, baseline, *amount, since)?;
                true
            }
            (MetricCondition::Absent, value) => value.is_none(),
            (_, None) => false,
            (MetricCondition::Above(x), Some(v)) => v > *x,
            (MetricCondition::Below(x), Some(v)) => v < *x,
            (MetricCondition::BelowMetric(other), Some(v)) => {
                read(&text, other).is_some_and(|o| v < o)
            }
            (MetricCondition::Increases { .. }, Some(v)) => v > baseline,
            (MetricCondition::IncreasedBy { amount, .. }, Some(v)) => {
                // A counter that overshoots will not come back: fail now.
                ensure!(
                    v - baseline <= *amount + f64::EPSILON,
                    "{} rose by {} from {baseline}, more than {amount}",
                    w.name,
                    v - baseline
                );
                (v - baseline - amount).abs() <= f64::EPSILON
            }
        };
        let last = if rise {
            rise_text(&w.name, value, baseline, since)
        } else {
            format!("{} = {value:?}", w.name)
        };
        if met {
            return Ok(if round > 0 {
                format!("{last} after {round} rounds")
            } else {
                last
            });
        }
        ensure!(
            w.drive.is_some() || started.elapsed() < w.timeout,
            "{:?} not met within {:?}; last {last}",
            w.condition,
            w.timeout
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// Fails unless the series rose by at most `amount` from `baseline`, an
/// absent series counting as 0.
fn rose_at_most(
    name: &str,
    value: Option<f64>,
    baseline: f64,
    amount: f64,
    since: &str,
) -> Result<()> {
    let now = value.unwrap_or(0.0);
    let delta = now - baseline;
    ensure!(
        delta <= amount + f64::EPSILON,
        "{name} rose by {delta} since `mark-metrics: {since}` (from {baseline} to {now}), more than {amount}"
    );
    Ok(())
}

/// Whether `condition` is on a rise, which is then reported, and the mark it
/// is measured from: `None` for the step's start.
fn rise_since(condition: &MetricCondition) -> (bool, Option<&str>) {
    match condition {
        MetricCondition::Increases { since } | MetricCondition::IncreasedBy { since, .. } => {
            (true, since.as_deref())
        }
        MetricCondition::IncreasedAtMost { since, .. } => (true, Some(since.as_str())),
        _ => (false, None),
    }
}

/// The series' value in the `mark-metrics: mark` scrape, an absent series
/// counting as 0.
fn mark_baseline(
    marks: &BTreeMap<String, String>,
    mark: &str,
    name: &str,
    labels: &BTreeMap<String, String>,
) -> Result<f64> {
    let text = marks
        .get(mark)
        .with_context(|| format!("no `mark-metrics: {mark}` before this step"))?;
    Ok(metric_value(text, name, labels).unwrap_or(0.0))
}

/// A series and its rise since the mark, or since the step started, with an
/// absent series shown as such and counted as 0.
fn rise_text(name: &str, value: Option<f64>, baseline: f64, since: Option<&str>) -> String {
    let now = value.map_or_else(|| "absent".to_string(), |v| format!("= {v}"));
    let delta = value.unwrap_or(0.0) - baseline;
    let from = since.map_or_else(
        || "since the step started".to_string(),
        |mark| format!("since `mark-metrics: {mark}`"),
    );
    format!("{name} {now} ({delta:+} {from})")
}

/// What `assert-status` shows of a dataset's status: its message cut to `shown` characters.
fn status_seen(status: &str, ready: bool, message: &str, shown: usize) -> String {
    format!(
        "status={status} ready={ready} message={}",
        one_line(message, shown)
    )
}

/// The first of `step`'s status, message and readiness checks that a dataset's `status`,
/// `message` and the runtime's readiness fail, as the step reports it: a first line that shows
/// the message cut, and when the cut dropped part of it, a line of its own that repeats the
/// first line with the message whole ([`crate::ledger::UNCUT_FIRST_LINE`]). The cause a dataset
/// error ends with often lies past the cut; a ledger `pattern` matches it there together with the
/// check that failed, the status and readiness, while the signature, the first line, stays as
/// before. `None` when all three pass.
fn status_failure(step: &StatusStep, status: &str, ready: bool, message: &str) -> Option<String> {
    let expected = if let Some(want) = step.status.as_ref().filter(|want| *want != status) {
        format!("status {want}")
    } else if let Some(want) = step
        .message_contains
        .as_ref()
        .filter(|want| !message.contains(want.as_str()))
    {
        format!("a message containing '{want}'")
    } else {
        format!("ready={}", step.ready.filter(|want| *want != ready)?)
    };
    let first = format!(
        "expected {expected}, saw {}",
        status_seen(status, ready, message, 160)
    );
    if one_line(message, usize::MAX).chars().count() <= 160 {
        return Some(first);
    }
    Some(format!(
        "{first}\n{}expected {expected}, saw {}",
        crate::ledger::UNCUT_FIRST_LINE,
        status_seen(status, ready, message, usize::MAX)
    ))
}

/// Checks a dataset's status until its timing is satisfied; returns what it saw.
pub(super) async fn assert_status(instance: &mut Instance, step: &StatusStep) -> Result<String> {
    let started = Instant::now();
    loop {
        let attempt = async {
            let info = instance.spiced.dataset_info(&step.dataset).await?;
            let status = info
                .get("status")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_string();
            let message = info
                .get("error_message")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_string();
            let ready = instance.spiced.ready().await;
            if let Some(failure) = status_failure(step, &status, ready, &message) {
                anyhow::bail!(failure);
            }
            let seen = status_seen(&status, ready, &message, 160);
            let set = |field: &String| info.get(field).is_some_and(|v| !v.is_null());
            for field in &step.has {
                ensure!(set(field), "expected `{field}` to be set, saw {info}");
            }
            for field in &step.lacks {
                ensure!(!set(field), "expected no `{field}`, saw {info}");
            }
            for (field, want) in &step.fields {
                let want = instance.sql(want)?;
                let seen = info.get(field).and_then(Value::as_str);
                ensure!(
                    seen == Some(want.as_str()),
                    "expected `{field}` to be '{want}', saw {info}"
                );
            }
            Ok::<_, anyhow::Error>(seen)
        }
        .await;
        if let Some(outcome) = settled(step.timing, started, attempt) {
            return outcome;
        }
        tokio::time::sleep(POLL).await;
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use super::{
        assert_files, check_log, mark_baseline, mark_files, metric_value, rise_since, rise_text,
        rose_at_most, status_failure,
    };
    use crate::script::{Action, ExecutorLogs, LineCount, LogStep, Script, Timing};

    /// The rename known failure's ledger entry, judged against what its script's `assert-status`
    /// step reports: its cause, with the dataset in error and the runtime not ready, is expected;
    /// the same cause with another status or readiness, or another cause, is a change. The step
    /// and the entry are copies of the committed ones
    /// (`test/spicescript/known-failing/cayenne/object-native-otlp-rename-same-table.yaml` and its
    /// recordings), which running that script judges against each other.
    #[test]
    fn the_rename_known_failure_is_its_cause_while_not_ready() {
        let mut script = Script::parse(
            "name: object-native-otlp-rename-same-table\nspicepod: {}\nsteps:\n  - assert-status: { dataset: public.otel_logs, status: Ready }\n",
        )
        .expect("the script parses");
        script.dir = std::path::PathBuf::from("known-failing/cayenne");
        script.file_stem = script.name.clone();
        let entry: crate::ledger::Entry = serde_json::from_str(
            r#"
            {
                "run": "object-native-otlp-rename-same-table",
                "who": "default",
                "key": "assert-status: {\"dataset\":\"public.otel_logs\",\"status\":\"Ready\"}",
                "kind": "error",
                "signature": "expected status Ready, saw status=Error ready=false message=Failed to setup the dataset public.otel_logs (otlp). Failed to drain changes for dataset 'public.otel_logs', so its acceleration cannot be replaced: Execution e…",
                "pattern": "^uncut: expected status Ready, saw status=Error ready=false message=Failed to setup the dataset public\\.otel_logs \\(otlp\\)\\. Failed to drain changes for dataset 'public\\.otel_logs', so its acceleration cannot be replaced: Execution error: Bootstrap generation was consumed or superseded",
                "group": "cayenne"
            }
            "#,
        )
        .expect("the entry parses");
        let ledger = crate::ledger::Ledger::of(&script, vec![entry]);
        let step = &script.steps[0];
        let Action::AssertStatus(check) = &step.action else {
            panic!("the step checks a status");
        };
        let judge = |status: &str, ready: bool, cause: &str| {
            let message = format!(
                "Failed to setup the dataset public.otel_logs (otlp). Failed to drain changes for dataset 'public.otel_logs', so its acceleration cannot be replaced: Execution error: {cause}"
            );
            let failure = super::super::Failure {
                run: script.name.clone(),
                who: "default".into(),
                step: step.index,
                key: step.key.clone(),
                what: "assert-status".into(),
                query: None,
                labels: Vec::new(),
                message: status_failure(check, status, ready, &message)
                    .expect("the status fails the step"),
            };
            let verdict = ledger.judge(&script, &[failure]);
            (verdict.expected, verdict.changed.len())
        };
        let consumed =
            "Bootstrap generation was consumed or superseded; its status cannot be reused";
        assert_eq!(judge("Error", false, consumed), (1, 0));
        assert_eq!(judge("Error", true, consumed), (0, 1), "ready");
        assert_eq!(judge("Refreshing", false, consumed), (0, 1), "status");
        assert_eq!(
            judge(
                "Error",
                false,
                "the location's lease is held by another instance"
            ),
            (0, 1),
            "cause"
        );
    }

    /// A status message past the cut is given whole on a line that repeats the first; a short
    /// one is not repeated, and a step whose checks pass reports no failure.
    #[test]
    fn a_status_failure_repeats_its_first_line_uncut_only_when_cut() {
        let step = |status: Option<&str>, ready: Option<bool>| crate::script::StatusStep {
            dataset: "d".into(),
            status: status.map(str::to_string),
            message_contains: None,
            ready,
            has: Vec::new(),
            lacks: Vec::new(),
            fields: BTreeMap::new(),
            timing: Timing::Once,
        };
        let long = format!("{} the end", "x".repeat(160));
        assert_eq!(
            status_failure(&step(Some("Ready"), None), "Error", false, &long).as_deref(),
            Some(
                format!(
                    "expected status Ready, saw status=Error ready=false message={}…\nuncut: expected status Ready, saw status=Error ready=false message={long}",
                    "x".repeat(160)
                )
                .as_str()
            )
        );
        // A message one character past the cut that ends as a cut one does is still given uncut.
        let ellipsis = format!("{}…", "x".repeat(160));
        assert_eq!(
            status_failure(&step(Some("Ready"), None), "Error", false, &ellipsis).as_deref(),
            Some(
                format!(
                    "expected status Ready, saw status=Error ready=false message={ellipsis}\nuncut: expected status Ready, saw status=Error ready=false message={ellipsis}"
                )
                .as_str()
            )
        );
        assert_eq!(
            status_failure(&step(Some("Ready"), Some(true)), "Ready", false, "short").as_deref(),
            Some("expected ready=true, saw status=Ready ready=false message=short")
        );
        assert_eq!(
            status_failure(&step(Some("Ready"), Some(true)), "Ready", true, &long),
            None
        );
    }

    /// A failed log check is still one problem per pattern, so its first line
    /// (a ledger signature) does not change, and it lists the lines each
    /// pattern matched, which a ledger entry's `with` reads. The lines are a
    /// rebuild and its reloads, copied from a `spiced.log`.
    #[test]
    fn a_failed_log_check_lists_what_it_matched_under_one_problem_each() {
        // The first rebuild line names its dataset past the first 300
        // characters: every matched line is listed whole, the first included.
        let long_first = format!(
            "2026-12-03T13:24:24.700000Z  WARN data_components::postgres_replication::shared: {} Dataset 'late' will have its acceleration rebuilt from the source\n",
            "x".repeat(320)
        );
        let log = long_first
            + concat!(
                "2026-12-03T13:24:24.724892Z  WARN data_components::postgres_replication::shared: Dataset 'orders' will have its acceleration rebuilt from the source before changes are applied, which re-reads the whole table\n",
                "2026-12-03T13:24:24.769135Z  WARN data_components::postgres_replication::shared: Dataset 's2' will have its acceleration rebuilt from the source before changes are applied, which re-reads the whole table\n",
                "2026-12-03T13:24:24.798504Z  INFO runtime_table::accelerated::refresh_task: Loaded 200 rows (3.12 kiB) for dataset s2 in 29ms.\n",
                "2026-12-03T13:24:24.810674Z  WARN data_components::postgres_replication::shared: Dataset 's1' will have its acceleration rebuilt from the source before changes are applied, which re-reads the whole table\n",
                "2026-12-03T13:24:24.836792Z  INFO runtime_table::accelerated::refresh_task: Loaded 200 rows (3.12 kiB) for dataset s1 in 26ms.\n",
            );
        let path = std::env::temp_dir().join(format!(
            "spicescript-check-log-{}-{}.log",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map_or(0, |d| d.as_nanos())
        ));
        std::fs::write(&path, log).expect("write the log");
        let regex = |p: &str| regex::Regex::new(p).expect("regex");
        let step = |lacks: Vec<regex::Regex>, count: Vec<(regex::Regex, LineCount)>| LogStep {
            clean: false,
            allow: Vec::new(),
            contains: Vec::new(),
            lacks,
            count,
            executors: ExecutorLogs::None,
            timing: Timing::Once,
        };
        let rebuild = check_log(
            &path,
            &step(
                vec![regex("will have its acceleration rebuilt from the source")],
                Vec::new(),
            ),
        )
        .expect_err("the rebuild lines fail `lacks`")
        .to_string();
        let reload = check_log(
            &path,
            &step(
                Vec::new(),
                vec![(regex("Loaded [0-9]+ rows"), LineCount::Exactly(0))],
            ),
        )
        .expect_err("the reload lines fail `count`")
        .to_string();
        std::fs::remove_file(&path).expect("remove the log");
        assert!(rebuild.starts_with("1 log problem in "), "{rebuild}");
        assert!(reload.starts_with("1 log problem in "), "{reload}");
        for dataset in ["'late'", "'orders'", "'s2'", "'s1'"] {
            assert!(
                rebuild.contains(&format!("Dataset {dataset} will have")),
                "{rebuild}"
            );
        }
        assert!(reload.contains("matched 2 lines, expected 0"), "{reload}");
        for dataset in ["s2", "s1"] {
            assert!(
                reload.contains(&format!("for dataset {dataset} in")),
                "{reload}"
            );
        }
    }

    #[test]
    fn metric_labels_are_read_as_quoted_escaped_values() {
        let exposition = concat!(
            "# HELP m A metric.\n",
            "m{dataset=\"orders,archive\",kind=\"a\"} 7\n",
            "\n",
            "m{dataset=\"say \\\"hi\\\"\",kind=\"b\"} 2 1700000000000\n",
            "m{dataset=\"back\\\\slash\"} 3\n",
            "m 4\n",
            "other{dataset=\"orders,archive\"} 100\n",
        );
        let with = |pairs: &[(&str, &str)]| -> BTreeMap<String, String> {
            pairs
                .iter()
                .map(|(k, v)| ((*k).to_string(), (*v).to_string()))
                .collect()
        };
        assert_eq!(
            metric_value(exposition, "m", &with(&[("dataset", "orders,archive")])),
            Some(7.0)
        );
        assert_eq!(
            metric_value(exposition, "m", &with(&[("dataset", "say \"hi\"")])),
            Some(2.0)
        );
        assert_eq!(
            metric_value(exposition, "m", &with(&[("dataset", "back\\slash")])),
            Some(3.0)
        );
        assert_eq!(metric_value(exposition, "m", &with(&[])), Some(16.0));
        assert_eq!(
            metric_value(exposition, "m", &with(&[("dataset", "orders")])),
            None
        );
    }

    #[test]
    fn a_rise_is_bounded_with_an_absent_series_counted_as_zero() {
        // Absent at the mark and now, absent at the mark only, and at the bound.
        rose_at_most("reads", None, 0.0, 0.0, "m").expect("absent at both ends rose by 0");
        rose_at_most("reads", Some(3.0), 0.0, 3.0, "m").expect("a rise of 3 is at most 3");
        rose_at_most("reads", Some(10.0), 10.0, 0.0, "m").expect("no rise is at most 0");
        let err = rose_at_most("reads", Some(14.0), 10.0, 3.0, "m")
            .expect_err("a rise of 4 is more than 3");
        assert_eq!(
            err.to_string(),
            "reads rose by 4 since `mark-metrics: m` (from 10 to 14), more than 3"
        );
    }

    #[test]
    fn increases_since_a_mark_starts_from_the_mark_and_names_it() {
        use crate::script::MetricCondition;
        let marks = BTreeMap::from([(
            "loaded".to_string(),
            "reads{op=\"get\"} 10\nreads{op=\"put\"} 99\n".to_string(),
        )]);
        let get = BTreeMap::from([("op".to_string(), "get".to_string())]);
        let scan = BTreeMap::from([("op".to_string(), "scan".to_string())]);
        assert_eq!(
            mark_baseline(&marks, "loaded", "reads", &get).expect("the mark exists"),
            10.0
        );
        assert_eq!(
            mark_baseline(&marks, "loaded", "reads", &scan).expect("the mark exists"),
            0.0,
            "a series absent at the mark counts as 0"
        );
        let err = mark_baseline(&marks, "later", "reads", &get).expect_err("no such mark");
        assert_eq!(err.to_string(), "no `mark-metrics: later` before this step");

        let since_mark = MetricCondition::Increases {
            since: Some("loaded".to_string()),
        };
        let (rise, since) = rise_since(&since_mark);
        assert!(rise, "a rise is reported");
        assert_eq!(
            rise_text("reads", Some(12.0), 10.0, since),
            "reads = 12 (+2 since `mark-metrics: loaded`)"
        );
        assert_eq!(
            rise_since(&MetricCondition::Increases { since: None }),
            (true, None),
            "without a mark, from the step's start"
        );
    }

    #[test]
    fn a_rise_is_shown_beside_the_value() {
        assert_eq!(
            rise_text("reads", Some(14.0), 10.0, Some("before")),
            "reads = 14 (+4 since `mark-metrics: before`)"
        );
        assert_eq!(
            rise_text("reads", None, 0.0, Some("before")),
            "reads absent (+0 since `mark-metrics: before`)"
        );
        assert_eq!(
            rise_text("reads", Some(2.5), 0.5, None),
            "reads = 2.5 (+2 since the step started)"
        );
    }

    /// A symbolic link to nothing is listed and cannot be read, like a file a
    /// running instance renamed after it was listed.
    #[cfg(unix)]
    #[test]
    fn a_file_that_goes_away_while_the_files_are_read_fails_no_check() {
        let root = tempfile::tempdir().expect("instance directory");
        std::fs::write(root.path().join("kept"), "one").expect("write a file");
        std::os::unix::fs::symlink("gone", root.path().join("head#1")).expect("link to nothing");

        let marks = mark_files(root.path()).expect("mark the files that can be read");
        assert_eq!(marks.keys().collect::<Vec<_>>(), ["kept"]);
        assert_files(root.path(), &[], &[], &[], Some(&marks)).expect("the marked file is there");
    }

    #[test]
    fn a_marked_file_that_changed_or_is_gone_fails_the_check() {
        let root = tempfile::tempdir().expect("instance directory");
        for file in ["changed", "gone", "kept"] {
            std::fs::write(root.path().join(file), "one").expect("write a file");
        }
        let marks = mark_files(root.path()).expect("mark the files");
        std::fs::write(root.path().join("changed"), "two").expect("change a file");
        std::fs::remove_file(root.path().join("gone")).expect("remove a file");

        let problems = assert_files(root.path(), &[], &[], &[], Some(&marks))
            .expect_err("two files are not as they were")
            .to_string();
        assert!(
            problems.starts_with("changed changed (3 bytes, then 3); gone is gone --- under "),
            "{problems}"
        );
    }
}
