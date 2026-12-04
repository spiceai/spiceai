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
use std::time::{Duration, Instant};

use anyhow::{Context, Result, ensure};
use serde_json::Value;

use crate::script::{ExecutorLogs, LogStep, MetricCondition, MetricWait, StatusStep};
use crate::spiced::Spiced;

use super::{Instance, POLL, Sources, namespace, one_line, settled};

/// Every file under an instance's directory at a `mark-files`, by its path
/// relative to the directory: its size and a digest of its contents.
pub(super) type FileMarks = BTreeMap<String, (u64, u64)>;

/// Files the harness itself writes in an instance's directory, which
/// `mark-files` leaves out.
const HARNESS_WRITTEN: &[&str] = &["spicepod.yaml", "spiced.log"];

/// The size and digest of every file under `dir`, but the harness's own.
pub(super) fn mark_files(dir: &std::path::Path) -> Result<FileMarks> {
    use std::hash::{DefaultHasher, Hasher};
    let mut marks = FileMarks::new();
    let mut pending = vec![dir.to_path_buf()];
    while let Some(next) = pending.pop() {
        for entry in std::fs::read_dir(&next)
            .with_context(|| format!("Failed to list {}", next.display()))?
        {
            let path = entry?.path();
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
            let contents = std::fs::read(&path)
                .with_context(|| format!("Failed to read {}", path.display()))?;
            let mut hasher = DefaultHasher::new();
            hasher.write(&contents);
            let size = std::fs::metadata(&path)
                .with_context(|| format!("Failed to read {}", path.display()))?
                .len();
            marks.insert(relative, (size, hasher.finish()));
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
    lacks_content: &[(regex::Regex, regex::Regex)],
    unchanged: Option<&FileMarks>,
) -> Result<String> {
    let mut files = Vec::new();
    // Directories, empty ones included, as `<relative path>/`.
    let mut dirs = Vec::new();
    let mut pending = vec![dir.to_path_buf()];
    while let Some(next) = pending.pop() {
        for entry in std::fs::read_dir(&next)
            .with_context(|| format!("Failed to list {}", next.display()))?
        {
            let path = entry?.path();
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
    for (path_pattern, text_pattern) in lacks_content {
        for file in files.iter().filter(|f| path_pattern.is_match(f)) {
            // A file removed since the listing has nothing to check. Any other
            // read error fails the step, so an unreadable file is never taken
            // as lacking the content.
            let text = match std::fs::read(dir.join(file)) {
                Ok(text) => text,
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
                Err(error) => {
                    return Err(error).with_context(|| {
                        format!(
                            "Failed to read {} to check its content",
                            dir.join(file).display()
                        )
                    });
                }
            };
            let text = String::from_utf8_lossy(&text);
            if let Some(line) = text.lines().find(|l| text_pattern.is_match(l)) {
                problems.push(format!(
                    "{file} has /{text_pattern}/: {}",
                    one_line(line, 200)
                ));
            }
        }
    }
    for pattern in lacks_dirs {
        for found in dirs.iter().filter(|d| pattern.is_match(d)) {
            problems.push(format!("/{pattern}/ matches directory {found}"));
        }
    }
    if let Some(marked) = unchanged {
        let now = mark_files(dir)?;
        for (file, then) in marked {
            match now.get(file) {
                None => problems.push(format!("{file} is gone")),
                Some(current) if current != then => {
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

/// Checks `spiced.log` against `step`, retrying as its timing asks.
pub(super) async fn assert_log(instance: &Instance, step: &LogStep) -> Result<String> {
    let started = Instant::now();
    loop {
        let result = if let Some(which) = step.executors {
            check_executor_logs(instance, step, which)
        } else {
            check_log(&instance.spiced.log_path(), step)
        };
        if let Some(outcome) = settled(step.timing, started, result) {
            return outcome;
        }
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
}

/// `assert-log: { executors }`: the started cluster executors' logs (those
/// that exist) must satisfy the step, each of them, any one, or the one named.
fn check_executor_logs(instance: &Instance, step: &LogStep, which: ExecutorLogs) -> Result<String> {
    if let ExecutorLogs::One(n) = which {
        let executor = instance.executors.get(n).with_context(|| {
            format!(
                "no executor {n}; this instance has {}",
                instance.executors.len()
            )
        })?;
        return check_log(&executor.log_path(), step).map(|shown| format!("executor {n}: {shown}"));
    }
    let logs: Vec<std::path::PathBuf> = instance
        .executors
        .iter()
        .map(Spiced::log_path)
        .filter(|p| p.exists())
        .collect();
    ensure!(
        !logs.is_empty(),
        "`assert-log: {{ executors }}` needs a cluster executor that has started, and this instance has none"
    );
    let mut shown = Vec::new();
    let mut problems = Vec::new();
    for log in &logs {
        match check_log(log, step) {
            Ok(s) => shown.push(s),
            Err(e) if which == ExecutorLogs::Any => problems.push(format!("{e:#}")),
            Err(e) => return Err(e),
        }
    }
    ensure!(
        !shown.is_empty(),
        "no executor log satisfies the step: {}",
        problems.join("; ")
    );
    Ok(format!(
        "{} of {} executor logs: {}",
        shown.len(),
        logs.len(),
        shown.join("; ")
    ))
}

pub(super) fn check_log(path: &std::path::Path, step: &LogStep) -> Result<String> {
    let raw = std::fs::read_to_string(path)
        .with_context(|| format!("Failed to read {}", path.display()))?;
    // `spiced` colors its log; patterns are written against the plain text.
    let text = strip_ansi(&raw);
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
        if let Some(l) = lines.iter().find(|l| pattern.is_match(l)) {
            problems.push(format!("/{pattern}/ matched: {}", one_line(l, 300)));
        }
    }
    for (pattern, count) in &step.count {
        let seen = lines.iter().filter(|l| pattern.is_match(l)).count();
        if !count.holds(seen) {
            problems.push(format!(
                "/{pattern}/ matched {seen} lines, expected {count}"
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
        path.display(),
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

/// Polls `/metrics` until the condition holds. With `drive`, writes new data
/// to the source each round, and gives up after the rounds rather than a time.
pub(super) async fn wait_metric(
    instance: &mut Instance,
    w: &MetricWait,
    sources: &Sources,
) -> Result<String> {
    let started = Instant::now();
    let read = |text: &str, name: &str| metric_value(text, name, &w.labels);
    let baseline = match &w.condition {
        MetricCondition::IncreasedBy {
            since: Some(mark), ..
        } => read(
            instance
                .metric_marks
                .get(mark)
                .with_context(|| format!("no `mark-metrics: {mark}` before this step"))?,
            &w.name,
        )
        .unwrap_or(0.0),
        _ => read(&instance.spiced.metrics().await?, &w.name).unwrap_or(0.0),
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
        let text = instance.spiced.metrics().await?;
        let value = read(&text, &w.name);
        let met = match (&w.condition, value) {
            (MetricCondition::Absent, value) => value.is_none(),
            (_, None) => false,
            (MetricCondition::Above(x), Some(v)) => v > *x,
            (MetricCondition::Below(x), Some(v)) => v < *x,
            (MetricCondition::BelowMetric(other), Some(v)) => {
                read(&text, other).is_some_and(|o| v < o)
            }
            (MetricCondition::Increases, Some(v)) => v > baseline,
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
        let last = format!("{} = {value:?}", w.name);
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
            let seen = format!(
                "status={status} ready={ready} message={}",
                one_line(&message, 160)
            );
            if let Some(want) = &step.status {
                ensure!(&status == want, "expected status {want}, saw {seen}");
            }
            if let Some(want) = &step.message_contains {
                ensure!(
                    message.contains(want.as_str()),
                    "expected a message containing '{want}', saw {seen}"
                );
            }
            if let Some(want) = step.ready {
                ensure!(ready == want, "expected ready={want}, saw {seen}");
            }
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

    use super::{assert_files, metric_value};

    /// A `lacks-content` file that exists but can't be read fails the step,
    /// rather than passing as if it lacked the content.
    #[cfg(unix)]
    #[test]
    fn lacks_content_fails_on_an_unreadable_matching_file() {
        use std::os::unix::fs::PermissionsExt;

        let dir = std::env::temp_dir().join(format!(
            "spicescript-lacks-content-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .expect("clock after epoch")
                .as_nanos()
        ));
        std::fs::create_dir_all(dir.join("leases")).expect("create test dir");
        let lease = dir.join("leases").join("writer.json");
        std::fs::write(&lease, r#"{"holder":"scheduler"}"#).expect("write lease");
        let lacks_content = [(
            regex::Regex::new(r"writer\.json$").expect("path regex"),
            regex::Regex::new("scheduler").expect("text regex"),
        )];

        // Readable: the forbidden content is reported.
        let readable = assert_files(&dir, &[], &[], &[], &lacks_content, None)
            .expect_err("a readable lease holding the content fails the step");
        assert!(
            format!("{readable:#}").contains("leases/writer.json has /scheduler/"),
            "{readable:#}"
        );

        // Unreadable: the step still fails, naming the file it couldn't read.
        std::fs::set_permissions(&lease, std::fs::Permissions::from_mode(0o000))
            .expect("make the lease unreadable");
        let unreadable = assert_files(&dir, &[], &[], &[], &lacks_content, None);
        std::fs::set_permissions(&lease, std::fs::Permissions::from_mode(0o600))
            .expect("restore permissions");
        std::fs::remove_dir_all(&dir).expect("remove test dir");
        let error = unreadable.expect_err("an unreadable matching file fails the step");
        assert!(
            format!("{error:#}").contains("writer.json to check its content"),
            "{error:#}"
        );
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
}
