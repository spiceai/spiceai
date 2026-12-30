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

//! Requests to the runtime other than queries: refreshes, the `spice` CLI,
//! plain HTTP steps, and questions put to a source directly.

use std::collections::BTreeMap;
use std::time::{Duration, Instant};

use anyhow::{Context, Result, anyhow, bail, ensure};
use serde_json::Value;

use crate::script::{HttpStep, SourceQueryExpectation, Tier, Timing};
use crate::spiced::{RawHttpResponse, Spiced};

use super::{
    Instance, Sources, container_host, max_wait, metric_value, namespace, one_line, settled,
};

/// Triggers a refresh and waits for it to finish. The endpoint only starts a
/// refresh, so the outcome is read from the dataset's status: a new
/// `last_refresh` (recorded only on success) or a new `Error`, polled every
/// `poll`. Returns how long it took, from the trigger until its outcome was
/// seen.
pub(super) async fn refresh(
    instance: &mut Instance,
    dataset: &str,
    expect_error: bool,
    refresh_sql: Option<&str>,
    poll: Duration,
) -> Result<Duration> {
    const TIMEOUT: Duration = Duration::from_mins(5);
    // Executor logs and `/metrics` are costly to read, so however often the
    // status is polled, they are read at most every 100 ms: a timed refresh
    // must not load the `spiced` it measures.
    const COSTLY_EVERY: Duration = Duration::from_millis(100);
    let field = |info: &Value, key: &str| info.get(key).and_then(Value::as_str).map(str::to_string);
    // A runtime that does not report `last_refresh` (releases before it was
    // added) still publishes the time of the last refresh as a metric.
    let labels = BTreeMap::from([("dataset".to_string(), dataset.to_string())]);
    let refreshed_at = async |instance: &Instance| -> Result<Option<f64>> {
        let text = instance.spiced.metrics().await?;
        Ok(metric_value(
            &text,
            "dataset_acceleration_last_refresh_unix_time_ms",
            &labels,
        ))
    };
    // On a cluster the executors hold the acceleration and refresh it; the
    // scheduler forwards the request and its own status does not move, and
    // executors serve no metrics. A refresh is done when an executor logs
    // another finished load of the dataset.
    let loaded = regex::Regex::new(&format!(
        r"Loaded .* for dataset {} in ",
        regex::escape(dataset)
    ))?;
    let executor_loads = |instance: &Instance| -> usize {
        instance
            .executors
            .iter()
            .filter_map(|e| std::fs::read_to_string(e.log_path()).ok())
            .map(|text| text.lines().filter(|l| loaded.is_match(l)).count())
            .sum()
    };
    // And has failed when an executor logs another failed load of it.
    let failed = regex::Regex::new(&format!(
        r"Failed to load data for dataset {} ",
        regex::escape(dataset)
    ))?;
    let executor_failures = |instance: &Instance| -> Vec<String> {
        instance
            .executors
            .iter()
            .filter_map(|e| std::fs::read_to_string(e.log_path()).ok())
            .flat_map(|text| {
                text.lines()
                    .filter(|l| failed.is_match(l))
                    .map(|l| one_line(l, 300))
                    .collect::<Vec<_>>()
            })
            .collect()
    };
    let before = instance.spiced.dataset_info(dataset).await?;
    let last_before = field(&before, "last_refresh");
    let by_metric = before.get("last_refresh").is_none();
    let metric_before = if by_metric {
        refreshed_at(instance).await?
    } else {
        None
    };
    let executors_before = executor_loads(instance);
    let failures_before = executor_failures(instance).len();
    let error_before = field(&before, "error_message");
    let triggered = Instant::now();
    instance.spiced.refresh(dataset, refresh_sql).await?;
    let limit = max_wait(TIMEOUT);
    let deadline = Instant::now() + limit;
    let mut costly_at: Option<Instant> = None;
    let outcome = loop {
        let info = instance.spiced.dataset_info(dataset).await?;
        let last = field(&info, "last_refresh");
        let error = field(&info, "error_message");
        if last.is_some() && last != last_before {
            break Ok(());
        }
        let costly = costly_at.is_none_or(|at| at.elapsed() >= COSTLY_EVERY);
        if costly {
            costly_at = Some(Instant::now());
        }
        if costly && !instance.executors.is_empty() {
            if executor_loads(instance) > executors_before {
                break Ok(());
            }
            let failures = executor_failures(instance);
            if let Some(failure) = failures.get(failures_before) {
                break Err(format!("an executor: {failure}"));
            }
        }
        if costly && by_metric {
            let at = refreshed_at(instance).await?;
            if at.is_some() && at != metric_before {
                break Ok(());
            }
        }
        if field(&info, "status").as_deref() == Some("Error") && error != error_before {
            break Err(error.unwrap_or_default());
        }
        if Instant::now() > deadline {
            bail!(
                "refresh of '{dataset}' did not finish within {limit:?} (status: {})",
                field(&info, "status").unwrap_or_default()
            );
        }
        tokio::time::sleep(poll).await;
    };
    let took = triggered.elapsed();
    match (outcome, expect_error) {
        (Ok(()), false) => Ok(took),
        (Err(e), true) => {
            say!("        refresh failed as expected: {}", one_line(&e, 160));
            Ok(took)
        }
        (Ok(()), true) => {
            bail!("refresh of '{dataset}' succeeded, but the script expected it to fail")
        }
        (Err(e), false) => bail!("refresh of '{dataset}' failed: {e}"),
    }
}

/// Runs the `spice` CLI against the instance's runtime and checks its exit
/// status and output.
///
/// The CLI runs in the instance's directory, as a user runs it in their app's,
/// so a command that edits `./spicepod.yaml` (`spice dataset configure`) edits
/// the instance's. `input` is written to its standard input, for the prompts
/// of an interactive command. A spicepod the command changed becomes the
/// spicepod of the tier the step reaches (the upstream's or the sidecar's), so
/// a later `start` or `restart` keeps the change rather than writing the
/// script's spicepod over it.
pub(super) async fn spice_cli(
    instance: &mut Instance,
    tier: Tier,
    args: &[String],
    input: Option<&str>,
    output_contains: Option<&str>,
    expect_error: bool,
) -> Result<String> {
    let args = args
        .iter()
        .map(|a| instance.sql(a))
        .collect::<Result<Vec<_>>>()?;
    let input = input.map(|i| instance.sql(i)).transpose()?;
    // `--set`/`--file`/`--stdin` are the command's inputs; compute this before
    // `input` is moved into the process.
    let assigned =
        container_host::assigned_host_list(&args, input.as_deref(), &instance.spiced.dir);
    // Before the first start the directory holds no spicepod yet; a command
    // that edits one needs the instance's to be there.
    let spicepod_path = instance.spiced.dir.join("spicepod.yaml");
    if !spicepod_path.exists() {
        std::fs::write(&spicepod_path, saved_spicepod(instance, tier)?)?;
    }
    let before = std::fs::read_to_string(&spicepod_path)?;
    // `spice sql` reaches the runtime over Flight, which it addresses
    // separately from HTTP.
    let flight = (args.first().map(String::as_str) == Some("sql"))
        .then(|| ["--endpoint".to_string(), instance.spiced.flight_endpoint()]);
    let mut child = tokio::process::Command::new(&instance.spice_cli)
        .args(&args)
        .args(["--http-endpoint", &instance.spiced.http_endpoint()])
        .args(flight.iter().flatten())
        .current_dir(&instance.spiced.dir)
        .stdin(if input.is_some() {
            std::process::Stdio::piped()
        } else {
            std::process::Stdio::null()
        })
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .with_context(|| {
            format!(
                "Failed to run {}; pass --spice-cli",
                instance.spice_cli.display()
            )
        })?;
    let stdin = child.stdin.take();
    // Input is written while the output is drained, both inside the timeout: a
    // command that prints more than a pipe holds before reading all its input
    // would otherwise never finish either.
    let feed = async move {
        use tokio::io::AsyncWriteExt;
        let (Some(input), Some(mut stdin)) = (input, stdin) else {
            return Ok(());
        };
        match stdin.write_all(input.as_bytes()).await {
            // A command that exits without reading all its input is judged by
            // its status and output below, not by the input it left.
            Err(e) if e.kind() == std::io::ErrorKind::BrokenPipe => Ok(()),
            // Dropped once written: a prompt the input does not answer reads
            // end of input rather than waiting for more.
            other => other,
        }
    };
    let (written, exited) = tokio::time::timeout(
        Duration::from_secs(120),
        futures::future::join(feed, child.wait_with_output()),
    )
    .await
    .with_context(|| format!("`spice {}` did not exit within 120s", args.join(" ")))?;
    written.with_context(|| format!("Failed to write the input of `spice {}`", args.join(" ")))?;
    let out = exited?;
    // A command that failed assigned nothing, whatever its flags said; a
    // change it still made to the file is adopted as usual.
    let assigned = assigned.if_succeeded(out.status.success());
    adopt_spicepod(instance, tier, &spicepod_path, &before, assigned)?;
    let output = format!(
        "{}{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    match (out.status.success(), expect_error) {
        (true, true) => bail!(
            "`spice {}` succeeded, but the script expected it to fail: {}",
            args.join(" "),
            output.trim()
        ),
        (false, false) => bail!(
            "`spice {}` exited with {}: {}",
            args.join(" "),
            out.status,
            output.trim()
        ),
        _ => {}
    }
    if let Some(expected) = output_contains {
        let expected = instance.sql(expected)?;
        ensure!(
            output.contains(&expected),
            "`spice {}` printed no '{expected}': {}",
            args.join(" "),
            output.trim()
        );
    }
    Ok(one_line(output.trim(), 100))
}

/// The spicepod `start` writes for the tier a step reaches: while a step
/// reaches the sidecar, `instance.spiced` is the sidecar, but the instance's
/// own spicepod is still the upstream's.
fn saved_spicepod(instance: &Instance, tier: Tier) -> Result<&str> {
    Ok(match tier {
        Tier::Upstream => &instance.spicepod_yaml,
        Tier::Sidecar => instance
            .sidecar
            .as_ref()
            .map(|sidecar| sidecar.spicepod_yaml.as_str())
            .context("a sidecar step on an instance without a sidecar")?,
    })
}

/// Makes the spicepod on disk the tier's when a `spice` command changed it
/// from `before`. Compared with what the file held, not with the saved
/// spicepod, which `start` may have rendered differently.
fn adopt_spicepod(
    instance: &mut Instance,
    tier: Tier,
    path: &std::path::Path,
    before: &str,
    assigned: container_host::Assigned,
) -> Result<()> {
    let on_disk = std::fs::read_to_string(path)?;
    let unchanged = on_disk == before;
    // A cluster's executors were started from the spicepod as it was, in
    // directories of their own: they would get the edit without the files it
    // references (`datasets/<name>/dataset.yaml`) and without the cluster's
    // partitioning of new accelerations.
    ensure!(
        unchanged || tier == Tier::Sidecar || instance.executors.is_empty(),
        "`spice` changed the spicepod of a cluster instance, which its executors cannot          follow; set `defaults.single-node` with the reason so --cluster skips the script"
    );
    match tier {
        Tier::Upstream => {
            // `spice` rewrote the spicepod `spiced` was served, which may let in
            // the host-network containers' name; the instance's own does not,
            // so that a later patch can serve it without that name again. Only
            // an entry the file really carries is forgotten: a list the script
            // or the command set itself (`--set`, `--file`, or `--stdin`) stays
            // as written, and is no longer tracked as injected. An unchanged
            // file with no assignment is left as it was, including a command
            // that assigned a list the file already held (such as the entry
            // `start` injected): the list is the command's now and no longer
            // the runner's to drop.
            let Some(adopted) = container_host::adopt_rewrite(
                instance.served_container_host(),
                instance.served_entry,
                &on_disk,
                before,
                assigned,
            )?
            else {
                return Ok(());
            };
            instance.served_entry = adopted.served_entry;
            instance.spicepod_yaml = adopted.spicepod_yaml;
            instance.spicepod = adopted.spicepod;
            if adopted.forgot && assigned.any() {
                // The command assigned the other host list, so the file holds
                // both, which `spiced` refuses: serve it again with the entry
                // in the list the command left.
                let served = instance.served_spicepod_yaml()?;
                instance.spiced.write_spicepod(&served)?;
            }
        }
        Tier::Sidecar => {
            if unchanged && !assigned.any() {
                return Ok(());
            }
            instance
                .sidecar
                .as_mut()
                .context("a sidecar step on an instance without a sidecar")?
                .spicepod_yaml = on_disk;
        }
    }
    Ok(())
}

/// The response an `http` step with `background` is waiting for.
pub(super) struct PendingHttp {
    step: HttpStep,
    response: tokio::task::JoinHandle<Result<RawHttpResponse>>,
}

impl PendingHttp {
    /// Stops waiting for the response.
    pub(super) fn abort(&self) {
        self.response.abort();
    }
}

// The client's default timeout would cut the request short before `stop-background`.
const BACKGROUND_HTTP_LIMIT: Duration = Duration::from_secs(600);

fn http_step_request(
    spiced: &Spiced,
    step: &HttpStep,
    path: &str,
    headers: &[(String, String)],
    body: Option<&[u8]>,
) -> Result<reqwest::RequestBuilder> {
    let request = spiced.http_request(&step.method, path, headers, body, &step.key)?;
    Ok(if step.background.is_some() {
        request.timeout(BACKGROUND_HTTP_LIMIT)
    } else {
        request
    })
}

/// Sends the step's request, retrying as its timing asks, until the response
/// carries what the step expects, then keeps the values it captures. With
/// `background`, sends it once from a task of its own and returns at once.
pub(super) async fn http_step(instance: &mut Instance, step: &HttpStep) -> Result<String> {
    let started = Instant::now();
    let headers = step
        .headers
        .iter()
        .map(|(k, v)| Ok((k.clone(), instance.sql(v)?)))
        .collect::<Result<Vec<_>>>()?;
    // A text body has its placeholders expanded; one given as bytes is sent as it is.
    let body = match &step.body_bytes {
        Some(bytes) => Some(bytes.clone()),
        None => step
            .body
            .as_deref()
            .map(|b| instance.sql(b))
            .transpose()?
            .map(String::into_bytes),
    };
    let query = step
        .query
        .iter()
        .map(|(k, v)| Ok((k.clone(), instance.sql(v)?)))
        .collect::<Result<Vec<_>>>()?;
    let path = with_query(&instance.sql(&step.path)?, &query);
    let json = step
        .json
        .iter()
        .map(|a| a.substituted(&|text: &str| instance.sql(text)))
        .collect::<Result<Vec<_>>>()?;
    let body_contains = step
        .body_contains
        .as_deref()
        .map(|text| instance.sql(text))
        .transpose()?;
    let expect_headers = step
        .expect_headers
        .iter()
        .map(|(name, value)| Ok((name.clone(), instance.sql(value)?)))
        .collect::<Result<Vec<_>>>()?;
    // The step with its assertions' values substituted, as its response and a
    // background response are checked against it.
    let step = &HttpStep {
        expect_headers,
        body_contains,
        json,
        ..step.clone()
    };
    let request = || http_step_request(&instance.spiced, step, &path, &headers, body.as_deref());
    if let Some(id) = &step.background {
        ensure!(
            !instance.pending_http.contains_key(id) && !instance.background.contains_key(id),
            "background '{id}' is already running"
        );
        let response = RawHttpResponse::from_request(request()?);
        instance.pending_http.insert(
            id.clone(),
            PendingHttp {
                step: step.clone(),
                response: tokio::spawn(response),
            },
        );
        return Ok(format!("sent in the background as '{id}'"));
    }
    let outcome = loop {
        let result = async {
            let response = RawHttpResponse::from_request(request()?).await;
            if step.refused {
                return match response {
                    Err(e) if is_connection_refused(&e) => {
                        Ok(("connection refused".to_string(), String::new()))
                    }
                    Err(e) => Err(e.context("expected the connection to be refused")),
                    Ok(response) => Err(anyhow!(
                        "spiced answered {}, expected the connection to be refused: {}",
                        response.status,
                        one_line(&response.text, 200)
                    )),
                };
            }
            check_http_response(step, &response?)
        }
        .await;
        if let Some(outcome) = settled(step.timing, started, result) {
            break outcome;
        }
        tokio::time::sleep(Duration::from_millis(250)).await;
    };
    let (shown, text) = outcome?;
    capture(instance, &step.capture, &text)?;
    Ok(shown)
}

/// Waits for the response of the `http` step with `background: <id>`, up to
/// [`BACKGROUND_HTTP_LIMIT`], and checks it as that step expects. `None` when
/// no such request is pending.
pub(super) async fn finish_http_background(
    instance: &mut Instance,
    id: &str,
) -> Option<Result<String>> {
    let PendingHttp { step, response } = instance.pending_http.remove(id)?;
    Some(
        async {
            let response = tokio::time::timeout(BACKGROUND_HTTP_LIMIT, response)
                .await
                .map_err(|_| {
                    anyhow!(
                        "background request '{id}' got no response within {}s",
                        BACKGROUND_HTTP_LIMIT.as_secs()
                    )
                })?
                .with_context(|| format!("background request '{id}' stopped"))?;
            let response = response.with_context(|| format!("background request '{id}'"))?;
            let (shown, _) = check_http_response(&step, &response)?;
            Ok(shown)
        }
        .await,
    )
}

/// Checks a response against what `step` expects; returns what to show of it
/// and its body.
fn check_http_response(step: &HttpStep, response: &RawHttpResponse) -> Result<(String, String)> {
    // Every check but `body-hex` reads the body as text, in which a byte that is not text
    // is U+FFFD, whichever byte it is.
    let RawHttpResponse {
        status,
        headers: got,
        text,
        bytes: body,
    } = response;
    let status = *status;
    let body = body.as_slice();
    let mut problems = Vec::new();
    if let Some(expected) = &step.expect_body_bytes
        && body != expected.as_slice()
    {
        problems.push(format!(
            "body is the {} bytes {}, expected the {} bytes {}",
            body.len(),
            shown_bytes(body),
            expected.len(),
            shown_bytes(expected)
        ));
    }
    if let Some(expected) = step.status
        && status != expected
    {
        problems.push(format!("status {status}, expected {expected}"));
    }
    for (name, value) in &step.expect_headers {
        let seen: Vec<&str> = got
            .iter()
            .filter(|(k, _)| k == name)
            .map(|(_, v)| v.as_str())
            .collect();
        if !seen.iter().any(|v| v.contains(value.as_str())) {
            problems.push(format!("header {name}: expected '{value}', got {seen:?}"));
        }
    }
    for (name, pattern) in &step.headers_match {
        let seen: Vec<&str> = got
            .iter()
            .filter(|(k, _)| k == name)
            .map(|(_, v)| v.as_str())
            .collect();
        if !seen.iter().any(|v| pattern.is_match(v)) {
            problems.push(format!("header {name}: expected /{pattern}/, got {seen:?}"));
        }
    }
    for name in &step.lacks_headers {
        if let Some((_, v)) = got.iter().find(|(k, _)| k == name) {
            problems.push(format!("header {name} should be absent, got '{v}'"));
        }
    }
    if let Some(needle) = &step.body_contains
        && !text.contains(needle.as_str())
    {
        problems.push(format!("body lacks '{needle}': {}", one_line(text, 200)));
    }
    for pattern in &step.body_matches {
        if !pattern.is_match(text) {
            problems.push(format!(
                "body does not match /{pattern}/: {}",
                one_line(text, 2000)
            ));
        }
    }
    for pattern in &step.body_lacks {
        if let Some(m) = pattern.find(text) {
            problems.push(format!(
                "body matches /{pattern}/ at '{}'",
                one_line(m.as_str(), 200)
            ));
        }
    }
    problems.extend(crate::json_assert::check_all(&step.json, text));
    ensure!(problems.is_empty(), "{}", problems.join("; "));
    let shown: Vec<String> = step
        .expect_headers
        .iter()
        .filter_map(|(name, _)| {
            got.iter()
                .find(|(k, _)| k == name)
                .map(|(k, v)| format!("{k}: {v}"))
        })
        .collect();
    Ok((format!("{status} {}", shown.join(", ")), text.clone()))
}

/// The start of `bytes` as hexadecimal digits, for a message.
fn shown_bytes(bytes: &[u8]) -> String {
    const SHOWN: usize = 256;
    let digits = hex::encode(bytes.get(..SHOWN).unwrap_or(bytes));
    if bytes.len() > SHOWN {
        format!("{digits}…")
    } else {
        digits
    }
}

/// Keeps the values of the JSON body `text` that `pointers` names, as
/// `${captured.<name>}` for later steps.
fn capture(instance: &mut Instance, pointers: &[(String, String)], text: &str) -> Result<()> {
    if pointers.is_empty() {
        return Ok(());
    }
    let body: Value = serde_json::from_str(text)
        .with_context(|| format!("`capture` needs a JSON body, got {}", one_line(text, 200)))?;
    let Value::Object(context) = &mut instance.context else {
        bail!("the instance's placeholders are not a mapping");
    };
    let Value::Object(captured) = context
        .entry("captured")
        .or_insert_with(|| Value::Object(serde_json::Map::new()))
    else {
        bail!("`captured` is not a mapping");
    };
    for (name, pointer) in pointers {
        let value = body.pointer(pointer).with_context(|| {
            format!(
                "`capture` {name}: {pointer} reaches nothing in {}",
                one_line(text, 200)
            )
        })?;
        captured.insert(name.clone(), value.clone());
    }
    Ok(())
}

/// Whether `error` is a request that no listener accepted.
fn is_connection_refused(error: &anyhow::Error) -> bool {
    error
        .chain()
        .filter_map(|cause| cause.downcast_ref::<std::io::Error>())
        .any(|io| io.kind() == std::io::ErrorKind::ConnectionRefused)
}

/// `path` with `query` encoded and appended, after any query string `path`
/// already carries and before any `#fragment`, which a client never sends.
fn with_query(path: &str, query: &[(String, String)]) -> String {
    if query.is_empty() {
        return path.to_string();
    }
    let encoded: Vec<String> = query
        .iter()
        .map(|(k, v)| format!("{}={}", percent_encode(k), percent_encode(v)))
        .collect();
    let (before, fragment) = path.split_at(path.find('#').unwrap_or(path.len()));
    let separator = if before.contains('?') { '&' } else { '?' };
    format!("{before}{separator}{}{fragment}", encoded.join("&"))
}

/// Percent-encodes everything but RFC 3986's unreserved characters.
fn percent_encode(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    for byte in text.bytes() {
        if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'.' | b'_' | b'~') {
            out.push(char::from(byte));
        } else {
            const HEX: &[u8; 16] = b"0123456789ABCDEF";
            out.push('%');
            out.push(char::from(HEX[usize::from(byte >> 4)]));
            out.push(char::from(HEX[usize::from(byte & 0x0f)]));
        }
    }
    out
}

/// Asks a source directly and compares its text answer, row for row in order,
/// with `expected` (cells as text, `null` for NULL).
pub(super) async fn source_query(
    instance: &Instance,
    sources: &Sources,
    source: &str,
    sql: &str,
    expected: &SourceQueryExpectation,
    timing: &Timing,
) -> Result<String> {
    let namespace = namespace(instance, source)?;
    let src = sources.get(source)?;
    let sql = instance.sql(sql)?;
    let started = Instant::now();
    loop {
        let result = async {
            let answer = src.query(&namespace, &sql).await?;
            match expected {
                SourceQueryExpectation::Rows(rows) => {
                    let expected: Vec<Vec<Option<String>>> = rows
                        .iter()
                        .map(|row| {
                            row.iter()
                                .map(|v| match v {
                                    Value::Null => None,
                                    Value::String(s) => Some(s.clone()),
                                    other => Some(other.to_string()),
                                })
                                .collect()
                        })
                        .collect();
                    ensure!(
                        answer.rows == expected,
                        "the source answered {:?}, expected {expected:?}",
                        answer.rows
                    );
                }
                SourceQueryExpectation::Count(count) => ensure!(
                    count.holds(answer.rows.len()),
                    "the source answered {} rows, expected {count}",
                    answer.rows.len()
                ),
            }
            Ok(format!("{} rows", answer.rows.len()))
        }
        .await;
        if let Some(outcome) = settled(*timing, started, result) {
            return outcome;
        }
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
}

#[cfg(test)]
mod tests {
    use super::{
        BACKGROUND_HTTP_LIMIT, RawHttpResponse, Spiced, check_http_response, http_step_request,
        with_query,
    };
    use crate::script::{Action, Script};

    #[test]
    fn only_background_http_requests_override_the_client_timeout() {
        let dir = tempfile::tempdir().expect("instance directory");
        let spiced = Spiced::new(
            "spiced".into(),
            dir.path().into(),
            std::collections::BTreeMap::new(),
        )
        .expect("create the instance");
        let script = Script::parse(
            "name: t\nspicepod: {}\nsteps:\n  - http: { path: /p, background: pending }\n  - http: { path: /p }\n  - stop-background: pending\n",
        )
        .expect("script parses");
        for (index, expected) in [(0, Some(&BACKGROUND_HTTP_LIMIT)), (1, None)] {
            let Action::Http(step) = &script.steps[index].action else {
                panic!("expected an HTTP step");
            };
            let request = http_step_request(&spiced, step, &step.path, &[], None)
                .expect("prepare request")
                .build()
                .expect("build request");
            assert_eq!(request.timeout(), expected);
        }
    }

    /// `expect: { body-hex }` holds when the body is those bytes, each of them. Two bytes
    /// that are not text read as the same character in every other check of the body, so
    /// only this one tells a protobuf response from one that differs in such a byte.
    #[tokio::test]
    async fn a_body_is_checked_byte_for_byte() {
        let script = Script::parse(
            "name: t\nspicepod: {}\nsteps:\n  - http:\n      path: /p\n    expect:\n      body-hex: 0a83 01\n      body-matches: '^\\x0a.\\x01$'\n",
        )
        .expect("script parses");
        let Action::Http(step) = &script.steps[0].action else {
            panic!("an http step, got {:?}", script.steps[0].action);
        };
        let (shown, text) = check_http_response(step, &received(None, &[0x0a, 0x83, 0x01]).await)
            .expect("the bytes expected");
        assert_eq!((shown.as_str(), text.as_str()), ("200 ", "\n\u{fffd}\u{1}"));
        // The pattern holds for another byte that is not text; the bytes do not.
        let err = check_http_response(step, &received(None, &[0x0a, 0x82, 0x01]).await)
            .expect_err("another byte");
        assert_eq!(
            format!("{err:#}"),
            "body is the 3 bytes 0a8201, expected the 3 bytes 0a8301"
        );
        let err = check_http_response(step, &received(None, &[0x0a, 0x83]).await)
            .expect_err("a byte short");
        assert_eq!(
            format!("{err:#}"),
            "body is the 2 bytes 0a83, expected the 3 bytes 0a8301; body does not match /^\\x0a.\\x01$/: \u{fffd}"
        );
    }

    /// The text checks read is the text they read before a response kept its bytes: in
    /// the charset the response names, UTF-8 when it names none, and without a byte-order
    /// mark. The bytes are the ones received.
    #[tokio::test]
    async fn a_body_is_text_in_its_charset_and_bytes_as_received() {
        // UTF-8 behind a byte-order mark (EF BB BF): the text starts after the mark.
        let marked = received(Some("text/csv"), b"\xef\xbb\xbffrom,name\n").await;
        assert_eq!(
            (marked.text.as_str(), marked.bytes.as_slice()),
            ("from,name\n", b"\xef\xbb\xbffrom,name\n".as_slice())
        );
        // E9 is `é` in windows-1252, and no text in UTF-8.
        let named = received(Some("text/plain; charset=windows-1252"), b"caf\xe9").await;
        assert_eq!(
            (named.text.as_str(), named.bytes.as_slice()),
            ("café", b"caf\xe9".as_slice())
        );
        let unnamed = received(None, b"caf\xe9").await;
        assert_eq!(
            (unnamed.text.as_str(), unnamed.bytes.as_slice()),
            ("caf\u{fffd}", b"caf\xe9".as_slice())
        );
    }

    /// A response of status 200 whose body is `bytes`, sent as `content_type`.
    async fn received(content_type: Option<&'static str>, bytes: &'static [u8]) -> RawHttpResponse {
        RawHttpResponse::received(
            200,
            Vec::new(),
            content_type.map(reqwest::header::HeaderValue::from_static),
            bytes::Bytes::from_static(bytes),
        )
        .await
        .expect("a response is read")
    }

    #[test]
    fn query_parameters_go_before_a_fragment() {
        let query = [
            ("limit".to_string(), "1".to_string()),
            ("q".to_string(), "a b&c".to_string()),
        ];
        assert_eq!(with_query("/v1/sql", &query), "/v1/sql?limit=1&q=a%20b%26c");
        assert_eq!(
            with_query("/v1/sql?a=b", &query),
            "/v1/sql?a=b&limit=1&q=a%20b%26c"
        );
        assert_eq!(
            with_query("/v1/sql#result", &query),
            "/v1/sql?limit=1&q=a%20b%26c#result"
        );
        assert_eq!(
            with_query("/v1/sql?a=b#x?y", &query),
            "/v1/sql?a=b&limit=1&q=a%20b%26c#x?y"
        );
        assert_eq!(with_query("/v1/sql#result", &[]), "/v1/sql#result");
    }
}
