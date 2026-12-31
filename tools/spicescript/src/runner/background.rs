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

//! Work that runs in the background until a `stop-background` step.

use std::collections::{BTreeMap, HashSet};
use std::fmt::Write as _;
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use anyhow::{Context, Result, anyhow, bail, ensure};
use serde_json::Value;

use crate::script::{BackgroundStep, BackgroundWork};

use super::{Background, BackgroundStats, Instance, Sources, namespace, one_line};

/// Starts `step`'s work in the background: `concurrency` loops, each running
/// the work once per `every` (back to back when unset) until a
/// `stop-background` with the same id. `${round}` in the SQL is each loop's
/// iteration number, counted across the loops, and `${now_us}` the host's time
/// in microseconds as the iteration starts, for a writer to stamp its rows
/// with the clock a `lag` sampler reads.
pub(super) fn start_background(
    instance: &mut Instance,
    spec: &BackgroundStep,
    sources: &Sources,
) -> Result<()> {
    use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
    const ROUND: &str = "\u{0}round\u{0}";
    const NOW: &str = "\u{0}now_us\u{0}";
    ensure!(
        !instance.background.contains_key(&spec.id)
            && !instance.pending_http.contains_key(&spec.id),
        "background '{}' is already running",
        spec.id
    );
    let halt = Arc::new(AtomicBool::new(false));
    let stats = Arc::new(parking_lot::Mutex::new(BackgroundStats::default()));
    let round = Arc::new(AtomicU64::new(0));
    let endpoint = format!("{}/v1/sql", instance.spiced.http_endpoint());
    let mut otlp = None;
    let (sql, target, lag) = match &spec.work {
        BackgroundWork::Query(sql) => (sql.clone(), None, None),
        BackgroundWork::OtlpLogs { exports, records } => {
            otlp = Some(Arc::new(OtlpExports {
                signal: OtlpSignal::Logs,
                endpoint: format!("{}/v1/logs", instance.spiced.http_endpoint()),
                tag: format!("{}/{}", instance.variant, spec.id),
                exports: *exports,
                each: *records,
                acked: parking_lot::Mutex::new(Vec::new()),
            }));
            (String::new(), None, None)
        }
        BackgroundWork::OtlpMetrics { exports, points } => {
            otlp = Some(Arc::new(OtlpExports {
                signal: OtlpSignal::Metrics,
                endpoint: format!("{}/v1/metrics", instance.spiced.http_endpoint()),
                tag: format!("{}/{}", instance.variant, spec.id),
                exports: *exports,
                each: *points,
                acked: parking_lot::Mutex::new(Vec::new()),
            }));
            (String::new(), None, None)
        }
        BackgroundWork::SourceExec { source, sql } => (
            sql.clone(),
            Some((
                Arc::clone(
                    sources
                        .by_name
                        .get(source)
                        .ok_or_else(|| anyhow!("unknown source '{source}'"))?,
                ),
                namespace(instance, source)?,
            )),
            None,
        ),
        BackgroundWork::Lag(sql) => {
            let sql = instance.sql(&sql.replace("${since}", SINCE))?;
            (
                String::new(),
                None,
                Some(Arc::new(LagSampler::new(sql, endpoint.clone()))),
            )
        }
    };
    let sql = instance.sql(&sql.replace("${round}", ROUND).replace("${now_us}", NOW))?;
    let mut tasks = Vec::new();
    for _ in 0..spec.concurrency {
        let client = background_client(instance.spiced.api_key())?;
        let otlp = otlp.as_ref().map(Arc::clone);
        let limit = spec.query_timeout;
        let (halt, stats, round, sql, target, endpoint, every, expect, measure, lag) = (
            Arc::clone(&halt),
            Arc::clone(&stats),
            Arc::clone(&round),
            sql.clone(),
            target.clone(),
            endpoint.clone(),
            spec.every,
            spec.expect.clone(),
            spec.measure.as_ref().map(|measure| measure.column.clone()),
            lag.clone(),
        );
        tasks.push(tokio::spawn(async move {
            while !halt.load(Ordering::Relaxed) {
                let n = round.fetch_add(1, Ordering::Relaxed) + 1;
                if otlp.as_ref().is_some_and(|otlp| n > otlp.exports) {
                    break;
                }
                let sql = sql
                    .replace(ROUND, &n.to_string())
                    .replace(NOW, &now_us().to_string());
                let began = Instant::now();
                let outcome: Result<()> = match (&target, &lag, &otlp) {
                    (_, _, Some(otlp)) => otlp.export(&client, n).await,
                    (_, Some(lag), None) => lag.poll(&client).await,
                    (Some((source, namespace)), None, None) => source.exec(namespace, &sql).await,
                    (None, None, None) => {
                        async {
                            let body = post_sql_within(limit, &client, &endpoint, &sql).await?;
                            if let Some(expect) = &expect {
                                check_invariant(&body, expect)?;
                            }
                            if let Some(column) = &measure {
                                let value = measured_value(&body, column)?;
                                stats.lock().measured.push(value);
                            }
                            Ok(())
                        }
                        .await
                    }
                };
                {
                    let mut stats = stats.lock();
                    stats.iterations += 1;
                    // Only the iterations that succeeded are timed, as a load
                    // times only its right answers.
                    match outcome {
                        Ok(()) => stats.latencies.push(began.elapsed()),
                        Err(e) => stats.errors.push((chrono::Utc::now(), format!("{e:#}"))),
                    }
                }
                if let Some(every) = every {
                    tokio::time::sleep(every.saturating_sub(began.elapsed())).await;
                }
            }
        }));
    }
    instance.background.insert(
        spec.id.clone(),
        Background {
            stop: halt,
            tasks,
            stats,
            measure: spec.measure.clone(),
            lag,
            started: Instant::now(),
            every: spec.every,
            otlp,
        },
    );
    Ok(())
}

/// What a background's OTLP exports carry.
#[derive(Clone, Copy)]
enum OtlpSignal {
    Logs,
    Metrics,
}

/// A background's OTLP exports ([`BackgroundWork::OtlpLogs`],
/// [`BackgroundWork::OtlpMetrics`]).
pub(super) struct OtlpExports {
    signal: OtlpSignal,
    endpoint: String,
    /// `<variant>/<id>`, which starts the body of every log record and the
    /// name of every metric.
    tag: String,
    exports: u64,
    /// Log records or data points per export.
    each: u64,
    /// The numbers of the exports accepted so far.
    acked: parking_lot::Mutex<Vec<u64>>,
}

impl OtlpExports {
    /// Sends export `n` (from 1) and fails unless it is accepted.
    async fn export(&self, client: &reqwest::Client, n: u64) -> Result<()> {
        let time = now_us().saturating_mul(1000).to_string();
        let body = match self.signal {
            OtlpSignal::Logs => {
                let records: Vec<Value> = (0..self.each)
                    .map(|i| {
                        serde_json::json!({
                            "timeUnixNano": time,
                            "body": { "stringValue": format!("{}/{n}/{i}", self.tag) },
                        })
                    })
                    .collect();
                serde_json::json!({
                    "resourceLogs": [{ "scopeLogs": [{ "logRecords": records }] }]
                })
            }
            OtlpSignal::Metrics => {
                let points: Vec<Value> = (0..self.each)
                    .map(|i| {
                        serde_json::json!({
                            "timeUnixNano": time,
                            "asInt": i.to_string(),
                            "attributes": [{ "key": "point", "value": { "intValue": i.to_string() } }],
                        })
                    })
                    .collect();
                serde_json::json!({
                    "resourceMetrics": [{ "scopeMetrics": [{ "metrics": [{
                        "name": format!("{}/{n}", self.tag),
                        "gauge": { "dataPoints": points },
                    }] }] }]
                })
            }
        };
        let response = client
            .post(&self.endpoint)
            .header("Content-Type", "application/json")
            .body(body.to_string())
            .send()
            .await
            .with_context(|| format!("export {n} got no answer"))?;
        let code = response.status();
        let text = response
            .text()
            .await
            .map_err(|e| anyhow!("export {n}: connection lost while reading the answer: {e:#}"))?;
        ensure!(
            code.is_success(),
            "export {n} refused: {code}: {}",
            one_line(&text, KEPT_ERROR_CHARS)
        );
        self.acked.lock().push(n);
        Ok(())
    }

    /// Once its loops are done: what it sent, and the placeholders later
    /// steps check the stored records with, `${captured.<id>_acked_records}`
    /// (how many log records were acknowledged; `_acked_points` for data
    /// points) and `${captured.<id>_acked_exports}` (the acknowledged
    /// exports' numbers, comma-separated, `-1` for none, for an SQL `IN`
    /// list).
    fn finish(&self, instance: &mut Instance, id: &str, stats: &BackgroundStats) -> Result<String> {
        let unit = match self.signal {
            OtlpSignal::Logs => "records",
            OtlpSignal::Metrics => "points",
        };
        let mut acked = std::mem::take(&mut *self.acked.lock());
        acked.sort_unstable();
        let records = u64::try_from(acked.len())
            .unwrap_or(u64::MAX)
            .saturating_mul(self.each);
        let list = if acked.is_empty() {
            "-1".to_string()
        } else {
            acked
                .iter()
                .map(u64::to_string)
                .collect::<Vec<_>>()
                .join(",")
        };
        let Value::Object(context) = &mut instance.context else {
            bail!("the instance's placeholders are not a mapping");
        };
        let Value::Object(captured) = context
            .entry("captured")
            .or_insert_with(|| Value::Object(serde_json::Map::new()))
        else {
            bail!("`captured` is not a mapping");
        };
        captured.insert(format!("{id}_acked_{unit}"), Value::from(records));
        captured.insert(format!("{id}_acked_exports"), Value::String(list));
        Ok(format!(
            "{} of {} exports acknowledged ({records} {unit}), {} failed with allowed errors; {}",
            acked.len(),
            self.exports,
            stats.errors.len(),
            super::timing::summary(&stats.latencies, "acknowledged exports")
        ))
    }
}

/// How long a `stop-background` waits for a bounded background's loops to
/// finish their work.
const BOUNDED_LIMIT: Duration = Duration::from_secs(600);

/// Sends `sql` to `/v1/sql` and returns the JSON answer.
/// A client for a background's `POST /v1/sql`, presenting `key`, the instance's default key, as
/// every step that names no other key does: a `spiced` the runner configured with the instance's
/// own key (see `default_api_key`) refuses a query without it.
fn background_client(key: Option<&str>) -> Result<reqwest::Client> {
    let mut headers = reqwest::header::HeaderMap::new();
    if let Some(key) = key {
        headers.insert(
            "x-api-key",
            key.parse()
                .context("the API key is not a valid header value")?,
        );
    }
    Ok(reqwest::Client::builder()
        .default_headers(headers)
        .build()?)
}

/// [`post_sql`], failing once the whole answer has taken longer than `limit`.
async fn post_sql_within(
    limit: Option<Duration>,
    client: &reqwest::Client,
    endpoint: &str,
    sql: &str,
) -> Result<String> {
    let answer = post_sql(client, endpoint, sql);
    match limit {
        None => answer.await,
        Some(limit) => tokio::time::timeout(limit, answer)
            .await
            .map_err(|_| anyhow!("no answer within {limit:?}"))?,
    }
}

async fn post_sql(client: &reqwest::Client, endpoint: &str, sql: &str) -> Result<String> {
    let response = client
        .post(endpoint)
        .header("Content-Type", "text/plain")
        .body(sql.to_string())
        .send()
        .await?;
    let code = response.status();
    // A body cut off by a kill is a lost connection, not an empty answer.
    let body = response
        .text()
        .await
        .map_err(|e| anyhow!("connection lost while reading the answer: {e:#}"))?;
    ensure!(
        code.is_success(),
        "{code}: {}",
        one_line(&body, KEPT_ERROR_CHARS)
    );
    Ok(body)
}

/// How much of each error is kept for `allow` and `known` to match. An error can
/// name its cause last.
const KEPT_ERROR_CHARS: usize = 16_384;

/// How much of a background's first error its failed step shows.
const SHOWN_ERROR_CHARS: usize = 1000;

/// Where `${since}` goes in a `lag` sampler's query.
const SINCE: &str = "\u{0}since\u{0}";

/// The host's time in microseconds since the Unix epoch, read from one
/// monotonic base (the wall clock once, then `Instant`): the clock a writer
/// stamps rows with (`${now_us}`) and a `lag` sampler reads, so a lag is
/// measured on one clock that a wall-clock step cannot move.
fn now_us() -> i64 {
    static BASE: std::sync::LazyLock<(i64, Instant)> = std::sync::LazyLock::new(|| {
        let epoch = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |d| i64::try_from(d.as_micros()).unwrap_or(i64::MAX));
        (epoch, Instant::now())
    });
    let (epoch, base) = *BASE;
    epoch.saturating_add(i64::try_from(base.elapsed().as_micros()).unwrap_or(i64::MAX))
}

/// A `lag` sampler: polls a query for changes that have become visible since
/// the last poll, and keeps how long after its stamp each one was first seen.
pub(super) struct LagSampler {
    sql: String,
    endpoint: String,
    state: parking_lot::Mutex<LagState>,
}

impl LagSampler {
    fn new(sql: String, endpoint: String) -> Self {
        Self {
            sql,
            endpoint,
            state: parking_lot::Mutex::new(LagState::new(now_us())),
        }
    }

    async fn poll(&self, client: &reqwest::Client) -> Result<()> {
        let since = self.state.lock().since;
        let sql = self.sql.replace(SINCE, &since.to_string());
        let sent = now_us();
        let body = post_sql(client, &self.endpoint, &sql).await?;
        let received = now_us();
        self.state.lock().ingest(&body, sent, received)
    }
}

/// Every change a `lag` sampler has seen, and how long each took to be seen.
struct LagState {
    /// The greatest stamp seen, or the time sampling began: `${since}`.
    since: i64,
    /// Each change seen, as its answer row.
    seen: HashSet<String>,
    /// For each change, from its stamp to the answer it was first seen in.
    lags: Vec<Duration>,
    /// For each poll, from when the poll before it was sent to its answer: a
    /// change first seen in it became visible within that window, so its lag
    /// is overstated by at most the window.
    windows: Vec<Duration>,
    last_sent: Option<i64>,
}

/// Stamps further back than this are not `${now_us}` times.
const MAX_LAG_US: i64 = 24 * 3600 * 1_000_000;

impl LagState {
    fn new(started_us: i64) -> Self {
        Self {
            since: started_us,
            seen: HashSet::new(),
            lags: Vec::new(),
            windows: Vec::new(),
            last_sent: None,
        }
    }

    /// Takes one poll's `/v1/sql` answer, sent and received at these host
    /// times: each row not seen before is a change first seen at `received`.
    fn ingest(&mut self, body: &str, sent: i64, received: i64) -> Result<()> {
        let rows: Vec<serde_json::Map<String, Value>> = serde_json::from_str(body)
            .with_context(|| format!("not a JSON row array: {}", one_line(body, 200)))?;
        // The whole answer is checked before any of it is kept, so a refused
        // answer leaves nothing behind.
        let mut stamped = Vec::with_capacity(rows.len());
        for row in rows {
            let stamp = match row.get("stamp_us") {
                Some(Value::Number(n)) => n.as_i64(),
                Some(Value::String(s)) => s.parse().ok(),
                _ => None,
            }
            .with_context(|| {
                format!(
                    "a `lag` answer row needs an integer `stamp_us`: {}",
                    one_line(&Value::Object(row.clone()).to_string(), 200)
                )
            })?;
            let lag = received - stamp;
            ensure!(
                (0..=MAX_LAG_US).contains(&lag),
                "`stamp_us` {stamp} is not a host time in microseconds before this poll's answer ({received}); stamp rows with `${{now_us}}`"
            );
            stamped.push((Value::Object(row).to_string(), stamp, lag));
        }
        for (row, stamp, lag) in stamped {
            if self.seen.insert(row) {
                self.lags.push(Duration::from_micros(lag.unsigned_abs()));
                self.since = self.since.max(stamp);
            }
        }
        let opened = self.last_sent.unwrap_or(sent);
        self.windows
            .push(Duration::from_micros((received - opened).unsigned_abs()));
        self.last_sent = Some(sent);
        Ok(())
    }
}

/// Fails unless a `/v1/sql` JSON answer is exactly one row holding `expect`.
pub(super) fn check_invariant(body: &str, expect: &BTreeMap<String, Option<String>>) -> Result<()> {
    let rows: Vec<serde_json::Map<String, Value>> = serde_json::from_str(body)
        .with_context(|| format!("not a JSON row array: {}", one_line(body, 200)))?;
    let [row] = rows.as_slice() else {
        bail!(
            "expected one row, got {}: {}",
            rows.len(),
            one_line(body, 200)
        );
    };
    for (column, want) in expect {
        let got = match row.get(column) {
            None => bail!("no column '{column}' in {}", one_line(body, 200)),
            Some(Value::Null) => None,
            Some(Value::String(s)) => Some(s.clone()),
            Some(other) => Some(other.to_string()),
        };
        ensure!(
            &got == want,
            "invariant broken: {column} = {got:?}, expected {want:?}"
        );
    }
    Ok(())
}

/// The number in `column` of a `/v1/sql` JSON answer of exactly one row.
fn measured_value(body: &str, column: &str) -> Result<f64> {
    let rows: Vec<serde_json::Map<String, Value>> = serde_json::from_str(body)
        .with_context(|| format!("not a JSON row array: {}", one_line(body, 200)))?;
    let [row] = rows.as_slice() else {
        bail!(
            "expected one row, got {}: {}",
            rows.len(),
            one_line(body, 200)
        );
    };
    match row.get(column) {
        Some(Value::Number(n)) => n
            .as_f64()
            .with_context(|| format!("'{column}' = {n} is not a finite number")),
        Some(Value::String(s)) => s
            .parse()
            .with_context(|| format!("'{column}' = {s:?} is not a number")),
        other => bail!("'{column}' is {other:?}, not a number"),
    }
}

/// A percentile of a measured column's sorted `samples`, or why it is not
/// reported: the same sample-count rule as latencies.
fn measured_percentile(samples: &[f64], per_mille: usize) -> String {
    super::timing::shown_with(
        super::timing::percentile(samples, per_mille),
        per_mille,
        "samples",
        |value| value.to_string(),
    )
}

/// Stops a background task, waiting for each loop's iteration in flight, and
/// fails if any iteration failed with an error no `allow` pattern matches.
///
/// A `lag` sampler polls once more after its loop stops, so every change
/// visible by then is counted, and with `expect_samples` must have seen
/// exactly as many changes as that source query answers.
pub(super) async fn stop_background(
    instance: &mut Instance,
    id: &str,
    allow: &[regex::Regex],
    known: &[regex::Regex],
    expect_samples: Option<&(String, String)>,
    writer: Option<&str>,
    sources: &Sources,
) -> Result<String> {
    let lag_only = expect_samples.is_some() || writer.is_some();
    ensure!(
        !lag_only || instance.background.get(id).is_none_or(|b| b.lag.is_some()),
        "`expect-samples` and `writer` apply to a `lag` background, and '{id}' is not one"
    );
    let writer = writer
        .map(|w| {
            instance
                .stopped_background
                .get(w)
                .cloned()
                .with_context(|| {
                    format!("`writer: {w}` names no background stopped before this one")
                })
        })
        .transpose()?;
    let background = instance
        .background
        .remove(id)
        .ok_or_else(|| anyhow!("no background '{id}' is running"))?;
    let measure = background.measure.clone();
    // A bounded background's loops end once its work is done: wait for them.
    if background.otlp.is_none() {
        background
            .stop
            .store(true, std::sync::atomic::Ordering::Relaxed);
    }
    for task in background.tasks {
        tokio::time::timeout(BOUNDED_LIMIT, task)
            .await
            .map_err(|_| {
                anyhow!(
                    "background '{id}' did not finish within {}s",
                    BOUNDED_LIMIT.as_secs()
                )
            })?
            .context("background task panicked")?;
    }
    if let Some(lag) = &background.lag
        && let Err(e) = lag
            .poll(&background_client(instance.spiced.api_key())?)
            .await
    {
        background.stats.lock().errors.push((
            chrono::Utc::now(),
            format!("the last poll, after the sampler stopped: {e:#}"),
        ));
    }
    let ran = background.started.elapsed();
    // Taken out, so no guard is held across the awaits below.
    let stats = std::mem::take(&mut *background.stats.lock());
    let (unexpected, known_failures) = classify(&stats.errors, allow, known);
    // When, in the clock `spiced.log` uses, so the failures can be lined up
    // with what the instance logged then. On a line of its own: a ledger
    // signature is the first line, and the times differ from run to run.
    let at =
        |t: &chrono::DateTime<chrono::Utc>| t.to_rfc3339_opts(chrono::SecondsFormat::Millis, true);
    ensure!(
        unexpected.is_empty(),
        "{} of {} iterations failed; first: {}\nfailed from {} to {}",
        unexpected.len(),
        stats.iterations,
        unexpected
            .first()
            .map_or(String::new(), |(_, e)| one_line(e, SHOWN_ERROR_CHARS)),
        unexpected.first().map_or(String::new(), |(t, _)| at(t)),
        unexpected.last().map_or(String::new(), |(t, _)| at(t)),
    );
    // A known failure is set aside like an allowed one, but still fails the
    // step, after every other check, so its ledger entry records it.
    let known_failed = || -> Result<()> {
        ensure!(
            known_failures.is_empty(),
            "{} of {} iterations failed with the known failure; first: {}\nfailed from {} to {}",
            known_failures.len(),
            stats.iterations,
            known_failures
                .first()
                .map_or(String::new(), |(_, e)| one_line(e, SHOWN_ERROR_CHARS)),
            known_failures.first().map_or(String::new(), |(t, _)| at(t)),
            known_failures.last().map_or(String::new(), |(t, _)| at(t)),
        );
        Ok(())
    };
    if let Some(otlp) = &background.otlp {
        let line = otlp.finish(instance, id, &stats)?;
        known_failed()?;
        return Ok(line);
    }
    // The report's own checks (an iteration ran, one succeeded, a measured
    // value stayed below its bound) are other failures, so they come first.
    let (shown, per_second) = report(
        id,
        &stats,
        known_failures.len(),
        ran,
        background.every,
        measure.as_ref(),
    )?;
    known_failed()?;
    let Some(lag) = background.lag else {
        instance
            .stopped_background
            .insert(id.to_string(), stats.latencies.clone());
        instance.samples = Some(super::Samples {
            all: stats.latencies,
            by_query: Vec::new(),
            per_second: Some(per_second),
            paced_every: background.every,
        });
        return Ok(shown);
    };
    let sampled = std::mem::replace(&mut *lag.state.lock(), LagState::new(0));
    ensure!(!sampled.lags.is_empty(), "the `lag` sampler saw no changes");
    let mut complete = String::new();
    if let Some((source, sql)) = expect_samples {
        let answer = sources
            .get(source)?
            .query(&namespace(instance, source)?, sql)
            .await?;
        let expected: usize = match answer.rows.as_slice() {
            [row] => match row.as_slice() {
                [Some(n)] => n.parse().ok(),
                _ => None,
            },
            _ => None,
        }
        .with_context(|| {
            format!(
                "`expect-samples` must answer one count, got {:?}",
                answer.rows
            )
        })?;
        ensure!(
            sampled.lags.len() == expected,
            "sampled {} changed rows, but {source} answers {expected}: a change overwritten or deleted before a poll saw it, or made visible after a later one, is never sampled",
            sampled.lags.len()
        );
        complete = format!(", all {expected} {source} made");
    }
    let stamped = writer.map_or(String::new(), |rounds| {
        format!(
            "; writer rounds (a lag is also overstated by at most its round's): {}",
            super::timing::summary(&rounds, "rounds")
        )
    });
    let shown = format!(
        "{}{complete}; poll windows (a lag is overstated by at most its poll's): {}{stamped}; {shown}",
        super::timing::summary(&sampled.lags, "changed rows"),
        super::timing::percentiles(&sampled.windows, "polls"),
    );
    instance.samples = Some(sampled.lags.into());
    Ok(shown)
}

/// A background's errors that no `allow` pattern matches, split into those a
/// `known` pattern matches and the rest (unexpected), each in the order they
/// happened. An error both allow and known match is allowed.
type TimedError = (chrono::DateTime<chrono::Utc>, String);
fn classify<'a>(
    errors: &'a [TimedError],
    allow: &[regex::Regex],
    known: &[regex::Regex],
) -> (Vec<&'a TimedError>, Vec<&'a TimedError>) {
    errors
        .iter()
        .filter(|(_, e)| !allow.iter().any(|a| a.is_match(e)))
        .partition(|(_, e)| !known.iter().any(|k| k.is_match(e)))
}

/// A stopped background's line and its rate of successful iterations, or why
/// it measured nothing.
fn report(
    id: &str,
    stats: &BackgroundStats,
    known: usize,
    ran: Duration,
    every: Option<Duration>,
    measure: Option<&crate::script::Measure>,
) -> Result<(String, f64)> {
    ensure!(
        stats.iterations > 0,
        "background '{id}' never ran an iteration"
    );
    ensure!(
        !stats.latencies.is_empty(),
        "background '{id}' had no successful iteration: all {} failed with allowed errors{}, so it measured nothing",
        stats.iterations,
        if known == 0 {
            String::new()
        } else {
            format!(" or the known failure ({known} of them)")
        }
    );
    // The commonest allowed errors, numbers aside, so that what was allowed
    // is seen rather than only counted.
    let mut kinds: BTreeMap<String, usize> = BTreeMap::new();
    for (_, e) in &stats.errors {
        let kind: String = one_line(e, 160)
            .chars()
            .map(|c| if c.is_ascii_digit() { '#' } else { c })
            .collect();
        *kinds.entry(kind).or_default() += 1;
    }
    let mut kinds: Vec<(String, usize)> = kinds.into_iter().collect();
    kinds.sort_by_key(|k| std::cmp::Reverse(k.1));
    let mut common = String::new();
    for (kind, n) in kinds.iter().take(2) {
        let _ = write!(common, "; {n}× {kind}");
    }
    let mut measured = String::new();
    if let Some(measure) = &measure {
        let mut samples = stats.measured.clone();
        samples.sort_unstable_by(f64::total_cmp);
        let max = samples.last().copied().unwrap_or(f64::NAN);
        let _ = write!(
            measured,
            "; {}: n={}, p99 {}, p99.9 {}, max {max}",
            measure.column,
            samples.len(),
            measured_percentile(&samples, 990),
            measured_percentile(&samples, 999),
        );
        if let Some(below) = measure.below {
            ensure!(
                !samples.is_empty() && max < below,
                "{} reached {max}, at or above {below}{measured}",
                measure.column
            );
        }
    }
    let latencies = super::timing::percentiles(&stats.latencies, "successful iterations");
    #[expect(
        clippy::cast_precision_loss,
        reason = "a count of iterations is far below 2^52"
    )]
    let per_second = stats.latencies.len() as f64 / ran.as_secs_f64().max(f64::EPSILON);
    // A paced loop's rate is its pace, not what the runtime could serve.
    let rate = match every {
        Some(every) => format!("{per_second:.1}/s, paced at one per {every:?} a loop"),
        None => format!("{per_second:.1}/s"),
    };
    let shown = format!(
        "{} iterations over {:.1}s, {} allowed errors, {latencies} (of {} successful iterations, {rate}){measured}{common}",
        stats.iterations,
        ran.as_secs_f64(),
        stats.errors.len(),
        stats.latencies.len(),
    );
    Ok((shown, per_second))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A slow answer fails under a limit it misses, though it is a right one,
    /// and passes without a limit or under one it meets.
    #[tokio::test]
    async fn a_query_that_outlasts_its_limit_fails() {
        let app = axum::Router::new().route(
            "/v1/sql",
            axum::routing::post(|| async {
                tokio::time::sleep(Duration::from_millis(300)).await;
                "[]"
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind");
        let endpoint = format!("http://{}/v1/sql", listener.local_addr().expect("address"));
        let server = tokio::spawn(async move { axum::serve(listener, app).await });
        let client = background_client(None).expect("client");
        let limited = |limit| post_sql_within(limit, &client, &endpoint, "SELECT 1");
        assert_eq!(limited(None).await.expect("no limit"), "[]");
        assert_eq!(
            limited(Some(Duration::from_secs(30))).await.expect("met"),
            "[]"
        );
        assert_eq!(
            limited(Some(Duration::from_millis(50)))
                .await
                .expect_err("missed")
                .to_string(),
            "no answer within 50ms"
        );
        server.abort();
    }

    /// A background's query presents the instance's default key, and none when it has none.
    #[tokio::test]
    async fn a_background_query_presents_the_instances_key() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        for (key, expected) in [(Some("spicescript-run-0"), true), (None, false)] {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
                .await
                .expect("bind");
            let endpoint = format!("http://{}/v1/sql", listener.local_addr().expect("addr"));
            let server = tokio::spawn(async move {
                let (mut socket, _) = listener.accept().await.expect("accept");
                let mut request = vec![0; 4096];
                let n = socket.read(&mut request).await.expect("read");
                socket
                    .write_all(
                        b"HTTP/1.1 200 OK\r\ncontent-length: 2\r\nconnection: close\r\n\r\n[]",
                    )
                    .await
                    .expect("write");
                String::from_utf8_lossy(&request[..n]).to_lowercase()
            });
            let client = background_client(key).expect("client");
            let body = post_sql(&client, &endpoint, "SELECT 1")
                .await
                .expect("answer");
            assert_eq!(body, "[]");
            let request = server.await.expect("server");
            assert_eq!(
                request.contains("x-api-key: spicescript-run-0\r\n"),
                expected,
                "{key:?}: {request}"
            );
            assert_eq!(
                request.contains("x-api-key"),
                expected,
                "{key:?}: {request}"
            );
        }
    }

    #[test]
    fn a_background_that_never_succeeded_measured_nothing_and_fails() {
        let at = chrono::Utc::now();
        let failed = BackgroundStats {
            iterations: 3,
            latencies: Vec::new(),
            errors: vec![(at, "503 not ready".into()); 3],
            measured: Vec::new(),
        };
        assert_eq!(
            format!(
                "{:#}",
                report("b", &failed, 0, Duration::from_secs(1), None, None)
                    .expect_err("nothing measured")
            ),
            "background 'b' had no successful iteration: all 3 failed with allowed errors, so it measured nothing"
        );
        assert_eq!(
            format!(
                "{:#}",
                report("b", &failed, 2, Duration::from_secs(1), None, None)
                    .expect_err("nothing measured")
            ),
            "background 'b' had no successful iteration: all 3 failed with allowed errors or the known failure (2 of them), so it measured nothing"
        );
        let paced = BackgroundStats {
            iterations: 2,
            latencies: vec![Duration::from_millis(4), Duration::from_millis(6)],
            errors: Vec::new(),
            measured: Vec::new(),
        };
        let (shown, per_second) = report(
            "b",
            &paced,
            0,
            Duration::from_secs(1),
            Some(Duration::from_millis(500)),
            None,
        )
        .expect("measured");
        assert!((per_second - 2.0).abs() < f64::EPSILON, "{per_second}");
        assert!(
            shown.ends_with(
                "max 6.0ms (of 2 successful iterations, 2.0/s, paced at one per 500ms a loop)"
            ),
            "{shown}"
        );
    }

    /// A measured column's tail percentiles follow the same sample-count rule
    /// as latencies: ten samples beyond the percentile, so P99 needs 1,000 and
    /// P99.9 10,000.
    #[test]
    fn a_measured_column_reports_a_percentile_only_with_ten_samples_beyond_it() {
        let measure = crate::script::Measure {
            column: "lag".into(),
            below: None,
        };
        let stats = |n: u32| BackgroundStats {
            iterations: 1,
            latencies: vec![Duration::from_millis(1)],
            errors: Vec::new(),
            measured: (1..=n).map(f64::from).collect(),
        };
        let shown = |n| {
            report(
                "b",
                &stats(n),
                0,
                Duration::from_secs(1),
                None,
                Some(&measure),
            )
            .expect("measured")
            .0
        };
        let few = shown(384);
        assert!(
            few.contains(
                "; lag: n=384, p99 n/a (needs 1000 samples), p99.9 n/a (needs 10000 samples), max 384"
            ),
            "{few}"
        );
        let between = shown(1_000);
        assert!(
            between.contains("; lag: n=1000, p99 990, p99.9 n/a (needs 10000 samples), max 1000"),
            "{between}"
        );
        let enough = shown(10_000);
        assert!(
            enough.contains("; lag: n=10000, p99 9900, p99.9 9990, max 10000"),
            "{enough}"
        );
    }

    #[test]
    fn a_lag_sample_is_taken_once_per_change_from_its_stamp_to_the_answer_that_first_shows_it() {
        let mut state = LagState::new(1_000);
        // Polls sent at 2,000 and 5,000 µs, answered at 2,500 and 5,400.
        state
            .ingest(
                r#"[{"id":1,"ver":1,"stamp_us":1500},{"id":2,"ver":1,"stamp_us":2000}]"#,
                2_000,
                2_500,
            )
            .expect("first poll");
        assert_eq!(state.since, 2_000, "the greatest stamp seen");
        // Row 2 again (its stamp equals `since`), row 1's next version, and a
        // stamp given as a string.
        state
            .ingest(
                r#"[{"id":2,"ver":1,"stamp_us":2000},{"id":1,"ver":2,"stamp_us":"4000"}]"#,
                5_000,
                5_400,
            )
            .expect("second poll");
        assert_eq!(
            state.lags,
            [1_000, 500, 1_400].map(Duration::from_micros),
            "one sample per (row, version), from its stamp to the answer it first appeared in"
        );
        assert_eq!(state.since, 4_000);
        assert_eq!(
            state.windows,
            [500, 3_400].map(Duration::from_micros),
            "from the poll before's send (or this one's, for the first) to this answer"
        );
    }

    #[test]
    fn a_lag_answer_must_carry_a_microsecond_stamp_before_it() {
        let mut state = LagState::new(0);
        let stamps = [
            (
                r#"[{"id":1}]"#,
                "a `lag` answer row needs an integer `stamp_us`: {\"id\":1}",
            ),
            (
                r#"[{"id":1,"stamp_us":9000}]"#,
                "`stamp_us` 9000 is not a host time in microseconds before this poll's answer (5000); stamp rows with `${now_us}`",
            ),
        ];
        for (body, expected) in stamps {
            assert_eq!(
                format!(
                    "{:#}",
                    state.ingest(body, 4_000, 5_000).expect_err("refused")
                ),
                expected
            );
        }
        // A good row before a bad one is not kept either.
        let mixed = r#"[{"id":2,"stamp_us":4500},{"id":3}]"#;
        assert!(state.ingest(mixed, 4_000, 5_000).is_err(), "{mixed}");
        assert_eq!((state.since, state.seen.len()), (0, 0), "nothing kept");
        // Milliseconds, not microseconds: about 55 years too old.
        let now = now_us();
        let millis = format!(r#"[{{"id":1,"stamp_us":{}}}]"#, now / 1000);
        assert!(state.ingest(&millis, now, now).is_err(), "{millis}");
        assert!(
            state.lags.is_empty() && state.windows.is_empty(),
            "nothing refused is sampled"
        );
    }

    /// A refused query's error keeps its cause, however long the text before
    /// it, so that `allow` can tell one cause from another.
    #[tokio::test]
    async fn a_refused_query_keeps_the_end_of_its_error() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind a loopback port");
        let endpoint = format!("http://{}/v1/sql", listener.local_addr().expect("address"));
        let body = format!("Failed to read {}: HTTP error: the cause", "x".repeat(2000));
        let answer = format!(
            "HTTP/1.1 400 Bad Request\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
            body.len()
        );
        let server = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.expect("accept");
            let mut request = [0; 1024];
            let _ = socket.read(&mut request).await.expect("read the request");
            socket.write_all(answer.as_bytes()).await.expect("answer");
        });
        let error = post_sql(&reqwest::Client::new(), &endpoint, "SELECT 1")
            .await
            .expect_err("a 400 is an error");
        server.await.expect("server");
        assert_eq!(error.to_string(), format!("400 Bad Request: {body}"));
    }

    /// Every error is classified: an unexpected one after known ones is still
    /// found, and one both patterns match counts as allowed.
    #[test]
    fn errors_split_into_allowed_known_and_unexpected() {
        let at = chrono::Utc::now();
        let errors: Vec<TimedError> = [
            "invariant broken: dups = Some(\"pair 1\")",
            "503 not ready",
            "invariant broken: dups = Some(\"pair 2\")",
            "500 Internal Server Error",
            "503 not ready: pair 3",
        ]
        .into_iter()
        .map(|e| (at, e.to_string()))
        .collect();
        let allow = [regex::Regex::new("^503 ").expect("allow")];
        let known = [regex::Regex::new("pair [0-9]+").expect("known")];
        let (unexpected, known_failures) = classify(&errors, &allow, &known);
        let text = |v: Vec<&TimedError>| v.into_iter().map(|(_, e)| e.clone()).collect::<Vec<_>>();
        assert_eq!(text(unexpected), ["500 Internal Server Error"]);
        assert_eq!(
            text(known_failures),
            [
                "invariant broken: dups = Some(\"pair 1\")",
                "invariant broken: dups = Some(\"pair 2\")"
            ]
        );
        let (unexpected, known_failures) = classify(&errors, &allow, &[]);
        assert_eq!(unexpected.len(), 3);
        assert_eq!(text(known_failures), Vec::<String>::new());
    }
}
