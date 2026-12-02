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

use crate::script::{BackgroundStep, BackgroundWork, OutcomeCheck};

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
        !instance.background.contains_key(&spec.id),
        "background '{}' is already running",
        spec.id
    );
    let halt = Arc::new(AtomicBool::new(false));
    let stats = Arc::new(parking_lot::Mutex::new(BackgroundStats::default()));
    let round = Arc::new(AtomicU64::new(0));
    let endpoint = format!("{}/v1/sql", instance.spiced.http_endpoint());
    let (sql, target, lag) = match &spec.work {
        BackgroundWork::Query(sql) => (sql.clone(), None, None),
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
    // Presents the script's API key, as every other request to the instance.
    let http = instance.spiced.http_client();
    let mut tasks = Vec::new();
    for _ in 0..spec.concurrency {
        let client = http.clone();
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
                let sql = sql
                    .replace(ROUND, &n.to_string())
                    .replace(NOW, &now_us().to_string());
                let began = Instant::now();
                let outcome: Result<()> = match (&target, &lag) {
                    (_, Some(lag)) => lag.poll(&client).await,
                    (Some((source, namespace)), None) => source.exec(namespace, &sql).await,
                    (None, None) => {
                        async {
                            let body = post_sql(&client, &endpoint, &sql).await?;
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
                        Ok(()) => {
                            stats.latencies.push(began.elapsed());
                            stats.outcomes.push((n, None));
                        }
                        Err(e) => {
                            let e = format!("{e:#}");
                            stats.outcomes.push((n, Some(e.clone())));
                            stats.errors.push((chrono::Utc::now(), e));
                        }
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
        },
    );
    Ok(())
}

/// Sends `sql` to `/v1/sql` and returns the JSON answer.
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
    ensure!(code.is_success(), "{code}: {}", one_line(&body, 200));
    Ok(body)
}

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
    expect_samples: Option<&(String, String)>,
    writer: Option<&str>,
    sources: &Sources,
    outcomes: Option<&OutcomeCheck>,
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
    background
        .stop
        .store(true, std::sync::atomic::Ordering::Relaxed);
    for task in background.tasks {
        task.await.context("background task panicked")?;
    }
    if let Some(lag) = &background.lag
        && let Err(e) = lag.poll(&instance.spiced.http_client()).await
    {
        background.stats.lock().errors.push((
            chrono::Utc::now(),
            format!("the last poll, after the sampler stopped: {e:#}"),
        ));
    }
    let ran = background.started.elapsed();
    // Taken out, so no guard is held across the awaits below.
    let stats = std::mem::take(&mut *background.stats.lock());
    let unexpected: Vec<&(chrono::DateTime<chrono::Utc>, String)> = stats
        .errors
        .iter()
        .filter(|(_, e)| !allow.iter().any(|a| a.is_match(e)))
        .collect();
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
            .map_or(String::new(), |(_, e)| one_line(e, 300)),
        unexpected.first().map_or(String::new(), |(t, _)| at(t)),
        unexpected.last().map_or(String::new(), |(t, _)| at(t)),
    );
    let (shown, per_second) = report(id, &stats, ran, background.every, measure.as_ref())?;
    let Some(lag) = background.lag else {
        let shown = match outcomes {
            Some(check) => {
                let present = present_rounds(instance, &check.query).await?;
                format!(
                    "{shown}; {}",
                    check_outcomes(&stats.outcomes, &present, check)?
                )
            }
            None => shown,
        };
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

/// The `round` column of `query`'s answer, asked through `/v1/sql`.
async fn present_rounds(instance: &Instance, query: &str) -> Result<std::collections::BTreeSet<u64>> {
    let sql = instance.sql(query)?;
    let endpoint = format!("{}/v1/sql", instance.spiced.http_endpoint());
    let response = instance
        .spiced
        .http_client()
        .post(&endpoint)
        .header("Content-Type", "text/plain")
        .body(sql)
        .send()
        .await?;
    let code = response.status();
    let body = response.text().await?;
    ensure!(code.is_success(), "{code}: {}", one_line(&body, 300));
    let rows: Vec<serde_json::Map<String, Value>> = serde_json::from_str(&body)
        .with_context(|| format!("not a JSON row array: {}", one_line(&body, 200)))?;
    rows.iter()
        .map(|row| match row.get("round") {
            Some(Value::Number(n)) => n.as_u64().context("`round` is not a whole number"),
            Some(Value::String(s)) => s.parse().context("`round` is not a whole number"),
            other => bail!("the outcomes query answered no `round` column: {other:?}"),
        })
        .collect()
}

/// Every acknowledged round present, every round that failed definitely
/// absent, and nothing present that no iteration wrote.
fn check_outcomes(
    recorded: &[(u64, Option<String>)],
    present: &std::collections::BTreeSet<u64>,
    check: &OutcomeCheck,
) -> Result<String> {
    let (mut ok, mut failed, mut unknown_present, mut unknown_absent) = (0u64, 0u64, 0u64, 0u64);
    let mut attempted = std::collections::BTreeSet::new();
    for (round, error) in recorded {
        attempted.insert(*round);
        match error {
            None => {
                ensure!(
                    present.contains(round),
                    "round {round} was acknowledged, but its write is missing"
                );
                ok += 1;
            }
            Some(e) if check.unknown.is_match(e) => {
                if present.contains(round) {
                    unknown_present += 1;
                } else {
                    unknown_absent += 1;
                }
            }
            Some(e) => {
                ensure!(
                    !present.contains(round),
                    "round {round} failed with an error that says nothing was saved, but its write is present: {}",
                    one_line(e, 300)
                );
                failed += 1;
            }
        }
    }
    if let Some(stray) = present.iter().find(|r| !attempted.contains(r)) {
        bail!("round {stray} is present, but no iteration wrote it");
    }
    ensure!(ok >= check.min_ok, "only {ok} iterations succeeded, fewer than {}", check.min_ok);
    ensure!(
        failed + unknown_present + unknown_absent >= check.min_failed,
        "only {} iterations failed, fewer than {}",
        failed + unknown_present + unknown_absent,
        check.min_failed
    );
    ensure!(
        unknown_present >= check.min_unknown_present,
        "only {unknown_present} iterations had an unknown outcome and were present, fewer than {}",
        check.min_unknown_present
    );
    Ok(format!(
        "outcomes: {ok} acknowledged and present, {failed} refused and absent, {unknown_present} unknown and present, {unknown_absent} unknown and absent"
    ))
}

/// A stopped background's line and its rate of successful iterations, or why
/// it measured nothing.
fn report(
    id: &str,
    stats: &BackgroundStats,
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
        "background '{id}' had no successful iteration: all {} failed with allowed errors, so it measured nothing",
        stats.iterations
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

    #[test]
    fn a_background_that_never_succeeded_measured_nothing_and_fails() {
        let at = chrono::Utc::now();
        let failed = BackgroundStats {
            iterations: 3,
            latencies: Vec::new(),
            errors: vec![(at, "503 not ready".into()); 3],
            measured: Vec::new(),
            outcomes: Vec::new(),
        };
        assert_eq!(
            format!(
                "{:#}",
                report("b", &failed, Duration::from_secs(1), None, None)
                    .expect_err("nothing measured")
            ),
            "background 'b' had no successful iteration: all 3 failed with allowed errors, so it measured nothing"
        );
        let paced = BackgroundStats {
            iterations: 2,
            latencies: vec![Duration::from_millis(4), Duration::from_millis(6)],
            errors: Vec::new(),
            measured: Vec::new(),
            outcomes: Vec::new(),
        };
        let (shown, per_second) = report(
            "b",
            &paced,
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
            outcomes: Vec::new(),
        };
        let shown = |n| {
            report("b", &stats(n), Duration::from_secs(1), None, Some(&measure))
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
}
