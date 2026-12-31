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

//! Running one step: the dispatcher for every action, and how a step is
//! described in reports.

use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use anyhow::{Context, Result, bail, ensure};
use serde_json::Value;

use crate::reap::PID_FILE;
use crate::script::{Action, KillSignal, LoadEnd, ProxyFault, Script, Step, Tier};
use crate::spiced::Spiced;
use crate::{compare, template};

use super::{
    DEFAULT_READY_TIMEOUT, Instance, POLL, STOP_TIMEOUT, SourceState, Sources, apply_patch,
    assert_files, assert_log, assert_status, check_error_text, explain, finish_http_background,
    http_step, mark_files, namespace, random_queries, refresh, run_query, run_slt, source_query,
    spice_cli, start_background, start_executors, stop_background, tlp, wait_metric,
};

pub(super) fn describe(action: &Action) -> String {
    match action {
        Action::Start { .. } => "start".into(),
        Action::Stop => "stop".into(),
        Action::Kill { signal } => format!("kill-spiced ({signal:?})"),
        Action::Restart {
            kill,
            upgrade,
            downgrade,
            ..
        } => {
            let name = if *upgrade {
                "upgrade"
            } else if *downgrade {
                "downgrade"
            } else {
                "restart"
            };
            match kill {
                Some(signal) => format!("{name} (kill {signal:?})"),
                None => name.into(),
            }
        }
        Action::WaitReady { .. } => "wait-ready".into(),
        Action::PauseSpiced(None) => "pause-spiced".into(),
        Action::PauseSpiced(Some(lock)) => format!(
            "pause-spiced while-{} {}",
            if lock.locked { "locked" } else { "unlocked" },
            lock.path
        ),
        Action::ResumeSpiced => "resume-spiced".into(),
        Action::KillExecutor(t) => format!("kill-executor {}", target_label(t)),
        Action::PauseExecutor(t) => format!("pause-executor {}", target_label(t)),
        Action::ResumeExecutors => "resume-executors".into(),
        Action::WaitWriter { dataset, not, .. } => match not {
            Some(r) => format!("wait-writer {dataset}, not {r}"),
            None => format!("wait-writer {dataset}"),
        },
        Action::StartExecutors => "start-executors".into(),
        Action::AddExecutor => "add-executor".into(),
        Action::EditSpicepod(_) => "edit-spicepod".into(),
        Action::FlightPut { dataset, rows, .. } => {
            format!("flight-put {dataset}: {} rows", rows.len())
        }
        Action::FlightExec { sql, .. } => format!("flight-exec: {}", one_line(sql, 76)),
        Action::StartSource(s) => format!("start-source {s}"),
        Action::StopSource(s) => format!("stop-source {s}"),
        Action::PauseSource(s) => format!("pause-source {s}"),
        Action::UnpauseSource(s) => format!("unpause-source {s}"),
        Action::ProxyFault { source, fault } => match fault {
            ProxyFault::Partition => format!("partition-source {source}"),
            ProxyFault::Heal => format!("heal-source {source}"),
            ProxyFault::Stall => format!("stall-source {source}"),
            ProxyFault::Throttle(rate) => format!("throttle-source {source}: {rate} B/s"),
            ProxyFault::Unthrottle => format!("unthrottle-source {source}"),
        },
        Action::Write { source, sql, .. } => {
            format!("write {source}: {}", one_line(&sql.join("; "), 70))
        }
        Action::SourceExec { source, sql } => {
            format!("source-exec {source}: {}", one_line(&sql.join("; "), 70))
        }
        Action::Refresh { dataset, .. } => format!("refresh {dataset}"),
        Action::Query(q) => format!("query: {}", one_line(&q.sql, 80)),
        Action::SpiceExec { sql, .. } => format!("spice-exec: {}", one_line(sql, 76)),
        Action::Explain(e) => format!("explain: {}", one_line(&e.sql, 78)),
        Action::AssertStatus(s) => format!("assert-status {}", s.dataset),
        Action::AssertLog(_) => "assert-log".into(),
        Action::Background(b) => {
            format!("background {}: {}", b.id, one_line(&b.work.describe(), 70))
        }
        Action::StopBackground { id, .. } => format!("stop-background {id}"),
        Action::AssertFiles { .. } => "assert-files".into(),
        Action::WipeInstanceDir { keep } if keep.is_empty() => "wipe-instance-dir".into(),
        Action::WipeInstanceDir { keep } => {
            format!("wipe-instance-dir (keep {})", keep.join(", "))
        }
        Action::Tlp(t) => format!(
            "tlp {}: {} predicates (seed {})",
            t.table, t.queries, t.seed
        ),
        Action::RandomQueries(r) => format!(
            "random-queries {}: {} queries (seed {})",
            r.tables.join(", "),
            r.queries,
            r.seed
        ),
        Action::Dbgen { scale, sources } => format!("dbgen sf={scale} into {}", sources.join(", ")),
        Action::SourceQuery { source, sql, .. } => {
            format!("source-query {source}: {}", one_line(sql, 70))
        }
        Action::Http(h) => format!(
            "http {} {}{}",
            h.method,
            h.path,
            match (&h.body, &h.body_bytes) {
                (Some(text), _) => format!(": {}", one_line(text, 60)),
                (None, Some(bytes)) => format!(": {} bytes", bytes.len()),
                (None, None) => String::new(),
            }
        ),
        Action::SpiceCli { args, .. } => format!("spice {}", one_line(&args.join(" "), 80)),
        Action::MarkMetrics(m) => format!("mark-metrics {m}"),
        Action::MarkFiles { id, .. } => format!("mark-files {id}"),
        Action::AssertObjects {
            source,
            prefix,
            contains,
            min,
            max,
            ..
        } => {
            let count = max.map_or_else(|| format!(">= {min}"), |max| format!("{min}..={max}"));
            match contains {
                Some(contains) => format!("assert-objects {source}/{prefix}*{contains}* {count}"),
                None => format!("assert-objects {source}/{prefix} {count}"),
            }
        }
        Action::Generate {
            source,
            spec,
            mirror,
        } => format!(
            "generate {source}.{}: {} rows (seed {}){}",
            spec.get("table").and_then(Value::as_str).unwrap_or("?"),
            spec.get("rows")
                .map_or_else(String::new, ToString::to_string),
            spec.get("seed")
                .map_or_else(String::new, ToString::to_string),
            mirror
                .as_ref()
                .map_or_else(String::new, |m| format!(", mirrored to {m}"))
        ),
        Action::WaitMetric(w) => format!("wait-metric {} {:?}", w.name, w.condition),
        Action::SampleObjects(s) => format!(
            "sample-objects {}/{}{} every {:?} for {:?}",
            s.source,
            s.prefix,
            s.contains
                .as_ref()
                .map_or_else(String::new, |contains| format!("*{contains}*")),
            s.every,
            s.duration
        ),
        Action::Slt(s) if s.setup => format!("slt-setup {} on {}", s.file, s.source),
        Action::Slt(s) => format!("slt {} over {}", s.file, s.source),
        Action::Load(l) => format!(
            "load: {} from {} clients, {}{}",
            l.corpus
                .clone()
                .unwrap_or_else(|| format!("{} queries", l.queries.len())),
            l.clients,
            match l.end {
                LoadEnd::Duration(d) => format!("for {d:?}"),
                LoadEnd::Count(n) => format!("{n} queries in all"),
            },
            match l.faults.len() {
                0 => String::new(),
                n => format!(", {n} faults"),
            }
        ),
        Action::Sleep(d) => format!("sleep {d:?}"),
    }
}

/// Files the harness itself keeps in an instance's directory, rather than
/// `spiced`: what a lost disk would not take with it.
const HARNESS_FILES: &[&str] = &["spicepod.yaml", "spiced.log", PID_FILE, "spiced.bin"];

/// Deletes everything under `directories[0]` (the instance's directory)
/// except each of `directories`' [`HARNESS_FILES`] (executors keep theirs in
/// directories below it) and the `keep` paths, relative to the instance's
/// directory. Returns how many entries it removed.
fn wipe_instance_dir(directories: &[&Path], keep: &[String]) -> Result<usize> {
    let Some(root) = directories.first() else {
        return Ok(0);
    };
    let kept: Vec<PathBuf> = directories
        .iter()
        .flat_map(|dir| HARNESS_FILES.iter().map(|f| dir.join(f)))
        .chain(keep.iter().map(|k| root.join(k)))
        .collect();
    let mut removed = 0;
    let mut pending = vec![root.to_path_buf()];
    while let Some(dir) = pending.pop() {
        for entry in
            std::fs::read_dir(&dir).with_context(|| format!("Failed to list {}", dir.display()))?
        {
            let path = entry?.path();
            if kept.contains(&path) {
                continue;
            }
            // A directory holding something kept is emptied rather than removed.
            if kept.iter().any(|k| k.starts_with(&path)) {
                pending.push(path);
                continue;
            }
            let outcome = if path.is_dir() && !path.is_symlink() {
                std::fs::remove_dir_all(&path)
            } else {
                std::fs::remove_file(&path)
            };
            outcome.with_context(|| format!("Failed to remove {}", path.display()))?;
            removed += 1;
        }
    }
    Ok(removed)
}

/// How a step is named in reports: its action, and the `spiced` it reaches
/// when it names one.
pub(super) fn describe_step(step: &Step) -> String {
    let what = describe(&step.action);
    match step.on {
        None => what,
        Some(Tier::Sidecar) => format!("{what} (on sidecar)"),
        Some(Tier::Upstream) => format!("{what} (on upstream)"),
    }
}

pub(super) fn one_line(s: &str, max: usize) -> String {
    let flat = s.split_whitespace().collect::<Vec<_>>().join(" ");
    if flat.chars().count() > max {
        format!("{}…", flat.chars().take(max).collect::<String>())
    } else {
        flat
    }
}

pub(super) async fn run_source_step(action: &Action, sources: &Sources) -> Result<String> {
    let started = Instant::now();
    match action {
        Action::StartSource(name) | Action::UnpauseSource(name) => {
            sources.set(name, SourceState::Running).await
        }
        Action::StopSource(name) => sources.set(name, SourceState::Stopped).await,
        Action::PauseSource(name) => sources.set(name, SourceState::Paused).await,
        Action::ProxyFault { source, fault } => sources.inject_fault(source, *fault),
        Action::Sleep(d) => {
            tokio::time::sleep(*d).await;
            Ok(())
        }
        _ => unreachable!("only source steps reach here"),
    }
    .map(|()| format!(" ({:.1}s)", started.elapsed().as_secs_f64()))
}

/// Runs a step on the `spiced` it reaches. Without a sidecar, that is the
/// instance's own. With one, a lifecycle step on the upstream also starts
/// and stops the sidecar with it (see [`run_step`]); one with `on: sidecar`
/// acts on the sidecar alone; and any other step reaching the sidecar runs
/// with the sidecar swapped into the instance's `spiced` place, the
/// upstream's executors parked beside it, so that every step reaches a
/// sidecar exactly as it reaches a lone instance.
pub(super) async fn run_instance_step(
    script: &Script,
    instance: &mut Instance,
    step: &Step,
    sources: &Sources,
) -> Result<String> {
    let tier = instance.tier(step);
    if let Action::Load(load) = &step.action {
        // A load runs its faults on the instance as it is, so it is never
        // swapped; it reaches its tier's `spiced` by name.
        return super::load::run_load(script, instance, load, tier, sources).await;
    }
    match tier {
        Tier::Upstream => run_step(script, instance, step, sources, tier).await,
        Tier::Sidecar if step.action.is_lifecycle() => {
            let started = Instant::now();
            sidecar_lifecycle(script, instance, step).await?;
            Ok(format!(" ({:.1}s)", started.elapsed().as_secs_f64()))
        }
        Tier::Sidecar => {
            swap_sidecar(instance);
            let outcome = run_step(script, instance, step, sources, tier).await;
            swap_sidecar(instance);
            outcome
        }
    }
}

/// Swaps the sidecar into the instance's `spiced` place, parking the
/// upstream's executors, or swaps them back: it undoes itself.
fn swap_sidecar(instance: &mut Instance) {
    if let Some(sidecar) = instance.sidecar.as_mut() {
        std::mem::swap(&mut instance.spiced, &mut sidecar.spiced);
        std::mem::swap(&mut instance.executors, &mut sidecar.parked_executors);
    }
}

/// The readiness wait a start allows when it names none. `--max-wait` does not
/// cap it: getting `spiced` ready is setup, not a check a known-failing script
/// is expected to fail, and a readiness wait that is normally a second can run
/// past a 30 s cap on a loaded host.
fn ready_default(script: &Script) -> Duration {
    script
        .defaults
        .ready_timeout
        .unwrap_or(DEFAULT_READY_TIMEOUT)
}

/// Starts the sidecar unless it is running, once its upstream is up, and
/// waits for it as the start asks.
async fn start_sidecar(instance: &mut Instance, timeout: Duration, wait_ready: bool) -> Result<()> {
    let Some(sidecar) = instance.sidecar.as_mut() else {
        return Ok(());
    };
    if sidecar.spiced.is_running() {
        return Ok(());
    }
    sidecar
        .spiced
        .start(&sidecar.spicepod_yaml)
        .context("the sidecar")?;
    if wait_ready {
        sidecar.spiced.wait_ready(timeout).await
    } else {
        sidecar.spiced.wait_http(timeout).await
    }
    .context("the sidecar")
}

/// A lifecycle step with `on: sidecar`: it starts, stops, kills or waits on
/// the sidecar alone, leaving the upstream as it is.
async fn sidecar_lifecycle(script: &Script, instance: &mut Instance, step: &Step) -> Result<()> {
    let ready_default = ready_default(script);
    let Some(sidecar) = instance.sidecar.as_mut() else {
        bail!("the instance has no sidecar");
    };
    let spiced = &mut sidecar.spiced;
    match &step.action {
        Action::Start {
            ready_timeout,
            wait_ready,
            ..
        } => {
            let timeout = ready_timeout.unwrap_or(ready_default);
            start_sidecar(instance, timeout, *wait_ready).await?;
        }
        Action::Stop => spiced.stop(STOP_TIMEOUT).await.context("the sidecar")?,
        Action::Kill { signal } => spiced
            .kill(*signal == KillSignal::StopThenKill)
            .await
            .context("the sidecar")?,
        Action::Restart {
            kill,
            ready_timeout,
            wait_ready,
            ..
        } => {
            match kill {
                Some(signal) => spiced.kill(*signal == KillSignal::StopThenKill).await,
                None => spiced.stop(STOP_TIMEOUT).await,
            }
            .context("the sidecar")?;
            let timeout = ready_timeout.unwrap_or(ready_default);
            start_sidecar(instance, timeout, *wait_ready).await?;
        }
        Action::WaitReady { timeout } => {
            spiced.wait_ready(*timeout).await.context("the sidecar")?;
        }
        other => bail!("`{}` acts on the upstream only", describe(other)),
    }
    Ok(())
}

/// Runs a step on the instance's `spiced`, which is the sidecar while
/// [`swap_sidecar`] has it in place.
async fn run_step(
    script: &Script,
    instance: &mut Instance,
    step: &Step,
    sources: &Sources,
    tier: Tier,
) -> Result<String> {
    let ready_default = ready_default(script);
    let started = Instant::now();
    match &step.action {
        Action::Start {
            ready_timeout,
            wait_ready,
            wait,
            patch,
            exits,
        } => {
            ensure!(
                *wait || (instance.executors.is_empty() && instance.sidecar.is_none()),
                "`start` with `wait: false` starts one `spiced`, and this instance also runs executors or a sidecar"
            );
            apply_patch(instance, patch.as_ref())?;
            let spicepod_yaml = instance.served_spicepod_yaml()?;
            instance.spiced.start(&spicepod_yaml)?;
            if !*wait {
                return Ok(format!(" ({:.1}s)", started.elapsed().as_secs_f64()));
            }
            let timeout = ready_timeout.unwrap_or(ready_default);
            if let Some(pattern) = exits {
                instance.spiced.wait_exit(timeout, pattern).await?;
                return Ok(format!(" ({:.1}s)", started.elapsed().as_secs_f64()));
            }
            // A scheduler with accelerations is ready only once an executor
            // has joined and loaded them, so the executor starts first.
            instance.spiced.wait_http(timeout).await?;
            start_executors(instance, timeout, !*wait_ready).await?;
            if *wait_ready {
                instance.spiced.wait_ready(timeout).await?;
            }
            // The sidecar's datasets read the upstream, so it starts last.
            start_sidecar(instance, timeout, *wait_ready).await?;
        }
        Action::Stop => {
            // The sidecar is the upstream's client, so it stops first.
            if let Some(sidecar) = instance.sidecar.as_mut() {
                sidecar
                    .spiced
                    .stop(STOP_TIMEOUT)
                    .await
                    .context("the sidecar")?;
            }
            instance.spiced.stop(STOP_TIMEOUT).await?;
            for executor in &mut instance.executors {
                executor.stop(STOP_TIMEOUT).await?;
            }
        }
        Action::Kill { signal } => {
            instance
                .spiced
                .kill(*signal == KillSignal::StopThenKill)
                .await?;
        }
        Action::Restart {
            kill,
            ready_timeout,
            wait_ready,
            patch,
            upgrade,
            downgrade,
        } => {
            match kill {
                Some(signal) => {
                    instance
                        .spiced
                        .kill(*signal == KillSignal::StopThenKill)
                        .await?;
                }
                None => instance.spiced.stop(STOP_TIMEOUT).await?,
            }
            let binary = if *upgrade {
                Some(instance.target_binary.clone())
            } else if *downgrade {
                Some(instance.first_binary.clone())
            } else {
                None
            };
            if let Some(binary) = binary {
                instance.spiced.binary.clone_from(&binary);
                for executor in &mut instance.executors {
                    executor.stop(STOP_TIMEOUT).await?;
                    executor.binary.clone_from(&binary);
                }
            }
            apply_patch(instance, patch.as_ref())?;
            let spicepod_yaml = instance.served_spicepod_yaml()?;
            let starting = Instant::now();
            instance.spiced.start(&spicepod_yaml)?;
            let timeout = ready_timeout.unwrap_or(ready_default);
            // A scheduler with accelerations is ready only once an executor
            // has joined and loaded them, so the executor starts first.
            instance.spiced.wait_http(timeout).await?;
            start_executors(instance, timeout, !*wait_ready).await?;
            if *wait_ready {
                instance.spiced.wait_ready(timeout).await?;
            }
            let ready = starting.elapsed();
            // A running sidecar rides out the upstream's restart, as an
            // application's would; one a `stop` stopped starts again.
            start_sidecar(instance, timeout, *wait_ready).await?;
            // The start alone: the step's own time also counts the stop.
            let what = if *wait_ready { "ready" } else { "serving HTTP" };
            return Ok(format!(
                " ({:.1}s) {what} {:.1}s after start",
                started.elapsed().as_secs_f64(),
                ready.as_secs_f64()
            ));
        }
        Action::WaitReady { timeout } => instance.spiced.wait_ready(*timeout).await?,
        Action::PauseSpiced(None) => instance.spiced.pause().await?,
        Action::PauseSpiced(Some(lock)) => {
            let pattern = instance.sql(&lock.path)?;
            let shown = super::locks::pause_at_lock(
                &mut instance.spiced,
                Path::new(&pattern),
                lock.locked,
                lock.timeout,
            )
            .await?;
            return Ok(format!(
                " ({:.1}s) {shown}",
                started.elapsed().as_secs_f64()
            ));
        }
        Action::ResumeSpiced => instance.spiced.resume().await?,
        Action::KillExecutor(t) => {
            let n = super::executors::resolve(instance, &t.executor).await?;
            instance.executors[n].kill(false).await?;
            name_executor(instance, t, n);
            return Ok(format!(
                " executor {n} ({:.1}s)",
                started.elapsed().as_secs_f64()
            ));
        }
        Action::PauseExecutor(t) => {
            let n = super::executors::resolve(instance, &t.executor).await?;
            instance.executors[n]
                .pause()
                .await
                .with_context(|| format!("executor {n}"))?;
            name_executor(instance, t, n);
            return Ok(format!(
                " executor {n} ({:.1}s)",
                started.elapsed().as_secs_f64()
            ));
        }
        Action::ResumeExecutors => {
            let paused: Vec<usize> = (0..instance.executors.len())
                .filter(|&n| instance.executors[n].is_paused())
                .collect();
            ensure!(!paused.is_empty(), "no executor is paused");
            // Every paused executor gets its resume, even after one fails.
            let mut failed = Vec::new();
            for &n in &paused {
                if let Err(e) = instance.executors[n].resume().await {
                    failed.push(format!("executor {n}: {e:#}"));
                }
            }
            ensure!(failed.is_empty(), "{}", failed.join("; "));
            return Ok(format!(
                " executors {paused:?} ({:.1}s)",
                started.elapsed().as_secs_f64()
            ));
        }
        Action::WaitWriter {
            dataset,
            not,
            timeout,
        } => {
            let n =
                super::executors::wait_writer(instance, dataset, not.as_ref(), *timeout).await?;
            return Ok(format!(
                " executor {n} ({:.1}s)",
                started.elapsed().as_secs_f64()
            ));
        }
        Action::StartExecutors => start_executors(instance, ready_default, false).await?,
        Action::AddExecutor => {
            ensure!(
                instance.active_executors < instance.executors.len(),
                "no spare executor left to add; set defaults.cluster.spare"
            );
            instance.active_executors += 1;
            start_executors(instance, ready_default, true).await?;
        }
        Action::FlightPut {
            dataset,
            rows,
            from_source,
            columns,
            times,
            key,
            expect_error,
            error_contains,
        } => {
            let rows = match from_source {
                None => rows.clone(),
                Some((source, sql)) => {
                    let namespace = namespace(instance, source)?;
                    let answer = sources
                        .get(source)?
                        .query(&namespace, &instance.sql(sql)?)
                        .await?;
                    answer
                        .rows
                        .into_iter()
                        .map(|row| {
                            row.into_iter()
                                .map(|v| v.map_or(Value::Null, Value::String))
                                .collect()
                        })
                        .collect()
                }
            };
            let dataset = instance.sql(dataset)?;
            let mut outcome = Ok(());
            for _ in 0..*times {
                outcome = instance
                    .spiced
                    .flight_put(&dataset, &rows, columns.clone(), key)
                    .await;
                if outcome.is_err() {
                    break;
                }
            }
            match (outcome, expect_error) {
                (Ok(()), false) => {}
                (Ok(()), true) => bail!("the DoPut succeeded, but the script expected an error"),
                (Err(e), true) => check_error_text(
                    &e,
                    error_contains
                        .as_deref()
                        .map(|text| instance.sql(text))
                        .transpose()?
                        .as_deref(),
                )?,
                (Err(e), false) => return Err(e.context("Spice rejected the DoPut")),
            }
        }
        Action::FlightExec {
            sql,
            count,
            times: Some(times),
            key,
            ..
        } => {
            // One connection for every run, so no sample includes connecting.
            let mut client = instance.spiced.flight_sql_client(key).await?;
            let mut samples = Vec::with_capacity(*times);
            for (run, sql) in numbered_runs(instance, sql, *times)?.iter().enumerate() {
                let began = Instant::now();
                let n = client
                    .execute_update(sql.clone(), None)
                    .await
                    .map_err(anyhow::Error::from)
                    .with_context(|| {
                        format!("run {} of {times}: Spice rejected the statement", run + 1)
                    })?;
                samples.push(began.elapsed());
                if let Some(count) = count {
                    ensure!(
                        n == *count,
                        "run {} of {times}: ExecuteUpdate reported {n} rows affected, not {count}",
                        run + 1
                    );
                }
            }
            return Ok(timed(instance, started, samples, "runs"));
        }
        Action::FlightExec {
            sql,
            count,
            times: None,
            key,
            expect_error,
            error_contains,
        } => {
            let sql = instance.sql(sql)?;
            match (instance.spiced.flight_update(&sql, key).await, expect_error) {
                (Ok(n), false) => {
                    if let Some(count) = count {
                        ensure!(
                            n == *count,
                            "ExecuteUpdate reported {n} rows affected, not {count}"
                        );
                    }
                }
                (Ok(_), true) => bail!("the statement succeeded, but the script expected an error"),
                (Err(e), true) => check_error_text(
                    &e,
                    error_contains
                        .as_deref()
                        .map(|text| instance.sql(text))
                        .transpose()?
                        .as_deref(),
                )?,
                (Err(e), false) => return Err(e.context("Spice rejected the statement")),
            }
        }
        Action::EditSpicepod(patch) => {
            apply_patch(instance, Some(patch))?;
            let spicepod_yaml = instance.served_spicepod_yaml()?;
            instance.spiced.write_spicepod(&spicepod_yaml)?;
        }
        Action::Write {
            source,
            sql,
            mirror,
            key,
        } => {
            ensure!(source != mirror, "a write target cannot be its own mirror");
            ensure!(
                sources
                    .kinds
                    .get(mirror)
                    .is_some_and(|kind| kind == "postgres"),
                "write mirror '{mirror}' must be a postgres source"
            );
            let sql = sql
                .iter()
                .map(|s| instance.sql(s))
                .collect::<Result<Vec<_>>>()?;
            let statements = crate::source::write::statements(&sql, key)?;
            let kind = sources
                .kinds
                .get(source)
                .context("write target is not a source")?;
            ensure!(
                matches!(
                    kind.as_str(),
                    "postgres" | "mysql" | "kafka" | "mongodb" | "dynamodb"
                ),
                "source '{source}' ({kind}) does not support write steps"
            );
            if matches!(kind.as_str(), "kafka" | "mongodb" | "dynamodb") {
                for statement in &statements {
                    ensure!(
                        crate::source::write::table_parts(&statement.table)?.len() == 1,
                        "{kind} writes require an unqualified table name"
                    );
                }
            }
            let target = sources.get(source)?;
            let target_namespace = namespace(instance, source)?;
            let mirror_source = sources.get(mirror)?;
            let mirror_namespace = namespace(instance, mirror)?;
            for statement in statements {
                let types = crate::source::write::column_types(
                    mirror_source,
                    &mirror_namespace,
                    &statement.table,
                    key,
                )
                .await?;
                ensure!(
                    types.iter().any(|(name, _)| name == key),
                    "table {} has no key column '{key}'",
                    statement.table
                );
                let images = mirror_source
                    .query(&mirror_namespace, &statement.sql)
                    .await?;
                let changes =
                    crate::source::write::row_changes(&images, &types, key, statement.delete)
                        .context("mirror statement committed; failed to convert row images")?;
                target.apply(&target_namespace, &statement.table, key, &changes).await
                    .context("mirror statement committed; target apply failed (the write is not atomic across sources)")?;
            }
        }
        Action::SourceExec { source, sql } => {
            let namespace = namespace(instance, source)?;
            let src = sources.get(source)?;
            for statement in sql {
                src.exec(&namespace, &instance.sql(statement)?).await?;
            }
        }
        Action::Refresh {
            dataset,
            wait: true,
            refresh_sql,
            times: Some(times),
            drive,
            ..
        } => {
            let refresh_sql = refresh_sql
                .as_deref()
                .map(|sql| instance.sql(sql))
                .transpose()?;
            let drive = match drive {
                Some((source, sql)) => Some((
                    sources.get(source)?,
                    namespace(instance, source)?,
                    numbered_runs(instance, sql, *times)?,
                )),
                None => None,
            };
            let mut samples = Vec::with_capacity(*times);
            for run in 1..=*times {
                if let Some((source, namespace, sql)) = &drive {
                    source
                        .exec(namespace, &sql[run - 1])
                        .await
                        .with_context(|| format!("the write before refresh {run} of {times}"))?;
                }
                // Polled often, so the poll adds little to what is measured.
                let took = refresh(
                    instance,
                    dataset,
                    false,
                    refresh_sql.as_deref(),
                    Duration::from_millis(10),
                )
                .await
                .with_context(|| format!("refresh {run} of {times}"))?;
                samples.push(took);
            }
            return Ok(timed(instance, started, samples, "refreshes"));
        }
        Action::Refresh {
            dataset,
            expect_error,
            wait: true,
            refresh_sql,
            times: None,
            ..
        } => {
            let refresh_sql = refresh_sql
                .as_deref()
                .map(|sql| instance.sql(sql))
                .transpose()?;
            refresh(
                instance,
                dataset,
                *expect_error,
                refresh_sql.as_deref(),
                Duration::from_millis(100),
            )
            .await?;
        }
        Action::Refresh {
            dataset,
            wait: false,
            refresh_sql,
            ..
        } => {
            let refresh_sql = refresh_sql
                .as_deref()
                .map(|sql| instance.sql(sql))
                .transpose()?;
            instance
                .spiced
                .refresh(dataset, refresh_sql.as_deref())
                .await?;
        }
        Action::Query(q) => {
            let answer = run_query(script, instance, q, step.corpus, sources).await?;
            if q.show
                && let Some(answer) = &answer
            {
                for line in compare::preview(answer).lines() {
                    say!("        {line}");
                }
            }
            if let Some(answer) = answer {
                if let Some(id) = &q.id {
                    instance.named.insert(id.clone(), answer.clone());
                }
                instance.answers.insert(step.index, answer);
            }
        }
        Action::SpiceExec {
            sql,
            times: Some(times),
            ..
        } => {
            let mut samples = Vec::with_capacity(*times);
            for (run, sql) in numbered_runs(instance, sql, *times)?.iter().enumerate() {
                let began = Instant::now();
                instance.spiced.exec(sql).await.with_context(|| {
                    format!("run {} of {times}: Spice rejected the statement", run + 1)
                })?;
                samples.push(began.elapsed());
            }
            return Ok(timed(instance, started, samples, "runs"));
        }
        Action::SpiceExec {
            sql,
            expect_error,
            error_contains,
            times: None,
        } => {
            let sql = instance.sql(sql)?;
            match (instance.spiced.exec(&sql).await, expect_error) {
                (Ok(_), false) => {}
                (Err(e), true) => {
                    check_error_text(
                        &e,
                        error_contains
                            .as_deref()
                            .map(|text| instance.sql(text))
                            .transpose()?
                            .as_deref(),
                    )?;
                    return Ok(" (rejected, as expected)".into());
                }
                (Ok(answer), true) => bail!(
                    "the statement succeeded, but the script expected an error: {}",
                    one_line(&answer, 300)
                ),
                (Err(e), false) => return Err(e.context("Spice rejected the statement")),
            }
        }
        Action::Explain(e) => explain(instance, e).await?,
        Action::Generate {
            source,
            spec,
            mirror,
        } => {
            let spec: crate::generate::TableSpec =
                serde_json::from_value(template::substitute(spec, &instance.context)?)
                    .context("invalid table spec")?;
            let spec = &spec;
            let loaded = sources
                .get(source)?
                .generate(&namespace(instance, source)?, spec)
                .await?;
            if let Some(mirror) = mirror {
                // The same rows, in a database that answers for the files.
                sources
                    .get(mirror)?
                    .generate(&namespace(instance, mirror)?, spec)
                    .await?;
            }
            return Ok(format!(
                " ({:.1}s) {loaded} rows",
                started.elapsed().as_secs_f64()
            ));
        }
        Action::AssertObjects {
            source,
            prefix,
            contains,
            min,
            max,
            last_max_bytes,
            within,
        } => {
            let namespace = namespace(instance, source)?;
            let counts = |count: usize| count >= *min && max.is_none_or(|max| count <= max);
            // The last key in key order and its size, when a bound asks for it.
            let last_fits = |last: Option<&(String, u64)>| {
                last_max_bytes.is_none_or(|bound| last.is_some_and(|(_, size)| *size <= bound))
            };
            let deadline = Instant::now() + within.unwrap_or_default();
            let found = loop {
                let mut found = if last_max_bytes.is_some() {
                    sources.get(source)?.sizes(&namespace, prefix).await?
                } else {
                    let keys = sources.get(source)?.list(&namespace, prefix).await?;
                    keys.into_iter().map(|key| (key, 0)).collect()
                };
                if let Some(contains) = contains {
                    found.retain(|(key, _)| key.contains(contains.as_str()));
                }
                found.sort_unstable();
                if (counts(found.len()) && last_fits(found.last())) || Instant::now() >= deadline {
                    break found;
                }
                tokio::time::sleep(POLL).await;
            };
            let matching = contains
                .as_ref()
                .map_or_else(String::new, |contains| format!(" containing '{contains}'"));
            let wanted = match max {
                Some(max) if max == min => format!("exactly {min}"),
                Some(max) => format!("{min} to {max}"),
                None => format!("at least {min}"),
            };
            let keys: Vec<&str> = found.iter().map(|(key, _)| key.as_str()).collect();
            ensure!(
                counts(found.len()),
                "expected {wanted} objects under '{prefix}'{matching} in '{source}', found {}: {keys:?}",
                found.len()
            );
            if let Some(bound) = last_max_bytes {
                let Some((last, size)) = found.last() else {
                    bail!(
                        "expected the last object under '{prefix}'{matching} in '{source}' to be at most {bound} bytes, found no object"
                    );
                };
                ensure!(
                    *size <= *bound,
                    "expected the last object under '{prefix}'{matching} in '{source}' to be at most {bound} bytes, found '{last}' of {size} bytes"
                );
                return Ok(format!(" ({} objects, last {size} bytes)", found.len()));
            }
            return Ok(format!(" ({} objects)", found.len()));
        }
        Action::SampleObjects(s) => {
            let namespace = namespace(instance, &s.source)?;
            let mut objects = Vec::new();
            let mut bytes = Vec::new();
            let mut over = Vec::new();
            let end = Instant::now() + s.duration;
            loop {
                let next = Instant::now() + s.every;
                let mut found = sources.get(&s.source)?.sizes(&namespace, &s.prefix).await?;
                if let Some(contains) = &s.contains {
                    found.retain(|(key, _)| key.contains(contains.as_str()));
                }
                let (count, size) = (found.len(), found.iter().map(|(_, size)| size).sum::<u64>());
                if s.max_objects.is_some_and(|max| count > max)
                    || s.max_bytes.is_some_and(|max| size > max)
                {
                    over.push(format!(
                        "sample {}: {count} objects, {size} bytes",
                        objects.len()
                    ));
                }
                objects.push(count as u64);
                bytes.push(size);
                if next >= end {
                    break;
                }
                tokio::time::sleep_until(next.into()).await;
            }
            let series = format!("objects {objects:?}, bytes {bytes:?}");
            ensure!(
                over.is_empty(),
                "objects under '{}' in '{}' went over their bound ({}): {}; series: {series}",
                s.prefix,
                s.source,
                bound_text(s.max_objects, s.max_bytes),
                over.join(", ")
            );
            if let Err(trend) = flat_series(&objects).and_then(|()| flat_series(&bytes)) {
                bail!(
                    "objects under '{}' in '{}' trend upward: {trend}; series: {series}",
                    s.prefix,
                    s.source
                );
            }
            return Ok(format!(" {series}"));
        }
        Action::MarkMetrics(id) => {
            let text = instance.spiced.metrics().await?;
            instance.metric_marks.insert(id.clone(), text);
            if !instance.executors.is_empty() {
                let text = instance.spiced.cluster_metrics().await?;
                instance.metric_marks.insert(cluster_mark(id), text);
            }
        }
        Action::MarkFiles { id, matching } => {
            let mut marks = mark_files(&instance.spiced.dir)?;
            if !matching.is_empty() {
                marks.retain(|file, _| matching.iter().any(|pattern| pattern.is_match(file)));
            }
            ensure!(
                !marks.is_empty(),
                "`mark-files: {id}` found no file to record"
            );
            let shown = format!(" {} files", marks.len());
            instance.file_marks.insert(id.clone(), marks);
            return Ok(shown);
        }
        Action::WaitMetric(w) => {
            let shown = wait_metric(instance, w, sources).await?;
            return Ok(format!(
                " ({:.1}s) {shown}",
                started.elapsed().as_secs_f64()
            ));
        }
        Action::Slt(s) => {
            let shown = run_slt(script, instance, s, sources).await?;
            return Ok(format!(
                " ({:.1}s) {shown}",
                started.elapsed().as_secs_f64()
            ));
        }
        Action::AssertStatus(s) => {
            let shown = assert_status(instance, s).await?;
            return Ok(format!(
                " ({:.1}s) {shown}",
                started.elapsed().as_secs_f64()
            ));
        }
        Action::SpiceCli {
            args,
            input,
            output_contains,
            expect_error,
        } => {
            let shown = spice_cli(
                instance,
                tier,
                args,
                input.as_deref(),
                output_contains.as_deref(),
                *expect_error,
            )
            .await?;
            return Ok(format!(
                " ({:.1}s) {shown}",
                started.elapsed().as_secs_f64()
            ));
        }
        Action::Http(h) => {
            let shown = http_step(instance, h).await?;
            return Ok(format!(
                " ({:.1}s) {shown}",
                started.elapsed().as_secs_f64()
            ));
        }
        Action::Background(b) => start_background(instance, b, sources)?,
        Action::Tlp(t) => {
            let shown = tlp(instance, t, sources).await?;
            return Ok(format!(
                " ({:.1}s) {shown}",
                started.elapsed().as_secs_f64()
            ));
        }
        Action::RandomQueries(r) => {
            let shown = random_queries(instance, r, sources).await?;
            return Ok(format!(
                " ({:.1}s) {shown}",
                started.elapsed().as_secs_f64()
            ));
        }
        Action::Dbgen {
            scale,
            sources: into,
        } => {
            let mut rows = 0;
            for source in into {
                let namespace = namespace(instance, source)?;
                rows = crate::tpch::load(
                    sources.get(source)?,
                    &namespace,
                    &instance.cache_dir,
                    *scale,
                )
                .await?;
            }
            return Ok(format!(
                " ({:.1}s) {rows} rows per source",
                started.elapsed().as_secs_f64()
            ));
        }
        Action::SourceQuery {
            source,
            sql,
            expect,
            timing,
        } => {
            let shown = source_query(instance, sources, source, sql, expect, timing).await?;
            return Ok(format!(
                " ({:.1}s) {shown}",
                started.elapsed().as_secs_f64()
            ));
        }
        Action::AssertFiles {
            contains,
            lacks,
            lacks_dirs,
            unchanged_since,
        } => {
            let unchanged = unchanged_since
                .as_ref()
                .map(|id| {
                    instance.file_marks.get(id).with_context(|| {
                        format!("`unchanged-since: {id}` names no earlier `mark-files: {id}`")
                    })
                })
                .transpose()?;
            let shown = assert_files(&instance.spiced.dir, contains, lacks, lacks_dirs, unchanged)?;
            return Ok(format!(
                " ({:.1}s) {shown}",
                started.elapsed().as_secs_f64()
            ));
        }
        Action::WipeInstanceDir { keep } => {
            ensure!(
                !instance.spiced.is_running()
                    && !instance.executors.iter_mut().any(Spiced::is_running),
                "`wipe-instance-dir` deletes the files of a stopped instance, but spiced is running; put `stop: {{}}` or `kill-spiced: {{}}` before it"
            );
            let directories: Vec<&Path> = std::iter::once(instance.spiced.dir.as_path())
                .chain(instance.executors.iter().map(|e| e.dir.as_path()))
                .collect();
            let removed = wipe_instance_dir(&directories, keep)?;
            return Ok(format!(
                " ({:.1}s) removed {removed} entries",
                started.elapsed().as_secs_f64()
            ));
        }
        Action::StopBackground {
            id,
            allow,
            known,
            expect_samples,
            writer,
        } => {
            if let Some(outcome) = finish_http_background(instance, id).await {
                ensure!(
                    allow.is_empty()
                        && known.is_empty()
                        && expect_samples.is_none()
                        && writer.is_none(),
                    "`allow`, `known`, `expect-samples` and `writer` apply to a looping background, and '{id}' is an `http` request"
                );
                let shown = outcome?;
                return Ok(format!(
                    " ({:.1}s) {shown}",
                    started.elapsed().as_secs_f64()
                ));
            }
            let shown = stop_background(
                instance,
                id,
                allow,
                known,
                expect_samples.as_ref(),
                writer.as_deref(),
                sources,
            )
            .await?;
            return Ok(format!(
                " ({:.1}s) {shown}",
                started.elapsed().as_secs_f64()
            ));
        }
        Action::AssertLog(l) => {
            let shown = assert_log(instance, l).await?;
            return Ok(format!(
                " ({:.1}s) {shown}",
                started.elapsed().as_secs_f64()
            ));
        }
        Action::Load(_) => unreachable!("a load is run by run_instance_step"),
        Action::StartSource(_)
        | Action::StopSource(_)
        | Action::PauseSource(_)
        | Action::UnpauseSource(_)
        | Action::ProxyFault { .. }
        | Action::Sleep(_) => unreachable!("source steps run once, not per instance"),
    }
    Ok(format!(" ({:.1}s)", started.elapsed().as_secs_f64()))
}

/// A `times:` step's statement for each run, `${i}` in it the run's number,
/// from 1.
fn numbered_runs(instance: &Instance, sql: &str, times: usize) -> Result<Vec<String>> {
    // Through a marker, since `${i}` is not one of the instance's placeholders.
    const RUN: &str = "\u{0}i\u{0}";
    let sql = instance.sql(&sql.replace("${i}", RUN))?;
    Ok((1..=times)
        .map(|run| sql.replace(RUN, &run.to_string()))
        .collect())
}

/// A timed step's report, its samples kept for `--results`.
fn timed(instance: &mut Instance, started: Instant, samples: Vec<Duration>, noun: &str) -> String {
    let shown = format!(
        " ({:.1}s) {}",
        started.elapsed().as_secs_f64(),
        super::timing::summary(&samples, noun)
    );
    instance.samples = Some(samples.into());
    shown
}

/// The bounds of a `sample-objects` step, for its failure message.
fn bound_text(max_objects: Option<usize>, max_bytes: Option<u64>) -> String {
    match (max_objects, max_bytes) {
        (Some(objects), Some(bytes)) => format!("at most {objects} objects and {bytes} bytes"),
        (Some(objects), None) => format!("at most {objects} objects"),
        (None, Some(bytes)) => format!("at most {bytes} bytes"),
        (None, None) => "none".to_string(),
    }
}

/// Whether a sampled series does not trend upward: the peak of its last third
/// is at most a quarter (and at least one unit) above the peak of its middle
/// third. The first third is the run warming up and is not compared.
fn flat_series(samples: &[u64]) -> std::result::Result<(), String> {
    if samples.len() < 6 {
        return Err(format!("{} samples, fewer than six", samples.len()));
    }
    let third = samples.len() / 3;
    let peak = |part: &[u64]| part.iter().copied().max().unwrap_or(0);
    let middle = peak(&samples[third..2 * third]);
    let last = peak(&samples[2 * third..]);
    let allowed = middle.saturating_add((middle / 4).max(1));
    if last > allowed {
        return Err(format!(
            "the last third peaks at {last}, above {allowed} (its middle third's peak {middle} and a quarter more)"
        ));
    }
    Ok(())
}

/// An executor step's target as its label shows it.
fn target_label(t: &crate::script::ExecutorTarget) -> String {
    match &t.name {
        Some(name) => format!("{} as '{name}'", t.executor),
        None => t.executor.to_string(),
    }
}

/// Records the name a step's `as:` gives the executor it acted on.
fn name_executor(instance: &mut Instance, t: &crate::script::ExecutorTarget, n: usize) {
    if let Some(name) = &t.name {
        instance.named_executors.insert(name.clone(), n);
    }
}

/// The key of a mark's `/metrics?scope=cluster` scrape, taken beside the
/// plain one on an instance with executors.
pub(super) fn cluster_mark(id: &str) -> String {
    format!("{id}\u{0}cluster")
}

#[cfg(test)]
mod tests {
    use super::{flat_series, wipe_instance_dir};

    #[test]
    fn a_series_that_levels_off_is_flat_and_one_that_climbs_is_not() {
        // Warm-up growth in the first third does not count.
        assert_eq!(
            flat_series(&[10, 40, 90, 100, 95, 105, 100, 98, 110]),
            Ok(())
        );
        assert_eq!(
            flat_series(&[10, 20, 30, 40, 50, 60, 70, 80, 90]),
            Err(
                "the last third peaks at 90, above 75 (its middle third's peak 60 and a quarter more)"
                    .to_string()
            )
        );
        // A small series may grow by one.
        assert_eq!(flat_series(&[0, 0, 1, 1, 2, 2]), Ok(()));
        assert_eq!(
            flat_series(&[1, 2, 3, 4, 5]),
            Err("5 samples, fewer than six".to_string())
        );
    }

    #[test]
    fn wiping_keeps_the_harness_files_and_the_kept_paths() {
        let root = std::env::temp_dir().join(format!("spicescript-wipe-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        let executor = root.join("executor-0");
        for file in [
            "spicepod.yaml",
            "spiced.log",
            "spiced.pid",
            ".spice/data/t/part-0.vortex",
            "meta/cayenne.db",
            "s3:/bucket/state/x",
            "state/cayenne/v1/catalog/head",
            "executor-0/spiced.log",
            "executor-0/.spice/data/t/part-1.vortex",
        ] {
            let path = root.join(file);
            std::fs::create_dir_all(path.parent().expect("parent")).expect("mkdir");
            std::fs::write(&path, "x").expect("write");
        }
        let removed = wipe_instance_dir(&[&root, &executor], &["state".to_string()]).expect("wipe");
        let mut left = Vec::new();
        let mut pending = vec![root.clone()];
        while let Some(dir) = pending.pop() {
            for entry in std::fs::read_dir(&dir).expect("list") {
                let path = entry.expect("entry").path();
                if path.is_dir() {
                    pending.push(path);
                } else {
                    left.push(
                        path.strip_prefix(&root)
                            .expect("under root")
                            .to_string_lossy()
                            .into_owned(),
                    );
                }
            }
        }
        left.sort();
        assert_eq!(
            left,
            [
                "executor-0/spiced.log",
                "spiced.log",
                "spiced.pid",
                "spicepod.yaml",
                "state/cayenne/v1/catalog/head"
            ]
        );
        // `.spice`, `meta`, `s3:` and the executor's `.spice`.
        assert_eq!(removed, 4);
        std::fs::remove_dir_all(&root).expect("clean up");
    }
}
