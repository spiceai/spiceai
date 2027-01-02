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

//! `run bench --cold`: each timed query runs on a newly started `spiced`, so it
//! pays for every read that a cache would otherwise save, as in searchbench's
//! Hippodrome protocol (restart and cache drop before each query, median of
//! the rounds). Each start has a new temporary directory, so nothing that
//! `spiced` keeps on local disk survives into the next query.

use std::{num::NonZeroUsize, sync::Arc, time::Duration};

use test_framework::{
    anyhow::{self, Context as _},
    app::App,
    queries::{Query, scenario::expand_parameter_rows},
    spiced::SpicedInstance,
};

use super::super::{RowCounts, create_query_executor, prepare_dataset_app, start_request_from_app};
use crate::args::{DatasetTestArgs, Runs};

/// One query's timings, one per round that it completed.
struct QueryTimings {
    name: Arc<str>,
    durations: Vec<Duration>,
    error: Option<String>,
}

impl QueryTimings {
    fn median_ms(&self) -> Option<f64> {
        let mut ms: Vec<f64> = self
            .durations
            .iter()
            .map(|d| d.as_secs_f64() * 1000.0)
            .collect();
        ms.sort_by(f64::total_cmp);
        let n = ms.len();
        match n {
            0 => None,
            _ if n % 2 == 1 => Some(ms[n / 2]),
            _ => Some(f64::midpoint(ms[n / 2 - 1], ms[n / 2])),
        }
    }
}

pub(crate) async fn run(args: &DatasetTestArgs, runs: Runs) -> anyhow::Result<RowCounts> {
    let Runs::Iterations(rounds) = runs else {
        anyhow::bail!("`--cold` counts rounds with `--iterations`, not `--duration`");
    };
    let app = prepare_dataset_app(args).await?;

    // The first start loads the data when the state location is empty, and
    // expands `parameters_from` templates. It is not timed.
    let mut instance = start(args, &app).await?;
    let queries = load_queries(args, &instance).await;
    instance.stop()?;
    let queries = queries?;

    let mut timings: Vec<QueryTimings> = queries
        .iter()
        .map(|q| QueryTimings {
            name: Arc::clone(&q.name),
            durations: Vec::new(),
            error: None,
        })
        .collect();
    let mut row_counts = RowCounts::new();
    for round in 1..=rounds.get() {
        for (query, timing) in queries.iter().zip(&mut timings) {
            match run_once(args, &app, query).await {
                Ok((duration, rows)) => {
                    println!(
                        "round {round}/{rounds} {}: {:.1} ms, {rows} rows",
                        query.name,
                        duration.as_secs_f64() * 1000.0
                    );
                    timing.durations.push(duration);
                    row_counts.insert(Arc::clone(&query.name), rows);
                }
                Err(e) => {
                    println!("round {round}/{rounds} {}: failed: {e:#}", query.name);
                    timing.error = Some(format!("{e:#}"));
                }
            }
        }
    }
    report(&timings, rounds);
    let failed: Vec<&str> = timings
        .iter()
        .filter(|t| t.error.is_some())
        .map(|t| &*t.name)
        .collect();
    anyhow::ensure!(failed.is_empty(), "queries failed: {}", failed.join(", "));
    Ok(row_counts)
}

async fn start(args: &DatasetTestArgs, app: &App) -> anyhow::Result<SpicedInstance> {
    let request = start_request_from_app(&args.common, app.clone()).await?;
    let mut instance = SpicedInstance::start(request).await?;
    if let Err(e) = instance
        .wait_for_ready(Duration::from_secs(args.common.ready_wait))
        .await
    {
        let _ = instance.stop();
        return Err(e);
    }
    Ok(instance)
}

async fn load_queries(
    args: &DatasetTestArgs,
    instance: &SpicedInstance,
) -> anyhow::Result<Vec<Query>> {
    let overrides = args
        .query_overrides
        .clone()
        .map(test_framework::queries::QueryOverrides::from);
    let queries = args
        .load_query_set()?
        .get_queries(overrides, None, None, args.scale_factor)
        .await?;
    let client = Arc::new(instance.spice_client(None, true).await?);
    expand_parameter_rows(queries, &client).await
}

/// Starts `spiced`, times `query` once, and stops `spiced`. Only the query is timed.
async fn run_once(
    args: &DatasetTestArgs,
    app: &App,
    query: &Query,
) -> anyhow::Result<(Duration, usize)> {
    let mut instance = start(args, app).await?;
    let result = async {
        let executor = create_query_executor(args, &instance).await?;
        executor.execute(query, false).await
    }
    .await;
    instance.stop().context("Failed to stop spiced")?;
    let result = result?;
    Ok((result.duration, result.row_count))
}

fn report(timings: &[QueryTimings], rounds: NonZeroUsize) {
    println!("\ncold run, {rounds} round(s), one newly started spiced per query");
    println!("{:<24} {:>12}  rounds (ms)", "query", "median (ms)");
    let mut medians = Vec::new();
    for timing in timings {
        let rounds: Vec<String> = timing
            .durations
            .iter()
            .map(|d| format!("{:.1}", d.as_secs_f64() * 1000.0))
            .collect();
        let median = timing.median_ms();
        println!(
            "{:<24} {:>12}  {}{}",
            timing.name,
            median.map_or_else(|| "-".to_string(), |m| format!("{m:.1}")),
            rounds.join(" "),
            if timing.error.is_some() {
                " (failed)"
            } else {
                ""
            }
        );
        medians.extend(median);
    }
    if let Some(geomean) = geometric_mean(&medians) {
        println!(
            "geomean of {} medians: {geomean:.1} ms; sum: {:.1} ms",
            medians.len(),
            medians.iter().sum::<f64>()
        );
    }
}

/// Values under 1 ms count as 1 ms, so a near-zero median cannot dominate.
fn geometric_mean(values: &[f64]) -> Option<f64> {
    if values.is_empty() {
        return None;
    }
    #[expect(clippy::cast_precision_loss)]
    let n = values.len() as f64;
    Some((values.iter().map(|v| v.max(1.0).ln()).sum::<f64>() / n).exp())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn timings(ms: &[u64]) -> QueryTimings {
        QueryTimings {
            name: "q".into(),
            durations: ms.iter().map(|m| Duration::from_millis(*m)).collect(),
            error: None,
        }
    }

    #[test]
    fn median_of_odd_and_even_rounds() {
        assert_eq!(timings(&[30, 10, 20]).median_ms(), Some(20.0));
        assert_eq!(timings(&[40, 10, 20, 30]).median_ms(), Some(25.0));
        assert_eq!(timings(&[]).median_ms(), None);
    }

    #[test]
    fn geometric_mean_floors_at_one_ms() {
        let g = geometric_mean(&[0.1, 100.0]).expect("non-empty");
        assert!((g - 10.0).abs() < 1e-9, "{g}");
        assert_eq!(geometric_mean(&[]), None);
    }
}
