/*
Copyright 2024-2025 The Spice.ai OSS Authors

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

use std::{
    collections::{BTreeMap, HashMap},
    sync::Arc,
    time::{Duration, Instant, SystemTime},
};

use crate::{
    metrics::{
        DatasetMetrics, MetricCollector, NoExtendedMetrics, QueryMetric, QueryStatus,
        ThroughputMetrics, system_time_to_unix_epoch_ms,
    },
    queries::{ParameterRows, Query, QueryOverrides, QuerySet},
    telemetry::streaming::QueryMetricEvent,
};
use anyhow::Result;
use arrow::array::RecordBatch;
use futures::future::join_all;
use indicatif::{MultiProgress, ProgressBar};
use tokio::sync::mpsc;
use tokio::task::JoinHandle;

use super::{SpiceTest, TestCompleted, TestNotStarted, TestState};
mod worker;
pub(crate) use worker::{SpiceTestQueryWorker, SpiceTestQueryWorkerResult};

#[derive(Debug, Clone, Copy)]
pub enum EndCondition {
    Duration(Duration),
    QuerySetCompleted(usize),
    Unlimited,
}

impl Default for EndCondition {
    fn default() -> Self {
        EndCondition::QuerySetCompleted(1)
    }
}

impl EndCondition {
    #[must_use]
    pub fn is_met(&self, start: &Instant, query_set_count: usize) -> bool {
        match self {
            EndCondition::Duration(duration) => start.elapsed() >= *duration,
            EndCondition::QuerySetCompleted(count) => query_set_count >= *count,
            EndCondition::Unlimited => false,
        }
    }
}

pub struct NotStarted {
    query_set: Vec<Query>,
    end_condition: EndCondition,
    query_count: usize,
    parallel_count: usize,
    validate: bool,
    scale_factor: f64,
    query_executor: Option<Box<dyn crate::execution::QueryExecutor>>,
    query_executors: Vec<Box<dyn crate::execution::QueryExecutor>>,
    validation_data: Option<HashMap<Arc<str>, Vec<RecordBatch>>>,
    reference_schema: Option<String>,
    streaming_metrics_sender: Option<mpsc::Sender<QueryMetricEvent>>,
    query_duration_threshold: Option<Duration>,
    /// Fleet-wide target query issue rate. `0.0` (the default) runs closed-loop.
    target_qps: f64,
    query_set_type: Option<QuerySet>,
    query_overrides: Option<QueryOverrides>,
}

impl Default for NotStarted {
    fn default() -> Self {
        Self {
            query_set: Vec::new(),
            end_condition: EndCondition::default(),
            query_count: 0,
            parallel_count: 0,
            validate: false,
            scale_factor: 1.0,
            query_executor: None,
            query_executors: Vec::new(),
            validation_data: None,
            reference_schema: None,
            streaming_metrics_sender: None,
            query_duration_threshold: None,
            // 0.0 = closed-loop, the historical behaviour.
            target_qps: 0.0,
            query_set_type: None,
            query_overrides: None,
        }
    }
}

impl NotStarted {
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    #[must_use]
    pub fn with_query_executor(
        mut self,
        executor: Box<dyn crate::execution::QueryExecutor>,
    ) -> Self {
        self.query_executor = Some(executor);
        self
    }

    /// Provide one executor per worker so each concurrent client drives its own
    /// connection, instead of every worker multiplexing over clones of the
    /// single [`with_query_executor`] executor (which share one Flight
    /// channel). Workers are assigned executors round-robin when
    /// `parallel_count` exceeds the number provided. Takes precedence over
    /// [`with_query_executor`] for worker assignment when non-empty.
    ///
    /// [`with_query_executor`]: Self::with_query_executor
    #[must_use]
    pub fn with_query_executors(
        mut self,
        executors: Vec<Box<dyn crate::execution::QueryExecutor>>,
    ) -> Self {
        self.query_executors = executors;
        self
    }

    #[must_use]
    pub fn with_parallel_count(mut self, parallel_count: usize) -> Self {
        self.parallel_count = parallel_count;
        self
    }

    #[must_use]
    pub fn with_query_set(mut self, query_set: Vec<Query>) -> Self {
        self.query_count = query_set.len();
        self.query_set = query_set;
        self
    }

    #[must_use]
    pub fn with_end_condition(mut self, end_condition: EndCondition) -> Self {
        self.end_condition = end_condition;
        self
    }

    #[must_use]
    pub fn with_validate(mut self, validate: bool) -> Self {
        self.validate = validate;
        self
    }

    /// Pin the aggregate query issue rate, so two builds under comparison do
    /// identical work and the difference lands in latency rather than in
    /// throughput. `0.0` keeps the closed-loop behaviour.
    #[must_use]
    pub fn with_target_qps(mut self, target_qps: f64) -> Self {
        self.target_qps = target_qps;
        self
    }

    #[must_use]
    pub fn with_scale_factor(mut self, scale_factor: f64) -> Self {
        self.scale_factor = scale_factor;
        self
    }

    #[must_use]
    pub fn with_validation_data(
        mut self,
        validation_data: HashMap<Arc<str>, Vec<RecordBatch>>,
    ) -> Self {
        self.validation_data = Some(validation_data);
        self
    }

    #[must_use]
    pub fn with_reference_schema(mut self, reference_schema: Option<String>) -> Self {
        self.reference_schema = reference_schema;
        self
    }

    #[must_use]
    pub fn with_streaming_metrics(mut self, sender: mpsc::Sender<QueryMetricEvent>) -> Self {
        self.streaming_metrics_sender = Some(sender);
        self
    }

    #[must_use]
    pub fn with_query_duration_threshold(mut self, threshold: Option<Duration>) -> Self {
        self.query_duration_threshold = threshold;
        self
    }

    /// Set the query set type (e.g., Tpch, Tpcds, Clickbench).
    #[must_use]
    pub fn with_query_set_type(mut self, query_set_type: QuerySet) -> Self {
        self.query_set_type = Some(query_set_type);
        self
    }

    /// Set query overrides for the query set.
    #[must_use]
    pub fn with_query_overrides(mut self, query_overrides: Option<QueryOverrides>) -> Self {
        self.query_overrides = query_overrides;
        self
    }
}

pub type SpiceTestQueryWorkers = Vec<JoinHandle<Result<SpiceTestQueryWorkerResult>>>;

pub struct Running {
    start_time: Instant,
    query_workers: SpiceTestQueryWorkers,
    progress_bar: Option<MultiProgress>,
    query_count: usize,
    parallel_count: usize,
    end_condition: EndCondition,
    shutdown_token: tokio_util::sync::CancellationToken,
}
pub struct Completed {
    pub(crate) query_durations: BTreeMap<Arc<str>, Vec<Duration>>,
    pub(crate) query_iteration_durations: BTreeMap<Arc<str>, (SystemTime, SystemTime)>,
    pub(crate) row_counts: BTreeMap<Arc<str>, Vec<usize>>,
    pub(crate) query_statuses: BTreeMap<Arc<str>, QueryStatus>,
    pub(crate) test_duration: Duration,
    pub(crate) end_time: SystemTime,
    pub(crate) query_count: usize,
    pub(crate) parallel_count: usize,
    pub(crate) end_condition: EndCondition,
}

impl TestState for NotStarted {}
impl TestState for Running {}
impl TestState for Completed {}
impl TestNotStarted for NotStarted {}
impl TestCompleted for Completed {
    fn end_time(&self) -> SystemTime {
        self.end_time
    }
}

impl SpiceTest<NotStarted> {
    fn get_new_progress_bar(&self) -> ProgressBar {
        match self.state.end_condition {
            EndCondition::Duration(duration) => {
                // refresh the progress bar every 10 seconds, or every 1/1000th of the duration
                // for an 8 hour test, this would be every ~28 seconds
                ProgressBar::new((duration.as_secs() / self.state.query_set.len() as u64) * 2)
                // this isn't 100% representative of the progress bar count, but it's close enough (2s per query)
            }
            EndCondition::QuerySetCompleted(count) => {
                ProgressBar::new((self.state.query_set.len() * count) as u64)
            }
            EndCondition::Unlimited => {
                // For unlimited tests, use a spinner-style progress bar
                ProgressBar::new_spinner()
            }
        }
    }

    pub fn start(mut self) -> Result<SpiceTest<Running>> {
        if self.state.query_set.is_empty() {
            return Err(anyhow::anyhow!("Query set is empty"));
        }

        if let Some(template) = self
            .state
            .query_set
            .iter()
            .find(|query| matches!(query.parameter_rows, ParameterRows::Unexpanded(_)))
        {
            return Err(anyhow::anyhow!(
                "Scenario query '{}' uses `parameters_from`, which this test does not support. \
                `testoperator run bench` supports it.",
                template.name
            ));
        }

        if self.state.parallel_count == 0 {
            return Err(anyhow::anyhow!("Parallel count must be greater than 0"));
        }

        // Ensure an executor is configured. Per-worker executors (when
        // provided) win for worker assignment; the shared executor remains the
        // fallback so existing callers are unaffected.
        let shared_executor = self.state.query_executor.take();
        let per_worker_executors = std::mem::take(&mut self.state.query_executors);
        if shared_executor.is_none() && per_worker_executors.is_empty() {
            return Err(anyhow::anyhow!("Query executor not configured"));
        }

        let multi = if self.use_progress_bars {
            Some(MultiProgress::new())
        } else {
            None
        };

        let shutdown_token = tokio_util::sync::CancellationToken::new();

        let row_count_validation_skip_queries: Vec<String> =
            self.state.query_set_type.as_ref().map_or_default(|qs| {
                qs.get_row_count_validation_skip_queries(
                    self.state.query_overrides,
                    self.state.scale_factor,
                )
                .into_iter()
                .map(String::from)
                .collect()
            });

        // ONE pacer shared by every worker: the target is a fleet-wide issue
        // rate, not a per-worker one.
        let pacer = crate::spicetest::pacer::QueryPacer::new(self.state.target_qps);

        let mut query_workers = Vec::new();
        for id in 0..self.state.parallel_count {
            let worker_executor = if per_worker_executors.is_empty() {
                shared_executor
                    .clone()
                    .ok_or_else(|| anyhow::anyhow!("Query executor not configured"))?
            } else {
                per_worker_executors[id % per_worker_executors.len()].clone()
            };
            let mut worker = SpiceTestQueryWorker::new(
                id,
                self.state.query_set.clone(),
                self.state.end_condition,
                self.name.clone(),
                worker_executor,
            )
            .with_explain_plan_snapshot(self.explain_plan_snapshot)
            .with_results_snapshot(self.results_snapshot_predicate)
            .with_validate(self.state.validate)
            .with_scale_factor(self.state.scale_factor)
            .with_shutdown_token(shutdown_token.clone())
            .with_skip_row_count_validation(row_count_validation_skip_queries.clone())
            .with_validate_row_count(self.validate_row_count)
            .with_pacer(pacer.clone());

            if let Some(multi) = &multi {
                worker = worker.with_progress_bar(multi.add(self.get_new_progress_bar()));
            }

            if let Some(validation_data) = &self.state.validation_data {
                worker = worker.with_validation_data(validation_data.clone());
            }

            if let Some(reference_schema) = &self.state.reference_schema {
                worker = worker.with_reference_schema(Some(reference_schema.clone()));
            }

            if let Some(sender) = &self.state.streaming_metrics_sender {
                worker = worker.with_streaming_metrics(sender.clone());
            }

            if let Some(threshold) = self.state.query_duration_threshold {
                worker = worker.with_query_duration_threshold(threshold);
            }

            query_workers.push(worker.start());
        }

        Ok(SpiceTest {
            name: self.name,
            spiced_instance: self.spiced_instance,
            start_time: self.start_time,
            use_progress_bars: self.use_progress_bars,
            api_key: self.api_key,
            explain_plan_snapshot: self.explain_plan_snapshot,
            results_snapshot_predicate: self.results_snapshot_predicate,
            validate_row_count: self.validate_row_count,
            state: Running {
                start_time: Instant::now(),
                query_workers,
                progress_bar: multi,
                query_count: self.state.query_count,
                parallel_count: self.state.parallel_count,
                end_condition: self.state.end_condition,
                shutdown_token,
            },
        })
    }
}

impl SpiceTest<Running> {
    #[must_use]
    pub fn cancellation_token(&self) -> tokio_util::sync::CancellationToken {
        self.state.shutdown_token.clone()
    }

    pub fn cancel(&self) {
        self.state.shutdown_token.cancel();
    }

    pub async fn wait(self) -> Result<SpiceTest<Completed>> {
        let mut query_durations = BTreeMap::new();
        let mut query_iteration_durations = BTreeMap::new();
        let mut row_counts = BTreeMap::new();
        let mut query_statuses = BTreeMap::new();
        for worker_result in join_all(self.state.query_workers).await {
            let worker_result = worker_result??;
            if worker_result.connection_failed {
                return Err(anyhow::anyhow!(
                    "Test failed - a connection failed during the test"
                ));
            }

            for (query, duration) in worker_result.query_durations {
                query_durations
                    .entry(query)
                    .or_insert_with(Vec::new)
                    .extend(duration);
            }

            for (query, iteration_durations) in worker_result.query_iteration_durations {
                query_iteration_durations
                    .entry(query)
                    .or_insert_with(|| iteration_durations);
            }

            for (query, query_row_counts) in worker_result.row_counts {
                row_counts
                    .entry(query)
                    .or_insert_with(Vec::new)
                    .extend(query_row_counts);
            }

            for (query, worker_status) in worker_result.query_statuses {
                query_statuses
                    .entry(query)
                    .and_modify(|existing_status| {
                        // If the worker reports failure, update the status to Failed
                        if matches!(existing_status, QueryStatus::Failed(_)) {
                            return; // don't update any existing status message
                        }

                        if matches!(worker_status, QueryStatus::Failed(_)) {
                            *existing_status = worker_status.clone();
                        }
                    })
                    .or_insert(worker_status);
            }
        }

        if let Some(multi) = self.state.progress_bar {
            multi.clear()?;
        }

        Ok(SpiceTest {
            name: self.name,
            spiced_instance: self.spiced_instance,
            start_time: self.start_time,
            use_progress_bars: self.use_progress_bars,
            api_key: self.api_key,
            explain_plan_snapshot: self.explain_plan_snapshot,
            results_snapshot_predicate: self.results_snapshot_predicate,
            validate_row_count: self.validate_row_count,
            state: Completed {
                query_durations,
                query_iteration_durations,
                row_counts,
                query_statuses,
                test_duration: self.state.start_time.elapsed(),
                end_time: SystemTime::now(),
                query_count: self.state.query_count,
                parallel_count: self.state.parallel_count,
                end_condition: self.state.end_condition,
            },
        })
    }
}

impl SpiceTest<Completed> {
    #[must_use]
    pub fn get_query_durations(&self) -> &BTreeMap<Arc<str>, Vec<Duration>> {
        &self.state.query_durations
    }

    /// Returns the start and end time of for all consecutive query iterations of the same query in a set.
    ///
    /// Only valid when the `EndCondition` is `QuerySetCompleted`.
    #[must_use]
    pub fn get_query_iteration_durations(&self) -> &BTreeMap<Arc<str>, (SystemTime, SystemTime)> {
        &self.state.query_iteration_durations
    }

    #[must_use]
    pub fn get_cumulative_query_duration(&self) -> Duration {
        self.state.query_durations.values().flatten().copied().sum()
    }

    #[must_use]
    pub fn get_test_duration(&self) -> Duration {
        self.state.test_duration
    }

    pub fn get_throughput_metric(&self, scale: f64) -> Result<f64> {
        // metric = (Parallel Query Count * Test Suite Query Count * 3600) / Cs * Scale
        // Computed in f64: a u32 intermediate overflows once parallel_count
        // reaches ~12k on a 99-query set (connection-pool simulations run tens
        // of thousands of clients), while every realistic factor here stays
        // well inside f64's 2^53 exact-integer range.
        #[expect(clippy::cast_precision_loss)]
        let lhs = (self.state.parallel_count as f64) * (self.state.query_count as f64) * 3600.0;

        // because we perform query sets one after the other, we're not 100% like the original TPCH QpH metric because it expects to only run once
        // apply a modifier based on the query set count
        // e.g. query set count of 5, means our calculated QpH needs to be times 5 because we ran 5 query sets
        // this adjusts for a longer test duration as a result of running multiple query sets, which would otherwise reduce the QpH
        let end_condition_modifier = match self.state.end_condition {
            EndCondition::Duration(_) => {
                return Err(anyhow::anyhow!(
                    "Throughput metric calculation for duration-based tests is not supported. Use a QuerySetCompleted test instead."
                ));
            }
            EndCondition::Unlimited => {
                return Err(anyhow::anyhow!(
                    "Throughput metric calculation is not supported for unlimited tests."
                ));
            }
            EndCondition::QuerySetCompleted(count) => f64::from(u32::try_from(count)?),
        };

        Ok((lhs / self.state.test_duration.as_secs_f64()) * scale * end_condition_modifier)
    }

    /// Validates that row counts are consistent across queries
    /// Each query should return the same number of rows
    pub fn validate_returned_row_counts(&self) -> Result<BTreeMap<Arc<str>, usize>> {
        // validate that row counts are consistent across queries - each query should return the same number of rows
        let mut returned_row_counts = BTreeMap::new();
        for (query, counts) in &self.state.row_counts {
            let first = counts
                .first()
                .ok_or_else(|| anyhow::anyhow!("No row counts found for query {query}"))?;
            if !counts.iter().all(|count| count == first) {
                return Err(anyhow::anyhow!(
                    "Row counts for query {query} are inconsistent"
                ));
            }

            returned_row_counts.insert(Arc::clone(query), *first);
        }

        Ok(returned_row_counts)
    }

    /// Returns true if every query status is passed. Returns false if any query status is failed.
    #[must_use]
    pub fn succeeded(&self) -> bool {
        self.state
            .query_statuses
            .values()
            .all(|status| status == &QueryStatus::Passed)
    }

    /// Each failed query with a reason it failed, as `<query>: <reason>`, sorted by query name.
    #[must_use]
    pub fn failed_queries(&self) -> Vec<String> {
        self.state
            .query_statuses
            .iter()
            .filter_map(|(query, status)| match status {
                QueryStatus::Passed => None,
                QueryStatus::Failed(Some(reason)) => Some(format!("{query}: {reason}")),
                QueryStatus::Failed(None) => {
                    Some(format!("{query}: failed with an undetermined error"))
                }
            })
            .collect()
    }
}

impl std::fmt::Display for SpiceTest<Completed> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "SpiceTest: {} - Cumulative query duration: {} seconds, Test duration: {} seconds",
            self.name,
            self.get_cumulative_query_duration().as_secs_f32(),
            self.get_test_duration().as_secs_f32()
        )
    }
}

impl MetricCollector<DatasetMetrics, NoExtendedMetrics> for SpiceTest<Completed> {
    fn start_time(&self) -> SystemTime {
        self.start_time
    }

    fn end_time(&self) -> SystemTime {
        self.state.end_time
    }

    fn name(&self) -> String {
        self.name.clone()
    }

    fn spiced_version(&self) -> Result<&str> {
        let spiced_instance = self.spiced_instance.as_ref().ok_or(
            anyhow::anyhow!(
                "Spiced instance is not available. SpiceTest must be started before metrics can be collected."
            ))?;

        Ok(spiced_instance.version())
    }

    fn metrics(&self) -> Result<Vec<QueryMetric<DatasetMetrics>>> {
        self.get_query_durations()
            .iter()
            .map(|(query, durations)| {
                let query_iteration_durations = self.state.query_iteration_durations.get(query);
                let query_start_time =
                    query_iteration_durations.map_or(self.start_time, |(start, _)| *start);
                let query_end_time =
                    query_iteration_durations.map_or(self.state.end_time, |(_, end)| *end);
                let query_status = self
                    .state
                    .query_statuses
                    .get(query)
                    .unwrap_or(&QueryStatus::Failed(None))
                    .to_owned();

                let metric = QueryMetric::new_from_durations(
                    Arc::clone(query),
                    durations,
                    query_status,
                    system_time_to_unix_epoch_ms(query_start_time)?,
                    system_time_to_unix_epoch_ms(query_end_time)?,
                );

                metric.map(|metric| {
                    metric.with_extended_metrics(DatasetMetrics::new(self.name.clone()))
                })
            })
            .collect::<Result<Vec<_>>>()
    }
}

impl MetricCollector<NoExtendedMetrics, ThroughputMetrics> for SpiceTest<Completed> {
    fn start_time(&self) -> SystemTime {
        self.start_time
    }

    fn end_time(&self) -> SystemTime {
        self.state.end_time
    }

    fn name(&self) -> String {
        self.name.clone()
    }

    fn spiced_version(&self) -> Result<&str> {
        let spiced_instance = self.spiced_instance.as_ref().ok_or(
            anyhow::anyhow!(
                "Spiced instance is not available. SpiceTest must be started before metrics can be collected."
            ))?;

        Ok(spiced_instance.version())
    }

    fn metrics(&self) -> Result<Vec<QueryMetric<NoExtendedMetrics>>> {
        self.get_query_durations()
            .iter()
            .map(|(query, durations)| {
                let query_iteration_durations = self.state.query_iteration_durations.get(query);
                let query_start_time =
                    query_iteration_durations.map_or(self.start_time, |(start, _)| *start);
                let query_end_time =
                    query_iteration_durations.map_or(self.state.end_time, |(_, end)| *end);
                let query_status = self
                    .state
                    .query_statuses
                    .get(query)
                    .unwrap_or(&QueryStatus::Failed(None))
                    .to_owned();

                QueryMetric::new_from_durations(
                    Arc::clone(query),
                    durations,
                    query_status,
                    system_time_to_unix_epoch_ms(query_start_time)?,
                    system_time_to_unix_epoch_ms(query_end_time)?,
                )
            })
            .collect::<Result<Vec<_>>>()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn completed(
        query_count: usize,
        parallel_count: usize,
        query_statuses: BTreeMap<Arc<str>, QueryStatus>,
    ) -> SpiceTest<Completed> {
        SpiceTest {
            name: "completed".to_string(),
            spiced_instance: None,
            start_time: SystemTime::now(),
            use_progress_bars: false,
            api_key: None,
            explain_plan_snapshot: false,
            results_snapshot_predicate: None,
            validate_row_count: true,
            state: Completed {
                query_durations: BTreeMap::new(),
                query_iteration_durations: BTreeMap::new(),
                row_counts: BTreeMap::new(),
                query_statuses,
                test_duration: Duration::from_hours(1),
                end_time: SystemTime::now(),
                query_count,
                parallel_count,
                end_condition: EndCondition::QuerySetCompleted(1),
            },
        }
    }

    #[test]
    fn failed_queries_names_every_failure_and_no_passing_query() {
        let test = completed(
            3,
            1,
            BTreeMap::from([
                (
                    "q9".into(),
                    QueryStatus::Failed(Some("out of memory".into())),
                ),
                ("q1".into(), QueryStatus::Passed),
                ("q2".into(), QueryStatus::Failed(None)),
            ]),
        );
        assert_eq!(
            test.failed_queries(),
            ["q2: failed with an undetermined error", "q9: out of memory"]
        );

        let passing = completed(1, 1, BTreeMap::from([("q1".into(), QueryStatus::Passed)]));
        assert_eq!(passing.failed_queries(), Vec::<String>::new());
    }

    #[test]
    fn throughput_metric_survives_pool_scale_client_counts() {
        // 12,800 clients x 99 queries x 3600 exceeds u32::MAX; the metric must
        // compute rather than error for connection-pool-scale runs.
        let test = completed(99, 12_800, BTreeMap::new());
        let metric = test
            .get_throughput_metric(1.0)
            .expect("metric computes at pool scale");
        // 12,800 * 99 * 3600 / 3600s * scale 1 * set count 1
        assert!((metric - 1_267_200.0).abs() < f64::EPSILON);
    }
}
