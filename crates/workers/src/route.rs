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

//! What a route does, whatever its targets serve: the order in which the targets get a
//! request, their health and latency, the time limit for an answer, and the route's metrics.

use std::{
    future::Future,
    sync::{
        Mutex, MutexGuard, PoisonError,
        atomic::{AtomicUsize, Ordering},
    },
    time::{Duration, Instant},
};

use llms::progress::Progress;
use rand::{
    Rng,
    distr::{Distribution, weighted::WeightedIndex},
    rng,
};
use spicepod::component::route::{ModelRoute, RouteStrategy};

use crate::metrics::{self, Outcome};

/// How many requests in a row a target may fail before the route passes over it.
pub const FAILURES_BEFORE_PASSED_OVER: u32 = 3;

/// How long the route passes over a target that failed [`FAILURES_BEFORE_PASSED_OVER`]
/// requests in a row.
pub const PASSED_OVER_FOR: Duration = Duration::from_secs(30);

/// How long a `lowest_latency` route lets a target go without a request before the target gets
/// the next one, so the route sees a target that got faster.
pub const LATENCY_PROBE_EVERY: Duration = Duration::from_secs(10);

/// How far one answer moves a target's average time to first output.
const LATENCY_SMOOTHING: f64 = 0.3;

/// A route over the models `targets` names, in the order the Spicepod lists them.
pub(crate) struct Route {
    pub(crate) name: String,
    strategy: RouteStrategy,
    timeout: Option<Duration>,
    targets: Vec<Target>,
    /// The round robin turn: which target the next request starts with.
    turn: AtomicUsize,
}

struct Target {
    model: String,
    weight: u32,
    health: Health,
    latency: Latency,
}

/// A target's recent failures, so the route passes over a target that keeps failing.
#[derive(Default)]
struct Health(Mutex<HealthState>);

#[derive(Default)]
struct HealthState {
    failures_in_a_row: u32,
    passed_over_until: Option<Instant>,
}

impl Health {
    fn state(&self) -> MutexGuard<'_, HealthState> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn passed_over(&self, now: Instant) -> bool {
        self.state()
            .passed_over_until
            .is_some_and(|until| now < until)
    }

    fn succeeded(&self) {
        *self.state() = HealthState::default();
    }

    /// Records a failed request. Returns whether it is the failure that makes the route pass
    /// over the target.
    fn failed(&self, now: Instant) -> bool {
        let mut state = self.state();
        state.failures_in_a_row += 1;
        if state.failures_in_a_row < FAILURES_BEFORE_PASSED_OVER {
            return false;
        }
        state.failures_in_a_row = 0;
        state.passed_over_until = Some(now + PASSED_OVER_FOR);
        true
    }
}

/// A target's recent time to first output, for a `lowest_latency` route.
#[derive(Default)]
struct Latency(Mutex<LatencyState>);

#[derive(Default)]
struct LatencyState {
    /// The moving average of the target's time to first output, once it has answered.
    average: Option<Duration>,
    /// When the target last got a request.
    last_request: Option<Instant>,
}

impl LatencyState {
    fn due(&self, now: Instant) -> bool {
        self.last_request
            .is_none_or(|last| now.saturating_duration_since(last) >= LATENCY_PROBE_EVERY)
    }
}

impl Latency {
    fn state(&self) -> MutexGuard<'_, LatencyState> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn average(&self) -> Option<Duration> {
        self.state().average
    }

    fn last_request(&self) -> Option<Instant> {
        self.state().last_request
    }

    fn due(&self, now: Instant) -> bool {
        self.state().due(now)
    }

    /// Takes the next request for the target if it went [`LATENCY_PROBE_EVERY`] without one,
    /// so that requests at the same moment do not all go to it.
    fn claim_if_due(&self, now: Instant) -> bool {
        let mut state = self.state();
        let due = state.due(now);
        if due {
            state.last_request = Some(now);
        }
        due
    }

    fn requested(&self, now: Instant) {
        self.state().last_request = Some(now);
    }

    fn answered(&self, took: Duration) {
        let mut state = self.state();
        state.average = Some(match state.average {
            None => took,
            Some(average) => {
                average.mul_f64(1.0 - LATENCY_SMOOTHING) + took.mul_f64(LATENCY_SMOOTHING)
            }
        });
    }
}

/// Why a target did not answer a request.
#[derive(Debug)]
pub(crate) struct Failure {
    pub(crate) outcome: Outcome,
    pub(crate) reason: String,
    /// Whether the failure says something about the target, so that it counts toward passing
    /// over the target. A request the target refuses as invalid says something about the
    /// request: the next request can succeed.
    pub(crate) counts_against_target: bool,
}

impl Failure {
    /// The target failed, for a reason that says something about the target.
    pub(crate) fn error(reason: String) -> Self {
        Self {
            outcome: Outcome::Error,
            reason,
            counts_against_target: true,
        }
    }

    /// The target refused the request with a rate limit.
    pub(crate) fn rate_limited(reason: String) -> Self {
        Self {
            outcome: Outcome::RateLimited,
            reason,
            counts_against_target: true,
        }
    }

    /// The target refused the request as invalid.
    pub(crate) fn refused(reason: String) -> Self {
        Self {
            outcome: Outcome::Error,
            reason,
            counts_against_target: false,
        }
    }

    /// The target did not answer within `limit`: it `failed_to` do something in time, such as
    /// send its first output.
    fn timed_out(limit: Duration, failed_to: &str) -> Self {
        Self {
            outcome: Outcome::Timeout,
            reason: format!("{failed_to} within {}", humanize(limit)),
            counts_against_target: true,
        }
    }
}

/// Why a route did not answer a request.
#[derive(Debug)]
pub(crate) enum RouteError {
    /// None of the route's targets is loaded.
    NoLoadedTarget,
    /// Each target the route tried failed: its name, and why.
    AllFailed(Vec<(String, Failure)>),
}

impl RouteError {
    pub(crate) fn message(&self, route: &str) -> String {
        match self {
            Self::NoLoadedTarget => format!(
                "No model in model router '{route}' is loaded. Check logging for the reason each model did not load"
            ),
            Self::AllFailed(failures) => {
                let reasons = failures
                    .iter()
                    .map(|(model, failure)| format!("'{model}' {}", failure.reason))
                    .collect::<Vec<_>>()
                    .join("; ");
                format!("All models in model router '{route}' failed: {reasons}")
            }
        }
    }

    /// Whether every target the route tried refused the request with a rate limit.
    pub(crate) fn rate_limited(&self) -> bool {
        matches!(self, Self::AllFailed(failures)
            if !failures.is_empty()
                && failures.iter().all(|(_, failure)| failure.outcome == Outcome::RateLimited))
    }

    /// Whether every target the route tried refused the request as invalid, so the request is
    /// at fault and not the targets.
    pub(crate) fn refused(&self) -> bool {
        matches!(self, Self::AllFailed(failures)
            if !failures.is_empty()
                && failures.iter().all(|(_, failure)| !failure.counts_against_target))
    }
}

impl Route {
    /// The route `route` of the model `name`. The route's problems, such as a timeout that is
    /// not a duration, are checked before this; a timeout that does not parse is none.
    pub(crate) fn new(name: String, route: &ModelRoute) -> Self {
        Self {
            name,
            strategy: route.strategy,
            timeout: route.first_token_timeout().ok().flatten(),
            targets: route
                .targets
                .iter()
                .map(|target| Target {
                    model: target.model.clone(),
                    weight: target.weight(),
                    health: Health::default(),
                    latency: Latency::default(),
                })
                .collect(),
            turn: AtomicUsize::new(0),
        }
    }

    /// The names of the route's targets, in the order the Spicepod lists them.
    pub(crate) fn target_names(&self) -> impl Iterator<Item = &str> {
        self.targets.iter().map(|target| target.model.as_str())
    }

    /// The order in which the loaded targets get a request: the strategy's pick first. A target
    /// the route passes over after repeated failures gets the request only when every loaded
    /// target is passed over.
    fn attempt_order(&self, loaded: &[bool], now: Instant, rng: &mut impl Rng) -> Vec<usize> {
        let (healthy, passed_over): (Vec<usize>, Vec<usize>) = (0..self.targets.len())
            .filter(|&i| loaded[i])
            .partition(|&i| !self.targets[i].health.passed_over(now));
        let mut pool = if healthy.is_empty() {
            passed_over
        } else {
            healthy
        };
        match self.strategy {
            RouteStrategy::Fallback => pool,
            RouteStrategy::RoundRobin => {
                if !pool.is_empty() {
                    let start = self.turn.fetch_add(1, Ordering::Relaxed) % pool.len();
                    pool.rotate_left(start);
                }
                pool
            }
            RouteStrategy::Weighted => {
                let weights: Vec<u32> = pool.iter().map(|&i| self.targets[i].weight).collect();
                weighted_order(&pool, &weights, rng)
            }
            RouteStrategy::LowestLatency => self.latency_order(pool, now),
        }
    }

    /// `pool` from the fastest target to the slowest, by average time to first output, with the
    /// targets that have not answered yet last. The target that went longest without a request
    /// comes first instead, when that is [`LATENCY_PROBE_EVERY`] or longer.
    fn latency_order(&self, mut pool: Vec<usize>, now: Instant) -> Vec<usize> {
        // A stable sort, so targets with no average keep their list order.
        pool.sort_by_key(|&i| match self.targets[i].latency.average() {
            Some(average) => (false, average),
            None => (true, Duration::ZERO),
        });
        let stalest = pool
            .iter()
            .copied()
            .filter(|&i| self.targets[i].latency.due(now))
            .min_by_key(|&i| self.targets[i].latency.last_request());
        if let Some(stalest) = stalest
            && self.targets[stalest].latency.claim_if_due(now)
        {
            pool.retain(|&i| i != stalest);
            pool.insert(0, stalest);
        }
        pool
    }

    /// Sends a request to the targets in turn, with `attempt`, until one answers. `models` holds
    /// each target's model, in list order, or `None` for a target that is not loaded. A target
    /// that does not answer within the route's timeout `failed_to` do something in time, such as
    /// send its first output.
    pub(crate) async fn serve<M, T, F, Fut>(
        &self,
        mut models: Vec<Option<M>>,
        failed_to: &str,
        mut attempt: F,
    ) -> Result<T, RouteError>
    where
        F: FnMut(M) -> Fut,
        Fut: Future<Output = Result<T, Failure>>,
    {
        for (target, model) in self.targets.iter().zip(&models) {
            if model.is_none() {
                report_unloaded_target(&target.model);
            }
        }
        let loaded: Vec<bool> = models.iter().map(Option::is_some).collect();
        let order = self.attempt_order(&loaded, Instant::now(), &mut rng());
        for (i, target) in self.targets.iter().enumerate() {
            if !order.contains(&i) {
                metrics::record(&self.name, &target.model, Outcome::Skipped);
            }
        }
        if order.is_empty() {
            return Err(RouteError::NoLoadedTarget);
        }

        let mut failures = Vec::new();
        for i in order {
            let target = &self.targets[i];
            let Some(model) = models[i].take() else {
                continue;
            };
            tracing::info!(
                target: "task_history",
                progress = Progress::log().title(format!(
                    "Route '{}' sends the request to model '{}'", self.name, target.model
                )).to_jsonl(),
            );
            let started = Instant::now();
            target.latency.requested(started);
            let answer = match self.timeout {
                Some(limit) => tokio::time::timeout(limit, attempt(model))
                    .await
                    .unwrap_or_else(|_| Err(Failure::timed_out(limit, failed_to))),
                None => attempt(model).await,
            };
            match answer {
                Ok(answer) => {
                    let took = started.elapsed();
                    target.health.succeeded();
                    target.latency.answered(took);
                    metrics::record(&self.name, &target.model, Outcome::Ok);
                    metrics::record_first_token(&self.name, &target.model, took);
                    tracing::info!(target: "task_history", route_target = %target.model, "labels");
                    return Ok(answer);
                }
                Err(failure) => {
                    metrics::record(&self.name, &target.model, failure.outcome);
                    tracing::error!(
                        target: "task_history",
                        progress = Progress::error()
                            .title(format!("Error occured in model '{}'", target.model))
                            .content(failure.reason.clone())
                            .to_jsonl(),
                    );
                    if failure.counts_against_target && target.health.failed(Instant::now()) {
                        tracing::warn!(
                            "Route '{}' passes over model '{}' for {}: it failed {FAILURES_BEFORE_PASSED_OVER} requests in a row.",
                            self.name,
                            target.model,
                            humanize(PASSED_OVER_FOR),
                        );
                    }
                    failures.push((target.model.clone(), failure));
                }
            }
        }
        Err(RouteError::AllFailed(failures))
    }
}

/// `pool` in the order a weighted route tries it: one target drawn at random in proportion to
/// `weights` (the weight of each target of `pool`), then the others by weight, highest first.
/// When no target has a weight above zero, the order is by weight alone, which is list order.
fn weighted_order(pool: &[usize], weights: &[u32], rng: &mut impl Rng) -> Vec<usize> {
    let mut rest: Vec<(usize, u32)> = pool.iter().copied().zip(weights.iter().copied()).collect();
    // A stable sort, so targets of equal weight keep their list order.
    rest.sort_by_key(|&(_, weight)| std::cmp::Reverse(weight));
    let first = WeightedIndex::new(weights)
        .ok()
        .map(|dist| pool[dist.sample(rng)]);
    first
        .into_iter()
        .chain(
            rest.into_iter()
                .map(|(i, _)| i)
                .filter(|&i| Some(i) != first),
        )
        .collect()
}

/// A target that is not loaded is passed over: the next target gets the request.
fn report_unloaded_target(name: &str) {
    tracing::error!(
        target: "task_history",
        progress = Progress::error()
            .title(format!("Model '{name}' is not loaded, so the router passes over it"))
            .to_jsonl(),
    );
}

/// A duration as a Spicepod writes one, such as `20s` or `500ms`.
fn humanize(duration: Duration) -> String {
    let millis = duration.as_millis();
    if millis.is_multiple_of(1000) {
        format!("{}s", millis / 1000)
    } else {
        format!("{millis}ms")
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rand::{SeedableRng, rngs::StdRng};
    use spicepod::component::route::RouteTarget;

    fn route(strategy: RouteStrategy, targets: &[&str]) -> Route {
        Route::new(
            "chat".to_string(),
            &ModelRoute {
                strategy,
                timeout: None,
                targets: targets
                    .iter()
                    .map(|model| RouteTarget {
                        model: (*model).to_string(),
                        weight: None,
                    })
                    .collect(),
            },
        )
    }

    fn order(route: &Route, now: Instant) -> Vec<usize> {
        route.attempt_order(
            &vec![true; route.targets.len()],
            now,
            &mut StdRng::seed_from_u64(1),
        )
    }

    mod health {
        use super::*;

        #[test]
        fn a_passed_over_target_gets_requests_again_after_the_cooldown() {
            let health = Health::default();
            let now = Instant::now();
            assert!(!health.failed(now));
            assert!(!health.failed(now));
            assert!(health.failed(now), "the third failure in a row");
            assert!(health.passed_over(now));
            let just_before = PASSED_OVER_FOR
                .checked_sub(Duration::from_millis(1))
                .expect("the cooldown is longer than 1ms");
            assert!(health.passed_over(now + just_before));
            assert!(!health.passed_over(now + PASSED_OVER_FOR));
            // Back in the rotation with a clean count: one more failure does not pass it over.
            assert!(!health.failed(now + PASSED_OVER_FOR));
            assert!(!health.passed_over(now + PASSED_OVER_FOR));
        }

        #[test]
        fn an_answer_clears_the_count_of_failures() {
            let health = Health::default();
            let now = Instant::now();
            assert!(!health.failed(now));
            assert!(!health.failed(now));
            health.succeeded();
            assert!(!health.failed(now));
            assert!(!health.failed(now));
            assert!(!health.passed_over(now));
        }
    }

    mod weighted {
        use super::*;

        #[test]
        fn picks_follow_the_weights() {
            let weights = [1_u32, 2, 4];
            let pool = [0_usize, 1, 2];
            let total: u32 = weights.iter().sum();
            let draws = 70_000_u32;
            let mut rng = StdRng::seed_from_u64(17);
            let mut picks = [0_u32; 3];
            for _ in 0..draws {
                let order = weighted_order(&pool, &weights, &mut rng);
                assert_eq!(order.len(), pool.len(), "every target is in the order once");
                picks[order[0]] += 1;
            }
            for (i, weight) in weights.iter().enumerate() {
                let expected = f64::from(draws) * f64::from(*weight) / f64::from(total);
                let share = f64::from(picks[i]);
                assert!(
                    (share - expected).abs() < expected * 0.05,
                    "target {i}: {share} picks, expected about {expected}"
                );
            }
        }

        #[test]
        fn after_the_pick_the_others_follow_by_weight() {
            let mut rng = StdRng::seed_from_u64(3);
            for _ in 0..100 {
                let order = weighted_order(&[0, 1, 2, 3], &[5, 0, 9, 5], &mut rng);
                let mut by_weight = vec![2, 0, 3, 1];
                by_weight.retain(|i| *i != order[0]);
                assert_eq!(order[1..], by_weight[..], "pick {}", order[0]);
            }
        }

        #[test]
        fn with_no_weight_above_zero_the_order_is_the_list() {
            let order = weighted_order(&[4, 7], &[0, 0], &mut StdRng::seed_from_u64(1));
            assert_eq!(order, vec![4, 7]);
        }
    }

    mod lowest_latency {
        use super::*;

        #[test]
        fn the_fastest_target_gets_the_request_and_the_others_follow_by_speed() {
            let route = route(RouteStrategy::LowestLatency, &["a", "b", "c"]);
            let now = Instant::now();
            for (target, took) in route.targets.iter().zip([30, 10, 20]) {
                target.latency.requested(now);
                target.latency.answered(Duration::from_millis(took));
            }
            assert_eq!(order(&route, now), vec![1, 2, 0]);
        }

        #[test]
        fn each_target_with_no_request_yet_gets_one_in_list_order() {
            let route = route(RouteStrategy::LowestLatency, &["a", "b", "c"]);
            let now = Instant::now();
            assert_eq!(order(&route, now)[0], 0);
            assert_eq!(order(&route, now)[0], 1);
            assert_eq!(order(&route, now)[0], 2);
        }

        #[test]
        fn a_target_with_no_request_for_a_while_gets_the_next_one() {
            let route = route(RouteStrategy::LowestLatency, &["slow", "fast"]);
            let start = Instant::now();
            for (target, took) in route.targets.iter().zip([50, 5]) {
                target.latency.requested(start);
                target.latency.answered(Duration::from_millis(took));
            }
            let just_before = LATENCY_PROBE_EVERY
                .checked_sub(Duration::from_millis(1))
                .expect("the probe interval is longer than 1ms");
            route.targets[1].latency.requested(start + just_before);
            assert_eq!(order(&route, start + just_before), vec![1, 0]);

            let later = start + LATENCY_PROBE_EVERY;
            assert_eq!(
                order(&route, later),
                vec![0, 1],
                "slow is due for a request"
            );
            assert_eq!(
                order(&route, later),
                vec![1, 0],
                "a request at the same moment goes to the fastest again"
            );
        }

        #[test]
        fn the_average_follows_recent_answers() {
            let latency = Latency::default();
            latency.answered(Duration::from_millis(100));
            assert_eq!(latency.average(), Some(Duration::from_millis(100)));
            latency.answered(Duration::from_millis(200));
            let average = latency.average().expect("an average");
            assert!(
                average.abs_diff(Duration::from_millis(130)) < Duration::from_micros(1),
                "{average:?}"
            );
            for _ in 0..30 {
                latency.answered(Duration::from_millis(10));
            }
            let average = latency.average().expect("an average");
            assert!(average < Duration::from_millis(11), "{average:?}");
        }
    }

    #[test]
    fn a_route_error_names_each_target_and_why_it_failed() {
        let failures = RouteError::AllFailed(vec![
            ("local".to_string(), Failure::error("is down".to_string())),
            (
                "hosted".to_string(),
                Failure::timed_out(Duration::from_millis(1500), "sent no first output"),
            ),
        ]);
        assert_eq!(
            failures.message("chat"),
            "All models in model router 'chat' failed: 'local' is down; 'hosted' sent no first output within 1500ms"
        );
        assert!(!failures.rate_limited());
        assert!(
            RouteError::AllFailed(vec![(
                "a".to_string(),
                Failure::rate_limited("Rate limit reached".to_string())
            )])
            .rate_limited()
        );
        assert!(!RouteError::NoLoadedTarget.rate_limited());
        assert!(!RouteError::AllFailed(Vec::new()).rate_limited());
    }
}
