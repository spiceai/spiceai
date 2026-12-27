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

//! Runs a script: once per matrix combination, on every *instance* — a
//! `spiced` binary (a target) crossed with a variant.
//!
//! Instances run either in lockstep (every instance finishes a step before
//! any starts the next) or one after another. Either way each query's final
//! answer is kept, and after the run every instance's answer is compared with
//! the first instance's, so variants and targets must agree even where the
//! script names no oracle.

use std::{
    collections::BTreeMap,
    fmt::Write as _,
    path::{Path, PathBuf},
    sync::Arc,
    time::{Duration, Instant},
};

use anyhow::{Context, Result, anyhow, bail, ensure};

use arrow::array::RecordBatch;

use indexmap::IndexMap;

use serde_json::{Map, Value, json};

use crate::{
    compare,
    script::{
        Action, ProxyFault, RunVariants, Script, SidecarSpec, Step, Tier, Timing, VariantSpec,
        when_matches,
    },
    source::{self, Source},
    spiced::{ContainerRun, Spiced},
    template,
};

tokio::task_local! {
    /// Under `--jobs`, a script's output, printed whole when it finishes so
    /// that scripts running side by side do not interleave their lines.
    static OUTPUT: std::cell::RefCell<String>;
}

/// Writes a line of a script's output: to its buffer under `--jobs`, else
/// straight out.
pub(crate) fn emit(line: &str) {
    let buffered = OUTPUT.try_with(|out| {
        let mut out = out.borrow_mut();
        out.push_str(line);
        out.push('\n');
    });
    if buffered.is_err() {
        println!("{line}");
    }
}

macro_rules! say {
    ($($arg:tt)*) => { $crate::runner::emit(&format!($($arg)*)) };
}

mod api;
mod background;
mod checks;
mod cluster;
mod container_host;
mod executors;
mod generators;
mod load;
mod locks;
mod plan;
mod query;
mod steps;
mod timing;

use api::{finish_http_background, http_step, refresh, source_query, spice_cli};
use background::{start_background, stop_background};
use checks::{assert_files, assert_log, assert_status, mark_files, metric_value, wait_metric};
use cluster::{
    bridge_address, check_bridged_sources, cluster_args, make_cluster_ready, published_to_bridge,
    spicepod_for_bridge, start_executors, undistributed_engine, unpartitionable_acceleration,
};
use generators::{random_queries, run_slt, tlp};
use query::{check_error_text, explain, run_query};
use steps::{describe_step, one_line, run_instance_step, run_source_step};

/// Runs `work` with its output collected instead of printed, and returns
/// both.
async fn buffered<T>(work: impl std::future::Future<Output = T>) -> (T, String) {
    OUTPUT
        .scope(std::cell::RefCell::new(String::new()), async {
            let value = work.await;
            let out = OUTPUT.with(std::cell::RefCell::take);
            (value, out)
        })
        .await
}

/// Runs a script with its output collected instead of printed, and returns
/// both.
pub async fn run_script_buffered(
    script: &Script,
    options: &Options,
    slots: &Slots,
) -> (Result<Report>, String) {
    buffered(run_script(script, options, slots)).await
}

/// The `--jobs` budget: one slot per `spiced` process running at once.
/// Waiters are served in the order they asked, so the longest scripts, which
/// ask first, start first.
pub struct Slots {
    semaphore: Arc<tokio::sync::Semaphore>,
    size: u32,
}

impl Slots {
    pub fn new(size: usize) -> Self {
        let size = u32::try_from(size.max(1)).unwrap_or(u32::MAX);
        Self {
            semaphore: Arc::new(tokio::sync::Semaphore::new(size as usize)),
            size,
        }
    }

    /// Waits for `n` slots (all of them when `n` is more than there are),
    /// counting the time they are held toward each of `busy`.
    async fn take(&self, n: u32, busy: &[Arc<Busy>]) -> Result<Held> {
        let n = n.clamp(1, self.size);
        let permit = Arc::clone(&self.semaphore)
            .acquire_many_owned(n)
            .await
            .context("the --jobs budget was closed")?;
        for b in busy {
            b.enter();
        }
        Ok(Held {
            _permit: permit,
            busy: busy.to_vec(),
            n,
            size: self.size,
        })
    }
}

/// The time a script, or one of its matrix combinations, holds slots: the
/// time it runs, without the time it waits for them. Overlapping holds by
/// several instances count once.
#[derive(Default)]
pub struct Busy(parking_lot::Mutex<BusyState>);

#[derive(Default)]
struct BusyState {
    holding: usize,
    since: Option<Instant>,
    total: Duration,
}

impl Busy {
    fn enter(&self) {
        self.enter_at(Instant::now());
    }

    fn leave(&self) {
        self.leave_at(Instant::now());
    }

    pub fn total(&self) -> Duration {
        self.total_at(Instant::now())
    }

    // The `_at` forms take the clock reading, so a test can drive them with
    // exact instants instead of sleeping.
    fn enter_at(&self, now: Instant) {
        let mut state = self.0.lock();
        if state.holding == 0 {
            state.since = Some(now);
        }
        state.holding += 1;
    }

    fn leave_at(&self, now: Instant) {
        let mut state = self.0.lock();
        state.holding = state.holding.saturating_sub(1);
        if state.holding == 0
            && let Some(since) = state.since.take()
        {
            state.total += now.saturating_duration_since(since);
        }
    }

    fn total_at(&self, now: Instant) -> Duration {
        let state = self.0.lock();
        state.total
            + state
                .since
                .map_or(Duration::ZERO, |since| now.saturating_duration_since(since))
    }
}

/// [`Slots`] taken for one matrix combination of a script, their time counted
/// toward the script's tracker and the combination's.
struct ComboSlots<'a> {
    slots: &'a Slots,
    busy: [Arc<Busy>; 2],
}

impl ComboSlots<'_> {
    async fn take(&self, n: u32) -> Result<Held> {
        self.slots.take(n, &self.busy).await
    }
}

/// Slots taken from [`Slots`]; their time counts toward each tracker until
/// they are dropped.
struct Held {
    _permit: tokio::sync::OwnedSemaphorePermit,
    busy: Vec<Arc<Busy>>,
    /// How many slots it holds, of the budget's `size`.
    n: u32,
    size: u32,
}

impl Held {
    /// Whether these slots are enough for what `take(want)` would hold.
    fn covers(&self, want: u32) -> bool {
        self.n >= want.clamp(1, self.size)
    }
}

impl Drop for Held {
    fn drop(&mut self) {
        for b in &self.busy {
            b.leave();
        }
    }
}

/// The `spiced` processes one instance of `variant` can run at once: itself,
/// its executors on a cluster (spares included, which `add-executor` starts
/// while the instance holds its slots), and its sidecar.
fn instance_weight(script: &Script, variant: &VariantSpec, options: &Options) -> u32 {
    let executors = if runs_cluster(script, variant, options) {
        script
            .cluster_of(variant)
            .map_or(1, |c| c.executors + c.spare)
    } else {
        usize::from(script.defaults.executor_args.is_some())
    };
    let processes = 1 + executors + usize::from(script.sidecar_of(variant).is_some());
    u32::try_from(processes).unwrap_or(u32::MAX)
}

/// The variants that run in matrix combination `combo`; a script without
/// `variants:` runs one, `default`, with no patch.
fn combo_variants<'a>(
    script: &'a Script,
    combo: &Map<String, Value>,
) -> Vec<(&'a str, &'a VariantSpec)> {
    static DEFAULT: std::sync::LazyLock<VariantSpec> =
        std::sync::LazyLock::new(VariantSpec::default);
    if script.variants.is_empty() {
        return vec![("default", &*DEFAULT)];
    }
    script
        .variants
        .iter()
        .filter(|(_, v)| when_matches(&v.when, combo))
        .map(|(name, v)| (name.as_str(), v))
        .collect()
}

/// The slots the instances of `combo` hold: each variant's own (see
/// [`instance_weight`]), in `combo_variants` order.
fn combo_instance_weights(
    script: &Script,
    options: &Options,
    combo: &Map<String, Value>,
) -> Vec<u32> {
    combo_variants(script, combo)
        .into_iter()
        .map(|(_, variant)| instance_weight(script, variant, options))
        .collect()
}

/// Whether an instance of `variant` runs as a cluster: a scheduler with the
/// executors of the variant's `cluster:`, `defaults.cluster` (or
/// `--cluster`), rather than `executor-args`.
fn runs_cluster(script: &Script, variant: &VariantSpec, options: &Options) -> bool {
    (options.cluster || script.cluster_of(variant).is_some())
        && script.defaults.executor_args.is_none()
}

/// Whether an instance of `variant` has executors, which a step's `cluster:`
/// asks about: a cluster by `--cluster`, `defaults.cluster` or the variant's
/// `cluster:`, or an executor started by `defaults.executor-args`.
fn with_executors(script: &Script, variant: &VariantSpec, options: &Options) -> bool {
    runs_cluster(script, variant, options) || script.defaults.executor_args.is_some()
}

/// Whether an instance of `variant` runs its cluster's executors in
/// containers of their own.
fn executors_in_containers(script: &Script, variant: &VariantSpec, options: &Options) -> bool {
    runs_cluster(script, variant, options)
        && script.cluster_of(variant).is_some_and(|c| c.containers)
}

/// Whether any instance of the script runs its executors in containers.
fn any_executors_in_containers(script: &Script, options: &Options) -> bool {
    if script.variants.is_empty() {
        executors_in_containers(script, &VariantSpec::default(), options)
    } else {
        script
            .variants
            .values()
            .any(|variant| executors_in_containers(script, variant, options))
    }
}

/// The most executor containers the instances of a combination start, which
/// the combination reserves room for before starting any.
fn executor_containers_bound(
    script: &Script,
    options: &Options,
    combo: &Map<String, Value>,
) -> u64 {
    if !cfg!(target_os = "linux") {
        return 0;
    }
    let per_target: usize = combo_variants(script, combo)
        .into_iter()
        .filter(|(_, variant)| executors_in_containers(script, variant, options))
        .map(|(_, variant)| {
            script
                .cluster_of(variant)
                .map_or(1, |c| c.executors + c.spare)
        })
        .sum();
    u64::try_from(per_target * options.targets.len()).unwrap_or(u64::MAX)
}

/// How a combination's instances run.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Schedule {
    /// Each instance is a job of its own, holding its slots while it runs.
    Independent,
    /// Every instance a step at a time, for scripts whose variants work
    /// together or that stop and start a source all instances share.
    Lockstep,
    /// Alone, one instance after another, holding every slot.
    Exclusive,
}

fn schedule(script: &Script, steps: &[Step]) -> Schedule {
    if script.defaults.exclusive {
        Schedule::Exclusive
    } else if script.defaults.run_variants == RunVariants::SideBySide
        || steps.iter().any(|s| {
            controls_source(&s.action)
                || matches!(&s.action, Action::Load(load) if load.faults.iter().any(|f| controls_source(&f.step.action)))
        })
    {
        Schedule::Lockstep
    } else {
        Schedule::Independent
    }
}

const DEFAULT_READY_TIMEOUT: Duration = Duration::from_mins(3);

/// `--max-wait`: the longest a check's wait for a condition (`eventually`, a
/// refresh) may take, whatever the script asks for. Scripts that are expected
/// to fail pay every such wait in full, so a run of them is bounded by this
/// instead. Readiness waits after `start`, `restart` and `upgrade` keep their
/// own limits: they are setup, not checks.
static MAX_WAIT: std::sync::OnceLock<Duration> = std::sync::OnceLock::new();

/// Sets `--max-wait` for this run.
pub fn set_max_wait(limit: Duration) {
    let _ = MAX_WAIT.set(limit);
}

/// A wait's limit, capped by `--max-wait`.
fn max_wait(limit: Duration) -> Duration {
    MAX_WAIT.get().map_or(limit, |cap| limit.min(*cap))
}

/// Whether a check's attempt under `timing`, retried since `started`, is its
/// outcome: `None` to try again.
fn settled<T>(timing: Timing, started: Instant, attempt: Result<T>) -> Option<Result<T>> {
    match (timing, attempt) {
        (Timing::Once, result) => Some(result),
        (Timing::Eventually(_), Ok(seen)) => Some(Ok(seen)),
        (Timing::Eventually(limit), Err(e)) if started.elapsed() >= max_wait(limit) => Some(Err(e)),
        (Timing::Consistently(_), Err(e)) => Some(Err(e)),
        (Timing::Consistently(limit), Ok(seen)) if started.elapsed() >= limit => Some(Ok(seen)),
        _ => None,
    }
}

const POLL: Duration = Duration::from_millis(500);

#[derive(Debug, Clone)]
pub struct Target {
    pub name: String,
    pub binary: PathBuf,
}

#[derive(Clone)]
pub struct Options {
    pub repetition: Option<u32>,
    pub targets: Vec<Target>,
    /// `--from`: the binary every instance starts on, in place of any
    /// script's `from:`; an `upgrade` step moves it to its target's.
    pub from_override: Option<PathBuf>,
    /// Each rendered `from:` of the selected runs, with its release and binary.
    pub releases: BTreeMap<String, crate::release::BaseRelease>,
    /// Run every instance as a cluster scheduler with one executor.
    pub cluster: bool,
    pub work_dir: PathBuf,
    pub keep: bool,
    pub spice_cli: PathBuf,
    /// The directory holding this run's node mTLS CA and certificates
    /// (`ca.crt`, `<role>.crt`, `<role>.key`), generated when it starts.
    pub pki: PathBuf,
    /// `--log-capture`: where a script with a failure leaves its logs.
    pub log_capture: Option<PathBuf>,
    /// `--executor-image`: the image cluster executors run in under
    /// `defaults.cluster.containers`.
    pub executor_image: String,
}

/// A failed check: where it ran, which step, and what went wrong.
#[derive(Debug, Clone)]
pub struct Failure {
    /// The script and matrix combination, as `name[key=value,…]`.
    pub run: String,
    /// The instance, `variants` for a comparison between them, or empty for
    /// the combination as a whole.
    pub who: String,
    pub step: usize,
    /// The step's ledger key; for a failure outside any step, its kind.
    pub key: String,
    pub what: String,
    /// Within a generator step, the generated query's number.
    pub query: Option<u64>,
    /// Within a generator step, the known-defect shapes the query contains.
    pub labels: Vec<String>,
    pub message: String,
}

impl Failure {
    /// A failure outside any step: starting sources or instances.
    fn outside_steps(run: &str, who: &str, message: &str) -> Self {
        Self {
            run: run.to_string(),
            who: who.to_string(),
            step: 0,
            key: "setup".into(),
            what: "setup".into(),
            query: None,
            labels: Vec::new(),
            message: message.to_string(),
        }
    }

    /// A failure found once the steps have run, before the instances stop.
    fn at_teardown(run: &str, who: &str, message: &str) -> Self {
        Self {
            run: run.to_string(),
            who: who.to_string(),
            step: 0,
            key: "teardown".into(),
            what: "teardown".into(),
            query: None,
            labels: Vec::new(),
            message: message.to_string(),
        }
    }

    /// Whether this failure is outside any step; steps are numbered from 1.
    pub fn is_outside_steps(&self) -> bool {
        self.step == 0 && self.what == "setup"
    }
}

impl std::fmt::Display for Failure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let who = if self.who.is_empty() {
            String::new()
        } else {
            format!(" {}", self.who)
        };
        let query = self.query.map_or_default(|q| format!(" query {q}"));
        write!(
            f,
            "{}{who} step {} {}{query}\n{}",
            self.run, self.step, self.what, self.message
        )
    }
}

/// A generator step's failed queries, each a failure of its own.
#[derive(Debug)]
pub(super) struct QueryFailures {
    pub summary: String,
    pub failed: Vec<QueryFailure>,
}

#[derive(Debug)]
pub(super) struct QueryFailure {
    pub number: u64,
    pub text: String,
    pub problem: String,
    pub labels: Vec<String>,
}

impl std::fmt::Display for QueryFailures {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.summary)
    }
}

impl std::error::Error for QueryFailures {}

/// The latency samples of a timed step that passed, for `--results`.
#[derive(Debug, Clone)]
pub struct StepTiming {
    /// The script and matrix combination, as `name[key=value,…]`.
    pub run: String,
    /// The instance.
    pub who: String,
    pub step: usize,
    pub what: String,
    pub samples: Samples,
}

/// What a timed step measured.
#[derive(Debug, Clone, Default)]
pub struct Samples {
    /// Every latency, in the order taken.
    pub all: Vec<Duration>,
    /// A load's latencies again, by query, in the load's query order.
    pub by_query: Vec<(String, Vec<Duration>)>,
    /// A load's right answers per second, or a background's successful
    /// iterations per second.
    pub per_second: Option<f64>,
    /// A background paced by `every:`, whose rate is that pace, not capacity.
    pub paced_every: Option<Duration>,
}

impl From<Vec<Duration>> for Samples {
    fn from(all: Vec<Duration>) -> Self {
        Self {
            all,
            ..Self::default()
        }
    }
}

#[derive(Default)]
pub struct Report {
    pub passed: usize,
    pub failures: Vec<Failure>,
    /// Every timed step's samples, in the order the steps finished.
    pub timings: Vec<StepTiming>,
    /// How long the script held slots: its run time, without the time it
    /// waited for them.
    pub ran: Duration,
}

struct Instance {
    label: String,
    variant: String,
    /// The slots it holds while it runs (see [`instance_weight`]).
    weight: u32,
    spiced: Spiced,
    /// The binary under test, which an `upgrade` step starts.
    target_binary: PathBuf,
    /// The binary the instance started on, which a `downgrade` step starts:
    /// the release `from:` or `--from` names, or else the binary under test.
    first_binary: PathBuf,
    base_release: Option<crate::release::BaseRelease>,
    /// The cluster executors started beside `spiced` (by `--cluster`,
    /// `defaults.cluster` or `defaults.executor-args`), spares last.
    executors: Vec<Spiced>,
    /// How many of `executors` the cluster runs; the rest are spares that
    /// `add-executor` starts one at a time.
    active_executors: usize,
    spicepod_yaml: String,
    /// The rendered spicepod, which `patch:` on a start changes.
    spicepod: Value,
    /// The name and port host-network source containers reach `spiced` at,
    /// when it is a name, which the spicepod a `spiced` with the HTTP `Host`
    /// policy is served lets in (see [`container_host`]).
    container_host: Option<container_host::ContainerHost>,
    /// The host list the spicepod file on disk carries `container_host`'s
    /// entry in, because the runner wrote it served; none before the first
    /// served write and once a `spice` rewrite dropped it.
    served_entry: Option<container_host::Joined>,
    /// The binaries this instance runs (its target, and the one it starts on)
    /// that have the HTTP `Host` policy, when `container_host` is set.
    host_policy_binaries: Vec<PathBuf>,
    /// Where its bridged executors reach this machine (see
    /// [`crate::spiced::ContainerRun::bridge`]); every rendering of the
    /// spicepod names sources there.
    bridge: Option<std::net::IpAddr>,
    /// The namespace this instance owns in each source.
    namespaces: BTreeMap<String, String>,
    /// Set when a lifecycle step failed; later steps are skipped.
    broken: Option<String>,
    /// The final answer of each query step, by step index.
    answers: BTreeMap<usize, Vec<RecordBatch>>,
    /// Answers of queries that carry an `id`.
    named: BTreeMap<String, Vec<RecordBatch>>,
    /// Kernel key quota room the combination reserved for its executor
    /// containers, which each gives back as it starts (see `crate::keyquota`).
    key_room: Option<KeyRoom>,
    /// What `${…}` placeholders resolve to, in the spicepod and in step SQL.
    context: Value,
    /// The `spice` CLI that `spice` steps run.
    spice_cli: PathBuf,
    /// Generated inputs shared across runs (TPC-H files).
    cache_dir: PathBuf,
    /// Work running in the background, by id, until a `stop-background`.
    background: BTreeMap<String, Background>,
    /// Requests of `http` steps with `background`, by id, whose responses a
    /// `stop-background` waits for and checks.
    pending_http: BTreeMap<String, api::PendingHttp>,
    /// The iteration latencies of each background stopped so far, by id, for
    /// a `lag` sampler to show beside its lags the writer that stamped them.
    stopped_background: BTreeMap<String, Vec<Duration>>,
    /// `/metrics` scrapes taken by `mark-metrics`, by id.
    metric_marks: BTreeMap<String, String>,
    /// Executors named by an executor step's `as:`, by name.
    named_executors: BTreeMap<String, usize>,
    /// Files recorded by `mark-files`, by id.
    file_marks: BTreeMap<String, checks::FileMarks>,
    /// When this instance began each corpus's queries, by corpus position:
    /// the start of the `eventually` limit they share.
    corpus_started: BTreeMap<usize, Instant>,
    /// The application sidecar in front of `spiced` (`sidecar:`).
    sidecar: Option<Sidecar>,
    /// The latencies the step running now timed, which `record` takes.
    samples: Option<Samples>,
}

/// An instance's application sidecar: a `spiced --role sidecar` whose
/// datasets read the instance's `spiced`, its upstream.
struct Sidecar {
    spiced: Spiced,
    spicepod_yaml: String,
    /// Where the upstream's executors wait while a step reaches the sidecar
    /// in the upstream's place (see `steps::run_instance_step`).
    parked_executors: Vec<Spiced>,
}

/// How long `spiced` gets to shut down after SIGTERM before `stop` and
/// `restart` count the shutdown as failed.
/// How long `stop` and `restart` steps give `spiced` to exit on SIGTERM: more
/// than its own 30 s for draining connections, which clients still sending
/// requests (a background reader) use in full.
const STOP_TIMEOUT: Duration = Duration::from_secs(45);

/// How long a finished script's instances get to stop on SIGTERM before they
/// are killed. Shutdown itself is checked by `stop` and `restart` steps, at
/// `STOP_TIMEOUT`; at the end of a script it only costs time.
const TEARDOWN_TIMEOUT: Duration = Duration::from_secs(5);

/// The image cluster executors run in under `defaults.cluster.containers`
/// unless `--executor-image` names another: a Linux `spiced` built with the
/// default features needs nothing beyond its base libraries.
pub const DEFAULT_EXECUTOR_IMAGE: &str = "ubuntu:26.04";

/// The partition assignment interval a cluster runs with (see
/// `make_cluster_ready`).
const CLUSTER_ASSIGNMENT_INTERVAL: &str = "2s";

/// A background task and what it has seen so far.
struct Background {
    stop: Arc<std::sync::atomic::AtomicBool>,
    tasks: Vec<tokio::task::JoinHandle<()>>,
    stats: Arc<parking_lot::Mutex<BackgroundStats>>,
    measure: Option<crate::script::Measure>,
    /// What a `lag` sampler has seen.
    lag: Option<Arc<background::LagSampler>>,
    started: Instant,
    /// `every:`: each loop runs at most once per this long, so its rate is
    /// set by the script rather than measured.
    every: Option<Duration>,
    /// `otlp-logs` or `otlp-metrics` exports, whose loops end on their own once all are
    /// sent, so `stop-background` waits for them instead of stopping them.
    otlp: Option<Arc<background::OtlpExports>>,
}

#[derive(Default)]
struct BackgroundStats {
    iterations: u64,
    /// How long each iteration that succeeded took.
    latencies: Vec<Duration>,
    /// Every failure's time and message, in order.
    errors: Vec<(chrono::DateTime<chrono::Utc>, String)>,
    /// The `measure` column's value in each answer.
    measured: Vec<f64>,
}

impl Instance {
    fn sql(&self, text: &str) -> Result<String> {
        template::substitute_text(text, &self.context)
    }

    /// The spicepod `spiced` is given when it starts or its spicepod is
    /// rewritten: the instance's, letting in the name host-network containers
    /// post to it by. A `spiced` without the HTTP `Host` policy, such as a
    /// release before it, is given the instance's as it is: it refuses a
    /// spicepod that sets `runtime.allowed_hosts`.
    /// Records which host list, if any, the written file carries the entry in,
    /// so that a `spice` command's rewrite of it forgets only an entry that is
    /// really there.
    fn served_spicepod_yaml(&mut self) -> Result<String> {
        let (yaml, joined) = container_host::served_with_entry(
            &self.spicepod,
            &self.spicepod_yaml,
            self.served_container_host(),
            self.spiced.extra_args(),
        )?;
        let yaml = yaml.into_owned();
        self.served_entry = joined;
        Ok(yaml)
    }

    /// The container host the spicepod is served with: none for a `spiced`
    /// without the HTTP `Host` policy.
    fn served_container_host(&self) -> Option<&container_host::ContainerHost> {
        self.container_host
            .as_ref()
            .filter(|_| self.host_policy_binaries.contains(&self.spiced.binary))
    }

    /// The `spiced` a step reaches: the one its `on:` names, else the one its
    /// action does by default; the instance's own without a sidecar.
    fn tier(&self, step: &Step) -> Tier {
        if self.sidecar.is_none() {
            return Tier::Upstream;
        }
        step.on.unwrap_or_else(|| step.action.default_tier())
    }

    /// The `spiced` on `tier`.
    fn spiced_on(&mut self, tier: Tier) -> &mut Spiced {
        match (tier, self.sidecar.as_mut()) {
            (Tier::Sidecar, Some(sidecar)) => &mut sidecar.spiced,
            _ => &mut self.spiced,
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum SourceState {
    Running,
    Stopped,
    Paused,
}

struct Sources {
    by_name: IndexMap<String, Arc<dyn Source>>,
    /// Held across a change of state, so that a source the instances share
    /// changes once when several loads' faults change it at once.
    state: tokio::sync::Mutex<BTreeMap<String, SourceState>>,
    /// Each source's resolved kind (`postgres`, `mysql`).
    kinds: BTreeMap<String, String>,
    /// Sources whose instances all share one namespace (`shared: true`).
    shared: std::collections::BTreeSet<String>,
}

impl Sources {
    fn get(&self, name: &str) -> Result<&dyn Source> {
        self.by_name
            .get(name)
            .map(AsRef::as_ref)
            .ok_or_else(|| anyhow!("unknown source '{name}'"))
    }

    async fn set(&self, name: &str, target: SourceState) -> Result<()> {
        let mut state = self.state.lock().await;
        let current = *state
            .get(name)
            .ok_or_else(|| anyhow!("unknown source '{name}'"))?;
        if current == target {
            return Ok(());
        }
        let source = self.get(name)?;
        ensure!(
            source.container().is_some(),
            "source '{name}' has no server to stop, start or pause"
        );
        match (current, target) {
            (a, b) if a == b => {}
            (SourceState::Running, SourceState::Stopped) => source.stop_server().await?,
            (SourceState::Running, SourceState::Paused) => source.pause_server().await?,
            (SourceState::Stopped, SourceState::Running) => source.start_server().await?,
            (SourceState::Paused, SourceState::Running) => source.unpause_server().await?,
            (SourceState::Paused, SourceState::Stopped) => {
                source.unpause_server().await?;
                source.stop_server().await?;
            }
            (SourceState::Stopped, SourceState::Paused) => {
                bail!("source '{name}' is stopped; start it before pausing it")
            }
            _ => unreachable!("every pair of states is handled"),
        }
        state.insert(name.to_string(), target);
        Ok(())
    }

    fn inject_fault(&self, name: &str, fault: ProxyFault) -> Result<()> {
        ensure!(
            self.get(name)?.inject_fault(fault),
            "source '{name}' is not partitionable"
        );
        Ok(())
    }
}

pub async fn run_script(script: &Script, options: &Options, slots: &Slots) -> Result<Report> {
    let script_busy = Arc::new(Busy::default());
    let runs = script
        .combinations()
        .into_iter()
        .enumerate()
        .map(|(combo_index, combo)| {
            let script_busy = Arc::clone(&script_busy);
            async move {
                let run_label = script.run_label(&combo);
                let repetition = options
                    .repetition
                    .map_or_default(|index| format!("-repetition-{index}"));
                let run_id = format!(
                    "{}-{combo_index}{repetition}-{}",
                    sanitize(&script.name),
                    std::process::id()
                );
                buffered(async {
                    match &script.description {
                        Some(d) => say!("== {run_label}: {}", one_line(d, 120)),
                        None => say!("== {run_label}"),
                    }
                    let started = Instant::now();
                    let combo_busy = Arc::new(Busy::default());
                    let combo_slots = ComboSlots {
                        slots,
                        busy: [Arc::clone(&script_busy), Arc::clone(&combo_busy)],
                    };
                    let mut report = Report::default();
                    if let Err(e) = run_combination(
                        script,
                        options,
                        &combo_slots,
                        &combo,
                        &run_id,
                        &run_label,
                        &mut report,
                    )
                    .await
                    {
                        report.failures.push(Failure::outside_steps(
                            &run_label,
                            "",
                            &format!("{e:#}"),
                        ));
                    }
                    let ran = combo_busy.total();
                    say!(
                        "== {run_label} finished: ran {:.1}s, waited {:.1}s for slots",
                        ran.as_secs_f64(),
                        started.elapsed().saturating_sub(ran).as_secs_f64()
                    );
                    report
                })
                .await
            }
        });
    // Combinations run side by side as slots allow; their output keeps
    // their order.
    let mut report = Report::default();
    for (part, out) in futures::future::join_all(runs).await {
        say!("{}", out.trim_end_matches('\n'));
        report.passed += part.passed;
        report.failures.extend(part.failures);
        report.timings.extend(part.timings);
    }
    report.ran = script_busy.total();
    Ok(report)
}

async fn run_combination(
    script: &Script,
    options: &Options,
    slots: &ComboSlots<'_>,
    combo: &Map<String, Value>,
    run_id: &str,
    run_label: &str,
    report: &mut Report,
) -> Result<()> {
    if options.from_override.is_none()
        && let Some(from) = script.render_from(combo)?
    {
        let release = options
            .releases
            .get(&from)
            .context("base release was not fetched")?;
        say!("   from   v{} ({from})", release.version);
    }
    // The steps of this matrix combination, without those whose `cluster:`
    // no instance of it matches. Each instance checks it again (see
    // `applies`), since a variant may run as a cluster when the others do
    // not; in lockstep a source step runs once for every instance, so its
    // `cluster:` must hold for all of them.
    let topologies: Vec<bool> = combo_variants(script, combo)
        .into_iter()
        .map(|(_, variant)| with_executors(script, variant, options))
        .collect();
    let mut steps = Vec::new();
    for (i, step) in script.steps.iter().enumerate() {
        if !when_matches(&step.when, combo) {
            continue;
        }
        if step
            .cluster
            .is_some_and(|cluster| !topologies.contains(&cluster))
        {
            continue;
        }
        steps.push((i, step.clone()));
    }
    let (numbers, steps): (Vec<usize>, Vec<Step>) = steps.into_iter().unzip();
    let schedule = schedule(script, &steps);
    if matches!(schedule, Schedule::Lockstep) {
        for (i, step) in numbers.iter().zip(&steps) {
            if let Some(cluster) = step.cluster {
                ensure!(
                    !is_source_step(&step.action) || topologies.iter().all(|&t| t == cluster),
                    "step {}: `cluster: {cluster}` on a step every instance shares in lockstep \
                     (a source control or `sleep`) cannot hold for only some of them, and here \
                     some variants run as a cluster and others do not; drop it, or move the \
                     variants into separate scripts",
                    i + 1
                );
            }
        }
    }
    // Each instance holds its own variant's slots, all of them at once in
    // lockstep. In an independent run the slots of the first variant
    // (`create_instances` order) are taken before any instance exists; when
    // that variant is skipped, the first instance created gives them back and
    // waits for its own if they are too few (`run_independent`).
    let weights = combo_instance_weights(script, options, combo);
    let targets = u32::try_from(options.targets.len()).unwrap_or(u32::MAX);
    let all_weight = weights
        .iter()
        .fold(0u32, |sum, w| sum.saturating_add(*w))
        .saturating_mul(targets);
    let first_weight = weights.first().copied().unwrap_or(1);
    let matrix_ctx = json!({ "matrix": combo });
    let mut resolved = Vec::new();
    for (name, spec) in &script.sources {
        let kind = template::substitute_text(&spec.kind, &matrix_ctx)?;
        let version = spec
            .version
            .as_deref()
            .map(|v| template::substitute_text(v, &matrix_ctx))
            .transpose()?;
        resolved.push((name, spec, kind, version));
    }
    let mut duckdb_releases = Vec::new();
    for (name, _, kind, version) in &resolved {
        if matches!(kind.as_str(), "duckdb" | "ducklake") {
            let release = source::duckdb_cli::version(version.as_deref())?;
            duckdb_releases.push(((*name).clone(), kind.clone(), release));
        }
    }
    one_duckdb_release(&duckdb_releases)?;
    // Under a rootless Docker daemon each running container holds a key of a
    // quota shared with every other job on the host, so a combination starts
    // only once there is room for every container it starts: its sources and
    // its executors (see `crate::keyquota`). Reserved, not only checked, so
    // two combinations admitted together cannot each start part of their
    // containers and then wait on each other's room; and reserved before the
    // `--jobs` slots, so no combination waits for room while holding slots
    // another needs to start the containers that hold that room. Each
    // container gives back its share as it starts and holds a key of its own.
    let source_containers: u64 = resolved
        .iter()
        .map(|(_, _, kind, _)| source::containers(kind))
        .sum();
    let executor_containers = executor_containers_bound(script, options, combo);
    let key_room = Arc::new(
        crate::keyquota::reserve_room(
            source_containers + executor_containers,
            &format!("the containers of {run_label}"),
        )
        .await?,
    );
    // Sources start only once the first instance has its slots, so waiting
    // combinations hold no containers.
    let first_permit = slots
        .take(match schedule {
            Schedule::Independent => first_weight,
            Schedule::Lockstep => all_weight,
            Schedule::Exclusive => u32::MAX,
        })
        .await?;
    let mut sources = Sources {
        by_name: IndexMap::new(),
        state: tokio::sync::Mutex::new(BTreeMap::new()),
        kinds: BTreeMap::new(),
        shared: std::collections::BTreeSet::new(),
    };
    let result = async {
        // Bridged executors reach the sources at this address, not loopback.
        let bridge = bridge_address(script, options).await?;
        if bridge.is_some() {
            check_bridged_sources(
                script,
                resolved
                    .iter()
                    .map(|(name, _, kind, _)| (name.as_str(), kind.as_str())),
            )?;
        }
        // Every source at once: none depends on another. At the first that
        // fails, the starts still running are dropped, which removes what
        // they had started (a container removes itself when dropped, and one
        // still being created is removed by the task creating it). Those
        // that had started are registered first, so the removal below stops
        // them.
        for (name, spec, _, _) in &resolved {
            if spec.shared {
                sources.shared.insert(String::clone(name));
            }
        }
        let work = options.work_dir.join(run_id).join("sources");
        let mut starting: futures::stream::FuturesUnordered<_> = resolved
            .into_iter()
            .map(|(name, spec, kind, version)| {
                let work = &work;
                async move {
                    let began = Instant::now();
                    let src = crate::docker::publishing_also_on(
                        bridge.filter(|_| published_to_bridge(&kind)),
                        source::start(name, run_id, &kind, version.as_deref(), work, spec),
                    )
                    .await
                    .with_context(|| format!("Failed to start source '{name}' ({kind})"));
                    (name, kind, src, began.elapsed())
                }
            })
            .collect();
        while let Some((name, kind, src, took)) = futures::StreamExt::next(&mut starting).await {
            let src = src?;
            // Starting a source (pulling, creating and waiting for its
            // containers) is part of the time a combination runs, and is not
            // a step, so it is reported on its own.
            say!(
                "   source {name} ({kind}) started ({:.1}s)",
                took.as_secs_f64()
            );
            sources.by_name.insert(name.clone(), Arc::from(src));
            sources
                .state
                .get_mut()
                .insert(name.clone(), SourceState::Running);
            key_room.release(source::containers(&kind));
            sources.kinds.insert(name.clone(), kind);
        }
        drop(starting);
        let mut instances = create_instances(script, options, combo, run_id, &sources).await?;
        // Instances that were skipped start no executors: give their share
        // back, and let each remaining executor give back its own as it starts.
        let created: u64 = instances
            .iter()
            .flat_map(|instance| &instance.executors)
            .filter(|executor| executor.container_name().is_some())
            .count()
            .try_into()
            .unwrap_or(u64::MAX);
        key_room.release(executor_containers.saturating_sub(created));
        for instance in &mut instances {
            let unstarted = instance
                .executors
                .iter()
                .map(|executor| executor.container_name().is_some())
                .collect();
            instance.key_room = Some(KeyRoom {
                reservation: Arc::clone(&key_room),
                unstarted,
            });
        }
        match schedule {
            Schedule::Lockstep => {
                run_lockstep(
                    script,
                    &steps,
                    &mut instances,
                    &mut sources,
                    report,
                    run_label,
                )
                .await;
            }
            Schedule::Exclusive => {
                for instance in &mut instances {
                    for name in script.sources.keys() {
                        sources.set(name, SourceState::Running).await?;
                    }
                    run_sequential(script, &steps, instance, &mut sources, report, run_label).await;
                }
            }
            Schedule::Independent => {
                run_independent(
                    script,
                    &steps,
                    &mut instances,
                    &sources,
                    slots,
                    first_permit,
                    report,
                    run_label,
                )
                .await;
            }
        }
        if script.defaults.compare_variants {
            let all: Vec<&Instance> = instances.iter().collect();
            compare_instances(
                &steps,
                &all,
                script.defaults.compare_to.as_deref(),
                report,
                run_label,
            )
            .await?;
        } else if options.targets.len() > 1 {
            // Variants may differ from one another, but each answers the same
            // on every binary.
            let mut by_variant: IndexMap<&str, Vec<&Instance>> = IndexMap::new();
            for instance in &instances {
                by_variant
                    .entry(instance.variant.as_str())
                    .or_default()
                    .push(instance);
            }
            for group in by_variant.values() {
                compare_instances(&steps, group, None, report, run_label).await?;
            }
        }
        // A request sent in the background is checked only by its
        // `stop-background`: one still pending was never checked.
        for instance in &mut instances {
            for (id, pending) in std::mem::take(&mut instance.pending_http) {
                pending.abort();
                report.failures.push(Failure::at_teardown(
                    run_label,
                    &instance.label,
                    &format!(
                        "background request '{id}' was never checked: add `stop-background: {id}` after the steps it runs beside"
                    ),
                ));
            }
        }
        // Every process of every instance at once.
        let stopping_started = Instant::now();
        let mut stopping = Vec::new();
        for instance in &mut instances {
            stopping.push(instance.spiced.stop(TEARDOWN_TIMEOUT));
            for executor in &mut instance.executors {
                stopping.push(executor.stop(TEARDOWN_TIMEOUT));
            }
            if let Some(sidecar) = &mut instance.sidecar {
                stopping.push(sidecar.spiced.stop(TEARDOWN_TIMEOUT));
            }
        }
        let _ = futures::future::join_all(stopping).await;
        say!(
            "   instances stopped ({:.1}s)",
            stopping_started.elapsed().as_secs_f64()
        );
        for instance in &mut instances {
            if !instance.answers.is_empty() || instance.broken.is_some() {
                say!(
                    "   {} log: {}",
                    instance.label,
                    instance.spiced.log_path().display()
                );
                if let Some(sidecar) = &instance.sidecar {
                    say!(
                        "   {} sidecar log: {}",
                        instance.label,
                        sidecar.spiced.log_path().display()
                    );
                }
            }
        }
        Ok::<_, anyhow::Error>(())
    }
    .await;

    if let Some(root) = &options.log_capture
        && (result.is_err() || !report.failures.is_empty())
    {
        let dir = combination_capture_dir(&capture_dir(root, script), script, run_label);
        capture_combination(&sources, run_id, &options.work_dir.join(run_id), &dir).await;
    }
    if !options.keep && !sources.by_name.is_empty() {
        let removing = Instant::now();
        for src in sources.by_name.values() {
            if let Err(e) = src.remove().await {
                say!("warning: {e:#}");
            }
        }
        say!(
            "   sources removed ({:.1}s)",
            removing.elapsed().as_secs_f64()
        );
    }
    result
}

/// `--log-capture`'s directory for a script: one per script, by name.
pub fn capture_dir(root: &Path, script: &Script) -> PathBuf {
    root.join(sanitize(&script.name))
}

/// A matrix combination's directory within its script's: the script's own
/// for a script without a matrix, else one named by the combination's values.
fn combination_capture_dir(script_dir: &Path, script: &Script, run_label: &str) -> PathBuf {
    let dir_name = |label: &str| {
        label
            .strip_prefix(script.name.as_str())
            .map_or_default(|combo| sanitize(combo).trim_matches('_').to_string())
    };
    let labels = script.run_labels();
    let names: Vec<String> = labels.iter().map(|label| dir_name(label)).collect();
    let name = match labels.iter().position(|label| label == run_label) {
        Some(index) => distinct_name(&names, index),
        None => dir_name(run_label),
    };
    if name.is_empty() {
        script_dir.to_path_buf()
    } else {
        script_dir.join(name)
    }
}

/// `names[index]`, a [`sanitize`]d name, followed by its position after a
/// `-` when another of `names` is the same. Names that differ only in case or
/// punctuation (`a-b` and `a_b`) sanitize the same, and the `-` is never part
/// of a sanitized name, so the result names only this one.
fn distinct_name(names: &[String], index: usize) -> String {
    let name = &names[index];
    if names.iter().filter(|other| *other == name).count() > 1 {
        format!("{name}-{}", index + 1)
    } else {
        name.clone()
    }
}

/// Saves what a failed combination leaves to read into `dir`: each source
/// container's output as `<source>.log`, for a failure that may be the
/// source's (a broker that never came back, a database that restarted into
/// recovery), and from `work`, the run's directory, every instance's
/// `spiced.log`, spicepod, sqllogictest reports and random-query
/// failures at their paths there.
/// A log that cannot be saved is a warning: the run's own failure is the one
/// to report.
async fn capture_combination(sources: &Sources, run_id: &str, work: &Path, dir: &Path) {
    if let Err(e) = tokio::fs::create_dir_all(dir).await {
        say!("warning: Failed to create {}: {e}", dir.display());
        return;
    }
    // Containers are named `spicescript-<run id>-<source>[-<part>]`.
    let prefix = format!("spicescript-{run_id}-");
    let containers: Vec<_> = sources
        .by_name
        .values()
        .flat_map(|src| src.containers())
        .collect();
    let names: Vec<String> = containers
        .iter()
        .map(|container| {
            sanitize(
                container
                    .name
                    .strip_prefix(&prefix)
                    .unwrap_or(&container.name),
            )
        })
        .collect();
    for (index, container) in containers.iter().enumerate() {
        let path = dir.join(format!("{}.log", distinct_name(&names, index)));
        if let Err(e) = container.save_logs(&path).await {
            say!("warning: {e:#}");
        }
    }
    let (work, to) = (work.to_path_buf(), dir.to_path_buf());
    match tokio::task::spawn_blocking(move || copy_instance_logs(&work, &work, &to)).await {
        Ok(Ok(())) => {}
        Ok(Err(e)) => say!("warning: {e:#}"),
        Err(e) => say!("warning: copying instance logs panicked: {e}"),
    }
    say!("   logs captured in {}", dir.display());
}

/// Copies the log-like files under `dir` (instance and executor
/// `spiced.log`s, spicepods, sqllogictest reports) from `root` to `to`,
/// keeping their paths below `root`; data files stay behind.
fn copy_instance_logs(root: &Path, dir: &Path, to: &Path) -> Result<()> {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return Ok(());
    };
    for entry in entries {
        let path = entry?.path();
        if path.is_dir() {
            copy_instance_logs(root, &path, to)?;
            continue;
        }
        let name = path
            .file_name()
            .and_then(|n| n.to_str())
            .unwrap_or_default();
        let wanted = name == "spiced.log"
            || name == "spicepod.yaml"
            || ((name.starts_with("slt-") || name.starts_with("random-queries-seed"))
                && path.extension().is_some_and(|x| x == "txt"));
        if !wanted {
            continue;
        }
        let target = to.join(path.strip_prefix(root)?);
        if let Some(parent) = target.parent() {
            std::fs::create_dir_all(parent)?;
        }
        std::fs::copy(&path, &target).with_context(|| {
            format!("Failed to copy {} to {}", path.display(), target.display())
        })?;
    }
    Ok(())
}

async fn create_instances(
    script: &Script,
    options: &Options,
    combo: &Map<String, Value>,
    run_id: &str,
    sources: &Sources,
) -> Result<Vec<Instance>> {
    let variants = combo_variants(script, combo);
    let base_release = if options.from_override.is_none() {
        script
            .render_from(combo)?
            .map(|from| {
                options
                    .releases
                    .get(&from)
                    .context("base release was not fetched")
            })
            .transpose()?
    } else {
        None
    };
    let release_binary = base_release.map(|release| &release.binary);
    // A host-network container behind a rootless daemon cannot reach this
    // machine's loopback, so `spiced` then also listens where it can.
    let rootless_reach = cfg!(target_os = "linux")
        && script.sources.values().any(|s| s.host_network)
        && crate::docker::daemon_is_rootless().await;
    // Bridged only for the variants whose executors run in containers.
    let script_bridge = bridge_address(script, options).await?;
    let host_from_container = if rootless_reach {
        crate::docker::routable_address()?.to_string()
    } else {
        "host.docker.internal".to_string()
    };
    let mut instances = Vec::new();
    // Whether each binary has the HTTP `Host` policy, read once per binary.
    let mut host_policy: BTreeMap<PathBuf, bool> = BTreeMap::new();
    // The `--spiced` target of each instance, in `instances` order.
    let mut instance_targets: Vec<String> = Vec::new();
    // A shared source's namespace, created by the first instance.
    let mut shared_namespaces: BTreeMap<String, crate::source::Namespace> = BTreeMap::new();
    for target in &options.targets {
        for &(variant_name, variant) in &variants {
            let variant_name = variant_name.to_string();
            let bridge =
                script_bridge.filter(|_| executors_in_containers(script, variant, options));
            let index = instances.len();
            let label = if options.targets.len() > 1 {
                format!("{}/{variant_name}", target.name)
            } else {
                variant_name.clone()
            };
            let dir = options.work_dir.join(run_id).join(sanitize(&label));
            let mut namespaces = BTreeMap::new();
            let mut source_ctx = Map::new();
            for (name, src) in &sources.by_name {
                let shared = sources.shared.contains(name);
                let namespace = if shared {
                    "shared".to_string()
                } else {
                    format!("i{index}_{}", sanitize(&variant_name))
                };
                let created = match shared_namespaces.get(name) {
                    Some(created) if shared => created.clone(),
                    _ => {
                        let created = src.create_namespace(&namespace).await?;
                        if shared {
                            shared_namespaces.insert(name.clone(), created.clone());
                        }
                        created
                    }
                };
                let mut entry = created.extra;
                entry.insert("namespace".into(), json!(namespace));
                if let Some(container) = src.container()
                    && let Some(ip) = container.bridge_ip().await?
                {
                    entry.insert("container_ip".into(), json!(ip));
                }
                let kind = sources.kinds.get(name).map_or("", String::as_str);
                let (from_prefix, from_suffix, file_based) = table_from(kind, &entry);
                let mut table_params = created.params.clone();
                if file_based && let Value::Object(map) = &mut table_params {
                    map.entry("file_format").or_insert_with(|| json!("parquet"));
                }
                entry.insert("params".into(), created.params);
                entry.insert("table_params".into(), table_params);
                entry.insert("from_prefix".into(), json!(from_prefix));
                entry.insert("from_suffix".into(), json!(from_suffix));
                source_ctx.insert(name.clone(), Value::Object(entry));
                namespaces.insert(name.clone(), namespace);
            }
            let probe = ProbeAddresses::new(rootless_reach, bridge.is_some(), variant.listen);
            // A read-write API key of this instance's own, for a client that cannot be told
            // the script's (a CDC sink). `spiced` requires it when this runner binds it beyond
            // loopback; see `wide_listener` below.
            let instance_api_key = format!("spicescript-{run_id}-{index}");
            // The HTTP port is picked here, on the address `ProbeAddresses` gives it, so the
            // host list entry a host-network source container is let in by names the port
            // `spiced` really serves.
            let http_port = crate::docker::free_port_on(probe.http)?;
            let container_host = if script.sources.values().any(|s| s.host_network) {
                container_host::ContainerHost::named(&host_from_container, http_port)
            } else {
                None
            };
            // Spice derives replication slot names from this, so instances
            // sharing a source do not take each other's slots.
            let instance_id = format!("{run_id}-{index}");
            let context = json!({
                "sources": source_ctx,
                "matrix": combo,
                "variant": { "name": variant_name },
                "instance": { "name": label, "id": instance_id, "dir": dir.display().to_string(), "api_key": instance_api_key, "port": crate::docker::free_port_on(probe.node)?,
                    "executor_port": crate::docker::free_port_on(probe.node)?, "http_port": http_port,
                    "flight_port": crate::docker::free_port_on(probe.flight)?,
                    "host_from_container": host_from_container },
                "script": { "dir": std::path::absolute(&script.dir)?.display().to_string() },
                "pki": { "dir": options.pki.display().to_string() },
            });
            let mut spicepod = script.spicepod.clone();
            template::apply_variant(&mut spicepod, variant)
                .with_context(|| format!("variant '{variant_name}'"))?;
            let mut spicepod = template::substitute(&spicepod, &context)?;
            disable_results_cache_unless_configured(&mut spicepod);
            // This runner binds `spiced` beyond loopback where a container could not reach it
            // otherwise (a rootless daemon, a bridge container). Without `runtime.auth` such a
            // listener serves a caller without credentials read-only, so the runner configures
            // the instance's own read-write key there, as a user exposing `spiced` would, and
            // sends it with every step that names no other. A `listen: every-interface` variant
            // binds beyond loopback to check what such a caller is served there, so it gets no
            // key, though its ports are probed on every interface (see `ProbeAddresses`).
            let api_key = default_api_key(
                &mut spicepod,
                runner_configures_auth(rootless_reach, bridge.is_some(), variant.listen),
                &instance_api_key,
                script.defaults.api_key.as_deref(),
            );
            let spiced_args = template::substitute(&json!(script.defaults.spiced_args), &context)?;
            let mut spiced_args: Vec<String> = serde_json::from_value(spiced_args)?;
            let cluster = runs_cluster(script, variant, options);
            let containers = executors_in_containers(script, variant, options);
            if cluster {
                // The cluster run gives the instance its scheduler role, which
                // replaces the default `--role server` but no other role.
                match role_arg(&spiced_args) {
                    Some("server") => strip_role_arg(&mut spiced_args),
                    Some(role) => {
                        say!("   skip {label:<20} `--role {role}` does not run as a cluster node");
                        continue;
                    }
                    None => {}
                }
                if let Some(engine) = undistributed_engine(&spicepod) {
                    // A cluster accelerates only into Cayenne and Arrow.
                    say!("   skip {label:<20} the '{engine}' engine does not run in a cluster");
                    continue;
                }
                if let Some(reason) = unpartitionable_acceleration(&spicepod) {
                    say!("   skip {label:<20} {reason}");
                    continue;
                }
                if containers && !cfg!(target_os = "linux") {
                    // A container runs the binary under test, which must be
                    // a Linux one, on the host's network.
                    say!("   skip {label:<20} executors in containers run only on Linux");
                    continue;
                }
                make_cluster_ready(&mut spicepod, &dir, &script.defaults.cluster_partition_by);
                if let Some(address) = bridge {
                    spicepod_for_bridge(&mut spicepod, address);
                }
            }
            let context_for_steps = context.clone();
            let spicepod_yaml = yaml::to_string(&spicepod)?;
            let spicepod = spicepod.clone();
            // Placeholders in a variant's environment name the run's sources, as in the spicepod.
            let mut env = variant
                .env
                .iter()
                .map(|(key, value)| Ok((key.clone(), template::substitute_text(value, &context)?)))
                .collect::<Result<BTreeMap<_, _>>>()?;
            // DuckDB sources install the library matching the CLI. Make it
            // discoverable by name without changing the harness environment.
            for entry in context["sources"]
                .as_object()
                .into_iter()
                .flat_map(|sources| sources.values())
            {
                if let Some(dir) = entry.get("library_dir").and_then(Value::as_str) {
                    let key = if cfg!(target_os = "macos") {
                        "DYLD_FALLBACK_LIBRARY_PATH"
                    } else {
                        "LD_LIBRARY_PATH"
                    };
                    let previous = env.get(key).cloned().or_else(|| std::env::var(key).ok());
                    let mut paths = vec![PathBuf::from(dir)];
                    if let Some(previous) = previous {
                        paths.extend(std::env::split_paths(&previous));
                    } else if cfg!(target_os = "macos") {
                        // Setting DYLD_FALLBACK_LIBRARY_PATH replaces its defaults.
                        if let Some(home) = std::env::var_os("HOME") {
                            paths.push(PathBuf::from(home).join("lib"));
                        }
                        paths.extend([PathBuf::from("/usr/local/lib"), PathBuf::from("/usr/lib")]);
                    }
                    env.insert(
                        key.into(),
                        std::env::join_paths(paths)?.into_string().map_err(|_| {
                            anyhow::anyhow!("DuckDB library search path is not UTF-8")
                        })?,
                    );
                }
            }
            env.insert("SPICE_INSTANCE_ID".into(), instance_id.clone());
            let first_binary = options
                .from_override
                .as_ref()
                .or(release_binary)
                .cloned()
                .unwrap_or_else(|| target.binary.clone());
            let mut host_policy_binaries = Vec::new();
            if container_host.is_some() {
                for binary in [&first_binary, &target.binary] {
                    let has = if let Some(has) = host_policy.get(binary) {
                        *has
                    } else {
                        let has = container_host::has_host_policy(binary).await;
                        host_policy.insert(binary.clone(), has);
                        has
                    };
                    if has && !host_policy_binaries.contains(binary) {
                        host_policy_binaries.push(binary.clone());
                    }
                }
            }
            let executor_count = script.cluster_of(variant).map_or(1, |c| c.executors);
            let spare_count = script.cluster_of(variant).map_or(0, |c| c.spare);
            let cluster_args = if cluster {
                Some(cluster_args(
                    &options.pki,
                    &context,
                    executor_count + spare_count,
                    bridge,
                )?)
            } else {
                None
            };
            let executor_args: Vec<Value> = match &cluster_args {
                Some((_, executors)) => executors.iter().map(|a| json!(a)).collect(),
                None => script
                    .defaults
                    .executor_args
                    .iter()
                    .map(|a| json!(a))
                    .collect(),
            };
            let mut executors = Vec::new();
            for (n, args) in executor_args.iter().enumerate() {
                let name = if executor_args.len() == 1 {
                    "executor".to_string()
                } else {
                    format!("executor-{n}")
                };
                // Each process its own identity: two live instances sharing one
                // at a state location are refused.
                let mut executor_env = env.clone();
                executor_env.insert(
                    "SPICE_INSTANCE_ID".into(),
                    format!("{run_id}-{index}-{name}"),
                );
                let mut executor =
                    Spiced::new(first_binary.clone(), dir.join(&name), executor_env)?;
                let args = template::substitute(args, &context)?;
                executor.set_extra_args(serde_json::from_value(args)?);
                executor.set_api_key(script.defaults.api_key.clone())?;
                if containers {
                    let work_dir = std::path::absolute(&options.work_dir)?;
                    let script_dir = std::path::absolute(&script.dir)?;
                    executor.set_container(ContainerRun {
                        image: options.executor_image.clone(),
                        name: format!("spicescript-{}-{run_id}-{index}-{name}", std::process::id())
                            .replace(|c: char| !c.is_ascii_alphanumeric() && c != '-', "-"),
                        volumes: vec![
                            format!("{0}:{0}", work_dir.display()),
                            format!("{0}:{0}:ro", script_dir.display()),
                            // The cluster's TLS clients load the system's root
                            // certificates, which the image has none of.
                            "/etc/ssl/certs:/etc/ssl/certs:ro".to_string(),
                        ],
                        rootless: crate::docker::daemon_is_rootless().await,
                        bridge,
                    })?;
                }
                executors.push(executor);
            }
            let sidecar = script
                .sidecar_of(variant)
                .map(|spec| {
                    new_sidecar(
                        spec,
                        &context,
                        &spicepod,
                        api_key.as_deref(),
                        script.defaults.tls.is_some(),
                        &spiced_args,
                        &dir,
                        &target.binary,
                        &format!("{run_id}-{index}-sidecar"),
                    )
                })
                .transpose()
                .context("the sidecar")?;
            let mut spiced = Spiced::new(first_binary.clone(), dir, env)?;
            // Widen the listeners first, so the ports the script was told in advance, set
            // below and probed where they are served, are served as given.
            spiced.set_http_on_every_interface(rootless_reach)?;
            spiced.set_every_interface(variant.listen == crate::script::Listen::EveryInterface)?;
            let port = |name: &str| {
                context["instance"][name]
                    .as_u64()
                    .and_then(|p| u16::try_from(p).ok())
            };
            if let Some(port) = port("http_port") {
                spiced.set_http_port(port);
            }
            if let Some(port) = port("flight_port") {
                spiced.set_flight_port(port);
            }
            spiced.set_api_key(api_key)?;
            spiced.set_tls(script.defaults.tls.as_ref().map(|t| script.dir.join(&t.ca)))?;
            if let Some((scheduler, _)) = &cluster_args {
                spiced_args.extend(scheduler.iter().cloned());
            }
            spiced.set_extra_args(spiced_args);
            instance_targets.push(target.name.clone());
            instances.push(Instance {
                label,
                variant: variant_name.clone(),
                weight: instance_weight(script, variant, options),
                spiced,
                target_binary: target.binary.clone(),
                first_binary,
                base_release: base_release.cloned(),
                active_executors: executors.len().saturating_sub(spare_count),
                executors,
                spicepod_yaml,
                spicepod,
                container_host,
                served_entry: None,
                host_policy_binaries,
                bridge,
                namespaces,
                broken: None,
                answers: BTreeMap::new(),
                metric_marks: BTreeMap::new(),
                named_executors: BTreeMap::new(),
                file_marks: BTreeMap::new(),
                named: BTreeMap::new(),
                context: context_for_steps,
                spice_cli: options.spice_cli.clone(),
                background: BTreeMap::new(),
                pending_http: BTreeMap::new(),
                stopped_background: BTreeMap::new(),
                cache_dir: options.work_dir.join("cache"),
                corpus_started: BTreeMap::new(),
                sidecar,
                key_room: None,
                samples: None,
            });
        }
    }
    // Every instance's steps can name every instance's `SPICE_INSTANCE_ID`,
    // as `${instances.<name>.id}`.
    let contexts = {
        let identities: Vec<InstanceIdentity<'_>> = instances
            .iter()
            .zip(&instance_targets)
            .map(|(instance, target)| InstanceIdentity {
                target,
                variant: &instance.variant,
                id: &instance.context["instance"]["id"],
            })
            .collect();
        instances_contexts(&identities)
    };
    for (instance, context) in instances.iter_mut().zip(contexts) {
        instance.context["instances"] = context;
    }
    Ok(instances)
}

/// The address each port a script is told in advance (`${instance.http_port}` and its
/// siblings) is probed on before it is given out: the address its listener binds, because a
/// loopback probe misses a listener on another address (see `docker::free_port_on`).
#[derive(Debug, PartialEq, Eq)]
struct ProbeAddresses {
    http: std::net::IpAddr,
    flight: std::net::IpAddr,
    /// The scheduler and executor ports of a cluster node.
    node: std::net::IpAddr,
}

impl ProbeAddresses {
    /// HTTP binds every interface behind a rootless Docker daemon, which cannot reach this
    /// machine's loopback; a bridged cluster's nodes serve at the routable address; and
    /// `listen: every-interface` binds HTTP and Flight on every interface.
    fn new(rootless_reach: bool, bridged: bool, listen: crate::script::Listen) -> Self {
        let every_interface = listen == crate::script::Listen::EveryInterface;
        let at = |wide: bool| -> std::net::IpAddr {
            if wide {
                std::net::Ipv4Addr::UNSPECIFIED.into()
            } else {
                std::net::Ipv4Addr::LOCALHOST.into()
            }
        };
        Self {
            http: at(rootless_reach || bridged || every_interface),
            flight: at(bridged || every_interface),
            node: at(bridged),
        }
    }
}

/// What `${instances.<name>.id}` resolves against for one instance.
struct InstanceIdentity<'a> {
    /// The `--spiced` target the instance runs.
    target: &'a str,
    variant: &'a str,
    id: &'a Value,
}

/// Each instance's `instances` placeholder mapping, in `identities` order:
/// its own target's instances, by variant name. A script that names another
/// instance runs one `--spiced` target at a time (see
/// [`crate::script::Script::shares_state_across_instances`]), so a name never
/// reaches another target's instance.
fn instances_contexts(identities: &[InstanceIdentity<'_>]) -> Vec<Value> {
    identities
        .iter()
        .map(|own| {
            Value::Object(
                identities
                    .iter()
                    .filter(|other| other.target == own.target)
                    .map(|other| (other.variant.to_string(), json!({ "id": other.id })))
                    .collect(),
            )
        })
        .collect()
}

/// The sidecar of the instance whose placeholders are `context`, in a
/// directory of its own under the instance's `dir`. It runs `binary`, the
/// binary under test, from the first start: a release an upgrade starts on
/// may have no sidecar role.
#[expect(
    clippy::too_many_arguments,
    reason = "the instance's resolved settings the sidecar reads"
)]
fn new_sidecar(
    spec: &SidecarSpec,
    context: &Value,
    upstream: &Value,
    upstream_api_key: Option<&str>,
    upstream_tls: bool,
    upstream_args: &[String],
    dir: &Path,
    binary: &Path,
    instance_id: &str,
) -> Result<Sidecar> {
    let mut env = spec.env.clone();
    env.insert("SPICE_INSTANCE_ID".into(), instance_id.to_string());
    let mut spiced = Spiced::new(binary.to_path_buf(), dir.join("sidecar"), env)?;
    // A `spice.ai:` dataset without a key would take this one from the
    // environment, or from a dotenv file above the run directory, and present
    // it to an upstream that may require another.
    if !spec.env.contains_key(SPICEAI_API_KEY) {
        spiced.remove_env(SPICEAI_API_KEY);
    }
    spiced.set_api_key(spec.api_key.clone())?;
    spiced.set_extra_args(sidecar_args(spec, context)?);
    Ok(Sidecar {
        spiced,
        spicepod_yaml: sidecar_spicepod(
            spec,
            context,
            upstream,
            upstream_api_key,
            upstream_tls,
            upstream_args,
        )?,
        parked_executors: Vec::new(),
    })
}

/// The sidecar's spicepod with its placeholders resolved (or, when the spec
/// names none, the [`upstream_mirror`] of the `upstream` spicepod), and the
/// results cache off unless it configures one, as for any instance.
fn sidecar_spicepod(
    spec: &SidecarSpec,
    context: &Value,
    upstream: &Value,
    upstream_api_key: Option<&str>,
    upstream_tls: bool,
    upstream_args: &[String],
) -> Result<String> {
    let mut spicepod = if let Some(spicepod) = &spec.spicepod {
        template::substitute(spicepod, context)?
    } else {
        // As `spiced` reads them: TLS only when `tls.enabled` is true, and an
        // API key only when `auth.api-key` is present and not disabled.
        if let Some(arg) = runtime_override(upstream_args) {
            bail!(
                "the upstream's `spiced-args` override `{arg}`, which a sidecar spicepod made from its datasets cannot follow; write `sidecar.spicepod`"
            );
        }
        let tls = upstream.pointer("/runtime/tls/enabled") == Some(&Value::Bool(true))
            || tls_flag(upstream_args);
        let api_key = ["/runtime/auth/api-key", "/runtime/auth/api_key"]
            .iter()
            .filter_map(|pointer| upstream.pointer(pointer))
            .find(|v| !v.is_null());
        let auth = api_key.is_some_and(|k| k.get("enabled") != Some(&Value::Bool(false)));
        ensure!(
            !upstream_tls && !tls,
            "the upstream serves TLS, which a sidecar spicepod made from its datasets does not trust; write `sidecar.spicepod`"
        );
        ensure!(
            upstream_api_key.is_some() || !auth,
            "the upstream's spicepod enables `runtime.auth.api-key` but the runner has no key for it, so a sidecar spicepod made from its datasets could not read them; set `defaults.api-key` or write `sidecar.spicepod`"
        );
        upstream_mirror(upstream, context, upstream_api_key)?
    };
    disable_results_cache_unless_configured(&mut spicepod);
    Ok(yaml::to_string(&spicepod)?)
}

/// The values `args` give option `name` (`--name value` or `--name=value`),
/// as `spiced` parses them: options end at `--`.
fn option_values<'a>(args: &'a [String], name: &'a str) -> impl Iterator<Item = &'a str> {
    let mut iter = args.iter().take_while(|arg| *arg != "--");
    std::iter::from_fn(move || {
        for arg in iter.by_ref() {
            match arg.strip_prefix(name) {
                Some("") => return iter.next().map(String::as_str),
                Some(rest) => {
                    if let Some(value) = rest.strip_prefix('=') {
                        return Some(value);
                    }
                }
                None => {}
            }
        }
        None
    })
}

/// Whether `args` turn TLS on: `--tls-enabled true`, which `spiced` takes
/// once, spelled exactly `true` or `false`.
fn tls_flag(args: &[String]) -> bool {
    option_values(args, "--tls-enabled").any(|value| value == "true")
}

/// The key of the first `--set-runtime` in `args` that overrides the
/// runtime's TLS or authentication, which the upstream's spicepod then no
/// longer shows. Only the key: the value may be a credential.
fn runtime_override(args: &[String]) -> Option<&str> {
    option_values(args, "--set-runtime")
        .map(|set| set.split('=').next().unwrap_or_default().trim())
        .find(|key| {
            ["tls", "auth"].iter().any(|k| {
                *key == *k
                    || key
                        .strip_prefix(k)
                        .is_some_and(|rest| rest.starts_with('.'))
            })
        })
}

/// A spicepod that reads every dataset of `upstream` by the same name, as a
/// `spice.ai:` dataset from the upstream's Flight port, presenting the key
/// the upstream requires: what an application's `spiced` in front of it
/// would declare.
fn upstream_mirror(upstream: &Value, context: &Value, api_key: Option<&str>) -> Result<Value> {
    let port = context["instance"]["flight_port"]
        .as_u64()
        .context("the instance has no Flight port for its sidecar to read")?;
    let datasets = upstream
        .get("datasets")
        .and_then(Value::as_array)
        .map_or_default(Vec::as_slice)
        .iter()
        .map(|dataset| {
            let name = dataset
                .get("name")
                .and_then(Value::as_str)
                .context("an upstream dataset has no name")?;
            let mut params = json!({ "spiceai_endpoint": format!("http://127.0.0.1:{port}") });
            if let Some(key) = api_key {
                params["spiceai_api_key"] = json!(key);
            }
            Ok(json!({ "from": format!("spice.ai:{name}"), "name": name, "params": params }))
        })
        .collect::<Result<Vec<_>>>()?;
    ensure!(
        !datasets.is_empty(),
        "the upstream's spicepod has no datasets for a sidecar made from them to read; write `sidecar.spicepod`"
    );
    let name = upstream
        .get("name")
        .and_then(Value::as_str)
        .unwrap_or("upstream");
    Ok(json!({
        "version": "v1",
        "kind": "Spicepod",
        "name": format!("{name}-app"),
        "datasets": datasets,
    }))
}

/// The sidecar's arguments: its `--role` (`sidecar` unless `sidecar.role`
/// says `server`), then its own, each placeholder
/// rendered as text (`'${matrix.cores}'` is `2`, not a number).
fn sidecar_args(spec: &SidecarSpec, context: &Value) -> Result<Vec<String>> {
    let mut args = vec!["--role".to_string(), spec.role.as_str().to_string()];
    for arg in &spec.args {
        args.push(template::substitute_text(arg, context)?);
    }
    Ok(args)
}

/// The variable a `spice.ai:` dataset's `spiceai_api_key` defaults to.
const SPICEAI_API_KEY: &str = "SPICEAI_API_KEY";

/// Whether a step stops, starts or pauses a source.
fn controls_source(action: &Action) -> bool {
    matches!(
        action,
        Action::StartSource(_)
            | Action::StopSource(_)
            | Action::PauseSource(_)
            | Action::UnpauseSource(_)
            | Action::ProxyFault { .. }
    )
}

fn is_source_step(action: &Action) -> bool {
    controls_source(action) || matches!(action, Action::Sleep(_))
}

async fn run_lockstep(
    script: &Script,
    steps: &[Step],
    instances: &mut [Instance],
    sources: &mut Sources,
    report: &mut Report,
    run_label: &str,
) {
    for step in steps {
        if is_source_step(&step.action) {
            let outcome = run_source_step(&step.action, sources).await;
            record(report, run_label, "all", step, outcome, None);
            continue;
        }
        let shared: &Sources = sources;
        let outcomes = futures::future::join_all(
            instances
                .iter_mut()
                .filter(|i| i.broken.is_none() && applies(step, i))
                .map(|instance| async move {
                    let outcome = run_instance_step(script, instance, step, shared).await;
                    (instance, outcome)
                }),
        )
        .await;
        for (instance, mut outcome) in outcomes {
            note_broken(instance, step, &mut outcome).await;
            let samples = instance.samples.take();
            record(report, run_label, &instance.label, step, outcome, samples);
        }
    }
}

async fn run_sequential(
    script: &Script,
    steps: &[Step],
    instance: &mut Instance,
    sources: &mut Sources,
    report: &mut Report,
    run_label: &str,
) {
    for step in steps {
        if instance.broken.is_some() || !applies(step, instance) {
            continue;
        }
        let mut outcome = if is_source_step(&step.action) {
            run_source_step(&step.action, sources).await
        } else {
            run_instance_step(script, instance, step, sources).await
        };
        note_broken(instance, step, &mut outcome).await;
        let samples = instance.samples.take();
        record(report, run_label, &instance.label, step, outcome, samples);
    }
}

/// Runs each instance as a job of its own: the first on the slots the
/// combination took, the others as slots free up. Each stops its processes
/// as soon as it finishes, releasing its slots; its output and results join
/// the combination's in instance order.
#[expect(
    clippy::too_many_arguments,
    reason = "one call site, each argument distinct"
)]
async fn run_independent(
    script: &Script,
    steps: &[Step],
    instances: &mut [Instance],
    sources: &Sources,
    slots: &ComboSlots<'_>,
    first_permit: Held,
    report: &mut Report,
    run_label: &str,
) {
    let mut first_permit = Some(first_permit);
    let jobs = instances.iter_mut().map(|instance| {
        // Slots taken for a variant that was skipped may be too few for the
        // instance that runs in its place. It gives them back before waiting,
        // so it never holds some slots while it waits for more.
        let held = first_permit
            .take()
            .filter(|permit| permit.covers(instance.weight));
        buffered(async move {
            let mut part = Report::default();
            let _permit = match held {
                Some(permit) => permit,
                None => match slots.take(instance.weight).await {
                    Ok(permit) => permit,
                    Err(e) => {
                        part.failures.push(Failure::outside_steps(
                            run_label,
                            &instance.label,
                            &format!("{e:#}"),
                        ));
                        return part;
                    }
                },
            };
            for step in steps {
                if instance.broken.is_some() || !applies(step, instance) {
                    continue;
                }
                let mut outcome = match &step.action {
                    Action::Sleep(d) => {
                        tokio::time::sleep(*d).await;
                        Ok(String::new())
                    }
                    _ => run_instance_step(script, instance, step, sources).await,
                };
                note_broken(instance, step, &mut outcome).await;
                let samples = instance.samples.take();
                record(
                    &mut part,
                    run_label,
                    &instance.label,
                    step,
                    outcome,
                    samples,
                );
            }
            stop_processes(instance).await;
            part
        })
    });
    for (part, out) in futures::future::join_all(jobs).await {
        if !out.is_empty() {
            say!("{}", out.trim_end_matches('\n'));
        }
        report.passed += part.passed;
        report.failures.extend(part.failures);
        report.timings.extend(part.timings);
    }
}

/// The share of its combination's kernel key quota reservation that an
/// instance's executor containers hold until each first starts.
struct KeyRoom {
    reservation: Arc<crate::keyquota::Reservation<'static>>,
    /// By executor index: whether it runs in a container that has not yet
    /// started, and so still holds a share.
    unstarted: Vec<bool>,
}

impl KeyRoom {
    /// Gives back executor `index`'s share once, the first time it starts
    /// healthy; a restart takes a key of its own and gives back nothing, so it
    /// cannot spend a share held for another executor.
    fn executor_started(&mut self, index: usize) {
        if let Some(unstarted) = self.unstarted.get_mut(index)
            && std::mem::take(unstarted)
        {
            self.reservation.release(1);
        }
    }
}

/// Stops an instance's `spiced`, executors and sidecar together.
async fn stop_processes(instance: &mut Instance) {
    let mut stopping = vec![instance.spiced.stop(TEARDOWN_TIMEOUT)];
    for executor in &mut instance.executors {
        stopping.push(executor.stop(TEARDOWN_TIMEOUT));
    }
    if let Some(sidecar) = &mut instance.sidecar {
        stopping.push(sidecar.spiced.stop(TEARDOWN_TIMEOUT));
    }
    let _ = futures::future::join_all(stopping).await;
}

/// Whether every condition of a place (a variant, or `key=value` on the
/// matrix) holds for the instance.
fn at_place(place: &[String], instance: &Instance) -> bool {
    place
        .iter()
        .all(|condition| match condition.split_once('=') {
            Some((key, value)) => instance.context["matrix"]
                .get(key)
                .is_some_and(|v| match v {
                    Value::String(s) => s == value,
                    other => serde_json::from_str::<Value>(value).ok().as_ref() == Some(other),
                }),
            None => condition == instance.variant.as_str(),
        })
}

/// Whether `step` runs on `instance`: its variant is one `only:` names and
/// `except:` does not, and its `cluster:` matches whether the instance has
/// executors (a cluster by `--cluster`, `defaults.cluster` or the variant's
/// `cluster:`, or an executor started by `defaults.executor-args`).
fn applies(step: &Step, instance: &Instance) -> bool {
    let variant = instance.variant.as_str();
    let with_executors = !instance.executors.is_empty();
    (step.only.is_empty() || step.only.iter().any(|v| v == variant))
        && !step.except.iter().any(|v| v == variant)
        && step.cluster.is_none_or(|c| c == with_executors)
}

/// A failed lifecycle step leaves `spiced` in an unknown state, so the
/// instance's remaining steps are skipped. Any other failed step is a failed
/// check, and the script goes on.
async fn note_broken(instance: &mut Instance, step: &Step, outcome: &mut Result<String>) {
    let lifecycle = matches!(
        step.action,
        Action::Start { .. }
            | Action::Stop
            | Action::Kill { .. }
            | Action::Restart { .. }
            | Action::WaitReady { .. }
            | Action::PauseSpiced(_)
            | Action::ResumeSpiced
            | Action::WipeInstanceDir { .. }
    );
    if outcome.is_ok() && matches!(step.action, Action::Start { .. } | Action::Restart { .. }) {
        if let Err(error) = check_base_release_features(instance).await {
            *outcome = Err(error);
        }
    } else if lifecycle
        && instance.spiced.binary != instance.target_binary
        && let Some(release) = &instance.base_release
        && let Some(error) = outcome.as_ref().err()
    {
        *outcome = Err(anyhow::anyhow!(
            "{error:#} (on base release v{})",
            release.version
        ));
    }
    if lifecycle && let Err(error) = outcome {
        instance.broken = Some(format!("step {}: {error:#}", step.index));
    }
}

async fn check_base_release_features(instance: &Instance) -> Result<()> {
    if instance.spiced.binary == instance.target_binary {
        return Ok(());
    }
    let Some(release) = &instance.base_release else {
        return Ok(());
    };
    for spiced in std::iter::once(&instance.spiced)
        .chain(instance.executors.iter().take(instance.active_executors))
    {
        let path = spiced.log_path();
        let log = tokio::fs::read_to_string(&path)
            .await
            .with_context(|| format!("Failed to read {}", path.display()))?;
        if let Some(message) = base_release_feature_gap(&log, &release.version, &release.spec) {
            bail!("{message}");
        }
    }
    Ok(())
}

fn base_release_feature_gap(log: &str, version: &str, spec: &str) -> Option<String> {
    let text = checks::strip_ansi(log);
    let line = text
        .lines()
        .find(|line| line.contains("included in the Enterprise distribution of Spice.ai"))?
        .trim();
    let line = line
        .split_once(char::is_whitespace)
        .filter(|(timestamp, _)| chrono::DateTime::parse_from_rfc3339(timestamp).is_ok())
        .map_or(line, |(_, rest)| rest.trim_start());
    Some(format!(
        "base release v{version} (from: {spec}) lacks a feature this script uses; it logged: {line}. OSS release builds have only the `release` and `models` features, so a script that needs another (such as `snapshots`) cannot upgrade from a release; pass --from with a build that has it."
    ))
}

fn record(
    report: &mut Report,
    run_label: &str,
    who: &str,
    step: &Step,
    outcome: Result<String>,
    samples: Option<Samples>,
) {
    let what = describe_step(step);
    match outcome {
        Ok(detail) => {
            report.passed += 1;
            if let Some(samples) = samples {
                report.timings.push(StepTiming {
                    run: run_label.to_string(),
                    who: who.to_string(),
                    step: step.index,
                    what: what.clone(),
                    samples,
                });
            }
            say!("   ok   {who:<20} {:>3} {what}{detail}", step.index);
        }
        Err(e) => {
            say!("   FAIL {who:<20} {:>3} {what}", step.index);
            let failure = |query: Option<u64>, labels: Vec<String>, message: String| Failure {
                run: run_label.to_string(),
                who: who.to_string(),
                step: step.index,
                key: step.key.clone(),
                what: what.clone(),
                query,
                labels,
                message,
            };
            match e.downcast_ref::<QueryFailures>() {
                Some(queries) => {
                    for q in &queries.failed {
                        report.failures.push(failure(
                            Some(q.number),
                            q.labels.clone(),
                            format!("{}\n      {}", q.problem, q.text),
                        ));
                    }
                }
                None => report
                    .failures
                    .push(failure(None, Vec::new(), format!("{e:#}"))),
            }
        }
    }
}

/// How a dataset names table `t` of a source of this kind: `from:
/// <prefix>t<suffix>`, plus whether it is a directory of files (which then
/// needs a `file_format`), so one spicepod line serves a matrix over sources.
/// `spiced` loads one `DuckDB` library, so the `duckdb` and `ducklake` sources of
/// one run must use the same release. Each entry is a source's name, kind and
/// resolved release.
fn one_duckdb_release(sources: &[(String, String, String)]) -> Result<()> {
    let Some((first, first_kind, release)) = sources.first() else {
        return Ok(());
    };
    if let Some((name, kind, other)) = sources.iter().find(|(_, _, r)| r != release) {
        anyhow::bail!(
            "Sources '{first}' ({first_kind}) and '{name}' ({kind}) use DuckDB {release} and {other}, but spiced loads one DuckDB library. Give them the same `version`, or remove both to use --duckdb-version or the newest release in test/duckdb_versions.json."
        );
    }
    Ok(())
}

fn table_from(kind: &str, entry: &Map<String, Value>) -> (String, String, bool) {
    let field = |key: &str| entry.get(key).and_then(Value::as_str).unwrap_or_default();
    match kind {
        "postgres" => ("postgres:public.".into(), String::new(), false),
        "kafka" | "dynamodb" => (
            format!("{kind}:{}_", field("namespace")),
            String::new(),
            false,
        ),
        "mongodb" => ("mongodb:".into(), String::new(), false),
        "mysql" | "clickhouse" | "duckdb" => (format!("{kind}:"), String::new(), false),
        "ducklake" => ("ducklake:main.".into(), String::new(), false),
        "iceberg" => (
            format!(
                "iceberg:{}/v1/namespaces/{}/tables/",
                field("catalog"),
                field("namespace")
            ),
            String::new(),
            false,
        ),
        "rustfs" => (format!("s3://{}/", field("bucket")), "/".into(), true),
        "files" => (format!("file://{}/", field("path")), "/".into(), true),
        _ => (String::new(), String::new(), false),
    }
}

/// The value of a `--role` in `spiced` arguments, given as `--role <role>` or
/// `--role=<role>`.
fn role_arg(args: &[String]) -> Option<&str> {
    arg_value(args, "--role")
}

/// The value of the first `flag` in `spiced` arguments, given as
/// `<flag> <value>` or `<flag>=<value>`.
fn arg_value<'a>(args: &'a [String], flag: &str) -> Option<&'a str> {
    args.iter()
        .enumerate()
        .find_map(|(i, arg)| match arg.strip_prefix(flag) {
            Some("") => args.get(i + 1).map(String::as_str),
            Some(value) => value.strip_prefix('='),
            None => None,
        })
}

/// Removes every `--role` from `spiced` arguments, with its value.
fn strip_role_arg(args: &mut Vec<String>) {
    let mut i = 0;
    while i < args.len() {
        match args[i].strip_prefix("--role") {
            Some("") => {
                args.drain(i..(i + 2).min(args.len()));
            }
            Some(value) if value.starts_with('=') => {
                args.remove(i);
            }
            _ => i += 1,
        }
    }
}

fn disable_results_cache_unless_configured(spicepod: &mut Value) {
    let Some(root) = spicepod.as_object_mut() else {
        return;
    };
    let runtime = root.entry("runtime").or_insert_with(|| json!({}));
    let Some(runtime) = runtime.as_object_mut() else {
        return;
    };
    let caching = runtime.entry("caching").or_insert_with(|| json!({}));
    let Some(caching) = caching.as_object_mut() else {
        return;
    };
    caching
        .entry("sql_results")
        .or_insert_with(|| json!({ "enabled": false }));
}

/// The API key sent with each step that names none, for an instance whose spicepod is
/// `spicepod`. When this runner binds `spiced` beyond loopback (`wide_listener`) and the
/// spicepod configures no `runtime.auth`, the runner configures it with the instance's own
/// read-write key, `instance_api_key`, the only key `spiced` then accepts, so that key is sent
/// even when the script sets `defaults.api-key`, which nothing configured. The script's
/// `defaults.api-key`, `script_api_key`, is sent otherwise.
fn default_api_key(
    spicepod: &mut Value,
    wide_listener: bool,
    instance_api_key: &str,
    script_api_key: Option<&str>,
) -> Option<String> {
    if wide_listener && spicepod.pointer("/runtime/auth").is_none_or(Value::is_null) {
        require_api_key(spicepod, instance_api_key);
        return Some(instance_api_key.to_string());
    }
    script_api_key.map(str::to_string)
}

/// Whether this runner configures the instance's own key in `runtime.auth`: where it binds
/// `spiced` beyond loopback only so that a container can reach it (a rootless daemon, a bridge
/// container). A `listen: every-interface` variant binds beyond loopback to check what a caller
/// without credentials is served there, so it is left without a key.
fn runner_configures_auth(
    rootless_reach: bool,
    bridged: bool,
    listen: crate::script::Listen,
) -> bool {
    (rootless_reach || bridged) && listen != crate::script::Listen::EveryInterface
}

/// Configures `runtime.auth` on `spicepod` with one read-write API key, `key`.
fn require_api_key(spicepod: &mut Value, key: &str) {
    let Value::Object(root) = spicepod else {
        return;
    };
    let runtime = root
        .entry("runtime")
        .or_insert_with(|| Value::Object(Map::new()));
    if !runtime.is_object() {
        *runtime = Value::Object(Map::new());
    }
    if let Value::Object(runtime) = runtime {
        runtime.insert(
            "auth".to_string(),
            json!({ "api-key": { "enabled": true, "keys": [format!("{key}:rw")] } }),
        );
    }
}

/// Applies a start's `patch:` to the instance's spicepod, for this and every
/// later start.
fn apply_patch(instance: &mut Instance, patch: Option<&VariantSpec>) -> Result<()> {
    let Some(patch) = patch else {
        return Ok(());
    };
    ensure!(
        patch.env.is_empty(),
        "a start's `patch` cannot change `env`; an instance's environment is fixed when it is created"
    );
    ensure!(
        patch.listen == crate::script::Listen::Loopback,
        "a start's `patch` cannot change `listen`; set it on a variant"
    );
    let resolved = VariantSpec {
        spicepod: patch
            .spicepod
            .as_ref()
            .map(|p| template::substitute(p, &instance.context))
            .transpose()?,
        datasets: patch
            .datasets
            .iter()
            .map(|(k, v)| Ok((k.clone(), template::substitute(v, &instance.context)?)))
            .collect::<Result<_>>()?,
        catalogs: patch
            .catalogs
            .iter()
            .map(|(k, v)| Ok((k.clone(), template::substitute(v, &instance.context)?)))
            .collect::<Result<_>>()?,
        env: patch.env.clone(),
        listen: patch.listen,
        when: Map::new(),
        cluster: None,
        sidecar: None,
        tags: Vec::new(),
    };
    template::apply_variant(&mut instance.spicepod, &resolved)?;
    // A patch renders source parameters from the context, at loopback again.
    if let Some(address) = instance.bridge {
        spicepod_for_bridge(&mut instance.spicepod, address);
    }
    instance.spicepod_yaml = yaml::to_string(&instance.spicepod)?;
    Ok(())
}

fn namespace(instance: &Instance, source: &str) -> Result<String> {
    instance
        .namespaces
        .get(source)
        .cloned()
        .ok_or_else(|| anyhow!("unknown source '{source}'"))
}

/// Every instance must have given the same final answer to every query.
async fn compare_instances(
    steps: &[Step],
    instances: &[&Instance],
    compare_to: Option<&str>,
    report: &mut Report,
    run_label: &str,
) -> Result<()> {
    if instances.len() < 2 {
        return Ok(());
    }
    for step in steps {
        let Action::Query(q) = &step.action else {
            continue;
        };
        let mut answers: Vec<(&str, &Vec<RecordBatch>)> = instances
            .iter()
            .filter_map(|i| i.answers.get(&step.index).map(|a| (i.label.as_str(), a)))
            .collect();
        // The reference variant goes first, so every other is compared with it.
        if let Some(reference) = compare_to
            && let Some(at) = instances
                .iter()
                .filter(|i| i.answers.contains_key(&step.index))
                .position(|i| i.variant == reference)
        {
            answers.swap(0, at);
        }
        let Some(((base_label, base), rest)) = answers.split_first() else {
            continue;
        };
        let mut mismatches = String::new();
        for (label, answer) in rest {
            if let Some(diff) = compare::compare_mode_async(
                label,
                &q.sql,
                answer,
                base,
                q.expect_empty,
                q.comparison,
            )
            .await?
            {
                let _ = writeln!(mismatches, "{label} vs {base_label}: {diff}");
            }
        }
        if mismatches.is_empty() {
            report.passed += 1;
        } else {
            say!(
                "   FAIL {:<20} {:>3} instances disagree",
                "variants",
                step.index
            );
            report.failures.push(Failure {
                run: run_label.to_string(),
                who: "variants".into(),
                step: step.index,
                key: step.key.clone(),
                what: format!("instances disagree on: {}", one_line(&q.sql, 120)),
                query: None,
                labels: Vec::new(),
                message: mismatches,
            });
        }
    }
    Ok(())
}

fn sanitize(s: &str) -> String {
    s.chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() {
                c.to_ascii_lowercase()
            } else {
                '_'
            }
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;
    use crate::script::matrix_combinations;

    /// Each port a script is told in advance is probed where its listener binds: on every
    /// interface for `listen: every-interface`, for HTTP behind a rootless daemon, and for a
    /// bridged cluster, and otherwise at loopback.
    #[test]
    fn a_port_is_probed_where_its_listener_binds() {
        use crate::script::Listen;
        let every: std::net::IpAddr = std::net::Ipv4Addr::UNSPECIFIED.into();
        let loopback: std::net::IpAddr = std::net::Ipv4Addr::LOCALHOST.into();
        let probe = |http, flight, node| ProbeAddresses { http, flight, node };
        for (rootless_reach, bridged, listen, expected) in [
            (
                false,
                false,
                Listen::Loopback,
                probe(loopback, loopback, loopback),
            ),
            (
                false,
                false,
                Listen::EveryInterface,
                probe(every, every, loopback),
            ),
            (
                true,
                false,
                Listen::Loopback,
                probe(every, loopback, loopback),
            ),
            (
                true,
                false,
                Listen::EveryInterface,
                probe(every, every, loopback),
            ),
            (false, true, Listen::Loopback, probe(every, every, every)),
        ] {
            assert_eq!(
                ProbeAddresses::new(rootless_reach, bridged, listen),
                expected,
                "rootless reach: {rootless_reach}, bridged: {bridged}, {listen:?}"
            );
        }
    }

    /// The runner configures the instance's own key only where it widened the listener so a
    /// container can reach it; a `listen: every-interface` variant keeps serving callers
    /// without credentials, which is what it checks.
    #[test]
    fn an_every_interface_variant_is_left_without_a_key() {
        use crate::script::Listen;
        for (rootless_reach, bridged, listen, expected) in [
            (false, false, Listen::Loopback, false),
            (false, false, Listen::EveryInterface, false),
            (true, false, Listen::Loopback, true),
            (true, false, Listen::EveryInterface, false),
            (false, true, Listen::Loopback, true),
            (false, true, Listen::EveryInterface, false),
        ] {
            assert_eq!(
                runner_configures_auth(rootless_reach, bridged, listen),
                expected,
                "rootless reach: {rootless_reach}, bridged: {bridged}, {listen:?}"
            );
        }
    }

    /// A step that names no API key is sent one the instance's `runtime.auth` accepts. Where
    /// this runner binds `spiced` beyond loopback and the spicepod configures no `runtime.auth`,
    /// the runner configures the instance's own key, the only one `spiced` then accepts, so that
    /// key is sent whatever the script's `defaults.api-key`. Otherwise the spicepod is left as
    /// the script wrote it, and the script's own key is sent.
    #[test]
    fn a_step_naming_no_key_is_sent_one_the_instance_accepts() {
        let instance = "spicescript-run-0";
        let no_auth = json!({ "datasets": [] });
        let own_auth = json!({ "runtime": { "auth": { "api-key": { "enabled": true, "keys": ["writer:rw"] } } } });
        for (wide_listener, spicepod, script_key, sent, accepted) in [
            (
                true,
                &no_auth,
                Some("writer"),
                Some(instance),
                Some(json!(["spicescript-run-0:rw"])),
            ),
            (
                true,
                &no_auth,
                None,
                Some(instance),
                Some(json!(["spicescript-run-0:rw"])),
            ),
            (
                true,
                &own_auth,
                Some("writer"),
                Some("writer"),
                Some(json!(["writer:rw"])),
            ),
            (false, &no_auth, Some("writer"), Some("writer"), None),
            (false, &no_auth, None, None, None),
        ] {
            let case =
                format!("wide listener: {wide_listener}, script key: {script_key:?}, {spicepod}");
            let mut spicepod = spicepod.clone();
            let key = default_api_key(&mut spicepod, wide_listener, instance, script_key);
            assert_eq!(
                (
                    key.as_deref(),
                    spicepod.pointer("/runtime/auth/api-key/keys").cloned()
                ),
                (sent, accepted),
                "{case}"
            );
        }
    }

    /// An executor gives back its share of the combination's reservation the
    /// first time it starts, and only then: a restart (after `kill-executor`)
    /// must not spend a share still held for a spare that has not started.
    #[test]
    fn an_executor_gives_back_its_key_share_once() {
        let pool: &'static crate::keyquota::Reservations =
            Box::leak(Box::new(crate::keyquota::Reservations::new()));
        let reservation = Arc::new(crate::keyquota::Reservation::held_in(pool, 2));
        // Executor 0 and a spare, both in containers; executor 2 runs on the host.
        let mut room = KeyRoom {
            reservation: Arc::clone(&reservation),
            unstarted: vec![true, true, false],
        };
        room.executor_started(0);
        assert_eq!(reservation.remaining(), 1);
        // Executor 0 restarts: the spare's share stays held.
        room.executor_started(0);
        assert_eq!(reservation.remaining(), 1);
        // A host process, and an index past the executors, hold no share.
        room.executor_started(2);
        room.executor_started(7);
        assert_eq!(reservation.remaining(), 1);
        room.executor_started(1);
        assert_eq!(reservation.remaining(), 0);
    }

    /// A load that stops a source runs its instances in lockstep, as the
    /// step `stop-source` does: the source is shared by every instance.
    #[test]
    fn a_load_with_a_source_fault_runs_in_lockstep() {
        let parse = |steps: &str| {
            Script::parse(&format!(
                "name: s\nspicepod: {{}}\nvariants: {{ a: {{}}, b: {{}} }}\nsteps: {steps}"
            ))
            .expect("script parses")
        };
        let with = parse(
            "[{ load: { queries: [SELECT 1], duration: 5s, recover-within: 1s, faults: [{ at: 1s, stop-source: lake }] } }]",
        );
        assert!(schedule(&with, &with.steps) == Schedule::Lockstep);
        let without = parse(
            "[{ load: { queries: [SELECT 1], duration: 5s, recover-within: 1s, faults: [{ at: 1s, restart: {} }] } }]",
        );
        assert!(schedule(&without, &without.steps) == Schedule::Independent);
    }

    #[test]
    fn role_args_are_found_and_stripped_in_both_spellings() {
        let args = |list: &[&str]| list.iter().map(ToString::to_string).collect::<Vec<_>>();
        for (given, role, stripped) in [
            (
                &["--role", "server", "--http", "x"][..],
                Some("server"),
                &["--http", "x"][..],
            ),
            (
                &["--http", "x", "--role=sidecar"][..],
                Some("sidecar"),
                &["--http", "x"][..],
            ),
            (&["--roles", "x"][..], None, &["--roles", "x"][..]),
            (&[][..], None, &[][..]),
        ] {
            let mut given = args(given);
            assert_eq!(role_arg(&given), role);
            strip_role_arg(&mut given);
            assert_eq!(given, args(stripped));
        }
    }

    #[test]
    fn a_sidecar_reads_the_upstream_ports_and_runs_as_a_sidecar() {
        let script = Script::parse(
            r"
name: s
spicepod: {}
sidecar:
  spicepod:
    datasets:
      - from: spice.ai:orders
        name: orders
        params: { spiceai_endpoint: 'http://127.0.0.1:${instance.flight_port}' }
  args: [--cpu-cores, '${matrix.cores}']
steps: [{ start: {} }]
",
        )
        .expect("script parses");
        let spec = script.sidecar.as_ref().expect("a sidecar");
        let context = json!({ "instance": { "flight_port": 50061 }, "matrix": { "cores": 2 } });
        assert_eq!(
            sidecar_args(spec, &context).expect("args"),
            ["--role", "sidecar", "--cpu-cores", "2"]
        );
        let server: SidecarSpec =
            serde_json::from_value(json!({ "role": "server", "spicepod": {} })).expect("spec");
        assert_eq!(
            sidecar_args(&server, &context).expect("args"),
            ["--role", "server"],
            "`role: server` runs an ordinary runtime in front of the upstream"
        );
        let spicepod: Value = yaml::from_str(
            &sidecar_spicepod(spec, &context, &json!({}), None, false, &[]).expect("spicepod"),
        )
        .expect("YAML");
        assert_eq!(
            spicepod,
            json!({
                "datasets": [{
                    "from": "spice.ai:orders",
                    "name": "orders",
                    "params": { "spiceai_endpoint": "http://127.0.0.1:50061" },
                }],
                "runtime": { "caching": { "sql_results": { "enabled": false } } },
            })
        );
        let err = sidecar_spicepod(
            spec,
            &json!({ "instance": {} }),
            &json!({}),
            None,
            false,
            &[],
        )
        .expect_err("no port");
        assert!(
            err.to_string()
                .contains("unknown placeholder '${instance.flight_port}'"),
            "{err}"
        );
    }

    /// A sidecar made from the upstream's datasets reads them over plain
    /// Flight with the runner's key, so it refuses an upstream whose own
    /// spicepod serves TLS, or requires a key the runner does not have.
    #[test]
    fn a_sidecar_without_a_spicepod_refuses_what_it_cannot_reach() {
        let spec: SidecarSpec = serde_json::from_value(json!({})).expect("an empty sidecar spec");
        let context = json!({ "instance": { "flight_port": 50061 } });
        let pod = |runtime: Value| json!({ "name": "up", "runtime": runtime, "datasets": [{ "name": "t", "from": "file:t.csv" }] });
        let tls = sidecar_spicepod(
            &spec,
            &context,
            &pod(json!({ "tls": { "enabled": true } })),
            None,
            false,
            &[],
        )
        .expect_err("TLS in the upstream's spicepod is refused");
        assert!(format!("{tls:#}").contains("serves TLS"), "{tls:#}");
        let auth = pod(json!({ "auth": { "api-key": { "enabled": true, "keys": ["k"] } } }));
        let refused = sidecar_spicepod(&spec, &context, &auth, None, false, &[])
            .expect_err("auth without a key is refused");
        assert!(
            format!("{refused:#}").contains("`runtime.auth.api-key`"),
            "{refused:#}"
        );
        let default_on = pod(json!({ "auth": { "api_key": { "keys": ["k"] } } }));
        sidecar_spicepod(&spec, &context, &default_on, None, false, &[])
            .expect_err("an API key is enabled unless it says otherwise");
        // What `spiced` serves without TLS or a key is mirrored as is.
        for runtime in [
            json!({ "tls": { "enabled": false } }),
            json!({ "auth": {} }),
            json!({ "auth": { "api-key": { "enabled": false, "keys": [] } } }),
        ] {
            sidecar_spicepod(&spec, &context, &pod(runtime.clone()), None, false, &[])
                .unwrap_or_else(|e| panic!("{runtime} needs neither TLS nor a key: {e:#}"));
        }
        // `spiced` turns TLS on from its arguments too, and `--set-runtime`
        // changes what the spicepod says.
        let plain = pod(json!({ "tls": { "enabled": false } }));
        let args = |a: &[&str]| a.iter().map(ToString::to_string).collect::<Vec<_>>();
        for (given, refusal) in [
            (args(&["--tls-enabled", "true"]), "serves TLS"),
            (args(&["--tls-enabled=true"]), "serves TLS"),
            (
                args(&["--set-runtime", "tls.enabled=true"]),
                "override `tls.enabled`,",
            ),
            (
                args(&["--set-runtime=auth.api-key.enabled=true"]),
                "override `auth.api-key.enabled`,",
            ),
            (
                args(&["--set-runtime", "auth.api-key.keys=[dummy-secret]"]),
                "override `auth.api-key.keys`,",
            ),
        ] {
            let err = sidecar_spicepod(&spec, &context, &plain, None, false, &given)
                .expect_err("refused");
            assert!(format!("{err:#}").contains(refusal), "{given:?}: {err:#}");
            assert!(!format!("{err:#}").contains("dummy-secret"), "{err:#}");
        }
        for given in [
            args(&["--tls-enabled", "false"]),
            // After `--`, a path, not an option.
            args(&["--", "--tls-enabled=true"]),
            args(&["--set-runtime", "results_cache.enabled=false"]),
            args(&["--set-runtime", "tlsx=1"]),
        ] {
            sidecar_spicepod(&spec, &context, &plain, None, false, &given)
                .unwrap_or_else(|e| panic!("{given:?} leaves the upstream plain: {e:#}"));
        }
        let made = sidecar_spicepod(&spec, &context, &auth, Some("k"), false, &[])
            .expect("auth with the runner's key is mirrored");
        assert!(made.contains("spiceai_api_key: k"), "{made}");
    }

    /// A sidecar without a spicepod of its own reads each upstream dataset
    /// by the same name, with the key the upstream requires.
    #[test]
    fn a_sidecar_without_a_spicepod_reads_every_upstream_dataset() {
        let spec: SidecarSpec = serde_json::from_value(json!({ "role": "server" })).expect("spec");
        let context = json!({ "instance": { "flight_port": 50061 } });
        let upstream = json!({
            "name": "pod",
            "datasets": [
                { "from": "postgres:t", "name": "t", "acceleration": { "enabled": true } },
                { "from": "postgres:public.u", "name": "s.U" },
            ],
        });
        let spicepod: Value = yaml::from_str(
            &sidecar_spicepod(&spec, &context, &upstream, Some("k"), false, &[]).expect("spicepod"),
        )
        .expect("YAML");
        let endpoint = "http://127.0.0.1:50061";
        assert_eq!(
            spicepod,
            json!({
                "version": "v1",
                "kind": "Spicepod",
                "name": "pod-app",
                "datasets": [
                    { "from": "spice.ai:t", "name": "t",
                      "params": { "spiceai_endpoint": endpoint, "spiceai_api_key": "k" } },
                    { "from": "spice.ai:s.U", "name": "s.U",
                      "params": { "spiceai_endpoint": endpoint, "spiceai_api_key": "k" } },
                ],
                "runtime": { "caching": { "sql_results": { "enabled": false } } },
            })
        );
        for (upstream, tls, message) in [
            (upstream, true, "the upstream serves TLS"),
            (
                json!({ "datasets": [] }),
                false,
                "the upstream's spicepod has no datasets",
            ),
        ] {
            let err =
                sidecar_spicepod(&spec, &context, &upstream, None, tls, &[]).expect_err("refused");
            assert!(err.to_string().contains(message), "{err}");
        }
    }

    /// `${instances.<variant>.id}` names that variant's instance on the
    /// instance's own target, and never another target's.
    #[test]
    fn instance_names_resolve_within_the_own_target() {
        let ids = [
            json!("rel-a"),
            json!("rel-b"),
            json!("dev-a"),
            json!("dev-b"),
        ];
        let identities = [
            ("release", "a"),
            ("release", "b"),
            ("dev", "a"),
            ("dev", "b"),
        ]
        .iter()
        .zip(&ids)
        .map(|(&(target, variant), id)| InstanceIdentity {
            target,
            variant,
            id,
        })
        .collect::<Vec<_>>();
        let contexts = instances_contexts(&identities);
        assert_eq!(
            contexts[1],
            json!({ "a": { "id": "rel-a" }, "b": { "id": "rel-b" } })
        );
        assert_eq!(
            contexts[3],
            json!({ "a": { "id": "dev-a" }, "b": { "id": "dev-b" } })
        );
        let render = |at: usize, text: &str| {
            crate::template::substitute_text(text, &json!({ "instances": contexts[at] }))
                .expect("placeholder resolves")
        };
        assert_eq!(render(1, "${instances.a.id}"), "rel-a");
        assert_eq!(render(3, "${instances.a.id}"), "dev-a");
    }

    #[test]
    fn a_corpus_shares_one_eventually_limit_and_nothing_else_does() {
        let eventually = Timing::Eventually(Duration::from_secs(30));
        let t0 = Instant::now();
        let later = t0 + Duration::from_secs(40);
        let mut started = BTreeMap::new();
        assert_eq!(
            query::retry_since(eventually, Some(4), &mut started, t0),
            t0
        );
        assert_eq!(
            query::retry_since(eventually, Some(4), &mut started, later),
            t0,
            "a later query of the same corpus counts from the corpus's first"
        );
        assert_eq!(
            query::retry_since(eventually, Some(9), &mut started, later),
            later
        );
        assert_eq!(
            query::retry_since(eventually, None, &mut started, later),
            later
        );
        assert_eq!(
            query::retry_since(
                Timing::Consistently(Duration::from_secs(5)),
                Some(4),
                &mut started,
                later
            ),
            later,
            "`consistently` must hold for its whole length from each query"
        );
    }

    #[test]
    fn busy_counts_overlapping_holds_once_and_no_idle_time() {
        // One hold, a second overlapping it, the first ends, the second ends,
        // then idle, each a step apart on a clock the test sets.
        let busy = Busy::default();
        let t0 = Instant::now();
        let step = Duration::from_millis(40);
        busy.enter_at(t0);
        busy.enter_at(t0 + step);
        busy.leave_at(t0 + step * 2);
        busy.leave_at(t0 + step * 3);
        // Held for 3 steps (120 ms). Each hold counted on its own would be
        // 160 ms, and counting the idle time 200 ms.
        assert_eq!(busy.total_at(t0 + step * 5), step * 3);
    }

    #[test]
    fn matrix_is_the_cartesian_product_in_declaration_order() {
        let matrix = IndexMap::from([
            (
                "source".to_string(),
                vec![json!("postgres"), json!("mysql")],
            ),
            ("mode".to_string(), vec![json!("file"), json!("memory")]),
        ]);
        let combos: Vec<Value> = matrix_combinations(&matrix)
            .into_iter()
            .map(Value::Object)
            .collect();
        assert_eq!(
            combos,
            vec![
                json!({ "source": "postgres", "mode": "file" }),
                json!({ "source": "postgres", "mode": "memory" }),
                json!({ "source": "mysql", "mode": "file" }),
                json!({ "source": "mysql", "mode": "memory" }),
            ]
        );
        assert_eq!(matrix_combinations(&IndexMap::new()), vec![Map::new()]);
    }

    #[test]
    fn combinations_differing_only_in_punctuation_capture_apart() {
        let script = Script::parse(
            "name: s\nspicepod: {}\nmatrix: { k: [a-b, a_b, c], m: [x] }\nsteps: [{ start: {} }]",
        )
        .expect("script parses");
        let dirs: Vec<PathBuf> = script
            .run_labels()
            .iter()
            .map(|label| combination_capture_dir(Path::new("cap/s"), &script, label))
            .collect();
        assert_eq!(
            dirs,
            [
                PathBuf::from("cap/s/k_a_b_m_x-1"),
                PathBuf::from("cap/s/k_a_b_m_x-2"),
                PathBuf::from("cap/s/k_c_m_x"),
            ]
        );
        let plain =
            Script::parse("name: s\nspicepod: {}\nsteps: [{ start: {} }]").expect("script parses");
        assert_eq!(
            combination_capture_dir(Path::new("cap/s"), &plain, "s"),
            PathBuf::from("cap/s")
        );
    }
}

#[cfg(test)]
mod table_from_tests {
    use super::*;

    #[test]
    fn each_source_kind_names_a_table_the_way_spice_reads_it() {
        let entry = json!({ "catalog": "http://127.0.0.1:1", "namespace": "i0_x", "bucket": "b", "path": "/d" });
        let entry = entry.as_object().expect("an object");
        let named = |kind: &str| {
            let (prefix, suffix, files) = table_from(kind, entry);
            (format!("{prefix}t{suffix}"), files)
        };
        assert_eq!(named("postgres"), ("postgres:public.t".into(), false));
        assert_eq!(named("kafka"), ("kafka:i0_x_t".into(), false));
        assert_eq!(named("mongodb"), ("mongodb:t".into(), false));
        assert_eq!(named("dynamodb"), ("dynamodb:i0_x_t".into(), false));
        assert_eq!(named("mysql"), ("mysql:t".into(), false));
        assert_eq!(named("clickhouse"), ("clickhouse:t".into(), false));
        assert_eq!(named("duckdb"), ("duckdb:t".into(), false));
        assert_eq!(named("ducklake"), ("ducklake:main.t".into(), false));
        assert_eq!(
            named("iceberg"),
            (
                "iceberg:http://127.0.0.1:1/v1/namespaces/i0_x/tables/t".into(),
                false
            )
        );
        assert_eq!(named("rustfs"), ("s3://b/t/".into(), true));
        assert_eq!(named("files"), ("file:///d/t/".into(), true));
    }

    #[test]
    fn duckdb_sources_of_one_run_use_one_release() {
        let source = |name: &str, kind: &str, release: &str| {
            (name.to_string(), kind.to_string(), release.to_string())
        };
        one_duckdb_release(&[]).expect("no DuckDB sources");
        one_duckdb_release(&[
            source("src", "duckdb", "2.0.0"),
            source("lake", "ducklake", "2.0.0"),
        ])
        .expect("one release");
        assert_eq!(
            one_duckdb_release(&[
                source("src", "duckdb", "2.0.0"),
                source("lake", "ducklake", "1.5.6")
            ])
            .expect_err("two releases")
            .to_string(),
            "Sources 'src' (duckdb) and 'lake' (ducklake) use DuckDB 2.0.0 and 1.5.6, but spiced loads one DuckDB library. Give them the same `version`, or remove both to use --duckdb-version or the newest release in test/duckdb_versions.json."
        );
    }
}

#[cfg(test)]
mod base_release_tests {
    use super::base_release_feature_gap;

    #[test]
    fn enterprise_warning_names_the_release_feature_and_override() {
        let log = "2026-10-27T12:34:56.123Z INFO runtime: Starting Spice.ai\n2026-10-27T12:34:56.456Z \x1b[33mWARN\x1b[0m runtime_acceleration::snapshot::behavior: Acceleration Snapshots are included in the Enterprise distribution of Spice.ai. Learn more at https://docs.spice.ai/docs/enterprise\n2026-10-27T12:34:56.789Z WARN runtime: Other features are included in the Enterprise distribution of Spice.ai\n";
        assert_eq!(
            base_release_feature_gap(log, "2.4.0", "2.4.x"),
            Some("base release v2.4.0 (from: 2.4.x) lacks a feature this script uses; it logged: WARN runtime_acceleration::snapshot::behavior: Acceleration Snapshots are included in the Enterprise distribution of Spice.ai. Learn more at https://docs.spice.ai/docs/enterprise. OSS release builds have only the `release` and `models` features, so a script that needs another (such as `snapshots`) cannot upgrade from a release; pass --from with a build that has it.".to_string())
        );
        assert_eq!(
            base_release_feature_gap("INFO runtime: ready", "2.4.0", "2.4.x"),
            None
        );
    }
}
