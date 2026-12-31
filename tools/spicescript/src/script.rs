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

//! The script format: a header naming sources, matrix and variants, a spicepod
//! template, and a list of steps.
//!
//! Steps are YAML mappings whose one *action key* names the step (`query:`,
//! `start:`, `stop-source:` …) and whose sibling keys are its options. They are
//! parsed by hand from a [`Value`] rather than with an externally tagged serde
//! enum, because an externally tagged enum cannot carry sibling keys.

use std::{collections::BTreeMap, num::NonZeroU64, path::Path, sync::Arc, time::Duration};

use anyhow::{Context, Result, anyhow, bail, ensure};
use clap::ValueEnum as _;
use indexmap::IndexMap;
use serde::{Deserialize, de::DeserializeOwned};
use serde_json::{Map, Value};

/// A script's tags, which `--only-tag` and `--exclude-tag` select on.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, clap::ValueEnum)]
#[serde(rename_all = "kebab-case")]
pub enum Tag {
    /// Too slow for the run before every merge, for what it catches there: the
    /// merge queue runs `--exclude-tag long`, and the post-merge run on trunk
    /// runs every script. As with Go's `-short`, a script runs before merge
    /// unless it opts out.
    Long,
    /// Run on the macOS runners too, by E2E Test CI's `spicescript: macOS
    /// smoke` job (`--only-tag macos-smoke`), as well as on Linux. Those
    /// runners have no Docker, so every source must be `files`, `mock-http` or
    /// `duckdb`.
    MacosSmoke,
    /// Needs a resource that costs money while it runs and that CI starts only
    /// on request, such as a Databricks Spark Connect cluster: the scheduled
    /// live run on trunk runs `--exclude-tag manual`, and a `trunk_tests.yml`
    /// dispatch with `manual_live` set starts the resource and runs these too.
    Manual,
}

/// Source kinds that run on the host rather than in a container.
const IN_PROCESS_SOURCES: &[&str] = &["files", "mock-http", "duckdb"];

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "kebab-case")]
pub struct Script {
    pub name: String,
    #[serde(default)]
    pub tags: Vec<Tag>,
    #[serde(default)]
    pub description: Option<String>,
    /// Environment variables the script needs, such as a provider's
    /// credentials. When any is unset or empty the script is not run, and the
    /// run lists it as not run rather than counting it as passed or failed;
    /// `--require-all-env` makes that a failure.
    #[serde(default)]
    pub requires_env: Vec<String>,
    #[serde(default)]
    pub sources: IndexMap<String, SourceSpec>,
    /// Every combination of these values is a separate run, exposed to the
    /// templates as `${matrix.<key>}`.
    #[serde(default)]
    pub matrix: IndexMap<String, Vec<Value>>,
    /// The OSS release each combination starts on before an `upgrade`.
    #[serde(default)]
    pub from: Option<String>,
    /// Named spicepod patches. Every variant of a run must return identical
    /// rows for every query.
    #[serde(default)]
    pub variants: IndexMap<String, VariantSpec>,
    /// The spicepod, as YAML, with `${…}` placeholders.
    pub spicepod: Value,
    /// An application sidecar beside every instance: a second `spiced`, run
    /// with `--role sidecar` on its own spicepod, whose datasets read the
    /// instance (the *upstream*). Steps reach it unless they say
    /// `on: upstream`. A variant's own `sidecar:` takes its place for that
    /// variant (see [`Script::sidecar_of`]).
    #[serde(default)]
    pub sidecar: Option<SidecarSpec>,
    #[serde(default)]
    pub defaults: Defaults,
    #[serde(skip)]
    pub steps: Vec<Step>,
    /// How long the script takes to run, every matrix combination included,
    /// recorded by `--record-durations` (see [`Script::load`]). `--partition`
    /// deals scripts to shards by it and `--jobs` starts the longest first.
    #[serde(default, with = "opt_duration")]
    pub duration: Option<Duration>,
    /// The script file's name without `.yaml`.
    #[serde(skip)]
    pub file_stem: String,
    /// The script file.
    #[serde(skip)]
    pub path: std::path::PathBuf,
    /// The directory the script is in; `corpus` and `slt` files are relative to it.
    #[serde(skip)]
    pub dir: std::path::PathBuf,
    /// The runs and variants `--matrix` and `--variant` left out (see
    /// [`Script::select`]).
    #[serde(skip)]
    pub left_out: LeftOut,
    /// The script names state its instances share: a `shared: true` source's
    /// namespace, an object store's `.shared_bucket`, or another instance's
    /// `${instances.<name>.id}`. Such a script runs one `--spiced` target at a
    /// time (see [`Script::shares_state_across_instances`]).
    #[serde(skip)]
    pub names_shared_state: bool,
}

/// `--matrix` and `--variant`: the matrix values and variants a run keeps.
#[derive(Debug, Default)]
pub struct Selection {
    /// The values to keep, by matrix key, as `${matrix.<key>}` prints them.
    pub matrix: BTreeMap<String, Vec<String>>,
    pub variants: Vec<String>,
}

impl Selection {
    pub fn is_empty(&self) -> bool {
        self.matrix.is_empty() && self.variants.is_empty()
    }

    /// The selection as the command line spells it.
    pub fn describe(&self) -> String {
        self.matrix
            .iter()
            .flat_map(|(k, values)| values.iter().map(move |v| format!("--matrix {k}={v}")))
            .chain(self.variants.iter().map(|v| format!("--variant {v}")))
            .collect::<Vec<_>>()
            .join(" ")
    }
}

/// What a [`Selection`] left out of a script: its ledger entries there are
/// not expected to fail this run, and recording keeps them.
#[derive(Debug, Default, Clone)]
pub struct LeftOut {
    /// Run labels (`name[key=value,…]`) of the combinations left out.
    pub runs: std::collections::BTreeSet<String>,
    pub variants: std::collections::BTreeSet<String>,
}

impl LeftOut {
    /// Whether a check of `run` by `who` (an instance, `<binary>/<variant>`
    /// with several binaries, `variants` for a comparison between them, or
    /// empty) could have been left out.
    pub fn covers(&self, run: &str, who: &str) -> bool {
        let variant = who.rsplit_once('/').map_or(who, |(_, v)| v);
        self.runs.contains(run)
            || self.variants.contains(variant)
            // A comparison between the variants that ran is not the one recorded.
            || (who == "variants" && !self.variants.is_empty())
    }
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "kebab-case")]
pub struct SourceSpec {
    /// `postgres` or `mysql`; may be a `${matrix.…}` placeholder.
    pub kind: String,
    /// Image tag; defaults to the newest version in `test/source_versions.json`.
    #[serde(default)]
    pub version: Option<String>,
    /// For `kind: docker`: the container to run.
    #[serde(default)]
    pub image: Option<String>,
    #[serde(default)]
    pub ports: Vec<u16>,
    /// Environment; `${port.N}` in a value (or in `command`) is the host
    /// port container port N is published on.
    #[serde(default)]
    pub env: BTreeMap<String, String>,
    #[serde(default)]
    pub command: Option<Vec<String>>,
    /// A shell command inside the container that succeeds once it is ready.
    #[serde(default)]
    pub ready: Option<String>,
    /// `docker` sources: on Linux, share the host's network, so the
    /// container reaches what listens on the host's loopback (`spiced`, the
    /// other sources). Elsewhere Docker reaches the host through
    /// `host.docker.internal`, and on Linux that name is mapped to the host's
    /// loopback, so `${sources.<name>.host_from_container}` (that name) works
    /// either way. A rootless daemon's host network is its own namespace:
    /// other sources' ports are still at that name, but `spiced` is only at
    /// `${instance.host_from_container}`.
    #[serde(default)]
    pub host_network: bool,
    /// Give every instance of a run the same namespace (database, schema)
    /// instead of one each, for instances that act as replicas of one
    /// acceleration over one source: they then share its replication slot,
    /// binlog or stream. A step that changes the source runs once per
    /// instance it reaches, so such steps take `only:`.
    #[serde(default)]
    pub shared: bool,
    /// `rustfs` sources: put a proxy in front of the store, so `spiced`
    /// (`${sources.<name>.endpoint}` and `.params`) sees a remote store's
    /// round trip: a duration delays every response by that long (toxiproxy),
    /// `s3-standard` delays each request by S3 Standard's per-method profile
    /// (Envoy). The harness's own requests (buckets, `assert-objects`) go to
    /// the store directly.
    #[serde(default)]
    pub latency: Option<Latency>,
    /// `mysql` sources: route the connector through the partition proxy.
    #[serde(default)]
    pub partitionable: bool,
}

/// `sidecar:`: the application sidecar each instance runs beside it.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "kebab-case")]
pub struct SidecarSpec {
    /// The sidecar's spicepod, with the placeholders the instance's takes;
    /// `${instance.flight_port}` is the port the upstream serves Flight on.
    /// Omitted, it reads every dataset of the upstream's spicepod by the
    /// same name, as a `spice.ai:` dataset (see `runner::upstream_mirror`).
    #[serde(default)]
    pub spicepod: Option<Value>,
    /// The `--role` it runs with: `sidecar` (the default), which sends each
    /// read of the upstream as a Substrait plan, or `server`, an ordinary
    /// runtime in front of the upstream that federates to it over Flight SQL.
    #[serde(default)]
    pub role: SidecarRole,
    /// Arguments after `--role`, each placeholder rendered as text.
    #[serde(default)]
    pub args: Vec<String>,
    /// The sidecar's environment. `SPICEAI_API_KEY` is removed from what it
    /// inherits unless set here, and no `.env` or `.env.local` above its
    /// directory is read, so a `spice.ai:` dataset authenticates with the key
    /// its spicepod names and no other.
    #[serde(default)]
    pub env: BTreeMap<String, String>,
    /// The API key the sidecar requires, which the runner presents to it;
    /// none by default, whatever `defaults.api-key` says of the upstream.
    #[serde(default)]
    pub api_key: Option<String>,
}

/// The `--role` of the `spiced` in front of an instance (`sidecar.role`).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum SidecarRole {
    /// `--role sidecar`: reads of the upstream go as Substrait plans.
    #[default]
    Sidecar,
    /// `--role server`: reads of the upstream go as SQL over Flight SQL.
    Server,
}

impl SidecarRole {
    /// The role as `--role` spells it.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Sidecar => "sidecar",
            Self::Server => "server",
        }
    }
}

/// Which `spiced` of an instance with a sidecar a step reaches (`on:`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum Tier {
    /// The application sidecar.
    Sidecar,
    /// The instance's own `spiced`: a server, or a cluster's scheduler.
    Upstream,
}

#[derive(Debug, Clone, Default, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "kebab-case")]
pub struct VariantSpec {
    /// A JSON merge patch (RFC 7386) applied to the whole spicepod.
    #[serde(default)]
    pub spicepod: Option<Value>,
    /// Merge patches applied to individual datasets, keyed by dataset name;
    /// `*` applies to every dataset. Exists because a merge patch replaces a
    /// list wholesale, and `datasets` is a list.
    #[serde(default)]
    pub datasets: IndexMap<String, Value>,
    /// The same, for `catalogs`.
    #[serde(default)]
    pub catalogs: IndexMap<String, Value>,
    /// Extra environment for this variant's `spiced`.
    #[serde(default)]
    pub env: BTreeMap<String, String>,
    /// The addresses this variant's `spiced` listens on: `loopback` (the default) or
    /// `every-interface` (`0.0.0.0`), for scripts about what a listener beyond loopback serves.
    /// The runner still reaches it at loopback.
    #[serde(default)]
    pub listen: Listen,
    /// Run this variant only in matrix combinations with these values.
    #[serde(default)]
    pub when: Map<String, Value>,
    /// Run this variant's instance as a cluster, as `defaults.cluster` runs
    /// every instance, so one script compares a cluster with a single node.
    #[serde(default)]
    pub cluster: Option<ClusterDefaults>,
    /// The sidecar this variant's instance runs beside it, in place of the
    /// script's `sidecar:`, so one script reaches the same upstream directly
    /// and through a sidecar.
    #[serde(default)]
    pub sidecar: Option<SidecarSpec>,
    /// Tags of this variant's runs, added to the script's `tags:`: a `long`
    /// variant is left out by `--exclude-tag long` (the merge queue) while
    /// the script's other variants run (see [`Script::select_tags`]).
    #[serde(default)]
    pub tags: Vec<Tag>,
}

impl VariantSpec {
    /// Parses a spicepod patch (`patch:` on `start` or `restart`,
    /// `edit-spicepod`), which has a variant's shape but changes only the
    /// spicepod: how the instance runs is the variant's.
    fn spicepod_patch(value: Value) -> Result<Self> {
        let patch: Self = serde_json::from_value(value)?;
        ensure!(
            patch.cluster.is_none() && patch.sidecar.is_none() && patch.tags.is_empty(),
            "a patch changes the spicepod, not how the instance runs; set `cluster`, `sidecar` or `tags` on the variant"
        );
        Ok(patch)
    }
}

/// The addresses a `spiced` listens on (`listen:` on a variant).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum Listen {
    /// HTTP, Flight, metrics and OpenTelemetry on `127.0.0.1`.
    #[default]
    Loopback,
    /// HTTP, Flight, metrics and OpenTelemetry on `0.0.0.0`.
    EveryInterface,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "kebab-case")]
#[expect(clippy::struct_excessive_bools, reason = "independent script switches")]
pub struct Defaults {
    #[serde(default)]
    pub expect: Option<Expect>,
    /// Default retry window for `query` steps that do not set a timing.
    #[serde(default, with = "opt_duration")]
    pub eventually: Option<Duration>,
    /// Default readiness timeout for `start`.
    #[serde(default, with = "opt_duration")]
    pub ready_timeout: Option<Duration>,
    /// How long one query may run before it counts as failed (default 120s),
    /// so a query that never returns fails its check instead of the run.
    #[serde(default, with = "opt_duration")]
    pub query_timeout: Option<Duration>,
    /// Whether every variant must give the same answers (default true). Off
    /// for scripts whose variants are expected to differ, each checked against
    /// its own expectation.
    #[serde(default = "yes")]
    pub compare_variants: bool,
    /// Also ask every query over HTTP (`/v1/sql`, JSON) and require the same
    /// answer as over Flight.
    #[serde(default)]
    pub also_http: bool,
    /// Also run every query through the asynchronous `/v1/queries` API (a
    /// distributed job on a cluster) and require the same answer as over
    /// Flight.
    #[serde(default)]
    pub also_async: bool,
    /// The variant every other variant's answers are compared with.
    #[serde(default)]
    pub compare_to: Option<String>,
    /// The API key the runtime requires: the runner presents it on its own
    /// requests, and steps present it unless they say otherwise.
    #[serde(default)]
    pub api_key: Option<String>,
    /// The runtime serves TLS: the runner connects with HTTPS and TLS Flight,
    /// trusting this root certificate (relative to the script).
    #[serde(default)]
    pub tls: Option<TlsDefaults>,
    /// Arguments passed to `spiced` after its endpoint flags; `${…}`
    /// placeholders resolve as in the spicepod (`${instance.port}` is a free
    /// port of the instance's own).
    #[serde(default)]
    pub spiced_args: Vec<String>,
    /// Starts a second `spiced` from the same spicepod alongside each
    /// instance's, with these arguments after its endpoint flags — a cluster
    /// executor beside a scheduler. `${instance.executor_port}` is a free port
    /// for it.
    #[serde(default)]
    pub executor_args: Option<Vec<String>>,
    /// Always run as a cluster: a scheduler with this many executors, over
    /// node mTLS with a CA and certificates generated for the run.
    #[serde(default)]
    pub cluster: Option<ClusterDefaults>,
    /// Why the script runs only as a single node: `--cluster` skips it with
    /// this reason. For what the runner cannot see in the spicepod up front,
    /// such as datasets a `spice` step adds while it runs.
    #[serde(default)]
    pub single_node: Option<String>,
    /// When the script runs as a cluster, the column each acceleration without
    /// `partition_by` is bucketed on, by dataset name (`*` for any other).
    #[serde(default)]
    pub cluster_partition_by: BTreeMap<String, String>,
    /// Run with no other script alongside under `--jobs`: for scripts whose
    /// timing or load would suffer from, or cause trouble for, neighbours.
    #[serde(default)]
    pub exclusive: bool,
    /// How the variants run: `side-by-side` runs them a step at a time, as
    /// one job, for scripts whose variants work together, such as a snapshot
    /// writer and its reader.
    #[serde(default)]
    pub run_variants: RunVariants,
}

/// How a script's variants run.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum RunVariants {
    /// One after another.
    #[default]
    OneAfterAnother,
    /// Side by side, a step at a time.
    SideBySide,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "kebab-case")]
pub struct ClusterDefaults {
    #[serde(default = "one")]
    pub executors: usize,
    /// Executors made ready but not started, for `add-executor` steps.
    #[serde(default)]
    pub spare: usize,
    /// Runs each executor in a container of its own (Linux only), writing
    /// shuffle output to its own `/tmp`, so executors read each other's
    /// shuffle output over the network, as they do on separate hosts.
    #[serde(default)]
    pub containers: bool,
}

fn one() -> usize {
    1
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TlsDefaults {
    pub ca: std::path::PathBuf,
}

fn yes() -> bool {
    true
}

impl Default for Defaults {
    fn default() -> Self {
        Self {
            expect: None,
            eventually: None,
            ready_timeout: None,
            query_timeout: None,
            also_http: false,
            also_async: false,
            compare_to: None,
            api_key: None,
            tls: None,
            spiced_args: Vec::new(),
            executor_args: None,
            cluster: None,
            single_node: None,
            cluster_partition_by: BTreeMap::new(),
            exclusive: false,
            run_variants: RunVariants::OneAfterAnother,
            compare_variants: true,
        }
    }
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "kebab-case")]
pub struct Expect {
    /// Compare with the same SQL run directly on this source.
    #[serde(default)]
    pub oracle: Option<String>,
    /// A literal answer: each row as a list of cells, compared as rendered
    /// strings. `null` is SQL NULL.
    #[serde(default)]
    pub rows: Option<Vec<Vec<Value>>>,
    /// The same instance's answer to the earlier query with this `id` — for
    /// "the old data is still served" while the oracle itself is down.
    #[serde(default)]
    pub same_as: Option<String>,
}

#[derive(Debug, Clone)]
pub struct Step {
    /// 1-based position in the script, for reports.
    pub index: usize,
    /// Identifies the check across runs, and across edits that move it: the
    /// action and its argument, with `#n` on the nth repeat. The
    /// expected-failure ledger keys entries by it.
    pub key: String,
    pub action: Action,
    /// Run the step only on these variants (all when empty).
    pub only: Vec<String>,
    /// Skip the step on these variants.
    pub except: Vec<String>,
    /// Run the step only in matrix combinations with these values.
    pub when: Map<String, Value>,
    /// Run the step only when the instance runs as a cluster (`true`: it
    /// has executors) or only when it does not (`false`).
    pub cluster: Option<bool>,
    /// With a `sidecar:`, which `spiced` the step reaches; unset, the one
    /// [`Action::default_tier`] names.
    pub on: Option<Tier>,
    /// For a query from a `corpus`, the position of that corpus in the
    /// script's steps: its queries share one `eventually` limit, counted from
    /// when the first of them starts, rather than taking one each.
    pub corpus: Option<usize>,
}

#[derive(Debug, Clone)]
pub enum Action {
    /// Start `spiced` and wait for `/v1/ready`.
    Start {
        ready_timeout: Option<Duration>,
        /// `false` waits only for `spiced` to answer HTTP, for a start whose
        /// datasets are expected not to become ready.
        wait_ready: bool,
        /// `false` waits for nothing, for a start that is expected not to
        /// serve yet; a later `wait-ready` waits for it.
        wait: bool,
        /// A change to the spicepod, kept for every later start.
        patch: Option<VariantSpec>,
        /// `spiced` must refuse to start: exit with a failure, before it
        /// answers `/health`, with a log matching this pattern.
        exits: Option<regex::Regex>,
    },
    /// Stop `spiced` with SIGTERM, escalating to SIGKILL.
    Stop,
    /// Kill `spiced` without letting it shut down.
    Kill {
        signal: KillSignal,
    },
    /// Stop (or kill), then start again.
    Restart {
        kill: Option<KillSignal>,
        ready_timeout: Option<Duration>,
        wait_ready: bool,
        patch: Option<VariantSpec>,
        /// `upgrade`: start again on the binary under test (from the one
        /// `--from` started the instance on).
        upgrade: bool,
        /// `downgrade`: start again on the binary the instance started on, the
        /// release `from:` or `--from` names, as a rollback does.
        downgrade: bool,
    },
    WaitReady {
        timeout: Duration,
    },
    /// Freeze `spiced` where it is, or, with a lock, at a moment it holds that
    /// lock file (or holds none of them), until `resume-spiced`.
    PauseSpiced(Option<PauseLock>),
    /// Let a paused `spiced` run again.
    ResumeSpiced,
    /// Change the running instance's spicepod file in place, without a
    /// restart (for a runtime started with `--pods-watcher-enabled`).
    EditSpicepod(VariantSpec),
    /// Write rows to a dataset with a Flight `DoPut`.
    FlightPut {
        dataset: String,
        rows: Vec<Vec<Value>>,
        /// Rows a source query returns instead: (source, SQL).
        from_source: Option<(String, String)>,
        /// The columns to write, in order. `None` writes the dataset's own schema, read
        /// with `GetSchema`; a dataset with no schema yet (a `sink` before its first
        /// write) needs them.
        columns: Option<arrow::datatypes::SchemaRef>,
        /// Send the same rows this many times; with `expect-error`, one of
        /// them must be refused.
        times: usize,
        key: crate::spiced::Key,
        expect_error: bool,
        error_contains: Option<String>,
    },
    /// Run a statement with Flight SQL `ExecuteUpdate`; `count` is the number
    /// of affected rows it must report.
    FlightExec {
        sql: String,
        count: Option<i64>,
        /// Run it this many times, one after another, and report their
        /// latency; `${i}` in the SQL is the run's number, from 1.
        times: Option<usize>,
        key: crate::spiced::Key,
        expect_error: bool,
        error_contains: Option<String>,
    },
    /// Kill one cluster executor.
    KillExecutor(ExecutorTarget),
    /// Freeze one cluster executor where it is (SIGSTOP, or `docker pause`
    /// for a container), keeping its connections and leases, until
    /// `resume-executors`.
    PauseExecutor(ExecutorTarget),
    /// Let every paused executor run again.
    ResumeExecutors,
    /// Wait until a running executor that is not paused holds the writer
    /// lease of a dataset in the object-native metastore, and, with `not`,
    /// is not that executor.
    WaitWriter {
        dataset: String,
        not: Option<ExecutorRef>,
        timeout: Duration,
    },
    /// Start every cluster executor that is not running, and wait for the
    /// scheduler to see them.
    StartExecutors,
    /// Start the next spare executor (`defaults.cluster.spare`): the cluster
    /// grows by one, and the step waits for the scheduler to register it.
    AddExecutor,
    StartSource(String),
    StopSource(String),
    PauseSource(String),
    UnpauseSource(String),
    /// Inject a fault on a `partitionable` source's connector path.
    ProxyFault {
        source: String,
        fault: ProxyFault,
    },
    /// Run statements on a source, in this instance's database.
    SourceExec {
        source: String,
        sql: Vec<String>,
    },
    Write {
        source: String,
        sql: Vec<String>,
        mirror: String,
        key: String,
    },
    Refresh {
        dataset: String,
        expect_error: bool,
        /// `false` triggers the refresh and moves on without its outcome.
        wait: bool,
        /// Overrides the dataset's `refresh_sql` for this refresh.
        refresh_sql: Option<String>,
        /// Refresh this many times, one after another, and report how long
        /// each took.
        times: Option<usize>,
        /// With `times`, a statement run on this source before each refresh,
        /// untimed, `${i}` in it the refresh's number: (source, SQL).
        drive: Option<(String, String)>,
    },
    Query(QueryStep),
    /// Run a statement (DML) through `spiced`.
    SpiceExec {
        sql: String,
        expect_error: bool,
        /// Text the error must contain.
        error_contains: Option<String>,
        /// Run it this many times, one after another, and report their
        /// latency; `${i}` in the SQL is the run's number, from 1.
        times: Option<usize>,
    },
    /// `EXPLAIN` (or `EXPLAIN ANALYZE`) a query and check the plan's text.
    Explain(ExplainStep),
    /// Check a dataset's status from `/v1/datasets?status=true`, and
    /// optionally the runtime's `/v1/ready`.
    AssertStatus(StatusStep),
    AssertLog(LogStep),
    Http(HttpStep),
    Background(BackgroundStep),
    /// Ternary logic partitioning over random predicates.
    Tlp(TlpStep),
    RandomQueries(RandomQueriesStep),
    /// Loads TPC-H at a scale into each named source.
    Dbgen {
        scale: f64,
        sources: Vec<String>,
    },
    /// Asks a source directly and checks its text answer.
    SourceQuery {
        source: String,
        sql: String,
        expect: SourceQueryExpectation,
        timing: Timing,
    },
    /// Deletes what `spiced` wrote in the instance's directory (its data,
    /// `.spice/`, metastore files), as if the instance had lost its disk,
    /// keeping the harness's own files (the spicepod, `spiced.log`) and the
    /// paths in `keep`, relative to the directory. Refused while `spiced` or
    /// an executor runs.
    WipeInstanceDir {
        keep: Vec<String>,
    },
    /// Checks the files under the instance's directory, by path relative to it,
    /// that no directory matches `lacks_dirs` (paths end in `/`), and that every
    /// file `unchanged_since` names (a `mark-files` id) is still there, unchanged.
    AssertFiles {
        contains: Vec<regex::Regex>,
        lacks: Vec<regex::Regex>,
        lacks_dirs: Vec<regex::Regex>,
        unchanged_since: Option<String>,
    },
    /// Keep the size and a digest of every file under the instance's directory
    /// whose relative path matches one of `matching` (every file when it is
    /// empty), for a later `assert-files: { unchanged-since: <id> }`.
    MarkFiles {
        id: String,
        matching: Vec<regex::Regex>,
    },
    StopBackground {
        id: String,
        /// Failures matching one of these do not fail the step.
        allow: Vec<regex::Regex>,
        /// A known defect's failures. Each is classified like an allowed one,
        /// so any other failure still fails the step first; when there are
        /// no others, the step fails once for these, with its own message,
        /// for a known-failing script's ledger.
        known: Vec<regex::Regex>,
        /// For a `lag` sampler: a source and a query answering the number of
        /// changed rows it must have sampled.
        expect_samples: Option<(String, String)>,
        /// For a `lag` sampler: the background, stopped before it, that wrote
        /// the stamped rows, whose iteration latencies bound how far each
        /// stamp precedes its commit.
        writer: Option<String>,
    },
    /// Runs the `spice` CLI against the instance's runtime, in the instance's
    /// directory, with `input` on its standard input.
    SpiceCli {
        args: Vec<String>,
        input: Option<String>,
        output_contains: Option<String>,
        expect_error: bool,
    },
    /// Run a sqllogictest file: its statements on the source (`setup`), or
    /// its queries through Spice, checked against the recorded answers.
    Slt(SltStep),
    /// Create a table on a source and fill it with seeded generated rows.
    Generate {
        source: String,
        /// The table spec as written; placeholders resolve per instance.
        spec: Value,
        /// Also write the same rows to this source, to answer for them.
        mirror: Option<String>,
    },
    /// Require at least `min` objects under a prefix of a files or object
    /// store source, counting only keys containing `contains` when it is set.
    AssertObjects {
        source: String,
        prefix: String,
        contains: Option<String>,
        min: usize,
        /// At most this many; `None` for no limit.
        max: Option<usize>,
        /// The last matching key in key order is at most this many bytes, such
        /// as the newest of objects named by a zero-padded number.
        last_max_bytes: Option<u64>,
        within: Option<Duration>,
    },
    /// Sample the objects under a prefix as a series over time, and require each
    /// sample within its bounds and the series not to trend upward.
    SampleObjects(ObjectSampling),
    /// Wait until a `/metrics` series meets a condition.
    WaitMetric(MetricWait),
    /// Keep a `/metrics` scrape to measure later changes from.
    MarkMetrics(String),
    /// Queries from many clients at once, every answer checked, with faults
    /// applied while they run.
    Load(LoadStep),
    Sleep(Duration),
}

/// Which cluster executor a step acts on.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ExecutorRef {
    /// By position, from 0.
    Index(usize),
    /// The executor that holds a dataset's writer lease in the object-native
    /// metastore.
    Writer(String),
    /// A running executor, not paused, that does not hold the dataset's
    /// writer lease.
    Replica(String),
    /// The executor an earlier step named with `as:`.
    Named(String),
}

impl std::fmt::Display for ExecutorRef {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Index(n) => write!(f, "{n}"),
            Self::Writer(d) => write!(f, "writer of {d}"),
            Self::Replica(d) => write!(f, "replica of {d}"),
            Self::Named(n) => write!(f, "'{n}'"),
        }
    }
}

impl ExecutorRef {
    /// `<n>`, or a mapping with one of `index`, `writer`, `replica` or
    /// `named`; other keys are left in `map` for the caller.
    fn parse(arg: Value, what: &str) -> Result<(Self, Map<String, Value>)> {
        const USAGE: &str = "an executor's position from 0, or one of `writer: <dataset>`, `replica: <dataset>`, `named: <name>`";
        let mut map = match arg {
            Value::Number(n) => {
                let n = n
                    .as_u64()
                    .and_then(|n| usize::try_from(n).ok())
                    .with_context(|| format!("{what} takes {USAGE}"))?;
                return Ok((Self::Index(n), Map::new()));
            }
            Value::Object(map) => map,
            other => bail!("{what} takes {USAGE}, not {other}"),
        };
        let mut found = Vec::new();
        for key in ["index", "writer", "replica", "named"] {
            if let Some(v) = map.remove(key) {
                found.push((key, v));
            }
        }
        let [(key, value)] = <[_; 1]>::try_from(found)
            .map_err(|_| anyhow!("{what} takes exactly one of {USAGE}"))?;
        let r = match (key, value) {
            ("index", v) => Self::Index(
                v.as_u64()
                    .and_then(|n| usize::try_from(n).ok())
                    .with_context(|| format!("{what}: `index` is a position from 0"))?,
            ),
            (key, Value::String(name)) => match key {
                "writer" => Self::Writer(name),
                "replica" => Self::Replica(name),
                _ => Self::Named(name),
            },
            (key, other) => bail!("{what}: `{key}` takes a name, not {other}"),
        };
        Ok((r, map))
    }
}

/// An executor a step acts on, and the name `as:` gives it for later steps.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExecutorTarget {
    pub executor: ExecutorRef,
    pub name: Option<String>,
}

impl ExecutorTarget {
    fn parse(arg: Value, what: &str) -> Result<Self> {
        let (executor, rest) = ExecutorRef::parse(arg, what)?;
        let mut rest = Opts(rest);
        let name = rest.string("as")?;
        rest.finish().with_context(|| what.to_string())?;
        Ok(Self { executor, name })
    }
}

/// Which logs an `assert-log` reads besides the instance's own.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub enum ExecutorLogs {
    /// Only the instance's `spiced.log`.
    #[default]
    None,
    /// Also each executor's log, every one of which must pass on its own.
    Each,
    /// The executors' logs taken together, instead of the instance's: a
    /// `count` counts the lines of all of them.
    Sum,
    /// One executor's log, instead of the instance's.
    One(ExecutorRef),
}

#[derive(Debug, Clone)]
pub enum SourceQueryExpectation {
    Rows(Vec<Vec<Value>>),
    Count(LineCount),
}

/// A fault the partition proxy injects; see `tools/spicescript/README.md`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ProxyFault {
    Partition,
    Heal,
    Stall,
    Throttle(NonZeroU64),
    Unthrottle,
}

impl Action {
    /// Whether the step starts, stops or waits on processes: on an
    /// instance with a sidecar these reach the upstream unless they say
    /// `on: sidecar`, and every other step reaches the sidecar.
    pub fn is_lifecycle(&self) -> bool {
        matches!(
            self,
            Self::Start { .. }
                | Self::Stop
                | Self::Kill { .. }
                | Self::Restart { .. }
                | Self::WaitReady { .. }
                | Self::PauseSpiced(_)
                | Self::ResumeSpiced
                | Self::KillExecutor(_)
                | Self::PauseExecutor(_)
                | Self::ResumeExecutors
                | Self::WaitWriter { .. }
                | Self::StartExecutors
                | Self::AddExecutor
                | Self::EditSpicepod(_)
        )
    }

    /// The `spiced` a step reaches on an instance with a sidecar when it
    /// names none: the application talks to the sidecar, and processes are
    /// started and stopped from the upstream.
    pub fn default_tier(&self) -> Tier {
        if self.is_lifecycle() {
            Tier::Upstream
        } else {
            Tier::Sidecar
        }
    }
}

/// `load`: queries from `clients` concurrent clients until `end`, every
/// answer compared with its expected one, and `faults` run at their offsets
/// while the load goes on.
#[derive(Debug, Clone)]
pub struct LoadStep {
    pub queries: Vec<LoadQuery>,
    /// The corpus file the queries came from, for reports.
    pub corpus: Option<String>,
    pub clients: usize,
    pub end: LoadEnd,
    /// The expectation of every query that names none; default
    /// `defaults.expect`.
    pub expect: Option<Expect>,
    /// How long one query may take before it counts as failed; default
    /// `defaults.query-timeout`, else 120 s.
    pub query_timeout: Option<Duration>,
    /// Steps run while the load goes on, in order of their offsets.
    pub faults: Vec<Fault>,
    /// How long after each fault ends errors are still allowed.
    pub recover_within: Option<Duration>,
    pub min_qps: Option<f64>,
    pub max_p99: Option<Duration>,
    pub max_p999: Option<Duration>,
}

/// One query of a load, with what its answers must be.
#[derive(Debug, Clone)]
pub struct LoadQuery {
    /// What reports call it: its corpus file's name, if it has one.
    pub name: Option<String>,
    pub sql: String,
    pub oracle_sql: Option<String>,
    pub expect: Option<Expect>,
    pub expect_empty: bool,
}

/// When a load stops starting queries.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LoadEnd {
    /// After this long.
    Duration(Duration),
    /// After this many queries, across all clients.
    Count(u64),
}

/// A step a load runs `at` this long after it started.
#[derive(Debug, Clone)]
pub struct Fault {
    pub at: Duration,
    pub step: Step,
}

#[derive(Debug, Clone)]
pub struct ExplainStep {
    pub sql: String,
    pub analyze: bool,
    /// Substrings the plan must contain, such as `lookup_index=o_custkey`.
    pub contains: Vec<String>,
    /// Substrings the plan must not contain.
    pub omits: Vec<String>,
    /// `eventually` retries the check until it holds, for a plan that changes
    /// as background work (an index build) finishes; `consistently` requires it
    /// to hold throughout.
    pub timing: Timing,
}

/// `sample-objects`: the object count and bytes under a prefix of a files or
/// object store source, every `every` for `duration`.
#[derive(Debug, Clone)]
pub struct ObjectSampling {
    pub source: String,
    pub prefix: String,
    /// Count only keys containing this text.
    pub contains: Option<String>,
    pub every: Duration,
    pub duration: Duration,
    /// Every sample holds at most this many objects.
    pub max_objects: Option<usize>,
    /// Every sample holds at most this many bytes.
    pub max_bytes: Option<u64>,
}

#[derive(Debug, Clone)]
pub struct MetricWait {
    /// Series name, as exported.
    pub name: String,
    /// Label values the series must have; the matching series are summed.
    pub labels: BTreeMap<String, String>,
    /// Only the series of this cluster executor, which the scheduler's
    /// `/metrics` labels with its `node_id`.
    pub executor: Option<ExecutorRef>,
    pub condition: MetricCondition,
    pub timeout: Duration,
    /// Keep writing new data while waiting, so a condition that needs new
    /// data (a compaction) is bounded by how much was written, not by time.
    pub drive: Option<Drive>,
}

#[derive(Debug, Clone)]
pub struct Drive {
    pub source: String,
    /// Run once per round; `${round}` is the round number, from 1.
    pub sql: String,
    pub every: Duration,
    /// Give up after this many rounds without the condition.
    pub rounds: u32,
}

#[derive(Debug, Clone)]
pub enum MetricCondition {
    Above(f64),
    Below(f64),
    /// Below the sum of another series (for "permits in use" as
    /// `available < total`).
    BelowMetric(String),
    /// Higher than at `mark-metrics: since`, where an absent series counts as
    /// 0 (or than when the step started).
    Increases {
        since: Option<String>,
    },
    /// Exactly `amount` higher than at `mark-metrics: since` (or than when
    /// the step started).
    IncreasedBy {
        amount: f64,
        since: Option<String>,
    },
    /// At most `amount` higher than at `mark-metrics: since`, read once: a
    /// counter does not come back down, so waiting cannot change the answer.
    /// An absent series counts as 0 at either end, since a counter is
    /// published only once it first moves.
    IncreasedAtMost {
        amount: f64,
        since: String,
    },
    /// No series with this name and labels is published.
    Absent,
}

#[derive(Debug, Clone)]
pub struct SltStep {
    pub file: String,
    pub source: String,
    /// `skipif`/`onlyif` labels; default: the source's (`postgresql`, `mysql`).
    pub labels: Option<Vec<String>>,
    pub setup: bool,
    /// Error messages (substrings) Spice is known to give for queries the
    /// source answers: counted and reported as `known`, not as failures.
    pub known_errors: Vec<String>,
}

#[derive(Debug, Clone)]
pub struct StatusStep {
    pub dataset: String,
    /// `Ready`, `Error`, `Refreshing`, …
    pub status: Option<String>,
    pub message_contains: Option<String>,
    /// Whether `/v1/ready` must answer ready (`true`) or not ready (`false`).
    pub ready: Option<bool>,
    /// Fields of the dataset's status that must be set, or must be absent.
    pub has: Vec<String>,
    pub lacks: Vec<String>,
    /// Fields of the dataset's status that must equal these strings, which
    /// take placeholders (`${instances.<variant>.id}`).
    pub fields: BTreeMap<String, String>,
    pub timing: Timing,
}

/// Random predicates whose three partitions must add up to the table.
#[derive(Debug, Clone)]
pub struct TlpStep {
    pub table: String,
    pub seed: u64,
    pub queries: u64,
    pub depth: u32,
    /// A numeric column whose count, sum, min and max must also add up.
    pub aggregate: Option<String>,
    /// A source answering the same SQL, to compare the partitions with.
    pub oracle: Option<String>,
    /// Columns left out of the predicates.
    pub skip_columns: Vec<String>,
    /// Known defects the predicates steer clear of (`avoid: [not, …]`).
    pub avoid: crate::tlp::Avoid,
}

/// Query transports available to random protocol comparisons.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum QueryProtocol {
    Flight,
    FlightSql,
    Http,
}

/// Random queries compared with an oracle or across protocols.
#[derive(Debug, Clone)]
pub struct RandomQueriesStep {
    pub tables: Vec<String>,
    pub seed: u64,
    pub queries: u64,
    /// How many relations deep a query nests.
    pub depth: u32,
    pub oracle: Option<String>,
    /// Transports that must return the same rows for each generated query.
    pub protocols: Vec<QueryProtocol>,
    /// Equalities two of the tables may be joined on, `a.x = b.y`.
    pub joins: Vec<String>,
    pub skip_columns: Vec<String>,
    pub avoid: crate::tlp::Avoid,
}

/// Work repeated in the background while later steps run.
#[derive(Debug, Clone)]
pub struct BackgroundStep {
    pub id: String,
    pub work: BackgroundWork,
    /// Loops running the work side by side.
    pub concurrency: usize,
    /// How often each loop runs it; back to back when unset.
    pub every: Option<Duration>,
    /// For a query: the one row every answer must be, by column name, so an
    /// invariant that a concurrent change could break is checked on every
    /// iteration.
    pub expect: Option<BTreeMap<String, Option<String>>>,
    /// For a query: an iteration whose answer takes longer fails.
    pub query_timeout: Option<Duration>,
    /// For a query: a numeric column of its one row to sample on every
    /// iteration; `stop-background` prints the samples' count, P99, P99.9 and
    /// maximum, and fails when one reached `below`.
    pub measure: Option<Measure>,
}

/// A numeric column a background query samples.
#[derive(Debug, Clone)]
pub struct Measure {
    pub column: String,
    /// Every sample must be under this.
    pub below: Option<f64>,
}

#[derive(Debug, Clone)]
pub enum BackgroundWork {
    /// A statement through Spice's `/v1/sql`.
    Query(String),
    SourceExec {
        source: String,
        sql: String,
    },
    /// A query through `/v1/sql` that samples how long changes take to become
    /// visible: each answer row is a change, `stamp_us` the host time in
    /// microseconds its writer stamped it with, and `${since}` the greatest
    /// stamp seen so far.
    Lag(String),
    /// OTLP/HTTP log exports to `/v1/logs`, JSON encoded: `exports` in all,
    /// shared out among the loops, each of `records` records whose bodies
    /// are `<variant>/<id>/<export>/<record>`, unique within a script. Each
    /// export must be accepted (2xx), so once the loops are done the
    /// instance has acknowledged exactly `exports` x `records` records.
    OtlpLogs {
        exports: u64,
        records: u64,
    },
    /// OTLP/HTTP metric exports to `/v1/metrics`, JSON encoded, shared out
    /// as [`Self::OtlpLogs`] are: each is one gauge named
    /// `<variant>/<id>/<export>`, unique within a script, with `points` data
    /// points at the time it is sent, numbered from 0 by their `point`
    /// attribute. Each export must be accepted (2xx).
    OtlpMetrics {
        exports: u64,
        points: u64,
    },
}

impl BackgroundWork {
    pub fn describe(&self) -> String {
        match self {
            Self::Query(sql) => format!("query {sql}"),
            Self::SourceExec { source, sql } => format!("source-exec {source}: {sql}"),
            Self::Lag(sql) => format!("lag {sql}"),
            Self::OtlpLogs { exports, records } => {
                format!("otlp-logs {exports} exports of {records} records")
            }
            Self::OtlpMetrics { exports, points } => {
                format!("otlp-metrics {exports} exports of {points} points")
            }
        }
    }
}

/// One HTTP request to the runtime and what its response must carry.
#[derive(Debug, Clone)]
pub struct HttpStep {
    pub method: String,
    pub path: String,
    /// URL query parameters, encoded and appended to `path`.
    pub query: Vec<(String, String)>,
    pub headers: Vec<(String, String)>,
    pub body: Option<String>,
    /// The body as bytes, for one that is not text (`body-hex`), such as protobuf.
    pub body_bytes: Option<Vec<u8>>,
    pub status: Option<u16>,
    /// Response headers that must be present, each holding the value given
    /// (as a substring, so a list-valued header such as `vary` matches one
    /// entry).
    pub expect_headers: Vec<(String, String)>,
    /// Response headers that must be present, with a value matching the
    /// pattern given (anchor it with `^…$` for an exact value).
    pub headers_match: Vec<(String, regex::Regex)>,
    /// Response headers that must be absent.
    pub lacks_headers: Vec<String>,
    pub body_contains: Option<String>,
    /// The bytes the body must be, each of them (`expect: { body-hex }`), for a body that
    /// is not text.
    pub expect_body_bytes: Option<Vec<u8>>,
    /// Patterns the body must match, and must not match.
    pub body_matches: Vec<regex::Regex>,
    pub body_lacks: Vec<regex::Regex>,
    /// Predicates over the body parsed as JSON.
    pub json: Vec<crate::json_assert::JsonAssertion>,
    /// Values of the JSON body kept for later steps, by name and JSON Pointer:
    /// a later step reads one as `${captured.<name>}`.
    pub capture: Vec<(String, String)>,
    pub timing: Timing,
    /// The API key the request presents (`api-key: none` for none).
    pub key: crate::spiced::Key,
    /// Nothing answers: the connection is refused (`expect: { refused: true }`).
    pub refused: bool,
    /// Send the request and go on to the next step without waiting for the
    /// response; `stop-background: <id>` waits for it and checks it.
    pub background: Option<String>,
}

/// Checks the instance's `spiced.log`, or one cluster executor's, across every start.
#[derive(Debug, Clone)]
pub struct LogStep {
    /// No line reports an error or a failure (`error` or `failed`, in any
    /// case) unless an `allow` pattern matches it.
    pub clean: bool,
    pub allow: Vec<regex::Regex>,
    /// A line matches each of these.
    pub contains: Vec<regex::Regex>,
    /// No line matches any of these.
    pub lacks: Vec<regex::Regex>,
    /// The number of lines matching each pattern.
    pub count: Vec<(regex::Regex, LineCount)>,
    pub executors: ExecutorLogs,
    pub timing: Timing,
}

/// How many log lines a `count` pattern should match: `3`, `'>=3'` or `'<=3'`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LineCount {
    Exactly(usize),
    AtLeast(usize),
    AtMost(usize),
}

impl LineCount {
    pub fn holds(self, n: usize) -> bool {
        match self {
            Self::Exactly(want) => n == want,
            Self::AtLeast(want) => n >= want,
            Self::AtMost(want) => n <= want,
        }
    }

    pub(crate) fn parse(value: &Value) -> Result<Self> {
        let text = match value {
            Value::Number(n) => n.to_string(),
            Value::String(s) => s.trim().to_string(),
            _ => bail!("a `count` is a number or '>=N' / '<=N', not {value}"),
        };
        let number = |digits: &str| -> Result<usize> {
            digits
                .trim()
                .parse()
                .with_context(|| format!("a `count` is a number or '>=N' / '<=N', not '{text}'"))
        };
        Ok(if let Some(rest) = text.strip_prefix(">=") {
            Self::AtLeast(number(rest)?)
        } else if let Some(rest) = text.strip_prefix("<=") {
            Self::AtMost(number(rest)?)
        } else {
            Self::Exactly(number(&text)?)
        })
    }
}

impl std::fmt::Display for LineCount {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Exactly(n) => write!(f, "{n}"),
            Self::AtLeast(n) => write!(f, ">= {n}"),
            Self::AtMost(n) => write!(f, "<= {n}"),
        }
    }
}

/// The lock files that choose the moment `pause-spiced` freezes at.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PauseLock {
    /// An absolute path; `*` in a component matches any run of characters.
    pub path: String,
    /// `while-locked`: freeze while a matching file is locked;
    /// `while-unlocked`: while none is.
    pub locked: bool,
    /// How long to look for such a moment.
    pub timeout: Duration,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum KillSignal {
    Kill,
    /// SIGSTOP first, so the process is frozen at a stable point, then SIGKILL.
    StopThenKill,
}

#[derive(Debug, Clone, Copy, Default, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Comparison {
    #[default]
    Approximate,
    Exact,
}

#[derive(Debug, Clone)]
pub struct QueryStep {
    /// Compare this query over these transports; omitted keeps the existing path.
    pub protocols: Option<Vec<QueryProtocol>>,
    /// Names the answer, so a later query can expect `same-as` it.
    pub id: Option<String>,
    pub sql: String,
    /// Stored values can require exact equality instead of floating tolerance.
    pub comparison: Comparison,
    /// The SQL to send to the oracle, when its dialect needs a different text.
    pub oracle_sql: Option<String>,
    pub expect: Option<Expect>,
    pub timing: Timing,
    /// Two empty answers agree without comparing anything, so they fail unless
    /// the script says an empty answer is the point.
    pub expect_empty: bool,
    pub expect_error: bool,
    /// Text the error must contain (`expect-error: "<text>"`).
    pub error_contains: Option<String>,
    /// Print the answer, for exploring what Spice returns.
    pub show: bool,
    /// What the SQL sent to the source must and must not contain, by place.
    pub sent: Vec<SentCheck>,
    /// The API key the query presents (`api-key: none` for none).
    pub key: crate::spiced::Key,
    /// Bind these values and run the query as a Flight SQL prepared
    /// statement (`$1`/`?` placeholders), instead of a plain query.
    pub parameters: Option<Vec<Value>>,
    /// Run the query as a Flight SQL prepared statement on this named
    /// session, kept for later queries naming it (`PREPARE` then `EXECUTE`).
    pub session: Option<String>,
}

#[derive(Debug, Clone, Copy, serde::Deserialize, serde::Serialize)]
#[serde(rename_all = "snake_case")]
pub enum PlanEvaluation {
    Federated,
    Cayenne,
}

/// At a place (variant and matrix conditions), what the query's plan, or the
/// SQL it sends to its source, must contain: a fragment (`sends`, `plan-has`),
/// no such fragment (`keeps`, `plan-lacks`), or the fragment exactly `count`
/// times (`plan-count`).
#[derive(Debug, Clone, serde::Deserialize, serde::Serialize)]
pub struct SentCheck {
    /// A structural requirement on every operator / source of the physical plan.
    #[serde(default)]
    pub evaluation: Option<PlanEvaluation>,
    pub place: Vec<String>,
    pub fragment: String,
    /// Whether the fragment must appear (`count` takes precedence).
    pub sent: bool,
    /// Check the whole `EXPLAIN` output rather than the SQL sent.
    #[serde(default)]
    pub whole_plan: bool,
    #[serde(default)]
    pub count: Option<usize>,
}

#[derive(Debug, Clone, Copy)]
pub enum Timing {
    Once,
    /// Retry until it matches or the duration passes.
    Eventually(Duration),
    /// Must match on every attempt for the whole duration.
    Consistently(Duration),
}

impl Script {
    /// Whether the script's instances act on shared state: they share a
    /// source's namespace, an object store's shared bucket, or name each
    /// other's instance ids, as replicas of one acceleration do. Instances of
    /// two `--spiced` targets would then join one replica set, so such a
    /// script runs one target at a time.
    pub fn shares_state_across_instances(&self) -> bool {
        self.names_shared_state || self.sources.values().any(|source| source.shared)
    }

    /// The sidecar an instance of `variant` runs beside it: the variant's
    /// own, else the script's.
    pub fn sidecar_of<'a>(&'a self, variant: &'a VariantSpec) -> Option<&'a SidecarSpec> {
        variant.sidecar.as_ref().or(self.sidecar.as_ref())
    }

    /// The cluster an instance of `variant` runs as, unless `--cluster` asks
    /// for one: the variant's own, else `defaults.cluster`.
    pub fn cluster_of<'a>(&'a self, variant: &'a VariantSpec) -> Option<&'a ClusterDefaults> {
        variant.cluster.as_ref().or(self.defaults.cluster.as_ref())
    }

    /// Whether any instance runs a sidecar.
    pub fn any_sidecar(&self) -> bool {
        self.sidecar.is_some() || self.variants.values().any(|v| v.sidecar.is_some())
    }

    /// Loads a script file. It must record its run time (`duration`), unless
    /// `duration_optional` (a run that records durations, which is how a new
    /// script gets one).
    pub fn load(path: &Path, duration_optional: bool) -> Result<Self> {
        let text = std::fs::read_to_string(path)
            .with_context(|| format!("Failed to read script {}", path.display()))?;
        let base = path.parent().unwrap_or_else(|| Path::new("."));
        let shared = SharedVariants::find(base)?;
        let mut script = Self::parse_in(&text, base, &shared)
            .with_context(|| format!("Invalid script {}", path.display()))?;
        script.dir = base.to_path_buf();
        script.file_stem = path
            .file_stem()
            .map_or_default(|s| s.to_string_lossy().into_owned());
        script.path = path.to_path_buf();
        if let Some(duration) = script.duration {
            check_duration_line(&text, duration)
                .with_context(|| format!("Invalid script {}", path.display()))?;
        }
        ensure!(
            duration_optional || script.duration.is_some(),
            "Script {} has no recorded `duration`. Run it with --record-durations to record one.",
            path.display()
        );
        Ok(script)
    }

    /// The `requires-env` variables that are unset or empty here.
    pub fn missing_env(&self) -> Vec<String> {
        self.requires_env
            .iter()
            .filter(|name| std::env::var_os(name).is_none_or(|value| value.is_empty()))
            .cloned()
            .collect()
    }

    /// Records how long the script at `path` took, in whole seconds rounded
    /// up, in its `duration` line.
    pub fn record_duration(path: &Path, took: Duration) -> Result<()> {
        let seconds = took.as_secs() + u64::from(took.subsec_nanos() > 0);
        let text = std::fs::read_to_string(path)
            .with_context(|| format!("Failed to read script {}", path.display()))?;
        let text = set_duration(&text, seconds)
            .with_context(|| format!("Failed to record the duration of {}", path.display()))?;
        std::fs::write(path, text).with_context(|| format!("Failed to write {}", path.display()))
    }

    /// Keeps only the matrix values and variants `selection` names, and
    /// records what it left out. `false` when the script has none of a
    /// requested key's values, or none of the variants: it is not run.
    pub fn select(&mut self, selection: &Selection) -> bool {
        if selection.is_empty() {
            return true;
        }
        let all_runs = self.run_labels();
        for (key, keep) in &selection.matrix {
            let Some(values) = self.matrix.get_mut(key) else {
                return false;
            };
            values.retain(|v| keep.contains(&matrix_value_text(v)));
            if values.is_empty() {
                return false;
            }
        }
        if !selection.variants.is_empty() {
            let dropped: Vec<String> = self
                .variants
                .keys()
                .filter(|n| !selection.variants.contains(n))
                .cloned()
                .collect();
            if dropped.len() == self.variants.len() {
                return false;
            }
            for name in dropped {
                self.variants.shift_remove(&name);
                self.left_out.variants.insert(name);
            }
        }
        let kept: std::collections::BTreeSet<String> = self.run_labels().into_iter().collect();
        self.left_out.runs = all_runs.into_iter().filter(|r| !kept.contains(r)).collect();
        !kept.is_empty()
    }

    /// `--only-tag` and `--exclude-tag` applied to this script, keeping the
    /// variants they select: whether any run is left. A variant's runs carry
    /// the script's tags and the variant's own, so `--exclude-tag long` leaves
    /// out a `long` variant and runs the rest, and `--only-tag long` runs only
    /// the `long` variants of a script that is not itself `long`. The variants
    /// left out are recorded as [`Script::select`] records them, and their
    /// names returned in `dropped`.
    pub fn select_tags(
        &mut self,
        only: &[Tag],
        exclude: &[Tag],
        dropped: &mut Vec<String>,
    ) -> bool {
        let any = |tags: &[Tag], of: &[Tag]| of.iter().any(|tag| tags.contains(tag));
        let all_runs = self.run_labels();
        if any(&self.tags, exclude) {
            return false;
        }
        let script_selected = only.is_empty() || any(&self.tags, only);
        if self.variants.is_empty() {
            return script_selected;
        }
        let left_out: Vec<String> = self
            .variants
            .iter()
            .filter(|(_, v)| any(&v.tags, exclude) || !(script_selected || any(&v.tags, only)))
            .map(|(name, _)| name.clone())
            .collect();
        // Without variants the script would run its spicepod as written, which
        // is not what the tags selected.
        if left_out.len() == self.variants.len() {
            return false;
        }
        for name in left_out {
            self.variants.shift_remove(&name);
            self.left_out.variants.insert(name.clone());
            dropped.push(name);
        }
        // A combination whose every variant was left out runs nothing.
        let kept: std::collections::BTreeSet<String> = self.run_labels().into_iter().collect();
        self.left_out
            .runs
            .extend(all_runs.into_iter().filter(|r| !kept.contains(r)));
        !kept.is_empty()
    }

    /// The matrix combinations that run: each that some variant runs in (by
    /// its `when:`), or every one for a script without variants.
    pub fn combinations(&self) -> Vec<Map<String, Value>> {
        matrix_combinations(&self.matrix)
            .into_iter()
            .filter(|combo| {
                self.variants.is_empty()
                    || self.variants.values().any(|v| when_matches(&v.when, combo))
            })
            .collect()
    }

    /// The label of each matrix combination's run, `name[key=value,…]`.
    pub fn run_labels(&self) -> Vec<String> {
        self.combinations()
            .iter()
            .map(|combo| self.run_label(combo))
            .collect()
    }

    /// A matrix combination's run, as failures and the ledger name it:
    /// `name[key=value,…]` with the keys in alphabetical order, or the name
    /// alone without a matrix. The keys are sorted here rather than taken in
    /// the map's order, which `serde_json`'s `preserve_order` feature changes
    /// whenever a build also links a crate that enables it.
    pub fn run_label(&self, combo: &Map<String, Value>) -> String {
        let mut pairs: Vec<(&String, &Value)> = combo.iter().collect();
        pairs.sort_unstable_by_key(|(k, _)| *k);
        let combo_label = pairs
            .iter()
            .map(|(k, v)| format!("{k}={}", matrix_value_text(v)))
            .collect::<Vec<_>>()
            .join(",");
        if combo_label.is_empty() {
            self.name.clone()
        } else {
            format!("{}[{combo_label}]", self.name)
        }
    }

    pub fn render_from(&self, combo: &Map<String, Value>) -> Result<Option<String>> {
        self.from
            .as_deref()
            .map(|from| {
                crate::template::substitute_text(from, &serde_json::json!({ "matrix": combo }))
            })
            .transpose()
    }

    #[cfg(test)]
    pub fn parse(text: &str) -> Result<Self> {
        Self::parse_in(text, Path::new("."), &SharedVariants::default())
    }

    /// Parses a script whose `corpus` paths are relative to `base`, and
    /// whose variants may name one of `shared`.
    pub fn parse_in(text: &str, base: &Path, shared: &SharedVariants) -> Result<Self> {
        let mut root: Value = yaml::from_str(text)?;
        let steps = root
            .as_object_mut()
            .context("A script must be a YAML mapping")?
            .remove("steps")
            .context("A script needs `steps`")?;
        expand_shared_variants(&mut root, shared)?;
        // The script's own text holds its steps; the expanded tree holds what a
        // named variant from the variants file brings in.
        let names_shared_state = {
            let expanded = root.to_string();
            [text, expanded.as_str()]
                .iter()
                .any(|source| source.contains(".shared_bucket") || source.contains("${instances."))
        };
        let has_tags = root.as_object().is_some_and(|map| map.contains_key("tags"));
        let mut script: Script = serde_json::from_value(root)?;
        script.names_shared_state = names_shared_state;
        if has_tags {
            check_tags_on_one_line(text)?;
        }
        for (i, tag) in script.tags.iter().enumerate() {
            ensure!(
                !script.tags[..i].contains(tag),
                "Duplicate tag `{}`; list each tag only once",
                tag.to_possible_value()
                    .map_or_else(String::new, |value| value.get_name().to_string())
            );
        }
        ensure!(
            script.defaults.single_node.is_none()
                || (script.defaults.cluster.is_none() && script.defaults.executor_args.is_none()),
            "`defaults.single-node` contradicts `defaults.cluster` and `defaults.executor-args`, \
             which run the script with executors; keep one"
        );
        for (name, variant) in &script.variants {
            ensure!(
                !variant.tags.contains(&Tag::MacosSmoke),
                "variant '{name}' is tagged `macos-smoke`, which selects whole scripts; tag the script"
            );
            for (i, tag) in variant.tags.iter().enumerate() {
                ensure!(
                    !variant.tags[..i].contains(tag),
                    "variant '{name}' lists tag `{}` twice",
                    tag.to_possible_value()
                        .map_or_else(String::new, |v| v.get_name().to_owned())
                );
            }
            if variant.cluster.is_some() {
                ensure!(
                    script.defaults.single_node.is_none(),
                    "variant '{name}' runs as a cluster, which contradicts `defaults.single-node`; keep one"
                );
                ensure!(
                    script.defaults.executor_args.is_none(),
                    "variant '{name}' runs as a cluster, which contradicts `defaults.executor-args`; keep one"
                );
            }
        }
        for name in &script.requires_env {
            ensure!(
                !name.is_empty() && name.chars().all(|c| c.is_ascii_alphanumeric() || c == '_'),
                "`requires-env` names environment variables, not `{name}`"
            );
        }
        if script.tags.contains(&Tag::MacosSmoke) {
            for (name, source) in &script.sources {
                ensure!(
                    IN_PROCESS_SOURCES.contains(&source.kind.as_str()),
                    "Source `{name}` is `{}`, which runs in Docker, but the script is tagged \
                     `macos-smoke` and the macOS runners have no Docker; use a `files`, \
                     `mock-http` or `duckdb` source, or drop the tag",
                    source.kind
                );
            }
        }
        let Value::Array(steps) = steps else {
            bail!("`steps` must be a list");
        };
        let mut expanded = Vec::new();
        for (i, mut step) in steps.into_iter().enumerate() {
            let context = || format!("step {}", i + 1);
            read_sql_files(&mut step, base).with_context(context)?;
            if let Some(corpus) = step.get("corpus") {
                expanded.extend(
                    expand_corpus(corpus, &step, base)
                        .with_context(context)?
                        .into_iter()
                        .map(|query| Step {
                            corpus: Some(i),
                            ..query
                        }),
                );
            } else {
                expanded.push(parse_step(0, step, base).with_context(context)?);
            }
        }
        // Number after expanding, so a corpus's queries report and compare
        // as steps of their own.
        let mut seen: std::collections::HashMap<String, usize> = std::collections::HashMap::new();
        for (i, step) in expanded.iter_mut().enumerate() {
            step.index = i + 1;
            // A fault reports as part of its load.
            if let Action::Load(load) = &mut step.action {
                for fault in &mut load.faults {
                    fault.step.index = i + 1;
                }
            }
            let n = seen.entry(step.key.clone()).or_default();
            *n += 1;
            if *n > 1 {
                step.key = format!("{} #{n}", step.key);
            }
        }
        script.steps = expanded;
        if script.from.is_some() {
            ensure!(
                script
                    .steps
                    .iter()
                    .any(|s| matches!(s.action, Action::Restart { upgrade: true, .. })),
                "`from:` names a release to upgrade from, but the script has no `upgrade` step, so it would run entirely on that release"
            );
            // Check placeholders even when a matrix dimension is empty.
            if let Some(from) = &script.from {
                for tail in from.split("${matrix.").skip(1) {
                    let key = tail.split('}').next().unwrap_or(tail);
                    ensure!(
                        script.matrix.contains_key(key),
                        "`from:` placeholder '${{matrix.{key}}}' names unknown matrix key '{key}'"
                    );
                }
            }
            for combo in matrix_combinations(&script.matrix) {
                if let Some(from) = script.render_from(&combo)? {
                    crate::release::validate(&from)?;
                }
            }
        }
        for sidecar in script
            .sidecar
            .iter()
            .chain(script.variants.values().filter_map(|v| v.sidecar.as_ref()))
        {
            ensure!(
                !sidecar
                    .args
                    .iter()
                    .any(|a| a == "--role" || a.starts_with("--role=")),
                "`sidecar.args` cannot choose a `--role`: set `sidecar.role` (`sidecar`, the default, or `server`)"
            );
        }
        let mut ids = std::collections::BTreeSet::new();
        // Each background's id, and whether it is a `lag` sampler.
        let mut backgrounds = std::collections::BTreeMap::new();
        // Every id any `lag` background has used, whether or not a later
        // declaration (which may never run) reuses it.
        let mut lag_ids = std::collections::BTreeSet::new();
        // A load's faults are steps too, checked as the steps around them.
        let nested: Vec<&Step> = script
            .steps
            .iter()
            .flat_map(|step| {
                let faults = match &step.action {
                    Action::Load(load) => load.faults.iter().map(|f| &f.step).collect(),
                    _ => Vec::new(),
                };
                std::iter::once(step).chain(faults)
            })
            .collect();
        for step in nested {
            if step.on.is_some() && !script.any_sidecar() {
                bail!(
                    "step {} says `on:`, which chooses between an instance and its sidecar, but neither the script nor a variant declares a `sidecar:`",
                    step.index
                );
            }
            if let Action::Load(load) = &step.action {
                for q in &load.queries {
                    if let Some(target) = q.expect.as_ref().and_then(|e| e.same_as.as_ref())
                        && !ids.contains(target)
                    {
                        bail!(
                            "step {} expects `same-as: {target}`, but no earlier query has that id",
                            step.index
                        );
                    }
                }
            }
            if let Action::Background(b) = &step.action {
                let lag = matches!(b.work, BackgroundWork::Lag(_));
                if lag {
                    lag_ids.insert(b.id.clone());
                }
                backgrounds.insert(b.id.clone(), lag);
            }
            // A `lag` sampler's own checks run after its errors are
            // classified, so a known failure would hide them.
            if let Action::StopBackground { id, known, .. } = &step.action
                && !known.is_empty()
            {
                ensure!(
                    !lag_ids.contains(id),
                    "step {}: `known` does not apply to a `lag` background, whose own checks it would hide",
                    step.index
                );
            }
            if let Action::Http(HttpStep {
                background: Some(id),
                ..
            }) = &step.action
            {
                backgrounds.insert(id.clone(), false);
            }
            if let Action::StopBackground {
                id,
                expect_samples,
                writer,
                ..
            } = &step.action
                && (expect_samples.is_some() || writer.is_some())
            {
                ensure!(
                    backgrounds.get(id) == Some(&true),
                    "step {}: `expect-samples` and `writer` apply to a `lag` background, and no earlier `lag` background has the id '{id}'",
                    step.index
                );
                if let Some(writer) = writer {
                    ensure!(
                        backgrounds.contains_key(writer),
                        "step {}: `writer: {writer}` names no earlier background",
                        step.index
                    );
                }
            }
            if let Action::Query(q) = &step.action {
                if let Some(target) = q.expect.as_ref().and_then(|e| e.same_as.as_ref())
                    && !ids.contains(target)
                {
                    bail!(
                        "step {} expects `same-as: {target}`, but no earlier query has that id",
                        step.index
                    );
                }
                if let Some(id) = &q.id
                    && !ids.insert(id.clone())
                {
                    bail!("step {} reuses query id '{id}'", step.index);
                }
            }
            for key in step.when.keys() {
                if !script.matrix.contains_key(key) {
                    bail!(
                        "step {} has `when: {key}`, which is not a matrix key",
                        step.index
                    );
                }
            }
            for (key, names) in [("only", &step.only), ("except", &step.except)] {
                for name in names {
                    if !script.variants.contains_key(name) {
                        bail!(
                            "step {} names unknown variant '{name}' in `{key}`",
                            step.index
                        );
                    }
                }
            }
        }
        Ok(script)
    }
}

/// `api-key: none` presents no key, any other value presents that key, and
/// no `api-key` presents the script's own.
fn api_key_choice(value: Option<String>) -> crate::spiced::Key {
    match value {
        None => crate::spiced::Key::Default,
        Some(key) if key == "none" => crate::spiced::Key::None,
        Some(key) => crate::spiced::Key::Given(key),
    }
}

impl Script {
    /// The defect names this script's generator steps avoid.
    pub fn avoided(&self) -> Vec<&'static str> {
        let mut names: Vec<&'static str> = self
            .steps
            .iter()
            .flat_map(|step| match &step.action {
                Action::Tlp(t) => t.avoid.0.as_slice(),
                Action::RandomQueries(r) => r.avoid.0.as_slice(),
                _ => &[],
            })
            .map(|d| d.name())
            .collect();
        names.sort_unstable();
        names.dedup();
        names
    }
}

/// Whether a `when:` holds in matrix combination `combo`: each key has the
/// value given, or one of a list of them.
pub fn when_matches(when: &Map<String, Value>, combo: &Map<String, Value>) -> bool {
    when.iter()
        .all(|(key, wanted)| match (wanted, combo.get(key)) {
            (Value::Array(any), Some(value)) => any.contains(value),
            (wanted, value) => value == Some(wanted),
        })
}

/// Every combination of the matrix values, in declaration order.
pub fn matrix_combinations(matrix: &IndexMap<String, Vec<Value>>) -> Vec<Map<String, Value>> {
    matrix
        .iter()
        .fold(vec![Map::new()], |combos, (key, values)| {
            combos
                .into_iter()
                .flat_map(|combo| {
                    values.iter().map(move |v| {
                        let mut next = combo.clone();
                        next.insert(key.clone(), v.clone());
                        next
                    })
                })
                .collect()
        })
}

/// A matrix value as run labels and `--matrix` spell it: a string as is,
/// anything else as JSON.
pub fn matrix_value_text(v: &Value) -> String {
    v.as_str().map_or_else(|| v.to_string(), str::to_string)
}

/// The file defining the variants scripts name instead of writing the patch:
/// the one in a script's directory, or else the nearest directory above it.
pub const VARIANTS_FILE: &str = "variants.yaml";

/// Variant patches by name, from a [`VARIANTS_FILE`].
#[derive(Debug, Default)]
pub struct SharedVariants {
    /// The file they came from; `None` when no directory had one.
    path: Option<std::path::PathBuf>,
    patches: IndexMap<String, Value>,
}

impl SharedVariants {
    /// The variants of the [`VARIANTS_FILE`] in `dir` or the nearest
    /// directory above it; none when there is no such file.
    pub fn find(dir: &Path) -> Result<Self> {
        let dir = std::path::absolute(dir)?;
        let Some(path) = dir
            .ancestors()
            .map(|d| d.join(VARIANTS_FILE))
            .find(|p| p.is_file())
        else {
            return Ok(Self::default());
        };
        let text = std::fs::read_to_string(&path)
            .with_context(|| format!("Failed to read {}", path.display()))?;
        Self::parse(&text, path.clone()).with_context(|| format!("Invalid {}", path.display()))
    }

    fn parse(text: &str, path: std::path::PathBuf) -> Result<Self> {
        let patches: IndexMap<String, Value> = yaml::from_str(text)?;
        for (name, patch) in &patches {
            ensure!(
                patch.is_object(),
                "variant '{name}' must be a patch (a mapping), as a script writes one"
            );
            VariantSpec::deserialize(patch)
                .with_context(|| format!("variant '{name}' is not a valid patch"))?;
        }
        Ok(Self {
            path: Some(path),
            patches,
        })
    }
}

/// Replaces each variant written as a name instead of a patch with that
/// variant's patch from `shared`.
fn expand_shared_variants(root: &mut Value, shared: &SharedVariants) -> Result<()> {
    let Some(Value::Object(variants)) = root.get_mut("variants") else {
        return Ok(());
    };
    for (name, variant) in variants.iter_mut() {
        let Value::String(shared_name) = variant else {
            continue;
        };
        let patch = match (&shared.path, shared.patches.get(shared_name.as_str())) {
            (_, Some(patch)) => patch.clone(),
            (Some(path), None) => bail!(
                "variant '{name}': '{shared_name}' is not defined in {}; define it there, or write the patch (it defines {})",
                path.display(),
                shared
                    .patches
                    .keys()
                    .map(String::as_str)
                    .collect::<Vec<_>>()
                    .join(", ")
            ),
            (None, None) => bail!(
                "variant '{name}': '{shared_name}' names a shared variant, but there is no {VARIANTS_FILE} in the script's directory or above it; write the patch"
            ),
        };
        *variant = patch;
    }
    Ok(())
}

/// The known defects an `avoid:` list names.
fn avoid_list(names: &[String]) -> Result<crate::tlp::Avoid> {
    use crate::tlp::Defect;
    names
        .iter()
        .map(|name| {
            Defect::NAMES
                .iter()
                .find(|(n, _)| n == name)
                .map(|(_, d)| *d)
                .with_context(|| {
                    let known: Vec<&str> = Defect::NAMES.iter().map(|(n, _)| *n).collect();
                    format!("`avoid` knows {}, not '{name}'", known.join(", "))
                })
        })
        .collect::<Result<Vec<_>>>()
        .map(crate::tlp::Avoid)
}

/// Expands `corpus: <file>` into one `query` step per statement in the file.
/// Statements end with `;` at the end of a line. A `-- expect-empty` or
/// `-- expect-error` line before a statement, `-- oracle-sql: <sql>`, or
/// `-- sends <place>: <fragment>` / `-- keeps <place>: <fragment>` (the SQL
/// sent to the source there contains / lacks the fragment), or
/// `-- plan-has`, `-- plan-lacks`, `-- plan-count <place>: <n> <fragment>` (the
/// same of the whole `EXPLAIN` output), applies to that statement.
/// The step's other keys (`eventually`, `expect`, `only`, `when`) apply to
/// every query.
fn expand_corpus(corpus: &Value, step: &Value, base: &Path) -> Result<Vec<Step>> {
    let file = corpus.as_str().context("`corpus` takes a file path")?;
    let (path, text) = corpus_text(base, file)?;
    let Value::Object(template) = step else {
        bail!("a step must be a mapping");
    };
    let mut steps = Vec::new();
    for statement in corpus_statements(&text, &path)? {
        let mut query = template.clone();
        query.remove("corpus");
        query.extend(statement);
        steps.push(
            parse_step(0, Value::Object(query), base)
                .with_context(|| format!("in corpus {}", path.display()))?,
        );
    }
    Ok(steps)
}

/// The text of the corpus `file` names, relative to `base`, and its path.
fn corpus_text(base: &Path, file: &str) -> Result<(std::path::PathBuf, String)> {
    corpus_text_and_files(base, file).map(|(path, text, _)| (path, text))
}

/// [`corpus_text`], with the name (file stem) of each file a directory corpus
/// read, in its order; empty for a corpus that is one file.
fn corpus_text_and_files(
    base: &Path,
    file: &str,
) -> Result<(std::path::PathBuf, String, Vec<String>)> {
    let mut path = base.join(file);
    // A directory, or `dir/prefix*suffix`, is a corpus of one statement per
    // matching `.sql` file, in file-name order (as testoperator's query sets
    // are kept).
    let pattern = path
        .file_name()
        .and_then(|n| n.to_str())
        .and_then(|n| n.split_once('*'))
        .map(|(a, b)| (a.to_string(), b.to_string()));
    if pattern.is_some() {
        path = path.parent().map_or_default(Path::to_path_buf);
    }
    let mut names = Vec::new();
    let text = if path.is_dir() {
        let mut files: Vec<_> = std::fs::read_dir(&path)
            .with_context(|| format!("Failed to list corpus {}", path.display()))?
            .filter_map(|e| e.ok().map(|e| e.path()))
            .filter(|p| p.extension().is_some_and(|x| x == "sql"))
            .filter(|p| {
                let name = p.file_name().and_then(|n| n.to_str()).unwrap_or_default();
                pattern.as_ref().is_none_or(|(prefix, suffix)| {
                    name.starts_with(prefix.as_str()) && name.ends_with(suffix.as_str())
                })
            })
            .collect();
        files.sort();
        names = files
            .iter()
            .map(|f| {
                f.file_stem()
                    .map_or_default(|n| n.to_string_lossy().into_owned())
            })
            .collect();
        let mut text = String::new();
        for file in files {
            let statement = std::fs::read_to_string(&file)?;
            text.push_str(statement.trim().trim_end_matches(';'));
            text.push_str(";\n");
        }
        text
    } else {
        std::fs::read_to_string(&path)
            .with_context(|| format!("Failed to read corpus {}", path.display()))?
    };
    Ok((path, text, names))
}

/// Each statement of a corpus's text as the keys of a `query` step: `query`
/// and the options its comments give it.
fn corpus_statements(text: &str, path: &Path) -> Result<Vec<Map<String, Value>>> {
    let mut statements = Vec::new();
    let mut sql = String::new();
    let mut directives = Map::new();
    for line in text.lines() {
        let trimmed = line.trim();
        if let Some(comment) = trimmed.strip_prefix("--") {
            let comment = comment.trim();
            if comment == "expect-empty" || comment == "expect-error" {
                directives.insert(comment.into(), Value::Bool(true));
            } else if let Some(mode) = comment.strip_prefix("comparison:") {
                directives.insert("comparison".into(), Value::String(mode.trim().to_string()));
            } else if let Some(oracle) = comment.strip_prefix("oracle-sql:") {
                directives.insert(
                    "oracle-sql".into(),
                    Value::String(oracle.trim().to_string()),
                );
            } else if let Some(((sent, whole_plan, counted), rest)) = [
                ("sends ", (true, false, false)),
                ("keeps ", (false, false, false)),
                ("plan-has ", (true, true, false)),
                ("plan-lacks ", (false, true, false)),
                ("plan-count ", (true, true, true)),
            ]
            .iter()
            .find_map(|(verb, kind)| comment.strip_prefix(verb).map(|r| (*kind, r)))
                && let Some((place, fragment)) = rest.split_once(':')
            {
                let fragment = fragment.trim();
                let (count, fragment) = if counted {
                    let (n, f) = fragment
                        .split_once(' ')
                        .with_context(|| format!("`-- {comment}` needs `<count> <fragment>`"))?;
                    (
                        Some(
                            n.parse::<usize>()
                                .with_context(|| format!("`{n}` is not a count"))?,
                        ),
                        f.trim(),
                    )
                } else {
                    (None, fragment)
                };
                let check = SentCheck {
                    evaluation: None,
                    place: place
                        .split('&')
                        .map(|c| c.trim().to_string())
                        .filter(|c| !c.is_empty())
                        .collect(),
                    fragment: fragment.to_string(),
                    sent,
                    whole_plan,
                    count,
                };
                ensure!(
                    !check.fragment.is_empty(),
                    "`-- {comment}` names no SQL fragment"
                );
                let list = directives
                    .entry("sent")
                    .or_insert_with(|| Value::Array(Vec::new()));
                if let Value::Array(items) = list {
                    items.push(serde_json::to_value(check)?);
                }
            }
            continue;
        }
        if trimmed.is_empty() {
            continue;
        }
        sql.push_str(line);
        sql.push('\n');
        if trimmed.ends_with(';') {
            let statement = sql.trim().trim_end_matches(';').trim().to_string();
            let mut query = Map::new();
            query.insert("query".into(), Value::String(statement));
            query.extend(std::mem::take(&mut directives));
            statements.push(query);
            sql.clear();
        }
    }
    ensure!(
        sql.trim().is_empty(),
        "corpus {} ends without `;`",
        path.display()
    );
    ensure!(
        !statements.is_empty(),
        "corpus {} has no statements",
        path.display()
    );
    Ok(statements)
}

const ACTIONS: &[&str] = &[
    "start",
    "stop",
    "kill-spiced",
    "restart",
    "upgrade",
    "downgrade",
    "wait-ready",
    "pause-spiced",
    "resume-spiced",
    "edit-spicepod",
    "flight-put",
    "flight-exec",
    "kill-executor",
    "pause-executor",
    "resume-executors",
    "wait-writer",
    "start-executors",
    "add-executor",
    "start-source",
    "stop-source",
    "pause-source",
    "unpause-source",
    "partition-source",
    "heal-source",
    "stall-source",
    "throttle-source",
    "unthrottle-source",
    "source-exec",
    "write",
    "refresh",
    "query",
    "spice-exec",
    "explain",
    "assert-status",
    "assert-log",
    "http",
    "background",
    "tlp",
    "random-queries",
    "dbgen",
    "source-query",
    "assert-files",
    "mark-files",
    "wipe-instance-dir",
    "stop-background",
    "spice",
    "slt-setup",
    "slt",
    "assert-objects",
    "sample-objects",
    "wait-metric",
    "mark-metrics",
    "generate",
    "load",
    "sleep",
];

/// Steps that act on sources or the runner alone, so reach no `spiced` for
/// `on:` to choose.
const REACH_NO_SPICED: &[&str] = &[
    "start-source",
    "stop-source",
    "pause-source",
    "unpause-source",
    "partition-source",
    "heal-source",
    "stall-source",
    "throttle-source",
    "unthrottle-source",
    "source-exec",
    "write",
    "generate",
    "dbgen",
    "source-query",
    "assert-objects",
    "sleep",
];

/// Steps that act on the upstream's processes or spicepod, which a sidecar
/// has none of.
const UPSTREAM_ONLY: &[&str] = &[
    "upgrade",
    "downgrade",
    "kill-executor",
    "pause-executor",
    "resume-executors",
    "wait-writer",
    "start-executors",
    "add-executor",
    "edit-spicepod",
    "pause-spiced",
    "resume-spiced",
];

/// What a load's `faults:` may run: steps that start, stop or wait on
/// processes, `spiced`'s or a source's.
const FAULT_ACTIONS: &[&str] = &[
    "start",
    "stop",
    "kill-spiced",
    "restart",
    "upgrade",
    "downgrade",
    "wait-ready",
    "kill-executor",
    "pause-executor",
    "resume-executors",
    "start-executors",
    "add-executor",
    "start-source",
    "stop-source",
    "pause-source",
    "unpause-source",
];

/// Replaces `source-exec: { <source>: { file: <path> } }` with the file's
/// text, read relative to `base`, so a fixture shared with other harnesses
/// keeps one copy.
fn read_sql_files(step: &mut Value, base: &Path) -> Result<()> {
    let Some(Value::Object(sources)) = step.get_mut("source-exec") else {
        return Ok(());
    };
    for sql in sources.values_mut() {
        if let Some(file) = sql.get("file").and_then(Value::as_str) {
            let path = base.join(file);
            *sql = Value::String(
                std::fs::read_to_string(&path)
                    .with_context(|| format!("Failed to read {}", path.display()))?,
            );
        }
    }
    Ok(())
}

/// A step's ledger key: its action and argument, whitespace collapsed.
fn step_key(name: &str, arg: &Value) -> String {
    let text = match arg {
        Value::String(s) => s.clone(),
        other => {
            // Ledger identities must not depend on serde_json's preserve_order feature.
            let mut canonical = other.clone();
            canonical.sort_all_objects();
            canonical.to_string()
        }
    };
    format!(
        "{name}: {}",
        text.split_whitespace().collect::<Vec<_>>().join(" ")
    )
}

/// Parses one step; files it names (a load's `corpus`) are relative to
/// `base`.
fn parse_step(index: usize, step: Value, base: &Path) -> Result<Step> {
    let Value::Object(mut map) = step else {
        bail!("a step must be a mapping with one action key");
    };
    let actions: Vec<&str> = ACTIONS
        .iter()
        .copied()
        .filter(|a| map.contains_key(*a))
        .collect();
    let [name] = actions.as_slice() else {
        bail!(
            "a step needs exactly one action key, one of: {}",
            ACTIONS.join(", ")
        );
    };
    let name = *name;
    let arg = map.remove(name).unwrap_or(Value::Null);
    let key = step_key(name, &arg);
    let only = one_or_many(map.remove("only"), "only", "a variant name or a list")?;
    let except = one_or_many(map.remove("except"), "except", "a variant name or a list")?;
    ensure!(
        only.is_empty() || except.is_empty(),
        "a step takes `only` or `except`, not both"
    );
    let when = match map.remove("when") {
        None => Map::new(),
        Some(Value::Object(m)) => m,
        Some(_) => bail!("`when` must map matrix keys to values"),
    };
    let cluster = match map.remove("cluster") {
        None => None,
        Some(Value::Bool(b)) => Some(b),
        Some(_) => bail!("`cluster` must be true (only in a cluster) or false (never in one)"),
    };
    let on: Option<Tier> = match map.remove("on") {
        None => None,
        Some(v) => Some(serde_json::from_value(v).context("`on` must be sidecar or upstream")?),
    };
    if on.is_some() && REACH_NO_SPICED.contains(&name) {
        bail!("`on` chooses which `spiced` a step reaches, and `{name}` reaches none");
    }
    if on == Some(Tier::Sidecar) && UPSTREAM_ONLY.contains(&name) {
        bail!("`{name}` acts on the upstream; it takes no `on: sidecar`");
    }
    let mut opts = Opts(map);
    let action = match name {
        "start" => {
            let wait = start_waits(&arg)?;
            ensure!(
                wait || (arg.get("ready").is_none()
                    && arg.get("ready-timeout").is_none()
                    && arg.get("exits").is_none()),
                "`start` with `wait: false` waits for nothing, so it takes no `ready`, `ready-timeout` or `exits`; put `ready` and `ready-timeout` on a later `wait-ready`"
            );
            Action::Start {
                ready_timeout: opts.duration_in(&arg, "ready-timeout")?,
                wait_ready: wait_ready(&arg)?,
                wait,
                patch: patch(&arg)?,
                exits: exits(&arg)?,
            }
        }
        "stop" => Action::Stop,
        "kill-spiced" => Action::Kill {
            signal: parse_signal(arg.get("signal"))?.unwrap_or(KillSignal::Kill),
        },
        "restart" | "upgrade" | "downgrade" => Action::Restart {
            wait_ready: wait_ready(&arg)?,
            patch: patch(&arg)?,
            kill: parse_signal(arg.get("kill"))?,
            ready_timeout: opts.duration_in(&arg, "ready-timeout")?,
            upgrade: name == "upgrade",
            downgrade: name == "downgrade",
        },
        "kill-executor" => Action::KillExecutor(ExecutorTarget::parse(arg, "`kill-executor`")?),
        "pause-executor" => Action::PauseExecutor(ExecutorTarget::parse(arg, "`pause-executor`")?),
        "resume-executors" => Action::ResumeExecutors,
        "wait-writer" => {
            let mut inner = Opts::of_mapping(
                arg,
                "`wait-writer` takes a mapping: dataset, and optionally not and timeout",
            )?;
            let dataset = inner
                .string("dataset")?
                .context("`wait-writer` needs a `dataset`")?;
            let not = inner
                .take("not")
                .map(|v| {
                    let (r, rest) = ExecutorRef::parse(v, "`wait-writer`'s `not`")?;
                    ensure!(rest.is_empty(), "`wait-writer`'s `not` names one executor");
                    Ok(r)
                })
                .transpose()?;
            let timeout = inner.duration("timeout")?.unwrap_or(Duration::from_mins(2));
            inner.finish()?;
            Action::WaitWriter {
                dataset,
                not,
                timeout,
            }
        }
        "start-executors" => Action::StartExecutors,
        "add-executor" => Action::AddExecutor,
        "flight-put" => {
            let mut inner = Opts::of_mapping(arg, "`flight-put` takes a mapping: dataset, rows")?;
            let dataset = inner
                .string("dataset")?
                .context("`flight-put` needs a `dataset`")?;
            let rows: Vec<Vec<Value>> = inner
                .parse("rows", "`rows` is a list of rows")?
                .unwrap_or_default();
            let from_source = match inner.take("from-source") {
                None => None,
                Some(Value::Object(m)) => {
                    let (source, sql) = single_entry(m, "`from-source` takes exactly one source")?;
                    let Value::String(sql) = sql else {
                        bail!("`from-source` SQL must be a string");
                    };
                    Some((source, sql))
                }
                Some(_) => bail!("`from-source` takes a mapping of source to SQL"),
            };
            ensure!(
                rows.is_empty() != from_source.is_none(),
                "`flight-put` takes one of `rows` or `from-source`"
            );
            let times = inner
                .parse("times", "`times` must be a number")?
                .unwrap_or(1);
            let columns = inner.take("columns").map(flight_put_columns).transpose()?;
            inner.finish()?;
            let (expect_error, error_contains) = opts.expected_error("expect-error")?;
            Action::FlightPut {
                dataset,
                rows,
                from_source,
                columns,
                times,
                key: api_key_choice(opts.string("api-key")?),
                expect_error,
                error_contains,
            }
        }
        "flight-exec" => {
            let (expect_error, error_contains) = opts.expected_error("expect-error")?;
            Action::FlightExec {
                sql: string_arg(&arg, name)?,
                count: opts.parse("count", "`count` is a number")?,
                times: timed_runs(&mut opts, expect_error)?,
                key: api_key_choice(opts.string("api-key")?),
                expect_error,
                error_contains,
            }
        }
        "edit-spicepod" => Action::EditSpicepod(
            VariantSpec::spicepod_patch(arg.clone())
                .context("`edit-spicepod` takes a patch, as a variant does")?,
        ),
        "wait-ready" => Action::WaitReady {
            timeout: opts
                .duration_in(&arg, "timeout")?
                .unwrap_or(Duration::from_mins(2)),
        },
        "pause-spiced" => Action::PauseSpiced(pause_lock(&arg)?),
        "resume-spiced" => {
            ensure!(
                arg.as_object().is_some_and(Map::is_empty),
                "`resume-spiced` takes no options: `resume-spiced: {{}}`"
            );
            Action::ResumeSpiced
        }
        "start-source" => Action::StartSource(string_arg(&arg, name)?),
        "stop-source" => Action::StopSource(string_arg(&arg, name)?),
        "pause-source" => Action::PauseSource(string_arg(&arg, name)?),
        "unpause-source" => Action::UnpauseSource(string_arg(&arg, name)?),
        "partition-source" => proxy_fault(&arg, name, ProxyFault::Partition)?,
        "heal-source" => proxy_fault(&arg, name, ProxyFault::Heal)?,
        "stall-source" => proxy_fault(&arg, name, ProxyFault::Stall)?,
        "unthrottle-source" => proxy_fault(&arg, name, ProxyFault::Unthrottle)?,
        "throttle-source" => {
            let Value::Object(m) = arg else {
                bail!("`throttle-source` takes a mapping of source name to bytes per second");
            };
            let (source, rate) = single_entry(m, "`throttle-source` takes exactly one source")?;
            let rate = rate
                .as_u64()
                .and_then(NonZeroU64::new)
                .context("`throttle-source` takes a positive number of bytes per second")?;
            Action::ProxyFault {
                source,
                fault: ProxyFault::Throttle(rate),
            }
        }
        "write" => {
            let Value::Object(m) = arg else {
                bail!("`write` takes a mapping of source name to SQL");
            };
            let (source, sql) = single_entry(m, "`write` takes exactly one source")?;
            let sql = match sql {
                Value::String(s) => vec![s],
                v => serde_json::from_value(v).context("SQL must be a string or a list")?,
            };
            let mirror = opts
                .string("mirror")?
                .context("`write` requires `mirror`: a postgres source")?;
            ensure!(source != mirror, "a write target cannot be its own mirror");
            Action::Write {
                source,
                sql,
                mirror,
                key: opts.string("key")?.unwrap_or_else(|| "id".into()),
            }
        }
        "source-exec" => {
            let Value::Object(m) = arg else {
                bail!("`source-exec` takes a mapping of source name to SQL");
            };
            let (source, sql) = single_entry(m, "`source-exec` takes exactly one source")?;
            let sql = match sql {
                Value::String(s) => vec![s],
                v => serde_json::from_value(v).context("SQL must be a string or a list")?,
            };
            Action::SourceExec { source, sql }
        }
        "refresh" => match arg {
            Value::String(dataset) => {
                let expect_error = opts.bool("expect-error")?;
                let times = timed_runs(&mut opts, expect_error)?;
                Action::Refresh {
                    dataset,
                    expect_error,
                    wait: true,
                    refresh_sql: None,
                    times,
                    drive: refresh_drive(&mut opts, times)?,
                }
            }
            Value::Object(mut m) => {
                let dataset = m
                    .remove("dataset")
                    .and_then(|v| v.as_str().map(str::to_string))
                    .context("`refresh` needs a `dataset`")?;
                let mut inner = Opts(m);
                let expect_error = inner.bool("expect-error")?;
                let wait = match inner.take("wait") {
                    None => true,
                    Some(Value::Bool(b)) => b,
                    Some(_) => bail!("`wait` must be true or false"),
                };
                let refresh_sql = inner.string("refresh-sql")?;
                let times = timed_runs(&mut inner, expect_error)?;
                ensure!(
                    wait || times.is_none(),
                    "`times` waits for each refresh, so it cannot be combined with `wait: false`"
                );
                let drive = refresh_drive(&mut inner, times)?;
                inner.finish()?;
                Action::Refresh {
                    dataset,
                    expect_error,
                    wait,
                    refresh_sql,
                    times,
                    drive,
                }
            }
            _ => bail!("`refresh` takes a dataset name"),
        },
        "query" => {
            let sql = string_arg(&arg, name)?;
            let timing = opts.timing("a query")?;
            let (expect_error, error_contains) = opts.expected_error("expect-error")?;
            let protocols = opts.protocols()?;
            let parameters = opts.parse("parameters", "`parameters` is a list of values")?;
            let session = opts.string("flight-session")?;
            ensure!(
                (parameters.is_none() && session.is_none())
                    || protocols
                        .as_deref()
                        .is_none_or(|p| p == [QueryProtocol::FlightSql]),
                "prepared queries support only `protocols: [flightsql]`"
            );
            Action::Query(QueryStep {
                protocols,
                id: opts.string("id")?,
                sql,
                comparison: opts
                    .parse("comparison", "comparison must be approximate or exact")?
                    .unwrap_or_default(),
                oracle_sql: opts.string("oracle-sql")?,
                expect: opts.parse("expect", "invalid `expect`")?,
                timing,
                expect_empty: opts.bool("expect-empty")?,
                expect_error,
                error_contains,
                show: opts.bool("show")?,
                sent: opts.parse("sent", "invalid `sent`")?.unwrap_or_default(),
                key: api_key_choice(opts.string("api-key")?),
                parameters,
                session,
            })
        }
        "spice-exec" => {
            let (expect_error, error_contains) = opts.expected_error("expect-error")?;
            Action::SpiceExec {
                sql: string_arg(&arg, name)?,
                expect_error,
                error_contains,
                times: timed_runs(&mut opts, expect_error)?,
            }
        }
        "explain" => {
            let contains = one_or_many(opts.take("contains"), "contains", "a string or a list")?;
            let omits = one_or_many(opts.take("omits"), "omits", "a string or a list")?;
            if contains.is_empty() && omits.is_empty() {
                bail!("`explain` needs `contains` or `omits`");
            }
            Action::Explain(ExplainStep {
                sql: string_arg(&arg, name)?,
                analyze: opts.bool("analyze")?,
                contains,
                omits,
                timing: opts.timing("`explain`")?,
            })
        }
        "assert-status" => {
            let mut inner =
                Opts::of_mapping(arg, "`assert-status` takes a mapping with a `dataset`")?;
            let dataset = inner
                .string("dataset")?
                .context("`assert-status` needs a `dataset`")?;
            let status = inner.string("status")?;
            let message_contains = inner.string("message-contains")?;
            let ready = match inner.take("ready") {
                None => None,
                Some(Value::Bool(b)) => Some(b),
                Some(_) => bail!("`ready` must be true or false"),
            };
            let has = inner
                .parse("has", "`has` must be a list of field names")?
                .unwrap_or_default();
            let lacks = inner
                .parse("lacks", "`lacks` must be a list of field names")?
                .unwrap_or_default();
            let fields = inner
                .parse("fields", "`fields` must map field names to string values")?
                .unwrap_or_default();
            inner.finish()?;
            let timing = opts.timing("a check")?;
            Action::AssertStatus(StatusStep {
                dataset,
                status,
                message_contains,
                ready,
                has,
                lacks,
                fields,
                timing,
            })
        }
        "spice" => {
            let (args, input, output_contains, expect_error) = match arg {
                Value::Array(_) => (
                    serde_json::from_value(arg).context("`spice` arguments must be strings")?,
                    opts.string("input")?,
                    opts.string("output-contains")?,
                    opts.bool("expect-error")?,
                ),
                Value::Object(m) => {
                    let mut inner = Opts(m);
                    let args = inner
                        .parse("args", "`args` must be a list of strings")?
                        .context("`spice` needs `args`")?;
                    let input = inner.string("input")?;
                    let contains = inner.string("output-contains")?;
                    let expect_error = inner.bool("expect-error")?;
                    inner.finish()?;
                    (args, input, contains, expect_error)
                }
                _ => bail!("`spice` takes a list of arguments, or a mapping with `args`"),
            };
            Action::SpiceCli {
                args,
                input,
                output_contains,
                expect_error,
            }
        }
        "assert-files" => {
            let mut inner = Opts::of_mapping(
                arg,
                "`assert-files` takes a mapping with `contains`, `lacks`, `lacks-dirs` or `unchanged-since`",
            )?;
            let contains = inner.patterns("contains")?;
            let lacks = inner.patterns("lacks")?;
            let lacks_dirs = inner.patterns("lacks-dirs")?;
            let unchanged_since = inner.string("unchanged-since")?;
            inner.finish()?;
            ensure!(
                !contains.is_empty()
                    || !lacks.is_empty()
                    || !lacks_dirs.is_empty()
                    || unchanged_since.is_some(),
                "`assert-files` needs `contains`, `lacks`, `lacks-dirs` or `unchanged-since`"
            );
            Action::AssertFiles {
                contains,
                lacks,
                lacks_dirs,
                unchanged_since,
            }
        }
        "wipe-instance-dir" => {
            let mut inner = Opts::of_mapping(
                arg,
                "`wipe-instance-dir` takes a mapping: `{}` or `{ keep: [<path>…] }`",
            )?;
            let keep = inner.list("keep")?;
            inner.finish()?;
            for path in &keep {
                let relative = Path::new(path);
                ensure!(
                    !path.is_empty()
                        && relative
                            .components()
                            .all(|c| matches!(c, std::path::Component::Normal(_))),
                    "`wipe-instance-dir` keeps paths inside the instance's directory, such as `state`; '{path}' is not one"
                );
            }
            Action::WipeInstanceDir { keep }
        }
        "source-query" => {
            let Value::Object(m) = arg else {
                bail!("`source-query` takes a mapping of source name to SQL");
            };
            let (source, sql) = single_entry(m, "`source-query` takes exactly one source")?;
            let Value::String(sql) = sql else {
                bail!("`source-query` SQL must be a string");
            };
            let Some(Value::Object(expect)) = opts.take("expect") else {
                bail!("`source-query` needs `expect: {{ rows }}` or `expect: {{ count }}`");
            };
            let (key, value) = single_entry(expect, "`source-query` expects `rows` or `count`")?;
            let expect = match key.as_str() {
                "rows" => SourceQueryExpectation::Rows(
                    serde_json::from_value(value).context("`rows` must be a list of rows")?,
                ),
                "count" => SourceQueryExpectation::Count(LineCount::parse(&value)?),
                _ => bail!("`source-query` expects `rows` or `count`"),
            };
            let timing = opts.timing("a check")?;
            Action::SourceQuery {
                source,
                sql,
                expect,
                timing,
            }
        }
        "tlp" => {
            let mut inner = Opts::of_mapping(arg, "`tlp` takes a mapping with a `table`")?;
            let table = inner.string("table")?.context("`tlp` needs a `table`")?;
            let seed = inner.whole_number("seed", 1)?;
            let queries = inner.whole_number("queries", 100)?;
            let depth =
                u32::try_from(inner.whole_number("depth", 3)?).context("`depth` is too large")?;
            let aggregate = inner.string("aggregate")?;
            let oracle = inner.string("oracle")?;
            let skip_columns = inner.list("skip-columns")?;
            let avoid = avoid_list(&inner.list("avoid")?)?;
            inner.finish()?;
            Action::Tlp(TlpStep {
                table,
                seed,
                queries,
                depth,
                aggregate,
                oracle,
                skip_columns,
                avoid,
            })
        }
        "random-queries" => {
            let mut inner = Opts::of_mapping(
                arg,
                "`random-queries` takes a mapping with `tables` and `oracle` or `protocols`",
            )?;
            let tables = inner.list("tables")?;
            ensure!(!tables.is_empty(), "`random-queries` needs `tables`");
            let seed = inner.whole_number("seed", 1)?;
            let queries = inner.whole_number("queries", 100)?;
            let depth =
                u32::try_from(inner.whole_number("depth", 2)?).context("`depth` is too large")?;
            let oracle = inner.string("oracle")?;
            let protocols = inner
                .protocols()?
                .unwrap_or_else(|| vec![QueryProtocol::Flight]);
            ensure!(
                oracle.is_some() || protocols.len() >= 2,
                "`random-queries` needs an `oracle` or at least two `protocols`"
            );
            let joins = inner.list("joins")?;
            let skip_columns = inner.list("skip-columns")?;
            let avoid = avoid_list(&inner.list("avoid")?)?;
            inner.finish()?;
            Action::RandomQueries(RandomQueriesStep {
                tables,
                seed,
                queries,
                depth,
                oracle,
                protocols,
                joins,
                skip_columns,
                avoid,
            })
        }
        "dbgen" => {
            let mut inner =
                Opts::of_mapping(arg, "`dbgen` takes a mapping with `scale` and `into`")?;
            let scale = inner
                .parse("scale", "`scale` must be a number")?
                .context("`dbgen` needs a `scale`")?;
            let sources: Vec<String> = inner
                .parse("into", "`into` must be a list of source names")?
                .context("`dbgen` needs `into`")?;
            inner.finish()?;
            Action::Dbgen { scale, sources }
        }
        "background" => {
            let mut inner = Opts::of_mapping(arg, "`background` takes a mapping with an `id`")?;
            let id = inner.string("id")?.context("`background` needs an `id`")?;
            let query = inner.string("query")?;
            let source_exec = inner.take("source-exec");
            let lag = inner.string("lag")?;
            let otlp_logs = inner.take("otlp-logs");
            let otlp_metrics = inner.take("otlp-metrics");
            let work = match (query, source_exec, lag, otlp_logs, otlp_metrics) {
                (None, None, None, Some(spec), None) => {
                    let (exports, records) = otlp_exports("otlp-logs", "record", spec)?;
                    BackgroundWork::OtlpLogs { exports, records }
                }
                (None, None, None, None, Some(spec)) => {
                    let (exports, points) = otlp_exports("otlp-metrics", "point", spec)?;
                    BackgroundWork::OtlpMetrics { exports, points }
                }
                (Some(sql), None, None, None, None) => BackgroundWork::Query(sql),
                (None, Some(Value::Object(m)), None, None, None) => {
                    let (source, sql) = single_entry(m, "`source-exec` takes exactly one source")?;
                    let Value::String(sql) = sql else {
                        bail!("background `source-exec` SQL must be a string");
                    };
                    BackgroundWork::SourceExec { source, sql }
                }
                (None, None, Some(sql), None, None) => {
                    ensure!(
                        sql.contains("${since}"),
                        "background `lag` must filter on `${{since}}`, the greatest stamp seen so far, or every poll reads every change again"
                    );
                    BackgroundWork::Lag(sql)
                }
                _ => {
                    bail!(
                        "`background` needs one of `query`, `source-exec`, `lag`, `otlp-logs` or `otlp-metrics`"
                    )
                }
            };
            let concurrency = inner
                .parse("concurrency", "`concurrency` must be a number")?
                .unwrap_or(1);
            ensure!(concurrency > 0, "`concurrency` must be at least 1");
            let every = inner.duration("every")?;
            let expect = match inner.take("expect") {
                None => None,
                Some(Value::Object(m)) => Some(
                    m.into_iter()
                        .map(|(k, v)| {
                            let v = match v {
                                Value::Null => None,
                                Value::String(s) => Some(s),
                                other => Some(other.to_string()),
                            };
                            (k, v)
                        })
                        .collect(),
                ),
                Some(_) => bail!("background `expect` takes a mapping of column to value"),
            };
            ensure!(
                expect.is_none() || matches!(work, BackgroundWork::Query(_)),
                "background `expect` applies to a `query`"
            );
            let query_timeout = inner.duration("query-timeout")?;
            ensure!(
                query_timeout.is_none() || matches!(work, BackgroundWork::Query(_)),
                "background `query-timeout` applies to a `query`"
            );
            let measure = match inner.take("measure") {
                None => None,
                Some(Value::String(column)) => Some(Measure {
                    column,
                    below: None,
                }),
                Some(Value::Object(m)) => {
                    let mut m = Opts(m);
                    let column = m
                        .string("column")?
                        .context("background `measure` needs a `column`")?;
                    let below = m.parse("below", "`below` must be a number")?;
                    m.finish()?;
                    Some(Measure { column, below })
                }
                Some(_) => bail!(
                    "background `measure` takes a column name, or a mapping with `column` and `below`"
                ),
            };
            ensure!(
                measure.is_none() || matches!(work, BackgroundWork::Query(_)),
                "background `measure` applies to a `query`"
            );
            match &work {
                BackgroundWork::OtlpLogs { .. } => ensure!(
                    every.is_none(),
                    "background `otlp-logs` sends its exports back to back; it takes no `every`"
                ),
                BackgroundWork::OtlpMetrics { .. } => ensure!(
                    every.is_none(),
                    "background `otlp-metrics` sends its exports back to back; it takes no `every`"
                ),
                _ => {}
            }
            if matches!(work, BackgroundWork::Lag(_)) {
                ensure!(
                    concurrency == 1 && every.is_some(),
                    "background `lag` polls from one loop, so it needs `every` and a `concurrency` of 1"
                );
            }
            inner.finish()?;
            Action::Background(BackgroundStep {
                id,
                work,
                concurrency,
                every,
                expect,
                query_timeout,
                measure,
            })
        }
        "stop-background" => {
            let (id, allow, known, expect_samples, writer) = match arg {
                Value::String(id) => (id, Vec::new(), Vec::new(), None, None),
                Value::Object(m) => {
                    let mut inner = Opts(m);
                    let id = inner
                        .string("id")?
                        .context("`stop-background` needs an `id`")?;
                    let allow = one_or_many(inner.take("allow"), "allow", "a pattern or a list")?;
                    let known = one_or_many(inner.take("known"), "known", "a pattern or a list")?;
                    let expect_samples = match inner.take("expect-samples") {
                        None => None,
                        Some(Value::Object(m)) => {
                            let (source, sql) = single_entry(
                                m,
                                "`expect-samples` takes exactly one source and its query",
                            )?;
                            let Value::String(sql) = sql else {
                                bail!("`expect-samples` takes a source and its query, as a string");
                            };
                            Some((source, sql))
                        }
                        Some(_) => {
                            bail!("`expect-samples` takes a mapping of one source to its query")
                        }
                    };
                    let writer = inner.string("writer")?;
                    inner.finish()?;
                    (
                        id,
                        compile_patterns("allow", &allow)?,
                        compile_patterns("known", &known)?,
                        expect_samples,
                        writer,
                    )
                }
                _ => bail!("`stop-background` takes an id"),
            };
            Action::StopBackground {
                id,
                allow,
                known,
                expect_samples,
                writer,
            }
        }
        "http" => {
            let mut inner = Opts::of_mapping(arg, "`http` takes a mapping with a `path`")?;
            let path = inner.string("path")?.context("`http` needs a `path`")?;
            let body = inner.string("body")?;
            let body_bytes = hex_bytes(inner.string("body-hex")?)?;
            ensure!(
                body.is_none() || body_bytes.is_none(),
                "an `http` step takes `body` or `body-hex`, not both"
            );
            let method = inner
                .string("method")?
                .unwrap_or_else(|| {
                    if body.is_some() || body_bytes.is_some() {
                        "POST"
                    } else {
                        "GET"
                    }
                    .to_string()
                })
                .to_ascii_uppercase();
            let pairs = |v: Option<Value>, key: &str| -> Result<Vec<(String, String)>> {
                let map: std::collections::BTreeMap<String, String> = v
                    .map(serde_json::from_value)
                    .transpose()
                    .with_context(|| format!("`{key}` must map header names to values"))?
                    .unwrap_or_default();
                Ok(map
                    .into_iter()
                    .map(|(k, v)| (k.to_ascii_lowercase(), v))
                    .collect())
            };
            let headers = pairs(inner.take("headers"), "headers")?;
            let query: Vec<(String, String)> = match inner.take("query") {
                None => Vec::new(),
                Some(Value::Object(m)) => m
                    .into_iter()
                    .map(|(k, v)| match v {
                        Value::String(s) => Ok((k, s)),
                        Value::Number(_) | Value::Bool(_) => Ok((k, v.to_string())),
                        _ => bail!("`query` values must be strings, numbers or booleans"),
                    })
                    .collect::<Result<_>>()?,
                Some(_) => bail!("`query` must map parameter names to values"),
            };
            let key = api_key_choice(inner.string("api-key")?);
            let background = inner.string("background")?;
            let mut body_matches = Vec::new();
            let mut body_lacks = Vec::new();
            let mut headers_match = Vec::new();
            let mut json = Vec::new();
            let mut refused = false;
            let mut expect_body_bytes = None;
            let (status, expect_headers, lacks_headers, body_contains) = match opts.take("expect") {
                None => (None, Vec::new(), Vec::new(), None),
                Some(Value::Object(e)) => {
                    let mut e = Opts(e);
                    refused = e.bool("refused")?;
                    ensure!(
                        !refused || e.0.is_empty(),
                        "`refused: true` expects no response, so it takes no other expectation"
                    );
                    let status = e.parse::<u16>("status", "`status` must be a number")?;
                    let expect_headers = pairs(e.take("headers"), "headers")?;
                    headers_match = pairs(e.take("headers-match"), "headers-match")?
                        .into_iter()
                        .map(|(name, pattern)| {
                            let pattern = regex::Regex::new(&pattern).with_context(|| {
                                format!("invalid `headers-match` pattern '{pattern}'")
                            })?;
                            Ok((name, pattern))
                        })
                        .collect::<Result<_>>()?;
                    let lacks_headers: Vec<String> = e
                        .parse(
                            "lacks-headers",
                            "`lacks-headers` must be a list of header names",
                        )?
                        .unwrap_or_default();
                    let body_contains = e.string("body-contains")?;
                    expect_body_bytes = hex_bytes(e.string("body-hex")?)?;
                    for (key, into) in [
                        ("body-matches", &mut body_matches),
                        ("body-lacks", &mut body_lacks),
                    ] {
                        let list = one_or_many(e.take(key), key, "a pattern or a list")?;
                        *into = compile_patterns(key, &list)?;
                    }
                    json = match e.take("json") {
                        None => Vec::new(),
                        Some(Value::Array(list)) => list,
                        Some(one) => vec![one],
                    }
                    .into_iter()
                    .map(crate::json_assert::JsonAssertion::parse)
                    .collect::<Result<_>>()
                    .context("`json`")?;
                    e.finish()?;
                    (
                        status,
                        expect_headers,
                        lacks_headers
                            .iter()
                            .map(|h| h.to_ascii_lowercase())
                            .collect(),
                        body_contains,
                    )
                }
                Some(_) => bail!("`expect` must be a mapping"),
            };
            inner.finish()?;
            let capture = match opts.take("capture") {
                None => Vec::new(),
                Some(Value::Object(m)) => m
                    .into_iter()
                    .map(|(name, pointer)| match pointer {
                        Value::String(p) if p.starts_with('/') => Ok((name, p)),
                        _ => bail!(
                            "`capture` maps each name to a JSON Pointer, such as `/queries/0/query_id`"
                        ),
                    })
                    .collect::<Result<_>>()?,
                Some(_) => bail!("`capture` must map names to JSON Pointers"),
            };
            let timing = opts.timing("a check")?;
            ensure!(
                background.is_none()
                    || (matches!(timing, Timing::Once) && !refused && capture.is_empty()),
                "an `http` step with `background` sends its request once and checks the response at its `stop-background`, so it takes no `eventually`, `consistently`, `refused` or `capture`"
            );
            Action::Http(HttpStep {
                method,
                path,
                query,
                headers,
                body,
                body_bytes,
                status,
                expect_headers,
                headers_match,
                lacks_headers,
                body_contains,
                expect_body_bytes,
                body_matches,
                body_lacks,
                json,
                capture,
                timing,
                key,
                refused,
                background,
            })
        }
        "assert-log" => {
            let mut inner = Opts::of_mapping(arg, "`assert-log` takes a mapping")?;
            let clean = inner.bool("clean")?;
            let allow = inner.patterns("allow")?;
            let contains = inner.patterns("contains")?;
            let lacks = inner.patterns("lacks")?;
            let mut executors = match inner.take("executors") {
                None | Some(Value::Bool(false)) => ExecutorLogs::None,
                Some(Value::Bool(true)) => ExecutorLogs::Each,
                Some(Value::String(s)) if s == "sum" => ExecutorLogs::Sum,
                Some(v) => bail!(
                    "`executors` is true (each executor's log too) or sum (the executors' logs together), not {v}"
                ),
            };
            if let Some(v) = inner.take("executor") {
                ensure!(
                    executors == ExecutorLogs::None,
                    "`assert-log` takes `executors` or `executor`, not both"
                );
                let (r, rest) = ExecutorRef::parse(v, "`assert-log`'s `executor`")?;
                ensure!(
                    rest.is_empty(),
                    "`assert-log`'s `executor` names one executor"
                );
                executors = ExecutorLogs::One(r);
            }
            let count = match inner.take("count") {
                None => Vec::new(),
                Some(Value::Object(m)) => m
                    .iter()
                    .map(|(p, n)| {
                        Ok((
                            regex::Regex::new(p)
                                .with_context(|| format!("invalid `count` pattern '{p}'"))?,
                            LineCount::parse(n)?,
                        ))
                    })
                    .collect::<Result<_>>()?,
                Some(v) => bail!("`count` maps a pattern to a number of lines, not {v}"),
            };
            inner.finish()?;
            ensure!(
                clean || !contains.is_empty() || !lacks.is_empty() || !count.is_empty(),
                "`assert-log` needs `clean: true`, `contains`, `lacks` or `count`"
            );
            let timing = opts.timing("a check")?;
            Action::AssertLog(LogStep {
                clean,
                allow,
                contains,
                lacks,
                count,
                executors,
                timing,
            })
        }
        "slt" | "slt-setup" => {
            let mut inner = Opts::of_mapping(
                arg,
                &format!("`{name}` takes a mapping with `file` and `source`"),
            )?;
            let file = inner
                .string("file")?
                .with_context(|| format!("`{name}` needs a `file`"))?;
            let source = inner
                .string("source")?
                .with_context(|| format!("`{name}` needs a `source`"))?;
            let labels = inner.parse("labels", "`labels` must be a list of strings")?;
            let known_errors = inner
                .parse("known-errors", "`known-errors` must be a list of strings")?
                .unwrap_or_default();
            inner.finish()?;
            Action::Slt(SltStep {
                file,
                source,
                labels,
                setup: name == "slt-setup",
                known_errors,
            })
        }
        "assert-objects" => {
            let mut inner = Opts::of_mapping(
                arg,
                "`assert-objects` takes `source`, `prefix`, `contains`, `min`, `max` and `last-max-bytes`",
            )?;
            let source = inner
                .string("source")?
                .context("`assert-objects` needs a `source`")?;
            let prefix = inner.string("prefix")?.unwrap_or_default();
            let contains = inner.string("contains")?;
            let max = inner
                .take("max")
                .map(|v| {
                    v.as_u64()
                        .and_then(|n| usize::try_from(n).ok())
                        .context("`max` must be a count")
                })
                .transpose()?;
            let last_max_bytes = inner
                .take("last-max-bytes")
                .map(|v| v.as_u64().context("`last-max-bytes` must be a byte count"))
                .transpose()?;
            // Without `max`, the step asks for objects to exist; with it, `min` is 0.
            let min = match inner.take("min") {
                None => usize::from(max.is_none()),
                Some(v) => v
                    .as_u64()
                    .and_then(|n| usize::try_from(n).ok())
                    .context("`min` must be a count")?,
            };
            ensure!(
                max.is_none_or(|max| min <= max),
                "`assert-objects` has `min` {min} above `max`"
            );
            inner.finish()?;
            Action::AssertObjects {
                source,
                prefix,
                contains,
                min,
                max,
                last_max_bytes,
                within: opts.duration("eventually")?,
            }
        }
        "sample-objects" => {
            let mut inner = Opts::of_mapping(
                arg,
                "`sample-objects` takes `source`, `prefix`, `contains`, `every`, `for`, `max-objects` and `max-bytes`",
            )?;
            let source = inner
                .string("source")?
                .context("`sample-objects` needs a `source`")?;
            let prefix = inner.string("prefix")?.unwrap_or_default();
            let contains = inner.string("contains")?;
            let every = inner
                .duration("every")?
                .context("`sample-objects` needs `every`")?;
            let duration = inner
                .duration("for")?
                .context("`sample-objects` needs `for`")?;
            ensure!(
                !every.is_zero() && duration >= every * 6,
                "`sample-objects` needs at least six samples: `for` must be at least six times `every`"
            );
            let count = |v: Value, key: &str| {
                v.as_u64()
                    .with_context(|| format!("`{key}` must be a count"))
            };
            let max_objects = inner
                .take("max-objects")
                .map(|v| count(v, "max-objects").and_then(|n| Ok(usize::try_from(n)?)))
                .transpose()?;
            let max_bytes = inner
                .take("max-bytes")
                .map(|v| count(v, "max-bytes"))
                .transpose()?;
            inner.finish()?;
            Action::SampleObjects(ObjectSampling {
                source,
                prefix,
                contains,
                every,
                duration,
                max_objects,
                max_bytes,
            })
        }
        "generate" => {
            let Value::Object(m) = arg else {
                bail!("`generate` takes a mapping of source name to table spec");
            };
            let (source, spec) = single_entry(m, "`generate` takes exactly one source")?;
            // Check the spec now when nothing in it waits on a placeholder.
            if !spec.to_string().contains("${") {
                serde_json::from_value::<crate::generate::TableSpec>(spec.clone())
                    .context("invalid table spec")?;
            }
            Action::Generate {
                source,
                spec,
                mirror: opts.string("mirror")?,
            }
        }
        "wait-metric" => {
            let mut inner = Opts::of_mapping(arg, "`wait-metric` takes a mapping with a `name`")?;
            let metric = inner
                .string("name")?
                .context("`wait-metric` needs a `name`")?;
            let labels = inner
                .parse("labels", "`labels` must map label names to values")?
                .unwrap_or_default();
            let executor = inner
                .take("executor")
                .map(|v| {
                    let (r, rest) = ExecutorRef::parse(v, "`wait-metric`'s `executor`")?;
                    ensure!(
                        rest.is_empty(),
                        "`wait-metric`'s `executor` names one executor"
                    );
                    Ok(r)
                })
                .transpose()?;
            let number = |v: Value, key: &str| {
                v.as_f64()
                    .ok_or_else(|| anyhow!("`{key}` must be a number"))
            };
            let mut conditions = Vec::new();
            if let Some(v) = inner.take("above") {
                conditions.push(MetricCondition::Above(number(v, "above")?));
            }
            if let Some(v) = inner.take("below") {
                conditions.push(match v {
                    Value::Object(mut o) => MetricCondition::BelowMetric(
                        o.remove("metric")
                            .and_then(|m| m.as_str().map(str::to_string))
                            .ok_or_else(|| {
                                anyhow!("`below` takes a number or `{{ metric: name }}`")
                            })?,
                    ),
                    v => MetricCondition::Below(number(v, "below")?),
                });
            }
            let since = inner.string("since")?;
            if inner.bool("increases")? {
                conditions.push(MetricCondition::Increases {
                    since: since.clone(),
                });
            }
            if inner.bool("absent")? {
                conditions.push(MetricCondition::Absent);
            }
            if let Some(v) = inner.take("increased-by") {
                conditions.push(MetricCondition::IncreasedBy {
                    amount: number(v, "increased-by")?,
                    since: since.clone(),
                });
            }
            if let Some(v) = inner.take("increased-at-most") {
                conditions.push(MetricCondition::IncreasedAtMost {
                    amount: number(v, "increased-at-most")?,
                    since: since.clone().context(
                        "`increased-at-most` needs `since: <mark>`: without a mark it would compare the series with itself",
                    )?,
                });
            }
            let timeout = inner.duration("timeout")?.unwrap_or(Duration::from_mins(5));
            let drive = match inner.take("drive") {
                None => None,
                Some(Value::Object(d)) => {
                    let mut d = Opts(d);
                    let every = d.duration("every")?.unwrap_or(Duration::from_secs(2));
                    let rounds = match d.take("rounds") {
                        None => 60,
                        Some(v) => v
                            .as_u64()
                            .and_then(|n| u32::try_from(n).ok())
                            .context("`rounds` must be a positive integer")?,
                    };
                    let (source, sql) = single_entry(
                        std::mem::take(&mut d.0),
                        "`drive` takes one `<source>: <sql>` beside `every` and `rounds`",
                    )?;
                    let sql = sql
                        .as_str()
                        .context("`drive` SQL must be a string")?
                        .to_string();
                    Some(Drive {
                        source,
                        sql,
                        every,
                        rounds,
                    })
                }
                Some(_) => bail!("`drive` takes a mapping"),
            };
            inner.finish()?;
            let [condition] = conditions.try_into().map_err(|_| {
                anyhow!("`wait-metric` takes exactly one of `above`, `below`, `increases`, `increased-by`, `increased-at-most`")
            })?;
            ensure!(
                since.is_none()
                    || matches!(
                        condition,
                        MetricCondition::Increases { .. }
                            | MetricCondition::IncreasedBy { .. }
                            | MetricCondition::IncreasedAtMost { .. }
                    ),
                "`since` applies to `increases`, `increased-by` and `increased-at-most`"
            );
            ensure!(
                drive.is_none() || !matches!(condition, MetricCondition::IncreasedAtMost { .. }),
                "`increased-at-most` is read once, so it takes no `drive`"
            );
            Action::WaitMetric(MetricWait {
                name: metric,
                labels,
                executor,
                condition,
                timeout,
                drive,
            })
        }
        "mark-metrics" => Action::MarkMetrics(string_arg(&arg, name)?),
        "mark-files" => {
            if arg.is_string() {
                Action::MarkFiles {
                    id: string_arg(&arg, name)?,
                    matching: Vec::new(),
                }
            } else {
                let mut inner = Opts::of_mapping(
                    arg,
                    "`mark-files` takes an id, or a mapping with `id` and `matching`",
                )?;
                let id = inner.string("id")?.context("`mark-files` needs an `id`")?;
                let matching = inner.patterns("matching")?;
                inner.finish()?;
                Action::MarkFiles { id, matching }
            }
        }
        "load" => Action::Load(parse_load(arg, base)?),
        "sleep" => Action::Sleep(parse_duration(&arg)?),
        _ => unreachable!("every name in ACTIONS is handled"),
    };
    opts.finish()?;
    if on == Some(Tier::Sidecar)
        && matches!(
            action,
            Action::Start { patch: Some(_), .. } | Action::Restart { patch: Some(_), .. }
        )
    {
        bail!("`patch` changes the upstream's spicepod, so it takes no `on: sidecar`");
    }
    Ok(Step {
        index,
        key,
        action,
        only,
        except,
        when,
        cluster,
        on,
        corpus: None,
    })
}

/// `load: { queries | corpus, clients, duration | count, expect,
/// query-timeout, faults, recover-within, min-qps, max-p99, max-p999 }`.
fn parse_load(arg: Value, base: &Path) -> Result<LoadStep> {
    let mut inner = Opts::of_mapping(arg, "`load` takes a mapping with `queries` or `corpus`")?;
    let listed: Option<Vec<Value>> = inner.parse(
        "queries",
        "`queries` is a list of SQL strings or mappings with `sql`",
    )?;
    let corpus = inner.string("corpus")?;
    // A directory corpus names each query after its file, when every file
    // holds one statement.
    let mut names = Vec::new();
    let entries: Vec<Map<String, Value>> = match (listed, &corpus) {
        (Some(listed), None) => listed
            .into_iter()
            .map(|entry| match entry {
                Value::String(sql) => Ok(Map::from_iter([("sql".to_string(), Value::String(sql))])),
                Value::Object(m) => Ok(m),
                other => bail!("a load query is SQL or a mapping with `sql`, not {other}"),
            })
            .collect::<Result<_>>()?,
        (None, Some(file)) => {
            let (path, text, files) = corpus_text_and_files(base, file)?;
            let statements: Vec<Map<String, Value>> = corpus_statements(&text, &path)?
                .into_iter()
                .map(|mut statement| {
                    if let Some(sql) = statement.remove("query") {
                        statement.insert("sql".into(), sql);
                    }
                    statement
                })
                .collect();
            if files.len() == statements.len() {
                names = files;
            }
            statements
        }
        _ => bail!("`load` takes one of `queries` or `corpus`"),
    };
    let queries = entries
        .into_iter()
        .enumerate()
        .map(|(i, entry)| {
            let mut query = load_query(entry).with_context(|| format!("load query {}", i + 1))?;
            query.name = names.get(i).cloned();
            Ok(query)
        })
        .collect::<Result<Vec<_>>>()?;
    ensure!(!queries.is_empty(), "`load` needs at least one query");
    let clients: usize = inner
        .parse("clients", "`clients` must be a number")?
        .unwrap_or(8);
    ensure!(clients > 0, "`clients` must be at least 1");
    let end = match (
        inner.duration("duration")?,
        inner.parse::<u64>("count", "`count` must be a number of queries")?,
    ) {
        (Some(d), None) if !d.is_zero() => LoadEnd::Duration(d),
        (None, Some(n)) if n > 0 => LoadEnd::Count(n),
        _ => bail!("`load` takes one of `duration` (longer than 0) or `count` (at least 1)"),
    };
    let expect = inner.parse("expect", "invalid `expect`")?;
    let query_timeout = inner.duration("query-timeout")?;
    let recover_within = inner.duration("recover-within")?;
    let min_qps = inner.parse::<f64>("min-qps", "`min-qps` must be a number")?;
    let max_p99 = inner.duration("max-p99")?;
    let max_p999 = inner.duration("max-p999")?;
    let faults = match inner.take("faults") {
        None => Vec::new(),
        Some(Value::Array(list)) => list
            .into_iter()
            .enumerate()
            .map(|(i, fault)| parse_fault(fault, base).with_context(|| format!("fault {}", i + 1)))
            .collect::<Result<Vec<_>>>()?,
        Some(_) => bail!("`faults` is a list of steps, each with an `at`"),
    };
    inner.finish()?;
    let mut faults = faults;
    // Run in the order of their offsets; listed order breaks ties.
    faults.sort_by_key(|f| f.at);
    if !faults.is_empty() {
        let LoadEnd::Duration(duration) = end else {
            bail!("`faults` need a load with a `duration` to run within");
        };
        ensure!(
            recover_within.is_some(),
            "`faults` need `recover-within`: how long after each fault ends errors are still allowed"
        );
        if let Some(late) = faults.iter().find(|f| f.at >= duration) {
            bail!(
                "a fault at {:?} is not within the load's {duration:?}",
                late.at
            );
        }
    }
    ensure!(
        recover_within.is_none() || !faults.is_empty(),
        "`recover-within` applies to `faults`, and the load has none"
    );
    Ok(LoadStep {
        queries,
        corpus,
        clients,
        end,
        expect,
        query_timeout,
        faults,
        recover_within,
        min_qps,
        max_p99,
        max_p999,
    })
}

/// One load query: `sql`, with the `oracle-sql`, `expect` and
/// `expect-empty` a `query` step takes.
fn load_query(entry: Map<String, Value>) -> Result<LoadQuery> {
    let mut entry = Opts(entry);
    let sql = entry.string("sql")?.context("a load query needs `sql`")?;
    let query = LoadQuery {
        name: None,
        sql,
        oracle_sql: entry.string("oracle-sql")?,
        expect: entry.parse("expect", "invalid `expect`")?,
        expect_empty: entry.bool("expect-empty")?,
    };
    if let Some(key) = entry.0.keys().next() {
        bail!(
            "a load query takes `sql`, `oracle-sql`, `expect` and `expect-empty`, not `{key}`: every answer is checked the same way, so errors, plans and prepared statements belong in `query` steps"
        );
    }
    Ok(query)
}

/// A fault: a step mapping with `at`, its offset from the load's start.
fn parse_fault(fault: Value, base: &Path) -> Result<Fault> {
    let Value::Object(mut map) = fault else {
        bail!("a fault is a step mapping with an `at`");
    };
    let at = parse_duration(&map.remove("at").context("a fault needs `at`")?)?;
    if let Some(name) = ACTIONS.iter().find(|a| map.contains_key(**a))
        && !FAULT_ACTIONS.contains(name)
    {
        bail!(
            "a fault runs one of {}, not `{name}`",
            FAULT_ACTIONS.join(", ")
        );
    }
    Ok(Fault {
        at,
        step: parse_step(0, Value::Object(map), base)?,
    })
}

fn wait_ready(arg: &Value) -> Result<bool> {
    match arg.get("ready") {
        None => Ok(true),
        Some(Value::Bool(b)) => Ok(*b),
        Some(_) => bail!("`ready` must be true or false"),
    }
}

/// `exits:` on `start`: the pattern the log of a `spiced` that refuses to
/// start must match.
fn exits(arg: &Value) -> Result<Option<regex::Regex>> {
    match arg.get("exits") {
        None => Ok(None),
        Some(Value::String(pattern)) => regex::Regex::new(pattern)
            .map(Some)
            .with_context(|| format!("`exits` is not a valid pattern: {pattern}")),
        Some(_) => bail!("`exits` must be the pattern spiced's log must match"),
    }
}

/// `wait:` on `start`: `false` starts `spiced` and waits for nothing.
fn start_waits(arg: &Value) -> Result<bool> {
    match arg.get("wait") {
        None => Ok(true),
        Some(Value::Bool(b)) => Ok(*b),
        Some(_) => bail!("`wait` must be true or false"),
    }
}

/// A `patch:` on `start` or `restart`: the same shape as a variant.
fn patch(arg: &Value) -> Result<Option<VariantSpec>> {
    arg.get("patch")
        .map(|p| VariantSpec::spicepod_patch(p.clone()).context("invalid `patch`"))
        .transpose()
}

/// The one `key: value` entry of a mapping such as `<source>: <sql>`.
/// `flight-put`'s `columns`: a list of `{ <name>: <Arrow type> }`, such as `[{ id: Int64 }]`.
fn flight_put_columns(value: Value) -> Result<arrow::datatypes::SchemaRef> {
    const SHAPE: &str =
        "`columns` is a list of `{ <name>: <Arrow type> }`, such as `[{ id: Int64 }]`";
    let Value::Array(columns) = value else {
        bail!("{SHAPE}");
    };
    let fields = columns
        .into_iter()
        .map(|column| {
            let Value::Object(m) = column else {
                bail!("{SHAPE}");
            };
            let (name, data_type) = single_entry(m, SHAPE)?;
            let Value::String(data_type) = data_type else {
                bail!("{SHAPE}");
            };
            let data_type = data_type
                .parse::<arrow::datatypes::DataType>()
                .with_context(|| format!("column `{name}`: `{data_type}` is not an Arrow type"))?;
            Ok(arrow::datatypes::Field::new(name, data_type, true))
        })
        .collect::<Result<Vec<_>>>()?;
    ensure!(!fields.is_empty(), "{SHAPE}");
    Ok(Arc::new(arrow::datatypes::Schema::new(fields)))
}

fn single_entry(map: Map<String, Value>, error: &str) -> Result<(String, Value)> {
    let [entry] = map
        .into_iter()
        .collect::<Vec<_>>()
        .try_into()
        .map_err(|_| anyhow!("{error}"))?;
    Ok(entry)
}

/// A background `kind` (`otlp-logs` or `otlp-metrics`) mapping: its
/// `exports`, and the `<unit>s` of each.
fn otlp_exports(kind: &str, unit: &str, spec: Value) -> Result<(u64, u64)> {
    let Value::Object(m) = spec else {
        bail!("background `{kind}` takes a mapping with `exports` and `{unit}s`");
    };
    let mut m = Opts(m);
    let exports: u64 = m
        .parse("exports", "`exports` must be a number")?
        .with_context(|| format!("background `{kind}` needs `exports`"))?;
    let each: u64 = m
        .parse(&format!("{unit}s"), &format!("`{unit}s` must be a number"))?
        .with_context(|| format!("background `{kind}` needs `{unit}s`"))?;
    m.finish()?;
    ensure!(
        exports > 0 && each > 0,
        "background `{kind}` needs at least one export of at least one {unit}"
    );
    Ok((exports, each))
}

/// A string or a list of strings, empty when absent; `expected` completes
/// "`<key>` must be …" for any other shape.
fn one_or_many(value: Option<Value>, key: &str, expected: &str) -> Result<Vec<String>> {
    match value {
        None => Ok(Vec::new()),
        Some(Value::String(s)) => Ok(vec![s]),
        Some(v) => serde_json::from_value(v).with_context(|| format!("`{key}` must be {expected}")),
    }
}

/// The bytes `digits` gives as hexadecimal digits, two per byte, as a `body-hex` holds a
/// body that is not text. White space between digits lets a long body wrap across lines.
fn hex_bytes(digits: Option<String>) -> Result<Option<Vec<u8>>> {
    digits
        .map(|digits| {
            let digits: String = digits.split_whitespace().collect();
            hex::decode(&digits).with_context(
                || "`body-hex` holds the body's bytes as hexadecimal digits, two per byte",
            )
        })
        .transpose()
}

fn compile_patterns(key: &str, patterns: &[String]) -> Result<Vec<regex::Regex>> {
    patterns
        .iter()
        .map(|p| regex::Regex::new(p).with_context(|| format!("invalid `{key}` pattern '{p}'")))
        .collect()
}

fn proxy_fault(arg: &Value, action: &str, fault: ProxyFault) -> Result<Action> {
    Ok(Action::ProxyFault {
        source: string_arg(arg, action)?,
        fault,
    })
}

fn string_arg(arg: &Value, action: &str) -> Result<String> {
    arg.as_str()
        .map(str::to_string)
        .ok_or_else(|| anyhow!("`{action}` takes a string"))
}

/// `pause-spiced`'s options: none, or `while-locked` or `while-unlocked` with
/// a path, and the `timeout` to find such a moment within.
fn pause_lock(arg: &Value) -> Result<Option<PauseLock>> {
    const USAGE: &str = "`pause-spiced` takes `{}`, or one of `while-locked: <path>` and `while-unlocked: <path>` with an optional `timeout`";
    let options = arg.as_object().context(USAGE)?;
    if options.is_empty() {
        return Ok(None);
    }
    ensure!(
        options
            .keys()
            .all(|key| matches!(key.as_str(), "while-locked" | "while-unlocked" | "timeout")),
        USAGE
    );
    let (path, locked) = match (options.get("while-locked"), options.get("while-unlocked")) {
        (Some(path), None) => (path, true),
        (None, Some(path)) => (path, false),
        _ => bail!(USAGE),
    };
    let timeout = match options.get("timeout") {
        None => Duration::from_mins(2),
        Some(value) => humantime::parse_duration(value.as_str().context(USAGE)?)
            .context("`pause-spiced` has an invalid `timeout`")?,
    };
    Ok(Some(PauseLock {
        path: path.as_str().context(USAGE)?.to_string(),
        locked,
        timeout,
    }))
}

fn parse_signal(v: Option<&Value>) -> Result<Option<KillSignal>> {
    match v.and_then(Value::as_str) {
        None => Ok(None),
        Some("KILL") => Ok(Some(KillSignal::Kill)),
        Some("STOP-then-KILL") => Ok(Some(KillSignal::StopThenKill)),
        Some(other) => bail!("unknown signal '{other}', expected KILL or STOP-then-KILL"),
    }
}

/// A script's `tags` must be one line of plain names, `tags: [long]`: CI selects the changed
/// scripts to run before merge by that line (`grep` for the tag, and
/// `git diff -I'^tags:'` to ignore a change to it alone), which a block list or
/// a flow list over several lines would slip past.
fn check_tags_on_one_line(text: &str) -> Result<()> {
    let lines: Vec<&str> = text
        .lines()
        .filter(|line| line.starts_with("tags:"))
        .collect();
    let one_line = match lines.as_slice() {
        [line] => {
            let value = line["tags:".len()..]
                .split(" #")
                .next()
                .unwrap_or_default()
                .trim();
            // Plain names only: a quoted or escaped spelling (`"lo\u006eg"`)
            // decodes to a tag the line does not spell out.
            value
                .strip_prefix('[')
                .and_then(|rest| rest.strip_suffix(']'))
                .is_some_and(|names| {
                    names.trim().is_empty()
                        || names.split(',').all(|name| {
                            let name = name.trim();
                            !name.is_empty()
                                && name.chars().all(|c| c.is_ascii_lowercase() || c == '-')
                        })
                })
        }
        _ => false,
    };
    ensure!(
        one_line,
        "Write `tags` on one line with plain names, as `tags: [long]`: CI selects scripts to run before merge by that line"
    );
    Ok(())
}

pub fn parse_duration(v: &Value) -> Result<Duration> {
    match v {
        Value::String(s) => {
            humantime::parse_duration(s).with_context(|| format!("bad duration '{s}'"))
        }
        Value::Number(n) => n
            .as_u64()
            .map(Duration::from_secs)
            .ok_or_else(|| anyhow!("bad duration {n}")),
        _ => bail!("a duration is a string like `30s`"),
    }
}

/// A step's `times: n`: run it n times in a row and report their latency.
/// Each run must succeed, so it does not combine with `expect-error`.
fn timed_runs(opts: &mut Opts, expect_error: bool) -> Result<Option<usize>> {
    let times: Option<usize> = opts.parse("times", "`times` must be a positive number")?;
    ensure!(times != Some(0), "`times` must be a positive number");
    ensure!(
        times.is_none() || !expect_error,
        "`times` times runs that succeed, so it cannot be combined with `expect-error`"
    );
    Ok(times)
}

/// A `refresh`'s `drive: { <source>: <sql> }`: a write before each of its
/// `times` refreshes.
fn refresh_drive(opts: &mut Opts, times: Option<usize>) -> Result<Option<(String, String)>> {
    let drive = match opts.take("drive") {
        None => None,
        Some(Value::Object(m)) => {
            let (source, sql) = single_entry(m, "`drive` takes exactly one `<source>: <sql>`")?;
            let Value::String(sql) = sql else {
                bail!("`drive` SQL must be a string");
            };
            Some((source, sql))
        }
        Some(_) => bail!("`drive` takes a mapping of one source to SQL"),
    };
    ensure!(
        drive.is_none() || times.is_some(),
        "`drive` writes before each of the `times` refreshes, so it needs `times`"
    );
    Ok(drive)
}

/// The sibling option keys of a step; [`Opts::finish`] rejects any left unread.
struct Opts(Map<String, Value>);

impl Opts {
    fn take(&mut self, key: &str) -> Option<Value> {
        self.0.remove(key)
    }

    /// The `arg` of an action that takes a mapping of options.
    fn of_mapping(arg: Value, error: &str) -> Result<Self> {
        let Value::Object(m) = arg else {
            bail!("{error}");
        };
        Ok(Self(m))
    }

    /// An option deserialized as `T`; `error` describes the shape it must have.
    fn parse<T: DeserializeOwned>(&mut self, key: &str, error: &str) -> Result<Option<T>> {
        self.take(key)
            .map(serde_json::from_value)
            .transpose()
            .with_context(|| error.to_string())
    }

    fn protocols(&mut self) -> Result<Option<Vec<QueryProtocol>>> {
        let protocols: Option<Vec<QueryProtocol>> = self.parse(
            "protocols",
            "`protocols` is a list of flight, flightsql or http",
        )?;
        if let Some(protocols) = &protocols {
            ensure!(
                protocols.iter().any(|p| *p != QueryProtocol::Http),
                "`protocols` needs flight or flightsql to supply the result schema"
            );
            for (i, protocol) in protocols.iter().enumerate() {
                ensure!(
                    !protocols[..i].contains(protocol),
                    "`protocols` must not repeat {protocol:?}"
                );
            }
        }
        Ok(protocols)
    }

    /// A pattern or a list of patterns, compiled.
    fn patterns(&mut self, key: &str) -> Result<Vec<regex::Regex>> {
        let patterns = one_or_many(self.take(key), key, "a pattern or a list of patterns")?;
        compile_patterns(key, &patterns)
    }

    fn whole_number(&mut self, key: &str, default: u64) -> Result<u64> {
        self.take(key).map_or(Ok(default), |v| {
            serde_json::from_value(v).context("must be a whole number")
        })
    }

    fn list(&mut self, key: &str) -> Result<Vec<String>> {
        Ok(self
            .parse(key, &format!("`{key}` must be a list"))?
            .unwrap_or_default())
    }

    /// `eventually: <duration>` or `consistently: <duration>`, or neither;
    /// `what` names the step in the error for both.
    fn timing(&mut self, what: &str) -> Result<Timing> {
        match (self.duration("eventually")?, self.duration("consistently")?) {
            (None, None) => Ok(Timing::Once),
            (Some(d), None) => Ok(Timing::Eventually(d)),
            (None, Some(d)) => Ok(Timing::Consistently(d)),
            (Some(_), Some(_)) => bail!("{what} is either `eventually` or `consistently`"),
        }
    }

    /// `expect-error`: `true`, or the text the error must contain.
    fn expected_error(&mut self, key: &str) -> Result<(bool, Option<String>)> {
        match self.take(key) {
            None => Ok((false, None)),
            Some(Value::Bool(b)) => Ok((b, None)),
            Some(Value::String(text)) => Ok((true, Some(text))),
            Some(_) => bail!("`{key}` must be true, false, or the text the error must contain"),
        }
    }

    fn bool(&mut self, key: &str) -> Result<bool> {
        match self.take(key) {
            None => Ok(false),
            Some(Value::Bool(b)) => Ok(b),
            Some(_) => bail!("`{key}` must be true or false"),
        }
    }

    fn string(&mut self, key: &str) -> Result<Option<String>> {
        match self.take(key) {
            None => Ok(None),
            Some(Value::String(s)) => Ok(Some(s)),
            Some(_) => bail!("`{key}` must be a string"),
        }
    }

    fn duration(&mut self, key: &str) -> Result<Option<Duration>> {
        self.take(key).as_ref().map(parse_duration).transpose()
    }

    /// A duration given either inside the action's own mapping or as a sibling.
    fn duration_in(&mut self, arg: &Value, key: &str) -> Result<Option<Duration>> {
        match arg.get(key) {
            Some(v) => parse_duration(v).map(Some),
            None => self.duration(key),
        }
    }

    fn finish(self) -> Result<()> {
        if let Some(key) = self.0.keys().next() {
            bail!("unknown option `{key}`");
        }
        Ok(())
    }
}

mod opt_duration {
    use std::time::Duration;

    use serde::{Deserialize, Deserializer};
    use serde_json::Value;

    pub fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<Option<Duration>, D::Error> {
        Option::<Value>::deserialize(d)?
            .map(|v| super::parse_duration(&v).map_err(serde::de::Error::custom))
            .transpose()
    }
}

/// The `latency:` of a `rustfs` source.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Latency {
    /// Every response is this late.
    Fixed(Duration),
    /// Reads wait 10-30 ms and every other method 40-80 ms, as on S3 Standard.
    S3Standard,
}

impl<'de> Deserialize<'de> for Latency {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        let value = Value::deserialize(d)?;
        if value.as_str() == Some("s3-standard") {
            return Ok(Self::S3Standard);
        }
        parse_duration(&value).map(Self::Fixed).map_err(|e| {
            serde::de::Error::custom(format!(
                "bad latency {value}: {e:#}; expected a duration such as `20ms` or `s3-standard`"
            ))
        })
    }
}

/// A script's `duration` is one line, `duration: 458s` (`  "duration": "458s",`
/// in a JSON script), placed after `name`. `--record-durations` and
/// `test/spicescript/update_durations.py` rewrite that line, and CI does not
/// count a change to it alone as a changed script.
fn duration_line(json: bool, seconds: u64) -> String {
    if json {
        format!("  \"duration\": \"{seconds}s\",")
    } else {
        format!("duration: {seconds}s")
    }
}

/// The value of `line` if it is a script's `duration` line.
fn duration_value(json: bool, line: &str) -> Option<&str> {
    if json {
        line.strip_prefix("  \"duration\":")
    } else {
        line.strip_prefix("duration:")
    }
}

/// The whole seconds a `duration` line's value records, as written by [`duration_line`].
fn whole_seconds(json: bool, value: &str) -> Option<u64> {
    let value = value.trim();
    let value = if json {
        value.strip_prefix('"')?.strip_suffix("\",")?
    } else {
        value
    };
    value.strip_suffix('s')?.parse().ok()
}

fn is_json(text: &str) -> bool {
    text.trim_start().starts_with('{')
}

fn check_duration_line(text: &str, duration: Duration) -> Result<()> {
    let json = is_json(text);
    let lines: Vec<_> = text
        .lines()
        .filter_map(|line| duration_value(json, line))
        .map(|value| whole_seconds(json, value))
        .collect();
    ensure!(
        lines.as_slice() == [Some(duration.as_secs())] && duration.subsec_nanos() == 0,
        "Write `duration` on one line in whole seconds, as `{}`: --record-durations and CI read and rewrite that line",
        duration_line(json, 458)
    );
    Ok(())
}

/// `text` with its `duration` line recording `seconds`, added after `name`
/// when it has none.
fn set_duration(text: &str, seconds: u64) -> Result<String> {
    let json = is_json(text);
    let new = duration_line(json, seconds);
    let mut lines: Vec<&str> = text.lines().collect();
    if let Some(i) = lines
        .iter()
        .position(|line| duration_value(json, line).is_some())
    {
        lines[i] = &new;
    } else {
        let name = if json { "  \"name\":" } else { "name:" };
        let i = lines
            .iter()
            .position(|line| line.starts_with(name))
            .with_context(|| format!("No `{name}` line to put `{new}` after"))?;
        lines.insert(i + 1, &new);
    }
    let mut out = lines.join("\n");
    if text.ends_with('\n') {
        out.push('\n');
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// An empty directory holding the scripts `names`, for one test.
    fn script_dir(test: &str, names: &[&str]) -> std::path::PathBuf {
        let dir = std::env::temp_dir().join(format!(
            "spicescript-durations-{test}-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).expect("create the script directory");
        for name in names {
            std::fs::write(
                dir.join(format!("{name}.yaml")),
                format!("name: {name}\nspicepod: {{}}\nsteps: []"),
            )
            .expect("write the script");
        }
        dir
    }

    #[test]
    fn a_duration_is_recorded_in_the_script_and_loaded_from_it() {
        let dir = script_dir("round-trip", &["first"]);
        let path = dir.join("first.yaml");
        Script::record_duration(&path, Duration::from_millis(1200)).expect("record");
        // A part of a second rounds up, and the line goes after `name`.
        assert_eq!(
            std::fs::read_to_string(&path).expect("read"),
            "name: first\nduration: 2s\nspicepod: {}\nsteps: []"
        );
        Script::record_duration(&path, Duration::from_secs(7)).expect("record again");
        assert_eq!(
            std::fs::read_to_string(&path).expect("read"),
            "name: first\nduration: 7s\nspicepod: {}\nsteps: []"
        );
        let script = Script::load(&path, false).expect("load");
        assert_eq!(script.duration, Some(Duration::from_secs(7)));
        std::fs::remove_dir_all(&dir).expect("remove the script directory");
    }

    #[test]
    fn a_json_script_records_its_duration_after_its_name() {
        let text = "{\n  \"name\": \"j\",\n  \"spicepod\": {},\n  \"steps\": []\n}\n";
        let recorded = set_duration(text, 4).expect("record");
        assert_eq!(
            recorded,
            "{\n  \"name\": \"j\",\n  \"duration\": \"4s\",\n  \"spicepod\": {},\n  \"steps\": []\n}\n"
        );
        assert_eq!(
            set_duration(&recorded, 9).expect("rewrite"),
            recorded.replace("4s", "9s")
        );
        let script = Script::parse(&recorded).expect("parse");
        assert_eq!(script.duration, Some(Duration::from_secs(4)));
        check_duration_line(&recorded, Duration::from_secs(4)).expect("one line");
    }

    #[test]
    fn a_script_without_a_duration_is_refused_unless_recording() {
        let dir = script_dir("missing", &["first"]);
        let path = dir.join("first.yaml");
        let error = Script::load(&path, false).expect_err("first has no duration");
        assert_eq!(
            error.to_string(),
            format!(
                "Script {} has no recorded `duration`. Run it with --record-durations to record one.",
                path.display()
            )
        );
        let script = Script::load(&path, true).expect("load while recording");
        assert_eq!(script.duration, None);
        std::fs::remove_dir_all(&dir).expect("remove the script directory");
    }

    #[test]
    fn a_duration_must_be_one_line_of_whole_seconds() {
        let dir = script_dir("invalid", &[]);
        let path = dir.join("first.yaml");
        for duration in ["1m", "\"7s\"", "7s # a comment"] {
            std::fs::write(
                &path,
                format!("name: first\nduration: {duration}\nspicepod: {{}}\nsteps: []"),
            )
            .expect("write the script");
            let error = Script::load(&path, false).expect_err(duration);
            assert_eq!(
                format!("{error:#}"),
                format!(
                    "Invalid script {}: Write `duration` on one line in whole seconds, as `duration: 458s`: --record-durations and CI read and rewrite that line",
                    path.display()
                ),
                "{duration}"
            );
        }
        std::fs::remove_dir_all(&dir).expect("remove the script directory");
    }

    #[test]
    fn tags_parse() {
        let script =
            Script::parse("name: s\ntags: [long]\nspicepod: {}\nsteps: []").expect("tags parse");
        assert_eq!(script.tags, vec![Tag::Long]);
    }

    #[test]
    fn tags_reject_unknown_tag() {
        let error = Script::parse("name: s\ntags: [slow]\nspicepod: {}\nsteps: []")
            .expect_err("unknown tag");
        assert_eq!(
            error.to_string(),
            "unknown variant `slow`, expected one of `long`, `macos-smoke`, `manual`"
        );
    }

    #[test]
    fn tags_parse_manual() {
        let script =
            Script::parse("name: s\ntags: [manual]\nspicepod: {}\nsteps: []").expect("tags parse");
        assert_eq!(script.tags, vec![Tag::Manual]);
    }

    #[test]
    fn macos_smoke_refuses_a_source_that_runs_in_docker() {
        let parse = |kind: &str| {
            Script::parse(&format!(
                "name: s\ntags: [macos-smoke]\nsources:\n  src: {{ kind: {kind} }}\nspicepod: {{}}\nsteps: []"
            ))
            .map(|s| s.tags)
            .map_err(|e| e.to_string())
        };
        assert_eq!(parse("files"), Ok(vec![Tag::MacosSmoke]));
        assert_eq!(parse("mock-http"), Ok(vec![Tag::MacosSmoke]));
        assert_eq!(parse("duckdb"), Ok(vec![Tag::MacosSmoke]));
        assert_eq!(
            parse("postgres"),
            Err(
                "Source `src` is `postgres`, which runs in Docker, but the script is tagged \
                 `macos-smoke` and the macOS runners have no Docker; use a `files`, \
                 `mock-http` or `duckdb` source, or drop the tag"
                    .to_string()
            )
        );
    }

    #[test]
    fn tags_must_be_one_line() {
        let ok = |text: &str| {
            Script::parse(text)
                .map(|s| s.tags)
                .map_err(|e| e.to_string())
        };
        let rejected = Err(
            "Write `tags` on one line with plain names, as `tags: [long]`: CI selects scripts to run before merge by that line".to_string(),
        );
        assert_eq!(
            ok("name: s\ntags: [long]\nspicepod: {}\nsteps: []"),
            Ok(vec![Tag::Long])
        );
        assert_eq!(
            ok("name: s\ntags: [long] # waits on a source's clock\nspicepod: {}\nsteps: []"),
            Ok(vec![Tag::Long])
        );
        assert_eq!(ok("name: s\ntags: []\nspicepod: {}\nsteps: []"), Ok(vec![]));
        assert_eq!(ok("name: s\nspicepod: {}\nsteps: []"), Ok(vec![]));
        assert_eq!(
            ok("name: s\ntags:\n  - long\nspicepod: {}\nsteps: []"),
            rejected
        );
        assert_eq!(
            ok("name: s\ntags: [\n  long]\nspicepod: {}\nsteps: []"),
            rejected
        );
        assert_eq!(
            ok("{name: s, tags: [long], spicepod: {}, steps: []}"),
            rejected
        );
        assert_eq!(
            ok("name: s\ntags: [\"lo\\u006eg\"]\nspicepod: {}\nsteps: []"),
            rejected
        );
        assert_eq!(
            ok("name: s\ntags: ['long']\nspicepod: {}\nsteps: []"),
            rejected
        );
        assert_eq!(
            ok("name: s\ntags: [ long ]\nspicepod: {}\nsteps: []"),
            Ok(vec![Tag::Long])
        );
    }

    #[test]
    fn tags_reject_duplicate_tag() {
        let error = Script::parse("name: s\ntags: [long, long]\nspicepod: {}\nsteps: []")
            .expect_err("duplicate tag");
        assert_eq!(
            error.to_string(),
            "Duplicate tag `long`; list each tag only once"
        );
    }

    #[test]
    fn assert_log_checks_the_log_of_the_executor_it_names() {
        let script = |step: &str| {
            Script::parse(&format!(
                "name: s\nspicepod: {{}}\nsteps:\n  - assert-log: {step}"
            ))
        };
        let executor_of = |step: &str| {
            let parsed = script(step).expect("an assert-log step");
            let Action::AssertLog(log) = &parsed.steps[0].action else {
                panic!("expected assert-log");
            };
            log.executors.clone()
        };
        assert_eq!(executor_of("{ contains: loaded }"), ExecutorLogs::None);
        assert_eq!(
            executor_of("{ contains: loaded, executor: 1 }"),
            ExecutorLogs::One(ExecutorRef::Index(1))
        );
        let refused = format!(
            "{:#}",
            script("{ contains: loaded, executor: first }")
                .expect_err("an executor is named by its position or a mapping")
        );
        assert!(
            refused.contains("`assert-log`'s `executor` takes an executor's position from 0"),
            "{refused}"
        );
    }

    #[test]
    fn sample_objects_takes_its_bounds_and_needs_six_samples() {
        let script = |step: &str| {
            Script::parse(&format!(
                "name: s\nsources: {{ lake: {{ kind: rustfs }} }}\nspicepod: {{}}\nsteps:\n  - sample-objects: {step}"
            ))
        };
        let parsed = script(
            "{ source: lake, prefix: state/, contains: /data/, every: 10s, for: 60s, max-objects: 400, max-bytes: 1000 }",
        )
        .expect("a sample-objects step");
        let Action::SampleObjects(sampling) = &parsed.steps[0].action else {
            panic!("expected sample-objects");
        };
        assert_eq!(
            (
                sampling.source.as_str(),
                sampling.prefix.as_str(),
                sampling.contains.as_deref(),
                sampling.every,
                sampling.duration,
                sampling.max_objects,
                sampling.max_bytes,
            ),
            (
                "lake",
                "state/",
                Some("/data/"),
                Duration::from_secs(10),
                Duration::from_secs(60),
                Some(400),
                Some(1000),
            )
        );
        assert_eq!(
            format!(
                "{:#}",
                script("{ source: lake, every: 10s, for: 50s }").expect_err("five samples")
            ),
            "step 1: `sample-objects` needs at least six samples: `for` must be at least six times `every`"
        );
    }

    #[test]
    fn times_repeats_a_write_or_a_refresh_and_refuses_what_it_cannot_time() {
        let parse =
            |steps: &str| Script::parse(&format!("name: s\nspicepod: {{}}\nsteps:\n{steps}"));
        let script = parse(
            "  - spice-exec: INSERT INTO t SELECT ${i}\n    times: 3\n  - flight-exec: DELETE FROM t\n    times: 2\n    count: 0\n  - refresh: t\n    times: 20\n    drive: { src: 'INSERT INTO t VALUES (${i})' }\n  - refresh: { dataset: t, times: 4, drive: { src: 'INSERT INTO t VALUES (${i})' } }\n  - spice-exec: DELETE FROM t\n",
        )
        .expect("script parses");
        let times: Vec<Option<usize>> = script
            .steps
            .iter()
            .map(|s| match &s.action {
                Action::SpiceExec { times, .. }
                | Action::FlightExec { times, .. }
                | Action::Refresh { times, .. } => *times,
                other => panic!("unexpected step {other:?}"),
            })
            .collect();
        assert_eq!(times, [Some(3), Some(2), Some(20), Some(4), None]);
        for step in &script.steps[2..4] {
            assert!(
                matches!(
                    &step.action,
                    Action::Refresh { drive: Some((source, sql)), .. }
                        if source == "src" && sql == "INSERT INTO t VALUES (${i})"
                ),
                "{:?}",
                step.action
            );
        }
        for (steps, expected) in [
            (
                "  - spice-exec: DELETE FROM t\n    times: 0\n",
                "step 1: `times` must be a positive number",
            ),
            (
                "  - spice-exec: DELETE FROM t\n    times: 2\n    expect-error: true\n",
                "step 1: `times` times runs that succeed, so it cannot be combined with `expect-error`",
            ),
            (
                "  - refresh: { dataset: t, times: 2, wait: false }\n",
                "step 1: `times` waits for each refresh, so it cannot be combined with `wait: false`",
            ),
            (
                "  - refresh: { dataset: t, drive: { src: 'INSERT INTO t VALUES (1)' } }\n",
                "step 1: `drive` writes before each of the `times` refreshes, so it needs `times`",
            ),
        ] {
            assert_eq!(
                format!("{:#}", parse(steps).expect_err(steps)),
                expected,
                "{steps}"
            );
        }
    }

    #[test]
    fn a_lag_background_polls_since_the_last_stamp_and_its_stop_counts_the_samples() {
        let parse =
            |steps: &str| Script::parse(&format!("name: s\nspicepod: {{}}\nsteps:\n{steps}"));
        let script = parse(
            "  - background: { id: w, source-exec: { src: 'UPDATE t SET stamp_us = ${now_us}' } }\n  - background: { id: lag, lag: 'SELECT id, ver, stamp_us FROM t WHERE stamp_us >= ${since}', every: 25ms }\n  - stop-background: w\n  - stop-background: { id: lag, expect-samples: { src: SELECT sum(ver) FROM t }, writer: w }\n",
        )
        .expect("script parses");
        let Action::Background(b) = &script.steps[1].action else {
            panic!("expected background");
        };
        assert!(
            matches!(&b.work, BackgroundWork::Lag(sql) if sql == "SELECT id, ver, stamp_us FROM t WHERE stamp_us >= ${since}")
        );
        assert_eq!(b.every, Some(Duration::from_millis(25)));
        assert!(matches!(
            &script.steps[3].action,
            Action::StopBackground { id, expect_samples: Some((source, sql)), writer: Some(writer), .. }
                if id == "lag" && source == "src" && sql == "SELECT sum(ver) FROM t" && writer == "w"
        ));
        for (steps, expected) in [
            (
                "  - background: { id: lag, lag: SELECT * FROM t, every: 25ms }\n",
                "step 1: background `lag` must filter on `${since}`, the greatest stamp seen so far, or every poll reads every change again",
            ),
            (
                "  - background: { id: lag, lag: 'SELECT * FROM t WHERE stamp_us >= ${since}' }\n",
                "step 1: background `lag` polls from one loop, so it needs `every` and a `concurrency` of 1",
            ),
            (
                "  - background: { id: lag, lag: 'SELECT * FROM t WHERE stamp_us >= ${since}', every: 25ms, concurrency: 2 }\n",
                "step 1: background `lag` polls from one loop, so it needs `every` and a `concurrency` of 1",
            ),
            (
                "  - background: { id: lag, query: SELECT 1, lag: 'SELECT ${since}', every: 25ms }\n",
                "step 1: `background` needs one of `query`, `source-exec`, `lag`, `otlp-logs` or `otlp-metrics`",
            ),
            (
                "  - background: { id: o, query: SELECT 1, otlp-logs: { exports: 1, records: 1 } }\n",
                "step 1: `background` needs one of `query`, `source-exec`, `lag`, `otlp-logs` or `otlp-metrics`",
            ),
            (
                "  - background: { id: o, otlp-logs: { exports: 0, records: 1 } }\n",
                "step 1: background `otlp-logs` needs at least one export of at least one record",
            ),
            (
                "  - background: { id: o, otlp-logs: { exports: 1, records: 1 }, every: 1s }\n",
                "step 1: background `otlp-logs` sends its exports back to back; it takes no `every`",
            ),
            (
                "  - background: { id: o, otlp-logs: { exports: 1, records: 1 }, otlp-metrics: { exports: 1, points: 1 } }\n",
                "step 1: `background` needs one of `query`, `source-exec`, `lag`, `otlp-logs` or `otlp-metrics`",
            ),
            (
                "  - background: { id: o, otlp-metrics: { exports: 1, points: 0 } }\n",
                "step 1: background `otlp-metrics` needs at least one export of at least one point",
            ),
            (
                "  - background: { id: o, otlp-metrics: { exports: 1, records: 1 } }\n",
                "step 1: background `otlp-metrics` needs `points`",
            ),
            (
                "  - stop-background: { id: lag, expect-samples: SELECT 1 }\n",
                "step 1: `expect-samples` takes a mapping of one source to its query",
            ),
            (
                "  - stop-background: { id: lag, expect-samples: { a: SELECT 1, b: SELECT 1 } }\n",
                "step 1: `expect-samples` takes exactly one source and its query",
            ),
            (
                "  - background: { id: q, query: SELECT 1 }\n  - stop-background: { id: q, expect-samples: { src: SELECT 1 } }\n",
                "step 2: `expect-samples` and `writer` apply to a `lag` background, and no earlier `lag` background has the id 'q'",
            ),
            (
                "  - background: { id: lag, lag: 'SELECT ${since}', every: 25ms }\n  - stop-background: { id: lag, writer: nobody }\n",
                "step 2: `writer: nobody` names no earlier background",
            ),
            (
                "  - background: { id: lag, lag: 'SELECT ${since}', every: 25ms }\n  - stop-background: { id: lag, known: pair }\n",
                "step 2: `known` does not apply to a `lag` background, whose own checks it would hide",
            ),
        ] {
            assert_eq!(
                format!("{:#}", parse(steps).expect_err(steps)),
                expected,
                "{steps}"
            );
        }
        // A later declaration of the id, which may never run, doesn't hide
        // the sampler.
        let shadowed = "name: s\nspicepod: {}\nmatrix:\n  mode: [lag]\nsteps:\n  - background: { id: lag, lag: 'SELECT ${since}', every: 25ms }\n  - background: { id: lag, query: SELECT 1 }\n    when: { mode: query }\n  - stop-background: { id: lag, known: pair }\n";
        assert_eq!(
            format!("{:#}", Script::parse(shadowed).expect_err(shadowed)),
            "step 3: `known` does not apply to a `lag` background, whose own checks it would hide"
        );
    }

    #[test]
    fn ledger_keys_sort_nested_objects() {
        let arg: Value =
            serde_json::from_str(r#"{"table":"t","seed":1,"options":{"z":2,"a":1},"queries":200}"#)
                .expect("parse generator arguments");
        assert_eq!(
            step_key("tlp", &arg),
            r#"tlp: {"options":{"a":1,"z":2},"queries":200,"seed":1,"table":"t"}"#,
        );
    }

    #[test]
    fn from_validation_names_the_problem() {
        for (from, steps, expected) in [
            (
                "v2.4.0",
                "upgrade: {}",
                "invalid `from:` release 'v2.4.0'; expected MAJOR.MINOR.PATCH or MAJOR.MINOR.x (digits only, no leading v or pre-release)",
            ),
            (
                "${matrix.missing}",
                "upgrade: {}",
                "`from:` placeholder '${matrix.missing}' names unknown matrix key 'missing'",
            ),
            (
                "2.4.0",
                "start: {}",
                "`from:` names a release to upgrade from, but the script has no `upgrade` step, so it would run entirely on that release",
            ),
        ] {
            let text =
                format!("name: upgrade\nfrom: '{from}'\nspicepod: {{}}\nsteps: [{{ {steps} }}]");
            assert_eq!(
                Script::parse(&text).expect_err("invalid from").to_string(),
                expected
            );
        }
    }

    #[test]
    fn query_protocols_keep_prepared_statements_on_flightsql() {
        let script = |options: &str| {
            Script::parse(&format!(
                "name: protocols\nspicepod: {{}}\nsteps:\n  - query: SELECT 1\n    {options}"
            ))
        };
        let parsed = script("protocols: [flightsql, http]").expect("query protocols");
        let Action::Query(query) = &parsed.steps[0].action else {
            panic!("expected query");
        };
        assert_eq!(
            query.protocols.as_deref(),
            Some([QueryProtocol::FlightSql, QueryProtocol::Http].as_slice())
        );
        script("parameters: []\n    protocols: [flightsql]").expect("prepared Flight SQL");
        script("parameters: []\n    protocols: [flightsql, http]")
            .expect_err("prepared statements cannot compare HTTP");
        script("protocols: [http]").expect_err("HTTP alone supplies no Arrow schema");
    }

    #[test]
    fn random_query_protocols() {
        let script = |options: &str| {
            Script::parse(&format!(
                "name: protocols\nspicepod: {{}}\nsteps:\n  - random-queries: {{ tables: [t], {options} }}"
            ))
        };
        let legacy = script("oracle: ref").expect("legacy random query script");
        let Action::RandomQueries(step) = &legacy.steps[0].action else {
            panic!("expected random queries");
        };
        assert_eq!(step.protocols, [QueryProtocol::Flight]);
        assert_eq!(step.oracle.as_deref(), Some("ref"));
        let differential = script("protocols: [flightsql, http]")
            .expect("protocol comparison needs no external oracle");
        let Action::RandomQueries(step) = &differential.steps[0].action else {
            panic!("expected random queries");
        };
        assert_eq!(
            step.protocols,
            [QueryProtocol::FlightSql, QueryProtocol::Http]
        );
        for options in [
            "protocols: []",
            "protocols: [http]",
            "protocols: [flightsql]",
            "protocols: [flightsql, flightsql]",
            "protocols: [flightsql, adbc]",
        ] {
            assert!(script(options).is_err(), "must reject {options}");
        }
    }

    #[test]
    fn parses_steps_with_sibling_options() {
        let script = Script::parse(
            r"
name: t
sources: { src: { kind: postgres } }
variants: { a: {}, b: { datasets: { '*': { acceleration: { engine: cayenne } } } } }
spicepod: { version: v1, kind: Spicepod, name: t }
steps:
  - source-exec: { src: 'CREATE TABLE t (id int)' }
  - start: {}
  - query: SELECT count(*) FROM t
    eventually: 30s
    expect: { oracle: src }
  - refresh: { dataset: t, expect-error: true }
    only: b
  - kill-spiced: { signal: STOP-then-KILL }
",
        )
        .expect("script parses");
        assert_eq!(script.steps.len(), 5);
        let Action::Query(q) = &script.steps[2].action else {
            panic!("step 3 should be a query, got {:?}", script.steps[2].action);
        };
        assert!(matches!(q.timing, Timing::Eventually(d) if d == Duration::from_secs(30)));
        assert_eq!(
            q.expect.as_ref().and_then(|e| e.oracle.as_deref()),
            Some("src")
        );
        assert!(matches!(
            &script.steps[3].action,
            Action::Refresh { dataset, expect_error: true, .. } if dataset == "t"
        ));
        assert_eq!(script.steps[3].only, vec!["b".to_string()]);
        assert!(matches!(
            script.steps[4].action,
            Action::Kill {
                signal: KillSignal::StopThenKill
            }
        ));
    }

    #[test]
    fn wipe_instance_dir_keeps_only_relative_paths() {
        let script = |arg: &str| {
            Script::parse(&format!(
                "name: w\nspicepod: {{}}\nsteps:\n  - stop: {{}}\n  - wipe-instance-dir: {arg}\n"
            ))
        };
        let parsed = script("{}").expect("no paths kept");
        assert!(matches!(
            &parsed.steps[1].action,
            Action::WipeInstanceDir { keep } if keep.is_empty()
        ));
        let parsed = script("{ keep: [state, 'meta/x'] }").expect("relative paths");
        assert!(matches!(
            &parsed.steps[1].action,
            Action::WipeInstanceDir { keep } if keep == &["state".to_string(), "meta/x".to_string()]
        ));
        for (arg, error) in [
            ("{ keep: ['/tmp'] }", "'/tmp' is not one"),
            ("{ keep: ['../x'] }", "'../x' is not one"),
            ("{ keep: [''] }", "'' is not one"),
            ("{ keep: state }", "`keep` must be a list"),
            ("{ remove: [x] }", "unknown option `remove`"),
            ("[]", "takes a mapping"),
        ] {
            let message = format!("{:#}", script(arg).expect_err(arg));
            assert!(message.contains(error), "{arg}: {message}");
        }
    }

    #[test]
    fn a_rustfs_source_takes_a_latency() {
        let script = Script::parse(
            "name: l\nsources: { slow: { kind: rustfs, latency: 20ms } }\nspicepod: {}\nsteps: [{ start: {} }]\n",
        )
        .expect("latency parses");
        assert_eq!(
            script.sources["slow"].latency,
            Some(Latency::Fixed(Duration::from_millis(20)))
        );
        let script = Script::parse(
            "name: l\nsources: { slow: { kind: rustfs, latency: s3-standard } }\nspicepod: {}\nsteps: [{ start: {} }]\n",
        )
        .expect("s3-standard parses");
        assert_eq!(script.sources["slow"].latency, Some(Latency::S3Standard));
        let error = Script::parse(
            "name: l\nsources: { slow: { kind: rustfs, latency: s3-premium } }\nspicepod: {}\nsteps: [{ start: {} }]\n",
        )
        .expect_err("unknown profile");
        assert!(
            format!("{error:#}").contains("bad latency \"s3-premium\""),
            "{error:#}"
        );
        Script::parse(
            "name: l\nsources: { slow: { kind: rustfs, latency: soon } }\nspicepod: {}\nsteps: [{ start: {} }]\n",
        )
        .expect_err("not a duration");
    }

    #[test]
    fn a_corpus_marks_its_queries_with_its_position() {
        let suite = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../test/spicescript");
        let script = Script::parse_in(
            "name: c\nspicepod: {}\nsteps:\n  - start: {}\n  - corpus: corpus/layout.sql\n    eventually: 30s\n  - query: SELECT 1\n  - corpus: corpus/layout.sql\n",
            &suite,
            &SharedVariants::default(),
        )
        .expect("script parses");
        let corpora: Vec<Option<usize>> = script.steps.iter().map(|s| s.corpus).collect();
        let first = corpora.iter().filter(|c| **c == Some(1)).count();
        let second = corpora.iter().filter(|c| **c == Some(3)).count();
        assert!(first > 1, "{corpora:?}");
        assert_eq!(first, second, "{corpora:?}");
        assert_eq!(corpora[0], None, "start");
        assert_eq!(corpora[1 + first], None, "the query between the corpora");
        assert_eq!(corpora.len(), 2 + 2 * first);
    }

    #[test]
    fn shared_variants_come_from_the_nearest_variants_file() {
        // A known-failing group's script uses the suite's file, two levels up.
        let group = Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../test/spicescript/known-failing/cayenne");
        let shared = SharedVariants::find(&group).expect("the suite's variants file parses");
        let script = Script::parse_in(
            "name: p\nspicepod: {}\nvariants: { federated: federated, cayenne: cayenne-file, mem: cayenne-memory, own: { env: { A: b } } }\nsteps: [ { start: {} } ]",
            &group,
            &shared,
        )
        .expect("shared variants parse");
        assert!(script.variants["federated"].datasets.is_empty());
        assert_eq!(
            script.variants["cayenne"].datasets["*"],
            serde_json::json!({ "acceleration": { "enabled": true, "engine": "cayenne", "mode": "file" } })
        );
        assert_eq!(
            script.variants["mem"].datasets["*"],
            serde_json::json!({ "acceleration": { "enabled": true, "engine": "cayenne", "mode": "memory" } })
        );
        assert_eq!(script.variants["own"].env["A"], "b");
        let err = Script::parse_in(
            "name: p\nspicepod: {}\nvariants: { x: cayenne-disk }\nsteps: [ { start: {} } ]",
            &group,
            &shared,
        )
        .expect_err("a name the file does not define is refused");
        assert!(
            format!("{err:#}").contains("'cayenne-disk' is not defined in")
                && format!("{err:#}").contains("test/spicescript/variants.yaml"),
            "{err:#}"
        );
        let err = Script::parse(
            "name: p\nspicepod: {}\nvariants: { x: arrow }\nsteps: [ { start: {} } ]",
        )
        .expect_err("a name without a variants file is refused");
        assert!(
            format!("{err:#}").contains("there is no variants.yaml"),
            "{err:#}"
        );
    }

    #[test]
    fn a_selection_keeps_matrix_values_and_variants_and_records_the_rest() {
        let text = "name: s\nmatrix: { src: [postgres, clickhouse], n: [1, 2] }\nvariants: { a: {}, b: {}, c: {} }\nspicepod: {}\nsteps: [ { start: {} } ]";
        let mut script = Script::parse(text).expect("parses");
        let selection = Selection {
            matrix: BTreeMap::from([("src".to_string(), vec!["clickhouse".to_string()])]),
            variants: vec!["b".into(), "c".into()],
        };
        assert!(script.select(&selection));
        assert_eq!(
            script.run_labels(),
            ["s[n=1,src=clickhouse]", "s[n=2,src=clickhouse]"]
        );
        assert_eq!(script.variants.keys().collect::<Vec<_>>(), ["b", "c"]);
        assert_eq!(
            script.left_out.runs.iter().collect::<Vec<_>>(),
            ["s[n=1,src=postgres]", "s[n=2,src=postgres]"]
        );
        assert!(script.left_out.covers("s[n=1,src=clickhouse]", "a"));
        assert!(script.left_out.covers("s[n=1,src=clickhouse]", "trunk/a"));
        assert!(script.left_out.covers("s[n=1,src=clickhouse]", "variants"));
        assert!(script.left_out.covers("s[n=1,src=postgres]", "b"));
        assert!(!script.left_out.covers("s[n=1,src=clickhouse]", "b"));
        assert!(!script.left_out.covers("s[n=1,src=clickhouse]", ""));
        // A number is selected as it prints. Labels list keys alphabetically.
        let mut script = Script::parse(text).expect("parses");
        let by_number = Selection {
            matrix: BTreeMap::from([("n".to_string(), vec!["2".to_string()])]),
            variants: Vec::new(),
        };
        assert!(script.select(&by_number));
        assert_eq!(
            script.run_labels(),
            ["s[n=2,src=postgres]", "s[n=2,src=clickhouse]"]
        );
        assert!(!script.left_out.covers("s[n=2,src=postgres]", "variants"));
        // A script without the key, value or any variant is not run.
        for selection in [
            Selection {
                matrix: BTreeMap::from([("mode".to_string(), vec!["file".to_string()])]),
                variants: Vec::new(),
            },
            Selection {
                matrix: BTreeMap::from([("src".to_string(), vec!["mysql".to_string()])]),
                variants: Vec::new(),
            },
            Selection {
                matrix: BTreeMap::new(),
                variants: vec!["d".into()],
            },
        ] {
            let mut script = Script::parse(text).expect("parses");
            assert!(!script.select(&selection), "{}", selection.describe());
        }
    }

    /// A `.shared_bucket` a named variant brings in from the variants file
    /// makes the script share state, as the same patch written inline does.
    #[test]
    fn a_named_variant_can_make_a_script_share_state() {
        let shared = SharedVariants::parse(
            "replica: { spicepod: { runtime: { state: { location: 's3://${sources.lake.shared_bucket}/state/' } } } }\n",
            "variants.yaml".into(),
        )
        .expect("the variants file parses");
        let named = "name: s\nspicepod: {}\nvariants: { a: replica }\nsteps: [{ start: {} }]\n";
        let inline = "name: s\nspicepod: {}\nvariants: { a: { spicepod: { runtime: { state: { location: 's3://${sources.lake.shared_bucket}/state/' } } } } }\nsteps: [{ start: {} }]\n";
        let alone = "name: s\nspicepod: {}\nvariants: { a: {} }\nsteps: [{ start: {} }]\n";
        let shares_state = |text: &str| {
            Script::parse_in(text, Path::new("."), &shared)
                .expect("script parses")
                .shares_state_across_instances()
        };
        assert_eq!(
            (
                shares_state(named),
                shares_state(inline),
                shares_state(alone)
            ),
            (true, true, false)
        );
    }

    #[test]
    fn a_shared_variant_must_be_a_valid_patch() {
        for (text, message) in [
            ("a: cayenne-file\n", "variant 'a' must be a patch"),
            ("a: { datasets: [] }\n", "variant 'a' is not a valid patch"),
            ("a: { dataset: {} }\n", "variant 'a' is not a valid patch"),
        ] {
            let err = SharedVariants::parse(text, "variants.yaml".into())
                .expect_err("an invalid entry is refused");
            assert!(format!("{err:#}").contains(message), "{text}: {err:#}");
        }
    }

    #[test]
    fn steps_choose_the_sidecar_or_the_upstream() {
        let sidecar = "sidecar: { spicepod: {} }\n";
        let script = Script::parse(&format!(
            "name: s\nspicepod: {{}}\n{sidecar}steps:\n  - start: {{}}\n  - query: SELECT 1\n  - query: SELECT 1\n    on: upstream\n  - kill-spiced: {{}}\n    on: sidecar\n  - kill-executor: 0\n    cluster: true\n"
        ))
        .expect("script parses");
        let on: Vec<Option<Tier>> = script.steps.iter().map(|s| s.on).collect();
        assert_eq!(
            on,
            [None, None, Some(Tier::Upstream), Some(Tier::Sidecar), None]
        );
        let defaults: Vec<Tier> = script
            .steps
            .iter()
            .map(|s| s.action.default_tier())
            .collect();
        assert_eq!(
            defaults,
            [
                Tier::Upstream,
                Tier::Sidecar,
                Tier::Sidecar,
                Tier::Upstream,
                Tier::Upstream
            ],
            "lifecycle steps reach the upstream, the rest the sidecar"
        );
        assert_eq!(script.steps[4].cluster, Some(true));
        assert_eq!(script.steps[1].cluster, None);
        for (text, message) in [
            (
                "steps: [{ query: SELECT 1, on: upstream }]".to_string(),
                "step 1 says `on:`, which chooses between an instance and its sidecar, but neither the script nor a variant declares a `sidecar:`",
            ),
            (
                format!("{sidecar}steps: [{{ kill-executor: 0, on: sidecar }}]"),
                "`kill-executor` acts on the upstream; it takes no `on: sidecar`",
            ),
            (
                format!("{sidecar}steps: [{{ source-exec: {{ src: 'SELECT 1' }}, on: sidecar }}]"),
                "`on` chooses which `spiced` a step reaches, and `source-exec` reaches none",
            ),
            (
                format!(
                    "{sidecar}steps: [{{ start: {{ patch: {{ spicepod: {{ name: x }} }} }}, on: sidecar }}]"
                ),
                "`patch` changes the upstream's spicepod, so it takes no `on: sidecar`",
            ),
            (
                format!("{sidecar}steps: [{{ query: SELECT 1, on: app }}]"),
                "`on` must be sidecar or upstream",
            ),
            (
                format!("{sidecar}steps: [{{ query: SELECT 1, cluster: yes }}]"),
                "`cluster` must be true (only in a cluster) or false (never in one)",
            ),
            (
                "sidecar: { spicepod: {}, args: [--role, server] }\nsteps: [{ start: {} }]"
                    .to_string(),
                "`sidecar.args` cannot choose a `--role`: set `sidecar.role`",
            ),
        ] {
            let err = Script::parse(&format!("name: s\nspicepod: {{}}\n{text}"))
                .expect_err("an invalid script is refused");
            assert!(format!("{err:#}").contains(message), "{text}: {err:#}");
        }
    }

    /// Executor steps take a position, a role for a dataset or an earlier
    /// step's name, and refuse anything else.
    #[test]
    fn executor_steps_name_an_executor_by_position_role_or_name() {
        let script = Script::parse(
            "name: s\nspicepod: {}\nsteps:\n  - kill-executor: 1\n  - pause-executor: { writer: acct, as: old }\n  - wait-writer: { dataset: acct, not: { named: old }, timeout: 30s }\n  - resume-executors: {}\n  - kill-executor: { replica: acct }\n  - assert-log: { executor: { named: old }, lacks: x }\n  - assert-log: { executors: sum, count: { x: 1 } }\n  - wait-metric: { name: m, executor: { writer: acct }, absent: true }\n",
        )
        .expect("script parses");
        let actions: Vec<String> = script
            .steps
            .iter()
            .map(|s| format!("{:?}", s.action))
            .collect();
        let target = |executor: ExecutorRef, name: Option<&str>| ExecutorTarget {
            executor,
            name: name.map(str::to_string),
        };
        assert!(
            matches!(&script.steps[0].action, Action::KillExecutor(t) if *t == target(ExecutorRef::Index(1), None)),
            "{actions:?}"
        );
        assert!(
            matches!(&script.steps[1].action, Action::PauseExecutor(t) if *t == target(ExecutorRef::Writer("acct".into()), Some("old"))),
            "{actions:?}"
        );
        assert!(
            matches!(&script.steps[2].action, Action::WaitWriter { dataset, not, timeout }
                if dataset == "acct"
                    && *not == Some(ExecutorRef::Named("old".into()))
                    && *timeout == Duration::from_secs(30)),
            "{actions:?}"
        );
        assert!(
            matches!(script.steps[3].action, Action::ResumeExecutors),
            "{actions:?}"
        );
        assert!(
            matches!(&script.steps[4].action, Action::KillExecutor(t) if *t == target(ExecutorRef::Replica("acct".into()), None)),
            "{actions:?}"
        );
        let Action::AssertLog(one) = &script.steps[5].action else {
            panic!("step 5 is an assert-log: {actions:?}");
        };
        assert_eq!(
            one.executors,
            ExecutorLogs::One(ExecutorRef::Named("old".into()))
        );
        let Action::AssertLog(sum) = &script.steps[6].action else {
            panic!("step 6 is an assert-log: {actions:?}");
        };
        assert_eq!(sum.executors, ExecutorLogs::Sum);
        let Action::WaitMetric(metric) = &script.steps[7].action else {
            panic!("step 7 is a wait-metric: {actions:?}");
        };
        assert_eq!(metric.executor, Some(ExecutorRef::Writer("acct".into())));
        for (text, message) in [
            (
                "kill-executor: { writer: a, replica: a }",
                "takes exactly one of",
            ),
            ("kill-executor: { leader: a }", "takes exactly one of"),
            ("kill-executor: { writer: a, at: 1 }", "unknown option `at`"),
            (
                "pause-executor: first",
                "takes an executor's position from 0",
            ),
            ("wait-writer: { not: 0 }", "`wait-writer` needs a `dataset`"),
            (
                "assert-log: { executors: true, executor: 0, lacks: x }",
                "takes `executors` or `executor`, not both",
            ),
            (
                "assert-log: { executors: all, lacks: x }",
                "`executors` is true",
            ),
        ] {
            let err = Script::parse(&format!("name: s\nspicepod: {{}}\nsteps:\n  - {text}\n"))
                .expect_err("an invalid step is refused");
            assert!(format!("{err:#}").contains(message), "{text}: {err:#}");
        }
    }

    /// A variant may run as a cluster and behind a sidecar of its own, so one
    /// script reaches a single node directly and a cluster through each kind
    /// of front; a spicepod patch, which has a variant's shape, may not.
    #[test]
    fn a_variant_runs_its_own_cluster_and_sidecar() {
        let script = Script::parse(
            r"
name: s
spicepod: {}
variants:
  direct: {}
  flight:
    cluster: { executors: 2 }
    sidecar: { role: server, spicepod: { name: app } }
  substrait:
    cluster: {}
    sidecar: { spicepod: { name: app } }
steps:
  - start: {}
  - query: SELECT 1
    on: upstream
",
        )
        .expect("script parses");
        let summary: Vec<(Option<usize>, Option<SidecarRole>)> = script
            .variants
            .values()
            .map(|v| {
                (
                    script.cluster_of(v).map(|c| c.executors),
                    script.sidecar_of(v).map(|s| s.role),
                )
            })
            .collect();
        assert_eq!(
            summary,
            [
                (None, None),
                (Some(2), Some(SidecarRole::Server)),
                (Some(1), Some(SidecarRole::Sidecar)),
            ]
        );
        let variant = "variants: { v: { cluster: {} } }\n";
        for (text, message) in [
            (
                format!("{variant}defaults: {{ single-node: why }}\nsteps: [{{ start: {{}} }}]"),
                "variant 'v' runs as a cluster, which contradicts `defaults.single-node`",
            ),
            (
                format!("{variant}defaults: {{ executor-args: [] }}\nsteps: [{{ start: {{}} }}]"),
                "variant 'v' runs as a cluster, which contradicts `defaults.executor-args`",
            ),
            (
                "variants: { v: { sidecar: { spicepod: {}, args: ['--role=server'] } } }\nsteps: [{ start: {} }]"
                    .to_string(),
                "`sidecar.args` cannot choose a `--role`: set `sidecar.role`",
            ),
            (
                "variants: { v: { sidecar: { spicepod: {}, role: scheduler } } }\nsteps: [{ start: {} }]"
                    .to_string(),
                "unknown variant `scheduler`",
            ),
            (
                "steps: [{ start: { patch: { cluster: {} } } }]".to_string(),
                "a patch changes the spicepod, not how the instance runs",
            ),
            (
                "steps: [{ edit-spicepod: { sidecar: { spicepod: {} } } }]".to_string(),
                "a patch changes the spicepod, not how the instance runs",
            ),
            (
                "steps: [{ start: { patch: { tags: [long] } } }]".to_string(),
                "a patch changes the spicepod, not how the instance runs",
            ),
            (
                "variants: { v: { tags: [macos-smoke] } }\nsteps: [{ start: {} }]".to_string(),
                "variant 'v' is tagged `macos-smoke`, which selects whole scripts",
            ),
            (
                "variants: { v: { tags: [long, long] } }\nsteps: [{ start: {} }]".to_string(),
                "variant 'v' lists tag `long` twice",
            ),
        ] {
            let err = Script::parse(&format!("name: s\nspicepod: {{}}\n{text}"))
                .expect_err("an invalid script is refused");
            assert!(format!("{err:#}").contains(message), "{text}: {err:#}");
        }
    }

    #[test]
    fn a_load_takes_queries_or_a_corpus_and_faults_in_order() {
        let script = Script::parse(
            r"
name: l
spicepod: {}
sidecar: { spicepod: {} }
steps:
  - start: {}
  - load:
      queries:
        - SELECT 1 AS a
        - { sql: SELECT 2 AS b, oracle-sql: SELECT 2 AS b FROM dual, expect: { rows: [['2']] }, expect-empty: false }
      clients: 16
      duration: 20s
      query-timeout: 5s
      recover-within: 10s
      min-qps: 50
      max-p99: 100ms
      faults:
        - { at: 12s, start-executors: {}, cluster: true }
        - { at: 5s, kill-executor: 0, cluster: true }
        - { at: 5s, restart: { kill: KILL }, cluster: false }
",
        )
        .expect("script parses");
        let Action::Load(load) = &script.steps[1].action else {
            panic!("expected a load, got {:?}", script.steps[1].action);
        };
        let sqls: Vec<&str> = load.queries.iter().map(|q| q.sql.as_str()).collect();
        assert_eq!(sqls, ["SELECT 1 AS a", "SELECT 2 AS b"]);
        assert_eq!(
            load.queries[1].oracle_sql.as_deref(),
            Some("SELECT 2 AS b FROM dual")
        );
        assert!(load.queries[1].expect.is_some() && load.queries[0].expect.is_none());
        assert_eq!(
            (load.clients, load.end, load.query_timeout, load.min_qps),
            (
                16,
                LoadEnd::Duration(Duration::from_secs(20)),
                Some(Duration::from_secs(5)),
                Some(50.0)
            )
        );
        assert_eq!(load.max_p99, Some(Duration::from_millis(100)));
        // In order of their offsets, the listed order breaking ties; each
        // reports as the load's step.
        let faults: Vec<(u64, String, Option<bool>, usize)> = load
            .faults
            .iter()
            .map(|f| {
                (
                    f.at.as_secs(),
                    f.step.key.clone(),
                    f.step.cluster,
                    f.step.index,
                )
            })
            .collect();
        assert_eq!(
            faults,
            [
                (5, "kill-executor: 0".to_string(), Some(true), 2),
                (5, r#"restart: {"kill":"KILL"}"#.to_string(), Some(false), 2),
                (12, "start-executors: {}".to_string(), Some(true), 2),
            ]
        );

        // A corpus gives one query per statement, with its `expect-empty`.
        let suite = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../test/spicescript");
        let script = Script::parse_in(
            "name: c\nspicepod: {}\nsteps:\n  - load: { corpus: corpus/sidecar.sql, count: 100 }\n",
            &suite,
            &SharedVariants::default(),
        )
        .expect("script parses");
        let Action::Load(load) = &script.steps[0].action else {
            panic!("expected a load");
        };
        assert_eq!(load.corpus.as_deref(), Some("corpus/sidecar.sql"));
        assert_eq!(load.end, LoadEnd::Count(100));
        assert_eq!(load.clients, 8, "the default");
        let empty: Vec<&str> = load
            .queries
            .iter()
            .filter(|q| q.expect_empty)
            .map(|q| q.sql.as_str())
            .collect();
        assert_eq!(empty, ["SELECT amount FROM orders WHERE id = -1"]);
        assert_eq!(
            script.steps[0].key,
            "load: {\"corpus\":\"corpus/sidecar.sql\",\"count\":100}"
        );
    }

    #[test]
    fn a_load_fault_stops_starts_or_pauses_a_source() {
        let script = Script::parse(
            r"
name: l
spicepod: {}
steps:
  - load:
      queries: [SELECT 1]
      duration: 30s
      recover-within: 10s
      faults:
        - { at: 5s, pause-source: lake }
        - { at: 10s, unpause-source: lake }
        - { at: 15s, stop-source: lake }
        - { at: 20s, start-source: lake }
",
        )
        .expect("script parses");
        let Action::Load(load) = &script.steps[0].action else {
            panic!("expected a load, got {:?}", script.steps[0].action);
        };
        let faults: Vec<(u64, String)> = load
            .faults
            .iter()
            .map(|f| (f.at.as_secs(), format!("{:?}", f.step.action)))
            .collect();
        assert_eq!(
            faults,
            [
                (5, r#"PauseSource("lake")"#.to_string()),
                (10, r#"UnpauseSource("lake")"#.to_string()),
                (15, r#"StopSource("lake")"#.to_string()),
                (20, r#"StartSource("lake")"#.to_string()),
            ]
        );
        // A source step reaches no `spiced`, in a load as anywhere.
        let err = Script::parse(
            "name: l\nspicepod: {}\nsidecar: { spicepod: {} }\nsteps: [{ load: { queries: [SELECT 1], duration: 5s, recover-within: 1s, faults: [{ at: 1s, stop-source: lake, on: sidecar }] } }]",
        )
        .expect_err("`on` on a source fault");
        assert!(format!("{err:#}").contains("`on`"), "{err:#}");
    }

    #[test]
    fn wait_metric_bounds_a_rise_since_a_mark() {
        let script = Script::parse(
            "name: m\nspicepod: {}\nsteps:\n  - mark-metrics: before\n  - wait-metric: { name: reads, labels: { op: get }, increased-at-most: 3, since: before }\n  - wait-metric: { name: reads, increased-by: 2, since: before }\n  - wait-metric: { name: reads, increases: true, since: before }\n  - wait-metric: { name: reads, increases: true }\n",
        )
        .expect("script parses");
        let Action::WaitMetric(at_most) = &script.steps[1].action else {
            panic!("expected a wait-metric, got {:?}", script.steps[1].action);
        };
        assert_eq!(
            format!("{:?}", at_most.condition),
            r#"IncreasedAtMost { amount: 3.0, since: "before" }"#
        );
        let Action::WaitMetric(by) = &script.steps[2].action else {
            panic!("expected a wait-metric, got {:?}", script.steps[2].action);
        };
        assert_eq!(
            format!("{:?}", by.condition),
            r#"IncreasedBy { amount: 2.0, since: Some("before") }"#
        );
        for (step, expected) in [
            (3, r#"Increases { since: Some("before") }"#),
            (4, "Increases { since: None }"),
        ] {
            let Action::WaitMetric(increases) = &script.steps[step].action else {
                panic!(
                    "expected a wait-metric, got {:?}",
                    script.steps[step].action
                );
            };
            assert_eq!(format!("{:?}", increases.condition), expected);
        }
        for (step, message) in [
            (
                "{ name: reads, increased-at-most: 3 }",
                "`increased-at-most` needs `since: <mark>`",
            ),
            (
                "{ name: reads, increased-at-most: 3, since: m, drive: { src: SELECT 1 } }",
                "`increased-at-most` is read once, so it takes no `drive`",
            ),
            (
                "{ name: reads, above: 3, since: m }",
                "`since` applies to `increases`, `increased-by` and `increased-at-most`",
            ),
            (
                "{ name: reads, increased-by: 1, increased-at-most: 3, since: m }",
                "`wait-metric` takes exactly one of `above`, `below`, `increases`, `increased-by`, `increased-at-most`",
            ),
        ] {
            let err = Script::parse(&format!(
                "name: m\nspicepod: {{}}\nsteps: [{{ wait-metric: {step} }}]"
            ))
            .expect_err("an invalid wait-metric is refused");
            assert!(format!("{err:#}").contains(message), "{step}: {err:#}");
        }
    }

    #[test]
    fn pause_spiced_takes_one_lock_condition() {
        let lock = |yaml: &str| {
            pause_lock(&yaml::from_str::<Value>(yaml).expect("valid YAML"))
                .map_err(|e| e.to_string())
        };
        assert_eq!(lock("{}"), Ok(None));
        assert_eq!(
            lock("{ while-locked: /s/t-*/head#0 }"),
            Ok(Some(PauseLock {
                path: "/s/t-*/head#0".into(),
                locked: true,
                timeout: Duration::from_mins(2),
            }))
        );
        assert_eq!(
            lock("{ while-unlocked: '/s/*#0', timeout: 5s }"),
            Ok(Some(PauseLock {
                path: "/s/*#0".into(),
                locked: false,
                timeout: Duration::from_secs(5),
            }))
        );
        for refused in [
            "{ timeout: 5s }",
            "{ while-locked: /a, while-unlocked: /b }",
            "{ while-lock: /a }",
            "head",
        ] {
            let error = lock(refused).expect_err(refused);
            assert!(
                error.starts_with("`pause-spiced` takes `{}`, or one of"),
                "{refused}: {error}"
            );
        }
    }

    #[test]
    fn a_load_refuses_what_it_cannot_check_or_time() {
        for (load, message) in [
            (
                "{ duration: 5s }",
                "`load` takes one of `queries` or `corpus`",
            ),
            (
                "{ queries: [SELECT 1], corpus: x.sql, duration: 5s }",
                "`load` takes one of `queries` or `corpus`",
            ),
            (
                "{ queries: [SELECT 1] }",
                "`load` takes one of `duration` (longer than 0) or `count` (at least 1)",
            ),
            (
                "{ queries: [SELECT 1], duration: 5s, count: 3 }",
                "`load` takes one of `duration` (longer than 0) or `count` (at least 1)",
            ),
            (
                "{ queries: [SELECT 1], duration: 5s, clients: 0 }",
                "`clients` must be at least 1",
            ),
            (
                "{ queries: [{ sql: SELECT 1, expect-error: true }], duration: 5s }",
                "a load query takes `sql`, `oracle-sql`, `expect` and `expect-empty`, not `expect-error`",
            ),
            (
                "{ queries: [SELECT 1], count: 5, recover-within: 1s, faults: [{ at: 1s, kill-executor: 0 }] }",
                "`faults` need a load with a `duration` to run within",
            ),
            (
                "{ queries: [SELECT 1], duration: 5s, faults: [{ at: 1s, kill-executor: 0 }] }",
                "`faults` need `recover-within`",
            ),
            (
                "{ queries: [SELECT 1], duration: 5s, recover-within: 1s, faults: [{ at: 5s, kill-executor: 0 }] }",
                "a fault at 5s is not within the load's 5s",
            ),
            (
                "{ queries: [SELECT 1], duration: 5s, recover-within: 1s, faults: [{ at: 1s, query: SELECT 1 }] }",
                "a fault runs one of start, stop, kill-spiced, restart, upgrade, downgrade, wait-ready, kill-executor, pause-executor, resume-executors, start-executors, add-executor, start-source, stop-source, pause-source, unpause-source, not `query`",
            ),
            (
                "{ queries: [SELECT 1], duration: 5s, recover-within: 1s, faults: [{ kill-executor: 0 }] }",
                "a fault needs `at`",
            ),
            (
                "{ queries: [SELECT 1], duration: 5s, recover-within: 1s }",
                "`recover-within` applies to `faults`, and the load has none",
            ),
        ] {
            let err = Script::parse(&format!(
                "name: l\nspicepod: {{}}\nsteps: [{{ load: {load} }}]"
            ))
            .expect_err("an invalid load is refused");
            assert!(format!("{err:#}").contains(message), "{load}: {err:#}");
        }
        // A fault's `on` needs a sidecar like any step's.
        let err = Script::parse(
            "name: l\nspicepod: {}\nsteps: [{ load: { queries: [SELECT 1], duration: 5s, recover-within: 1s, faults: [{ at: 1s, restart: {}, on: upstream }] } }]",
        )
        .expect_err("`on` without a sidecar");
        assert!(
            format!("{err:#}")
                .contains("but neither the script nor a variant declares a `sidecar:`"),
            "{err:#}"
        );
    }

    #[test]
    fn rejects_unknown_options_and_ambiguous_steps() {
        let base = "name: t\nspicepod: {}\nsteps:\n";
        let err = Script::parse(&format!("{base}  - query: SELECT 1\n    eventualy: 3s\n"))
            .expect_err("typo must be rejected");
        assert!(
            format!("{err:#}").contains("unknown option `eventualy`"),
            "{err:#}"
        );
        let err = Script::parse(&format!("{base}  - start: {{}}\n    stop: {{}}\n"))
            .expect_err("two actions must be rejected");
        assert!(
            format!("{err:#}").contains("exactly one action key"),
            "{err:#}"
        );
    }

    /// `body-hex` is the body's bytes, two digits each, with white space between them
    /// ignored; it replaces `body`, and makes the request a POST as `body` does.
    #[test]
    fn an_http_step_takes_a_body_as_hexadecimal_bytes() {
        let base = "name: t\nspicepod: {}\nsteps:\n";
        let script = Script::parse(&format!(
            "{base}  - http:\n      path: /v1development/profiles\n      body-hex: >-\n        0a00 FF\n        7f\n"
        ))
        .expect("script parses");
        let Action::Http(step) = &script.steps[0].action else {
            panic!("an http step, got {:?}", script.steps[0].action);
        };
        assert_eq!(step.body_bytes, Some(vec![0x0a, 0x00, 0xff, 0x7f]));
        assert_eq!(step.body, None);
        assert_eq!(step.method, "POST");

        let text = Script::parse(&format!("{base}  - http: {{ path: /p, body: abc }}\n"))
            .expect("script parses");
        let Action::Http(step) = &text.steps[0].action else {
            panic!("an http step, got {:?}", text.steps[0].action);
        };
        assert_eq!(
            (step.body.as_deref(), &step.body_bytes),
            (Some("abc"), &None)
        );

        // The same under `expect`: the bytes the response's body must be.
        let expected = Script::parse(&format!(
            "{base}  - http:\n      path: /p\n    expect:\n      body-hex: >-\n        0a83 01\n        7F\n"
        ))
        .expect("script parses");
        let Action::Http(step) = &expected.steps[0].action else {
            panic!("an http step, got {:?}", expected.steps[0].action);
        };
        assert_eq!(step.expect_body_bytes, Some(vec![0x0a, 0x83, 0x01, 0x7f]));
        assert_eq!((&step.body, &step.body_bytes), (&None, &None));
        assert_eq!(step.method, "GET");
        let err = Script::parse(&format!(
            "{base}  - http: {{ path: /p }}\n    expect: {{ body-hex: '0a0' }}\n"
        ))
        .expect_err("the step must be rejected");
        assert!(
            format!("{err:#}")
                .contains("`body-hex` holds the body's bytes as hexadecimal digits, two per byte"),
            "{err:#}"
        );

        for (step, expected) in [
            (
                "{ path: /p, body-hex: '0a0' }",
                "`body-hex` holds the body's bytes as hexadecimal digits, two per byte",
            ),
            (
                "{ path: /p, body-hex: 'zz' }",
                "`body-hex` holds the body's bytes as hexadecimal digits, two per byte",
            ),
            (
                "{ path: /p, body: a, body-hex: '0a' }",
                "an `http` step takes `body` or `body-hex`, not both",
            ),
        ] {
            let err = Script::parse(&format!("{base}  - http: {step}\n"))
                .expect_err("the step must be rejected");
            assert!(format!("{err:#}").contains(expected), "{step}: {err:#}");
        }
    }
}
