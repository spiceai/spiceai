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

//! Runs one query on every server that shares `runtime.state.location`.
//!
//! The server that takes a query plans it as always. [`SplitQueryPlanner`] then
//! asks the accelerator engine to cut the plan where it reads a shared table
//! (`DataAccelerator::split_over_servers`); `datafusion-distributed` sends the
//! part below the cut to the servers and streams their rows back. The servers
//! talk over the internal cluster port, which only a peer with the cluster's
//! certificates can use.

use std::fmt;
use std::panic::AssertUnwindSafe;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, OnceLock, Weak};
use std::time::Duration;

use arrow_schema::SchemaRef;
use async_trait::async_trait;
use data_accelerator_api::{DataAccelerator, ServerSplit};
use datafusion::catalog::Session;
use datafusion::common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion::common::{exec_err, internal_err, resources_err};
use datafusion::error::{DataFusionError, Result};
use datafusion::execution::context::QueryPlanner;
use datafusion::execution::{
    SendableRecordBatchStream, SessionState, SessionStateBuilder, TaskContext,
};
use datafusion::logical_expr::LogicalPlan;
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
use datafusion::physical_plan::stream::{
    RecordBatchReceiverStreamBuilder, RecordBatchStreamAdapter,
};
use datafusion::physical_plan::{
    ChildrenPropertiesMode, DisplayAs, DisplayFormatType, ExecutionPlan, ExecutionPlanProperties,
    PlanProperties, ReplaceChildrenOptions,
};
use datafusion::prelude::SessionConfig;
use datafusion_distributed::{
    ChannelResolver, DistributedConfig, DistributedExt, DistributedLeafExec, NetworkCoalesceExec,
    RouteTaskEvent, RouteTaskEventResponse, RouteTaskHandler, Worker, WorkerChannel,
    WorkerPlanRewriteEvent, WorkerPlanRewriteEventResponse, WorkerQueryContext, WorkerResolver,
    create_distributed_plan, grpc,
};
use futures::{FutureExt, StreamExt, TryStreamExt};
use http::{HeaderMap, HeaderName, HeaderValue};
use parking_lot::Mutex;
use std::collections::HashMap;
use tokio::runtime::Handle;
use tokio::sync::{OwnedSemaphorePermit, RwLock, Semaphore};
use tonic::transport::{Channel, ClientTlsConfig, Endpoint};
use twox_hash::XxHash3_64;
use url::Url;

use super::datafusion::codec::spice_physical_codec::SpicePhysicalCodec;
use super::scheduler_registry::SchedulerPeers;
use crate::Runtime;
use parts::{FailedServers, NO_PLACE, PATIENCE, Parts, PartsExec};

mod parts;

/// The largest message a peer may send: a plan with the names of its files.
pub(super) const MAX_DECODING_MESSAGE_SIZE: usize = 64 * 1024 * 1024;

const CONNECT_TIMEOUT: Duration = Duration::from_secs(5);

/// How long a server that stopped answering is waited for before the queries it
/// takes part in fail.
const KEEP_ALIVE_INTERVAL: Duration = Duration::from_secs(5);
const KEEP_ALIVE_TIMEOUT: Duration = Duration::from_secs(5);

/// The build of the server that sends a part. A list read just before a server was
/// upgraded still has its old build.
const BUILD_HEADER: HeaderName = HeaderName::from_static("spice-build");

/// About how much longer a query takes for being split: it plans and sends the
/// parts, waits for the last of them and adds them up.
const SPLIT_COST: Duration = Duration::from_millis(20);

/// For end-to-end tests: with `off` this server splits none of its queries, with
/// `always` those too that are not worth it. It runs its part of the others'
/// either way. Not a setting.
const TEST_SPLIT_ENV: &str = "SPICE_TEST_SPLIT_QUERY";

/// Plans as `inner` does, then splits what the engine can split over the
/// servers in `servers`, which is set once this one serves its part.
pub(crate) struct SplitQueryPlanner {
    inner: Arc<dyn QueryPlanner + Send + Sync>,
    engine: Arc<dyn DataAccelerator>,
    servers: Arc<OnceLock<QueryServers>>,
}

impl SplitQueryPlanner {
    pub(crate) fn new(
        inner: Arc<dyn QueryPlanner + Send + Sync>,
        engine: Arc<dyn DataAccelerator>,
        servers: Arc<OnceLock<QueryServers>>,
    ) -> Self {
        Self {
            inner,
            engine,
            servers,
        }
    }
}

impl fmt::Debug for SplitQueryPlanner {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SplitQueryPlanner")
            .field("inner", &self.inner)
            .finish_non_exhaustive()
    }
}

#[async_trait]
impl QueryPlanner for SplitQueryPlanner {
    async fn create_physical_plan(
        &self,
        logical_plan: &LogicalPlan,
        session_state: &dyn Session,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let plan = self
            .inner
            .create_physical_plan(logical_plan, session_state)
            .await?;
        let Some(servers) = self.servers.get() else {
            return Ok(plan);
        };
        let Some((split, parts)) = servers.split(&plan, self.engine.as_ref()).await? else {
            return Ok(plan);
        };
        Ok(servers.run(split, plan, parts))
    }
}

/// The servers this one can split a query over, and how it reaches them.
pub(crate) struct QueryServers {
    /// The live servers in the shared list, this one among them once it joined.
    listed: Arc<RwLock<SchedulerPeers>>,
    link: Arc<ServerLink>,
    /// Carries the library's configuration, which planning reads.
    planning: SessionState,
    load: Arc<Load>,
    test: TestSplit,
}

/// What this server runs at a time.
#[derive(Debug)]
struct Load {
    cores: usize,
    queries: Option<Places>,
    /// The parts of other servers' queries. They take no place from this server's.
    parts: Places,
    /// Held to count what runs and take a place as one step.
    starting: Mutex<()>,
    /// This server's queries that only others read files for. More at once than it
    /// takes parts itself would be refused.
    given_away: Arc<Semaphore>,
}

/// How many of `all` are taken says how many run.
#[derive(Debug)]
struct Places {
    free: Arc<Semaphore>,
    all: usize,
}

impl Load {
    /// As many parts at once as queries.
    fn new(cores: usize, queries: Option<(Arc<Semaphore>, usize)>) -> Self {
        let queries = queries.map(|(free, all)| Places { free, all });
        let all = queries
            .as_ref()
            .map_or(Semaphore::MAX_PERMITS, |queries| queries.all);
        Self {
            cores,
            queries,
            parts: Places {
                free: Arc::new(Semaphore::new(all)),
                all,
            },
            starting: Mutex::default(),
            given_away: Arc::new(Semaphore::new(cores)),
        }
    }

    /// How many queries and parts run here. Queries are counted only while their
    /// number is limited.
    fn running(&self) -> usize {
        let running =
            |places: &Places| places.all - places.free.available_permits().min(places.all);
        self.queries.as_ref().map_or(0, running) + running(&self.parts)
    }

    /// Whether the cores are taken by others than the query being planned, which has
    /// its place by now. A full server reads no files for a query that the others
    /// can split among them.
    fn is_full(&self) -> bool {
        self.running() + usize::from(self.queries.is_none()) > self.cores
    }

    /// A place for a part of another server's query, or `None` when this one is
    /// full: every row of the query would wait for that part.
    fn place_for_part(&self) -> Option<OwnedSemaphorePermit> {
        let _starting = self.starting.lock();
        if self.running() >= self.cores {
            return None;
        }
        Arc::clone(&self.parts.free).try_acquire_owned().ok()
    }
}

/// See [`TEST_SPLIT_ENV`].
#[derive(Clone, Copy, Debug, PartialEq)]
enum TestSplit {
    Off,
    Always,
    Unset,
}

struct ServerLink {
    runtime: Weak<Runtime>,
    /// Runs this server's own part of its queries, without a connection.
    worker: Worker,
    this_server: Url,
    build: HeaderValue,
    channels: Arc<ServerChannels>,
    failed: Arc<FailedServers>,
}

impl QueryServers {
    /// The servers in `listed` as this one, at `endpoint`, reaches them, and the
    /// service that runs its part of their queries.
    pub(super) fn new(
        rt: &Arc<Runtime>,
        endpoint: &str,
        build: &str,
        listed: Arc<RwLock<SchedulerPeers>>,
    ) -> Result<(Self, Worker)> {
        let build = HeaderValue::from_str(build)
            .map_err(|source| DataFusionError::External(Box::new(source)))?;
        let df = &rt.df;
        let load = Arc::new(Load::new(
            cpu_budget::cpu_budget().cores(),
            df.query_admission_semaphore()
                .zip(df.query_admission_limit()),
        ));
        let parts_of_others = worker(rt, build.clone(), Some(Arc::clone(&load)));
        let servers = Self {
            listed,
            link: Arc::new(ServerLink {
                runtime: Arc::downgrade(rt),
                worker: worker(rt, build.clone(), None),
                this_server: parse_url(endpoint)?,
                build,
                channels: Arc::new(ServerChannels {
                    tls: rt.df.cluster_config.client_tls_config(),
                    io_runtime: rt.df.io_runtime.clone(),
                    open: Mutex::new(HashMap::new()),
                }),
                failed: Arc::default(),
            }),
            planning: SessionStateBuilder::new()
                .with_config(distributed(SessionConfig::new())?)
                .build(),
            load,
            test: match std::env::var(TEST_SPLIT_ENV).as_deref() {
                Ok("off") => TestSplit::Off,
                Ok("always") => TestSplit::Always,
                _ => TestSplit::Unset,
            },
        };
        Ok((servers, parts_of_others))
    }

    /// `plan` split over the servers, and its parts, or `None` when it runs here
    /// alone.
    async fn split(
        &self,
        plan: &Arc<dyn ExecutionPlan>,
        engine: &dyn DataAccelerator,
    ) -> Result<Option<(Arc<dyn ExecutionPlan>, Arc<Parts>)>> {
        if self.test == TestSplit::Off {
            return Ok(None);
        }
        let full = self.test == TestSplit::Unset && self.load.is_full();
        let given_away = Arc::clone(&self.load.given_away);
        let Ok(given_away) = full.then(|| given_away.try_acquire_owned()).transpose() else {
            return Ok(None);
        };
        let Some(mut servers) = Servers::of(
            &*self.listed.read().await,
            &self.link.this_server,
            full,
            &self.link.failed,
        ) else {
            return Ok(None);
        };
        servers.always = self.test == TestSplit::Always;
        let split = servers.with_files(&self.link.this_server, |servers| {
            engine.split_over_servers(plan, servers)
        })?;
        let Some(split) = split else {
            return Ok(None);
        };
        tracing::debug!("Split a query over {} servers", servers.list.len());
        let parts = Parts::new(
            servers.list.into_iter().map(|server| server.url).collect(),
            self.link.this_server.clone(),
            Arc::clone(&self.link.failed),
            given_away,
        );
        let split = run_collection(split, &parts, &self.planning).await?;
        Ok(Some((split, parts)))
    }

    fn run(
        &self,
        split: Arc<dyn ExecutionPlan>,
        alone: Arc<dyn ExecutionPlan>,
        parts: Arc<Parts>,
    ) -> Arc<dyn ExecutionPlan> {
        Arc::new(SplitQueryExec {
            input: one_partition(split),
            alone: one_partition(alone),
            parts,
            link: Arc::clone(&self.link),
        })
    }
}

/// `plan` with the library running the nodes that collect the servers' rows and
/// none above them. It ends a stream only when it is done with every server, and
/// an aggregate above returns nothing before that. A server lost at any time then
/// fails the query before its first row, which [`split_or_alone`] makes up for.
async fn run_collection(
    plan: Arc<dyn ExecutionPlan>,
    parts: &Arc<Parts>,
    planning: &SessionState,
) -> Result<Arc<dyn ExecutionPlan>> {
    let mut collection = None;
    plan.apply(|node| {
        if node.is::<NetworkCoalesceExec>() {
            collection = Some(Arc::clone(node));
            return Ok(TreeNodeRecursion::Stop);
        }
        Ok(TreeNodeRecursion::Continue)
    })?;
    let Some(collection) = collection else {
        return internal_err!("A plan split over servers does not collect their rows");
    };
    let collection = one_partition(Arc::new(PartsExec::new(collection, Arc::clone(parts))));
    let run = create_distributed_plan(collection, planning).await?;
    plan.transform_down(|node| {
        Ok(if node.is::<NetworkCoalesceExec>() {
            Transformed::new(Arc::clone(&run), true, TreeNodeRecursion::Jump)
        } else {
            Transformed::no(node)
        })
    })
    .map(|plan| plan.data)
}

/// The servers one query is split over.
struct Servers {
    list: Vec<Server>,
    /// Splits whatever a query costs.
    always: bool,
}

struct Server {
    url: Url,
    seed: u64,
    /// Whether the query reads a file there.
    has_files: AtomicBool,
}

impl Servers {
    /// The servers in `listed` that run the build `this_server` runs, which
    /// alone is sure to read its plans, without those in `failed` and, when it is
    /// `full`, without itself. `None` unless two are left: with one, nothing would
    /// tell a part that hangs from a slow one.
    fn of(
        listed: &SchedulerPeers,
        this_server: &Url,
        full: bool,
        failed: &FailedServers,
    ) -> Option<Self> {
        let address = |url: &Url| Some((url.host_str()?.to_string(), url.port_or_known_default()));
        let this_address = address(this_server)?;
        let mut build = None;
        let mut servers: Vec<_> = listed
            .values()
            .filter_map(|entry| {
                let url = format!("{}://{}", this_server.scheme(), entry.advertise_address);
                let mut url = parse_url(&url).ok()?;
                if address(&url).as_ref() == Some(&this_address) {
                    build = Some(entry.build_version.as_str());
                    url = this_server.clone();
                }
                let seed = XxHash3_64::oneshot(entry.scheduler_id.as_bytes());
                let has_files = AtomicBool::default();
                Some((
                    entry.build_version.as_str(),
                    Server {
                        url,
                        seed,
                        has_files,
                    },
                ))
            })
            .collect();
        servers.retain(|(version, server)| {
            Some(*version) == build
                && !failed.contains(&server.url)
                && !(full && server.url == *this_server)
        });
        servers.sort_by(|(_, a), (_, b)| a.url.cmp(&b.url));
        servers.dedup_by(|(_, a), (_, b)| a.url == b.url);
        (servers.len() > 1).then(|| Self {
            list: servers.into_iter().map(|(_, server)| server).collect(),
            always: false,
        })
    }
}

impl Servers {
    /// What `split` makes of a query over those servers that read a file of it,
    /// and `this_server` if it is one of them. Another server without files could
    /// only delay or fail the query. `None` unless two are left.
    fn with_files<T>(
        &mut self,
        this_server: &Url,
        split: impl Fn(&Self) -> Result<Option<T>>,
    ) -> Result<Option<T>> {
        let over_all = split(self)?;
        let listed = self.list.len();
        self.list.retain(|server| {
            server.has_files.load(Ordering::Relaxed) || server.url == *this_server
        });
        if over_all.is_none() || self.list.len() == listed {
            return Ok(over_all);
        }
        if self.list.len() < 2 {
            return Ok(None);
        }
        // Each file stays where it is (see `home`), so no server is left without.
        split(self)
    }
}

impl ServerSplit for Servers {
    fn servers(&self) -> usize {
        self.list.len()
    }

    fn worth(&self, saved: Duration) -> bool {
        saved > SPLIT_COST || self.always
    }

    /// The server with the highest score for the name (rendezvous hashing): a
    /// server that joins or leaves moves only the files it gains or had.
    fn home(&self, file_name: &str) -> usize {
        let file = XxHash3_64::oneshot(file_name.as_bytes());
        self.list
            .iter()
            .enumerate()
            .max_by_key(|(_, server)| score(file, server.seed))
            .map_or(0, |(index, server)| {
                server.has_files.store(true, Ordering::Relaxed);
                index
            })
    }

    fn shares(
        &self,
        whole: Arc<dyn ExecutionPlan>,
        shares: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        Ok(Arc::new(DistributedLeafExec::try_new(whole, shares)?))
    }

    fn collect(&self, plan: Arc<dyn ExecutionPlan>) -> Result<Arc<dyn ExecutionPlan>> {
        Ok(Arc::new(NetworkCoalesceExec::try_new(
            one_partition(plan),
            self.list.len(),
            1,
        )?))
    }
}

/// How strongly the server with `seed` holds the file with hash `file`. The two
/// are mixed (the finalizer of `MurmurHash3`) so that a server's scores for
/// different files do not depend on each other.
fn score(file: u64, seed: u64) -> u64 {
    let mut mixed = file ^ seed;
    mixed = (mixed ^ (mixed >> 33)).wrapping_mul(0xff51_afd7_ed55_8ccd);
    mixed = (mixed ^ (mixed >> 33)).wrapping_mul(0xc4ce_b9fe_1a85_ec53);
    mixed ^ (mixed >> 33)
}

fn one_partition(plan: Arc<dyn ExecutionPlan>) -> Arc<dyn ExecutionPlan> {
    if plan.output_partitioning().partition_count() == 1 {
        return plan;
    }
    Arc::new(CoalescePartitionsExec::new(plan))
}

fn parse_url(url: &str) -> Result<Url> {
    Url::parse(url).map_err(|source| {
        DataFusionError::Configuration(format!("'{url}' is not the address of a server: {source}"))
    })
}

/// `config` with the library's own options as Spice uses them.
fn distributed(config: SessionConfig) -> Result<SessionConfig> {
    config
        .with_distributed_option_extension(DistributedConfig::default())
        .with_distributed_metrics_collection(false)?
        .with_distributed_dynamic_filter_collection(false)
}

/// Runs this server's parts of queries in the session its own queries have, those
/// of other servers' queries only while `load`, if given, has a place for them.
fn worker(rt: &Arc<Runtime>, build: HeaderValue, load: Option<Arc<Load>>) -> Worker {
    let runtime = Arc::downgrade(rt);
    Worker::from_session_builder(move |query: WorkerQueryContext| {
        let state = from_same_build(&query.headers, &build)
            .and_then(|()| part_session(&runtime, load.as_ref(), query));
        async move { state }
    })
    .with_runtime_env(rt.df.ctx.runtime_env())
}

/// Refuses a part of another build's plan, which may mean something else here.
fn from_same_build(headers: &HeaderMap, build: &HeaderValue) -> Result<()> {
    if headers.get(BUILD_HEADER) == Some(build) {
        return Ok(());
    }
    exec_err!(
        "Failed to run a part of another instance's query: that instance runs another build of Spice. Retry the query once every instance runs the same build."
    )
}

fn part_session(
    runtime: &Weak<Runtime>,
    load: Option<&Arc<Load>>,
    query: WorkerQueryContext,
) -> Result<SessionState> {
    let Some(runtime) = runtime.upgrade() else {
        return exec_err!("This instance is shutting down. Retry the query.");
    };
    let mut builder = query.builder;
    let mut config = builder.config().take().unwrap_or_default();
    let state = runtime.df.ctx.state();
    let options = config.options_mut();
    options.execution = state.config_options().execution.clone();
    options.optimizer = state.config_options().optimizer.clone();
    let cpu_runtime = runtime.df.cpu_runtime().cloned();
    let cpu_runtime = cpu_runtime.unwrap_or_else(Handle::current);
    let load = load.cloned();
    let engine = runtime.df.accelerator_engine.clone();
    let config = config
        .with_distributed_user_codec_arc(SpicePhysicalCodec::without_ballista(Arc::clone(&runtime)))
        .with_distributed_worker_plan_rewrite_handler(move |event: WorkerPlanRewriteEvent<'_>| {
            let part = match &engine {
                Some(engine) => engine.run_part(event.plan)?,
                None => event.plan,
            };
            Ok(WorkerPlanRewriteEventResponse::new(Arc::new(PartExec {
                input: part,
                cpu_runtime: cpu_runtime.clone(),
                load: load.clone(),
            })))
        });
    Ok(builder
        .with_config(config)
        .with_scalar_functions(state.scalar_functions().values().cloned().collect())
        .with_aggregate_functions(state.aggregate_functions().values().cloned().collect())
        .build())
}

/// Sends the part with number N to the server at position N, the one whose
/// files it names.
struct ToServers(Arc<Parts>);

#[async_trait]
impl RouteTaskHandler for ToServers {
    async fn handle(&self, event: RouteTaskEvent<'_>) -> Option<Result<RouteTaskEventResponse>> {
        let part = event.task_key.task_number;
        let Some(server) = self.0.servers().get(part) else {
            return Some(internal_err!("Part {part} of a query has no server"));
        };
        let sent = tokio::time::timeout(PATIENCE, event.dialer.dial(server.clone())).await;
        let sent = sent.unwrap_or_else(|_| {
            exec_err!(
                "The instance at '{server}' did not take its part within {} seconds",
                PATIENCE.as_secs()
            )
        });
        let parts = Arc::clone(&self.0);
        Some(match sent {
            Ok(mut response) => {
                response.worker_to_coordinator_stream = response
                    .worker_to_coordinator_stream
                    .inspect_err(move |error| parts.failed(part, error))
                    .boxed();
                Ok(response)
            }
            Err(error) => {
                parts.failed(part, &error);
                Err(error)
            }
        })
    }
}

impl WorkerResolver for ToServers {
    fn get_urls(&self) -> Result<Vec<Url>> {
        Ok(self.0.servers().to_vec())
    }
}

/// One connection to each other server, over cluster mTLS when this one has it.
struct ServerChannels {
    tls: Option<ClientTlsConfig>,
    io_runtime: Handle,
    open: Mutex<HashMap<Url, Channel>>,
}

impl ServerChannels {
    fn to(&self, url: &Url) -> Result<Channel> {
        let mut open = self.open.lock();
        if let Some(channel) = open.get(url) {
            return Ok(channel.clone());
        }
        let invalid = |source: tonic::transport::Error| {
            DataFusionError::Execution(format!(
                "The instance at '{url}' cannot take part in a query, as its address or the cluster mTLS configuration is invalid: {source}"
            ))
        };
        let mut endpoint = Endpoint::from_shared(url.to_string())
            .map_err(invalid)?
            .connect_timeout(CONNECT_TIMEOUT)
            .http2_keep_alive_interval(KEEP_ALIVE_INTERVAL)
            .keep_alive_timeout(KEEP_ALIVE_TIMEOUT);
        match (&self.tls, url.scheme() == "https") {
            (Some(tls), true) => {
                let tls = crate::staged_ingest::server_name_for(&endpoint, tls.clone());
                endpoint = endpoint.tls_config(tls).map_err(invalid)?;
            }
            (None, false) => {}
            _ => {
                return exec_err!(
                    "The instance at '{url}' cannot take part in a query, as only one of it and this instance uses cluster mTLS. Give every instance the same cluster mTLS configuration."
                );
            }
        }
        // The connection's tasks stay off the runtime that scans and aggregates.
        let _io = self.io_runtime.enter();
        let channel = endpoint.connect_lazy();
        open.insert(url.clone(), channel.clone());
        Ok(channel)
    }
}

/// See [`ServerChannels`].
struct ToServerChannels(Arc<ServerChannels>);

#[async_trait]
impl ChannelResolver for ToServerChannels {
    async fn get_worker_client_for_url(&self, url: &Url) -> Result<Box<dyn WorkerChannel>> {
        Ok(grpc::create_worker_client(grpc::BoxCloneSyncChannel::new(
            self.0.to(url)?,
        )))
    }
}

/// A query whose plan is split over `servers`. When its parts fail before it
/// returns a row, for example because a server stopped, this server runs it
/// alone.
#[derive(Clone)]
struct SplitQueryExec {
    input: Arc<dyn ExecutionPlan>,
    /// The plan that was not split.
    alone: Arc<dyn ExecutionPlan>,
    parts: Arc<Parts>,
    link: Arc<ServerLink>,
}

impl fmt::Debug for SplitQueryExec {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SplitQueryExec")
            .field("input", &self.input)
            .field("parts", &self.parts)
            .finish_non_exhaustive()
    }
}

impl DisplayAs for SplitQueryExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "SplitQueryExec: servers={}", self.parts.servers().len())
    }
}

impl ExecutionPlan for SplitQueryExec {
    fn name(&self) -> &'static str {
        "SplitQueryExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        self.input.properties()
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.input]
    }

    fn maintains_input_order(&self) -> Vec<bool> {
        vec![true]
    }

    fn benefits_from_input_partitioning(&self) -> Vec<bool> {
        vec![false]
    }

    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }

    fn replace_children(
        self: Arc<Self>,
        mut children: Vec<Arc<dyn ExecutionPlan>>,
        _options: ReplaceChildrenOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let (Some(input), true) = (children.pop(), children.is_empty()) else {
            return internal_err!("SplitQueryExec takes one child");
        };
        Ok(Arc::new(Self {
            input,
            ..self.as_ref().clone()
        }))
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        self.replace_children(
            children,
            ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
        )
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        let (split, alone) = (self.clone(), Arc::clone(&self.alone));
        let split_context = Arc::clone(&context);
        Ok(split_or_alone(
            self.schema(),
            move || split.execute_split(partition, &split_context),
            move || alone.execute(partition, Arc::clone(&context)),
            Arc::clone(&self.parts),
        ))
    }
}

impl SplitQueryExec {
    fn execute_split(
        &self,
        partition: usize,
        context: &TaskContext,
    ) -> Result<SendableRecordBatchStream> {
        let Some(runtime) = self.link.runtime.upgrade() else {
            return exec_err!("This instance is shutting down. Retry the query.");
        };
        let config = distributed(context.session_config().clone())?
            .with_distributed_user_codec_arc(SpicePhysicalCodec::without_ballista(runtime))
            .with_distributed_worker_resolver(ToServers(Arc::clone(&self.parts)))
            .with_distributed_route_task_handler(ToServers(Arc::clone(&self.parts)))
            .with_distributed_channel_resolver(ToServerChannels(Arc::clone(&self.link.channels)))
            .with_distributed_local_worker_context(
                self.link
                    .worker
                    .to_local_worker_context(self.link.this_server.clone()),
            )
            .with_distributed_passthrough_headers(HeaderMap::from_iter([(
                BUILD_HEADER,
                self.link.build.clone(),
            )]))?;
        let context = TaskContext::new(
            context.task_id(),
            context.session_id(),
            config,
            context.scalar_functions().clone(),
            context.higher_order_functions().clone(),
            context.aggregate_functions().clone(),
            context.window_functions().clone(),
            context.runtime_env(),
        );
        self.input.execute(partition, Arc::new(context))
    }
}

/// The rows of `split`, or of `alone` when `split` fails before its first row for
/// a reason that is not the query's own. Once rows were returned a failure is an
/// error: `alone` would return them again.
fn split_or_alone(
    schema: SchemaRef,
    split: impl FnOnce() -> Result<SendableRecordBatchStream> + Send + 'static,
    alone: impl FnOnce() -> Result<SendableRecordBatchStream> + Send + 'static,
    parts: Arc<Parts>,
) -> SendableRecordBatchStream {
    let rows = futures::stream::once(async move {
        let failed = match split() {
            Ok(mut split) => match split.next().await {
                Some(Err(source)) => source,
                first => return Ok(futures::stream::iter(first).chain(split).boxed()),
            },
            Err(source) => source,
        };
        if parts.alone_fails_too(&failed) {
            return Err(failed);
        }
        tracing::debug!(
            "A query split over several instances failed, so this instance runs it alone: {failed}"
        );
        parts.take_back();
        let mut alone = alone()?;
        let first = alone.next().await.transpose()?;
        parts.made_up_for(&failed);
        Ok(futures::stream::iter(first.map(Ok)).chain(alone).boxed())
    })
    .try_flatten();
    Box::pin(RecordBatchStreamAdapter::new(schema, rows))
}

/// Runs `input`, a part of a query, on the runtime of this server's own queries:
/// its rows are read by the task that serves the connection, which must not scan
/// or aggregate. Without a place in `load`, if given, it fails at once and the
/// other server runs the query alone: waiting would look like hanging.
#[derive(Clone, Debug)]
struct PartExec {
    input: Arc<dyn ExecutionPlan>,
    cpu_runtime: Handle,
    load: Option<Arc<Load>>,
}

impl DisplayAs for PartExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "PartExec")
    }
}

impl ExecutionPlan for PartExec {
    fn name(&self) -> &'static str {
        "PartExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        self.input.properties()
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.input]
    }

    fn maintains_input_order(&self) -> Vec<bool> {
        vec![true]
    }

    fn benefits_from_input_partitioning(&self) -> Vec<bool> {
        vec![false]
    }

    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }

    fn replace_children(
        self: Arc<Self>,
        mut children: Vec<Arc<dyn ExecutionPlan>>,
        _options: ReplaceChildrenOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let (Some(input), true) = (children.pop(), children.is_empty()) else {
            return internal_err!("PartExec takes one child");
        };
        Ok(Arc::new(Self {
            input,
            cpu_runtime: self.cpu_runtime.clone(),
            load: self.load.clone(),
        }))
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        self.replace_children(
            children,
            ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
        )
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        let mut stream = RecordBatchReceiverStreamBuilder::new(self.schema(), 2);
        let rows = stream.tx();
        let input = Arc::clone(&self.input);
        let load = self.load.clone();
        let part = async move {
            let place = load.as_ref().map(|load| load.place_for_part());
            if matches!(place, Some(None)) {
                return resources_err!("{NO_PLACE}");
            }
            let mut input = input.execute(partition, context)?;
            while let Some(batch) = input.next().await {
                let failed = batch.is_err();
                if rows.send(batch).await.is_err() || failed {
                    break;
                }
            }
            Ok(())
        };
        // The stream would pass a panic on to the task that serves the connection.
        // Its rows then end without an error, and the other server takes them for
        // all there are.
        let part = AssertUnwindSafe(part).catch_unwind().map(|ended| {
            ended.unwrap_or_else(|panic| {
                let message = panic.downcast_ref::<String>().map(String::as_str);
                let message = message.or_else(|| panic.downcast_ref::<&str>().copied());
                exec_err!(
                    "A part of a query panicked: {}",
                    message.unwrap_or("no message")
                )
            })
        });
        stream.spawn_on(part, &self.cpu_runtime);
        Ok(stream.build())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cluster::cluster_state::SchedulerEntry;
    use arrow::array::Int64Array;
    use arrow::error::ArrowError;
    use arrow::record_batch::RecordBatch;
    use arrow_schema::DataType;
    use datafusion::logical_expr::{Volatility, create_udf};
    use datafusion::physical_expr::ScalarFunctionExpr;
    use datafusion::physical_plan::empty::EmptyExec;
    use datafusion::physical_plan::limit::LocalLimitExec;
    use datafusion::physical_plan::projection::ProjectionExec;
    use datafusion_datasource::memory::MemorySourceConfig;
    use std::collections::HashSet;
    use tokio::net::TcpListener;
    use tokio_stream::wrappers::TcpListenerStream;

    /// A plan that returns one row.
    fn one_row() -> Arc<dyn ExecutionPlan> {
        let row = batch(1);
        MemorySourceConfig::try_new_exec(&[vec![row.clone()]], row.schema(), None).expect("a plan")
    }

    fn rows(answers: Vec<Result<i64>>) -> SendableRecordBatchStream {
        let batches: Vec<_> = answers
            .into_iter()
            .map(|answer| answer.map(batch))
            .collect();
        Box::pin(RecordBatchStreamAdapter::new(
            batch(0).schema(),
            futures::stream::iter(batches),
        ))
    }

    fn batch(value: i64) -> RecordBatch {
        RecordBatch::try_from_iter([("n", Arc::new(Int64Array::from(vec![value])) as _)])
            .expect("a batch of one row")
    }

    /// The parts of a query over this server and another.
    fn parts(failed: &Arc<FailedServers>) -> Arc<Parts> {
        let servers = ["this", "other"].map(server);
        Parts::new(servers.to_vec(), server("this"), Arc::clone(failed), None)
    }

    fn server(name: &str) -> Url {
        parse_url(&format!("https://{name}:50052")).expect("a URL")
    }

    /// The rows returned, then whether the query failed. Alone it returns 7.
    async fn answer(split: Result<SendableRecordBatchStream>) -> (Vec<RecordBatch>, bool) {
        let mut stream = split_or_alone(
            batch(0).schema(),
            move || split,
            || Ok(rows(vec![Ok(7)])),
            parts(&Arc::default()),
        );
        let mut returned = Vec::new();
        while let Some(batch) = stream.next().await {
            match batch {
                Ok(batch) => returned.push(batch),
                Err(_) => return (returned, true),
            }
        }
        (returned, false)
    }

    #[tokio::test]
    async fn a_failed_split_is_run_alone_only_before_its_first_row() {
        let lost = || DataFusionError::Execution("the server stopped".to_string());
        assert_eq!(
            answer(Ok(rows(vec![Ok(1), Ok(2)]))).await,
            (vec![batch(1), batch(2)], false)
        );
        assert_eq!(answer(Ok(rows(vec![]))).await, (vec![], false));
        assert_eq!(answer(Err(lost())).await, (vec![batch(7)], false));
        assert_eq!(
            answer(Ok(rows(vec![Err(lost())]))).await,
            (vec![batch(7)], false)
        );
        assert_eq!(
            answer(Ok(rows(vec![Ok(1), Err(lost())]))).await,
            (vec![batch(1)], true)
        );
        for of_the_query in [
            DataFusionError::ResourcesExhausted("no memory left".to_string()),
            ArrowError::DivideByZero.into(),
        ] {
            assert_eq!(
                answer(Ok(rows(vec![Err(of_the_query)]))).await,
                (vec![], true)
            );
        }
    }

    /// A query that fails alone too says nothing about the servers.
    #[tokio::test]
    async fn a_server_is_at_fault_when_the_query_runs_alone() {
        let failure = || DataFusionError::Execution("no such key".to_string());
        for (alone, at_fault) in [(Some(7), true), (None, false)] {
            let failed = Arc::default();
            let parts = parts(&failed);
            parts.failed(1, &failure());
            let split = move || Ok(rows(vec![Err(failure())]));
            let alone = move || match alone {
                Some(value) => Ok(rows(vec![Ok(value)])),
                None => Err(failure()),
            };
            let answers = split_or_alone(batch(0).schema(), split, alone, parts);
            assert_eq!(answers.collect::<Vec<_>>().await[0].is_ok(), at_fault);
            assert_eq!(failed.contains(&server("other")), at_fault);
        }
    }

    #[test]
    fn a_server_is_full_when_others_take_its_cores() {
        let admitted = Arc::new(Semaphore::new(16));
        let load = Load::new(4, Some((Arc::clone(&admitted), 16)));
        let this_query = Arc::clone(&admitted).try_acquire_owned();
        let others = Arc::clone(&admitted).try_acquire_many_owned(3);
        assert!(!load.is_full());
        let part = Arc::clone(&load.parts.free).try_acquire_owned();
        assert!(load.is_full());
        drop(others);
        assert!(!load.is_full());
        drop((this_query, part));

        let unlimited = Load::new(4, None);
        let parts = Arc::clone(&unlimited.parts.free).try_acquire_many_owned(3);
        assert!(!unlimited.is_full());
        let part = Arc::clone(&unlimited.parts.free).try_acquire_owned();
        assert!(unlimited.is_full());
        drop((parts, part));
    }

    /// Its own queries and the parts of others' count alike, up to its cores.
    #[test]
    fn a_full_server_has_no_place_for_a_part() {
        for (queries, places) in [(0, 4), (3, 1), (4, 0), (9, 0)] {
            let admitted = Arc::new(Semaphore::new(16));
            let load = Load::new(4, Some((Arc::clone(&admitted), 16)));
            let running = Arc::clone(&admitted).try_acquire_many_owned(queries);
            let parts: Vec<_> = std::iter::from_fn(|| load.place_for_part()).collect();
            assert_eq!(parts.len(), places, "beside {queries} queries");
            drop(running);
            assert_eq!(load.place_for_part().is_some(), places < 4);
        }
        // Queries that are not limited are not counted.
        let unlimited = Load::new(1, None);
        let part = unlimited.place_for_part();
        assert!(part.is_some() && unlimited.place_for_part().is_none());
    }

    #[test]
    fn parts_that_arrive_at_once_take_every_free_core() {
        let load = Load::new(4, Some((Arc::new(Semaphore::new(16)), 16)));
        for _ in 0..300 {
            let arrive = std::sync::Barrier::new(8);
            let part = || {
                arrive.wait();
                load.place_for_part()
            };
            let parts = std::thread::scope(|threads| {
                [(); 8]
                    .map(|()| threads.spawn(part))
                    .map(|part| part.join().expect("a part"))
            });
            assert_eq!(parts.iter().flatten().count(), 4);
        }
    }

    /// Another query can be given away while one that came back runs here.
    #[tokio::test]
    async fn a_query_that_came_back_is_no_longer_given_away() {
        let places = Arc::new(Semaphore::new(1));
        let place = Arc::clone(&places).try_acquire_owned().ok();
        let others = ["b", "c"].map(server).to_vec();
        let parts = Parts::new(others, server("this"), Arc::default(), place);
        assert_eq!(places.available_permits(), 0);
        let came_back = DataFusionError::Execution("no place".to_string());
        let alone = move || {
            assert_eq!(places.available_permits(), 1);
            Ok(rows(vec![Ok(7)]))
        };
        let answers = split_or_alone(batch(0).schema(), || Err(came_back), alone, parts);
        assert_eq!(answers.collect::<Vec<_>>().await.len(), 1);
    }

    #[tokio::test]
    async fn a_query_runs_alone_when_a_full_server_refuses_its_part() {
        let admitted = Arc::new(Semaphore::new(16));
        let load = Arc::new(Load::new(2, Some((Arc::clone(&admitted), 16))));
        let part = PartExec {
            input: one_row(),
            cpu_runtime: Handle::current(),
            load: Some(Arc::clone(&load)),
        };
        let queries = Arc::clone(&admitted).try_acquire_many_owned(2);
        let (rows, parts, failed) = rows_of_two_servers(part.clone()).await;
        let refused = rows.expect_err("no place");
        assert!(!parts.alone_fails_too(&refused), "{refused}");
        assert!(failed.contains(&parts.servers()[1]), "{refused}");

        drop(queries);
        let (rows, _, failed) = rows_of_two_servers(part).await;
        assert_eq!(rows.expect("both parts"), 2);
        assert!(!failed.contains(&parts.servers()[1]));
        assert_eq!(load.parts.free.available_permits(), 16);
    }

    /// Runs `part` for every part it is sent.
    fn worker_that_runs(part: PartExec) -> Worker {
        Worker::from_session_builder(move |query: WorkerQueryContext| {
            let mut builder = query.builder;
            let part: Arc<dyn ExecutionPlan> = Arc::new(part.clone());
            let config = builder.config().take().unwrap_or_default();
            let config = config.with_distributed_worker_plan_rewrite_handler(
                move |_: WorkerPlanRewriteEvent<'_>| {
                    Ok(WorkerPlanRewriteEventResponse::new(Arc::clone(&part)))
                },
            );
            async move { Ok(builder.with_config(config).build()) }
        })
    }

    /// A query over this server, whose part returns one row, and another that
    /// runs `part`: how many rows it returns.
    async fn rows_of_two_servers(
        part: PartExec,
    ) -> (Result<usize>, Arc<Parts>, Arc<FailedServers>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("a port");
        let address = listener.local_addr().expect("an address");
        tokio::spawn(
            tonic::transport::Server::builder()
                .add_service(worker_that_runs(part).into_worker_server())
                .serve_with_incoming(TcpListenerStream::new(listener)),
        );
        let url = |address: &str| parse_url(&format!("http://{address}")).expect("a URL");
        let (this, other) = (url("this:1"), url(&address.to_string()));
        let failed = Arc::default();
        let servers = vec![this.clone(), other];
        let parts = Parts::new(servers, this.clone(), Arc::clone(&failed), None);

        let schema = batch(0).schema();
        let leaf = Arc::new(EmptyExec::new(Arc::clone(&schema)));
        let plan = Arc::new(NetworkCoalesceExec::try_new(leaf, 2, 1).expect("a collection"));
        let config = distributed(SessionConfig::new()).expect("a configuration");
        let planning = SessionStateBuilder::new()
            .with_config(config.clone())
            .build();
        let plan = run_collection(plan, &parts, &planning)
            .await
            .expect("a plan");
        let this_part = worker_that_runs(PartExec {
            input: one_row(),
            cpu_runtime: Handle::current(),
            load: None,
        });
        let channels = ServerChannels {
            tls: None,
            io_runtime: Handle::current(),
            open: Mutex::default(),
        };
        let config = config
            .with_distributed_worker_resolver(ToServers(Arc::clone(&parts)))
            .with_distributed_route_task_handler(ToServers(Arc::clone(&parts)))
            .with_distributed_channel_resolver(ToServerChannels(Arc::new(channels)))
            .with_distributed_local_worker_context(this_part.to_local_worker_context(this));
        let context = Arc::new(TaskContext::default().with_session_config(config));
        let rows = match plan.execute(0, context) {
            Ok(rows) => rows.try_collect::<Vec<_>>().await,
            Err(failed) => Err(failed),
        };
        let rows = rows.map(|batches| batches.iter().map(RecordBatch::num_rows).sum());
        (rows, parts, failed)
    }

    /// Without an error the query would return an answer without its rows.
    #[tokio::test]
    async fn a_part_that_panics_on_another_server_fails() {
        let part = |input| PartExec {
            input,
            cpu_runtime: Handle::current(),
            load: None,
        };
        let (rows, ..) = rows_of_two_servers(part(one_row())).await;
        assert_eq!(rows.expect("both parts"), 2);

        let panics = create_udf(
            "panics",
            vec![],
            DataType::Int64,
            Volatility::Volatile,
            Arc::new(|_| panic!("a bad page")),
        );
        let schema = one_row().schema();
        let panics = ScalarFunctionExpr::try_new(Arc::new(panics), vec![], &schema, Arc::default())
            .expect("a function");
        let panics = ProjectionExec::try_new([(Arc::new(panics) as _, "n".to_string())], one_row())
            .expect("a projection");
        let (rows, parts, _) = rows_of_two_servers(part(Arc::new(panics))).await;
        let failed = rows.expect_err("the panic");
        assert!(failed.to_string().contains("a bad page"), "{failed}");
        assert!(!parts.alone_fails_too(&failed));
    }

    #[tokio::test]
    async fn the_library_runs_nothing_above_the_collection() {
        let rows = Arc::new(EmptyExec::new(batch(0).schema()));
        let collection = NetworkCoalesceExec::try_new(rows, 2, 1).expect("a collection");
        let above = Arc::new(LocalLimitExec::new(Arc::new(collection), 1));
        let planning = SessionStateBuilder::new()
            .with_config(distributed(SessionConfig::new()).expect("a configuration"))
            .build();
        let plan = run_collection(above, &parts(&Arc::default()), &planning)
            .await
            .expect("a plan");
        let mut nodes = Vec::new();
        plan.apply(|node| {
            nodes.push(node.name().to_string());
            Ok(TreeNodeRecursion::Continue)
        })
        .expect("a walk");
        assert_eq!(
            nodes[..5],
            [
                "LocalLimitExec",
                "DistributedExec",
                "CoalescePartitionsExec",
                "PartsExec",
                "NetworkCoalesceExec"
            ]
        );
    }

    fn listed(servers: &[(&str, &str, &str)]) -> SchedulerPeers {
        servers
            .iter()
            .map(|(id, address, build)| {
                let entry = SchedulerEntry {
                    scheduler_id: (*id).to_string(),
                    instance_id: uuid::Uuid::nil(),
                    advertise_address: (*address).to_string(),
                    grpc_address: (*address).to_string(),
                    http_address: (*address).to_string(),
                    started_at_ms: 0,
                    ttl_ms: 30_000,
                    build_version: (*build).to_string(),
                    labels: HashMap::new(),
                };
                ((*id).to_string(), entry)
            })
            .collect()
    }

    #[test]
    fn a_query_is_split_over_listed_servers_of_the_same_build() {
        let this_server = parse_url("https://[::1]:50052").expect("a URL");
        let failed = Arc::default();
        let servers_when = |full, entries: &[(&str, &str, &str)]| {
            Servers::of(&listed(entries), &this_server, full, &failed).map(|servers| {
                servers
                    .list
                    .iter()
                    .map(|server| server.url.to_string())
                    .collect::<Vec<_>>()
            })
        };
        let servers = |entries: &[(&str, &str, &str)]| servers_when(false, entries);
        let (this, other) = (("a", "[::1]:50052", "1"), ("b", "b.internal:50052", "1"));
        assert_eq!(
            servers(&[this, other, ("c", "c.internal:50052", "2")]),
            Some(vec![
                "https://[::1]:50052/".to_string(),
                "https://b.internal:50052/".to_string()
            ])
        );
        assert_eq!(servers(&[this]), None);
        let third = ("c", "c.internal:50052", "1");
        assert_eq!(
            servers_when(true, &[this, other, third]),
            Some(vec![
                "https://b.internal:50052/".to_string(),
                "https://c.internal:50052/".to_string()
            ])
        );
        assert_eq!(servers_when(true, &[this, other]), None);
        let lost = DataFusionError::External(Box::new(tonic::Status::unavailable("gone")));
        let b = parse_url("https://b.internal:50052").expect("a URL");
        Parts::new(vec![b], this_server.clone(), Arc::clone(&failed), None).failed(0, &lost);
        assert_eq!(servers(&[this, other]), None);
        assert_eq!(servers_when(true, &[this, other, third]), None);
        assert_eq!(servers(&[other, third]), None);
    }

    #[test]
    fn a_part_of_another_builds_plan_is_refused() {
        let build = |value| HeaderValue::from_static(value);
        let from = |sender| HeaderMap::from_iter([(BUILD_HEADER, build(sender))]);
        let runs = |headers| from_same_build(&headers, &build("2.5.0+a")).is_ok();
        assert!(runs(from("2.5.0+a")));
        assert!(!runs(from("2.5.0+b")));
        assert!(!runs(HeaderMap::new()));
    }

    fn servers_named(count: usize) -> Servers {
        let list = (0..count).map(|server| Server {
            url: self::server(&format!("server-{server}")),
            seed: XxHash3_64::oneshot(format!("server-{server}").as_bytes()),
            has_files: AtomicBool::default(),
        });
        Servers {
            list: list.collect(),
            always: false,
        }
    }

    #[test]
    fn a_query_is_split_when_that_saves_more_than_it_costs() {
        let mut servers = servers_named(2);
        assert!(!servers.worth(SPLIT_COST));
        assert!(servers.worth(SPLIT_COST + Duration::from_micros(10)));
        servers.always = true;
        assert!(servers.worth(Duration::ZERO));
    }

    /// The files stay where they were, so each server finds its own in its cache.
    #[test]
    fn a_server_without_files_gets_no_part() {
        let homes = |servers: &Servers| {
            ["1.vortex", "2.vortex"].map(|file| servers.list[servers.home(file)].url.clone())
        };
        let with_files = homes(&servers_named(8));
        let this_server = server("server-0");
        let mut servers = servers_named(8);
        let split = servers.with_files(&this_server, |servers| Ok(Some(homes(servers))));
        assert_eq!(split.expect("a split"), Some(with_files.clone()));
        let asked: HashSet<_> = servers.list.into_iter().map(|server| server.url).collect();
        assert_eq!(
            asked,
            with_files.iter().cloned().chain([this_server]).collect()
        );

        let only_here = servers_named(8)
            .with_files(&with_files[0], |servers| Ok(Some(servers.home("1.vortex"))));
        assert_eq!(only_here.expect("a split"), None);
    }

    /// A server that joins takes its files from the others and moves none
    /// between them, and every server gets its part of the files.
    #[test]
    fn a_new_server_only_takes_files() {
        let homes = |servers: usize| -> Vec<usize> {
            let servers = servers_named(servers);
            (0..10_000)
                .map(|file| servers.home(&format!("{file}.vortex")))
                .collect()
        };
        let (three, four) = (homes(3), homes(4));
        for server in 0..3 {
            let files = three.iter().filter(|home| **home == server).count();
            assert!(
                (3_000..3_700).contains(&files),
                "server {server} of 3 has {files} of 10,000 files"
            );
        }
        let moved: Vec<_> = three
            .iter()
            .zip(&four)
            .filter(|(before, after)| before != after)
            .collect();
        assert!(
            (2_200..2_800).contains(&moved.len()),
            "{} of 10,000 files moved to the fourth server",
            moved.len()
        );
        assert!(moved.iter().all(|(_, after)| **after == 3));
    }
}
