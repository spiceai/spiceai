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
use std::sync::{Arc, OnceLock, Weak};
use std::time::Duration;

use arrow_schema::SchemaRef;
use async_trait::async_trait;
use data_accelerator_api::{DataAccelerator, ServerSplit};
use datafusion::catalog::Session;
use datafusion::common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion::common::{exec_err, internal_err};
use datafusion::error::{DataFusionError, Result};
use datafusion::execution::context::QueryPlanner;
use datafusion::execution::{
    SendableRecordBatchStream, SessionState, SessionStateBuilder, TaskContext,
};
use datafusion::logical_expr::LogicalPlan;
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
use datafusion::physical_plan::sorts::sort::SortExec;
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
use futures::{StreamExt, TryStreamExt};
use http::{HeaderMap, HeaderName, HeaderValue};
use parking_lot::Mutex;
use std::collections::HashMap;
use tokio::runtime::Handle;
use tokio::sync::RwLock;
use tonic::transport::{Channel, ClientTlsConfig, Endpoint};
use twox_hash::XxHash3_64;
use url::Url;

use super::datafusion::codec::spice_physical_codec::SpicePhysicalCodec;
use super::scheduler_registry::SchedulerPeers;
use crate::Runtime;
use parts::{FailedServers, PATIENCE, Parts, PartsExec, is_of_the_query};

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

/// How long a top-K runs alone before it is split. What it reads shows only then:
/// it is done after the newest files when they hold enough matching rows, and
/// reads every file when there are too few.
const TOP_K_ALONE: Duration = Duration::from_millis(100);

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
        servers.run(split, plan, parts)
    }
}

/// The servers this one can split a query over, and how it reaches them.
pub(crate) struct QueryServers {
    /// The live servers in the shared list, this one among them once it joined.
    listed: Arc<RwLock<SchedulerPeers>>,
    link: Arc<ServerLink>,
    /// Carries the library's configuration, which planning reads.
    planning: SessionState,
    test: TestSplit,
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
        let worker = worker(rt, build.clone());
        let servers = Self {
            listed,
            link: Arc::new(ServerLink {
                runtime: Arc::downgrade(rt),
                worker: worker.clone(),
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
            test: match std::env::var(TEST_SPLIT_ENV).as_deref() {
                Ok("off") => TestSplit::Off,
                Ok("always") => TestSplit::Always,
                _ => TestSplit::Unset,
            },
        };
        Ok((servers, worker))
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
        let Some(mut servers) = Servers::of(
            &*self.listed.read().await,
            &self.link.this_server,
            &self.link.failed,
        ) else {
            return Ok(None);
        };
        servers.always = self.test == TestSplit::Always;
        let Some(split) = engine.split_over_servers(plan, &servers)? else {
            return Ok(None);
        };
        tracing::debug!("Split a query over {} servers", servers.list.len());
        let parts = Parts::new(
            servers.list.into_iter().map(|server| server.url).collect(),
            self.link.this_server.clone(),
            Arc::clone(&self.link.failed),
        );
        let split = run_collection(split, &parts, &self.planning).await?;
        Ok(Some((split, parts)))
    }

    fn run(
        &self,
        split: Arc<dyn ExecutionPlan>,
        alone: Arc<dyn ExecutionPlan>,
        parts: Arc<Parts>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let top_k = self.test != TestSplit::Always && split.exists(collects_top_k)?;
        Ok(Arc::new(SplitQueryExec {
            input: one_partition(split),
            alone: one_partition(alone),
            alone_for: top_k.then_some(TOP_K_ALONE),
            parts,
            link: Arc::clone(&self.link),
        }))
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

/// Whether `node` collects the rows of a top-K that each server runs.
fn collects_top_k(node: &Arc<dyn ExecutionPlan>) -> Result<bool> {
    let parts = node.children().into_iter();
    let mut parts = parts.filter(|_| node.is::<NetworkCoalesceExec>());
    parts.try_fold(false, |found, part| {
        Ok(found || part.exists(|node| Ok(node.is::<SortExec>() && node.fetch().is_some()))?)
    })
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
}

impl Servers {
    /// The servers in `listed` that run the build `this_server` runs, which
    /// alone is sure to read its plans, without those in `failed`. `None` unless
    /// it and another are left.
    fn of(listed: &SchedulerPeers, this_server: &Url, failed: &FailedServers) -> Option<Self> {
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
                Some((entry.build_version.as_str(), Server { url, seed }))
            })
            .collect();
        servers
            .retain(|(version, server)| Some(*version) == build && !failed.contains(&server.url));
        servers.sort_by(|(_, a), (_, b)| a.url.cmp(&b.url));
        servers.dedup_by(|(_, a), (_, b)| a.url == b.url);
        (servers.len() > 1).then(|| Self {
            list: servers.into_iter().map(|(_, server)| server).collect(),
            always: false,
        })
    }
}

impl ServerSplit for Servers {
    fn servers(&self) -> usize {
        self.list.len()
    }

    /// Whether the time it saves, all but one server's share, is more than
    /// splitting takes.
    fn worth(&self, alone: Duration) -> bool {
        let servers = u32::try_from(self.list.len()).unwrap_or(u32::MAX);
        let worth = alone.saturating_sub(alone / servers) > SPLIT_COST;
        worth || self.always
    }

    /// The server with the highest score for the name (rendezvous hashing): a
    /// server that joins or leaves moves only the files it gains or had.
    fn home(&self, file_name: &str) -> usize {
        let file = XxHash3_64::oneshot(file_name.as_bytes());
        self.list
            .iter()
            .enumerate()
            .max_by_key(|(_, server)| score(file, server.seed))
            .map_or(0, |(index, _)| index)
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

/// The service that runs this server's part of other servers' queries, in the
/// session its own queries have.
fn worker(rt: &Arc<Runtime>, build: HeaderValue) -> Worker {
    let runtime = Arc::downgrade(rt);
    Worker::from_session_builder(move |query: WorkerQueryContext| {
        let state =
            from_same_build(&query.headers, &build).and_then(|()| part_session(&runtime, query));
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

fn part_session(runtime: &Weak<Runtime>, query: WorkerQueryContext) -> Result<SessionState> {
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
    let engine = runtime.df.accelerator_engine.clone();
    let config = config
        .with_distributed_user_codec_arc(SpicePhysicalCodec::without_ballista(Arc::clone(&runtime)))
        .with_distributed_worker_plan_rewrite_handler(move |event: WorkerPlanRewriteEvent<'_>| {
            let part = match &engine {
                Some(engine) => engine.run_part(event.plan)?,
                None => event.plan,
            };
            Ok(WorkerPlanRewriteEventResponse::new(match &cpu_runtime {
                Some(cpu_runtime) => Arc::new(OnCpuRuntimeExec {
                    input: part,
                    cpu_runtime: cpu_runtime.clone(),
                }),
                None => part,
            }))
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
    /// How long `alone` runs before the parts are sent, if it does.
    alone_for: Option<Duration>,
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
        write!(f, "SplitQueryExec: servers={}", self.parts.servers().len())?;
        match self.alone_for {
            Some(alone_for) => write!(f, ", alone_for={alone_for:?}"),
            None => Ok(()),
        }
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
            self.alone_for,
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

/// The rows of `alone` when it returns the first within `alone_for`, else of
/// `split`, or again of `alone` when `split` fails before its first row for a
/// reason that is not the query's own. Once rows were returned a failure is an
/// error: `alone` would return them again.
fn split_or_alone(
    schema: SchemaRef,
    alone_for: Option<Duration>,
    split: impl FnOnce() -> Result<SendableRecordBatchStream> + Send + 'static,
    alone: impl Fn() -> Result<SendableRecordBatchStream> + Send + 'static,
    parts: Arc<Parts>,
) -> SendableRecordBatchStream {
    let rows = futures::stream::once(async move {
        // Stopped, not dropped, when its time is up: should the parts fail, it goes
        // on from there.
        let mut started = None;
        if let Some(alone_for) = alone_for {
            let mut rows = alone()?;
            if let Ok(first) = tokio::time::timeout(alone_for, rows.next()).await {
                return Ok(futures::stream::iter(first).chain(rows).boxed());
            }
            started = Some(rows);
        }
        let failed = match split() {
            Ok(mut split) => match split.next().await {
                Some(Err(source)) => source,
                first => return Ok(futures::stream::iter(first).chain(split).boxed()),
            },
            Err(source) => source,
        };
        if is_of_the_query(&failed) {
            return Err(failed);
        }
        tracing::debug!(
            "A query split over several instances failed, so this instance runs it alone: {failed}"
        );
        let mut alone = match started {
            Some(rows) => rows,
            None => alone()?,
        };
        let first = alone.next().await.transpose()?;
        parts.made_up_for(&failed);
        Ok(futures::stream::iter(first.map(Ok)).chain(alone).boxed())
    })
    .try_flatten();
    Box::pin(RecordBatchStreamAdapter::new(schema, rows))
}

/// Runs `input` on the runtime of this server's own queries: its rows are read
/// by the task that serves the connection, which must not scan or aggregate.
#[derive(Debug)]
struct OnCpuRuntimeExec {
    input: Arc<dyn ExecutionPlan>,
    cpu_runtime: Handle,
}

impl DisplayAs for OnCpuRuntimeExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "OnCpuRuntimeExec")
    }
}

impl ExecutionPlan for OnCpuRuntimeExec {
    fn name(&self) -> &'static str {
        "OnCpuRuntimeExec"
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
            return internal_err!("OnCpuRuntimeExec takes one child");
        };
        Ok(Arc::new(Self {
            input,
            cpu_runtime: self.cpu_runtime.clone(),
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
        stream.spawn_on(
            async move {
                let mut input = input.execute(partition, context)?;
                while let Some(batch) = input.next().await {
                    let failed = batch.is_err();
                    if rows.send(batch).await.is_err() || failed {
                        break;
                    }
                }
                Ok(())
            },
            &self.cpu_runtime,
        );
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
    use datafusion::physical_plan::empty::EmptyExec;
    use datafusion::physical_plan::limit::LocalLimitExec;
    use std::sync::atomic::{AtomicUsize, Ordering};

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
        Parts::new(servers.to_vec(), server("this"), Arc::clone(failed))
    }

    fn server(name: &str) -> Url {
        parse_url(&format!("https://{name}:50052")).expect("a URL")
    }

    /// The rows returned, then whether the query failed. Alone it returns 7.
    async fn answer(split: Result<SendableRecordBatchStream>) -> (Vec<RecordBatch>, bool) {
        let mut stream = split_or_alone(
            batch(0).schema(),
            None,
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
            let answers = split_or_alone(batch(0).schema(), None, split, alone, parts);
            assert_eq!(answers.collect::<Vec<_>>().await[0].is_ok(), at_fault);
            assert_eq!(failed.contains(&server("other")), at_fault);
        }
    }

    /// A top-K that takes long alone is split, and goes on alone, from where it
    /// was, when the split fails.
    #[tokio::test(start_paused = true)]
    async fn a_query_run_alone_for_a_while_is_split_when_it_takes_longer() {
        let limit = Duration::from_millis(100);
        for (takes, split_fails, returned, splits) in [
            (limit / 2, false, 7, 0),
            (limit * 2, false, 1, 1),
            (limit * 2, true, 7, 1),
        ] {
            let (starts, sent) = (Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0)));
            let split = {
                let sent = Arc::clone(&sent);
                move || {
                    sent.fetch_add(1, Ordering::Relaxed);
                    let lost = DataFusionError::Execution("the server stopped".to_string());
                    Ok(rows(vec![if split_fails { Err(lost) } else { Ok(1) }]))
                }
            };
            let alone = {
                let starts = Arc::clone(&starts);
                move || {
                    starts.fetch_add(1, Ordering::Relaxed);
                    let rows = futures::stream::once(async move {
                        tokio::time::sleep(takes).await;
                        Ok(batch(7))
                    });
                    Ok(Box::pin(RecordBatchStreamAdapter::new(batch(0).schema(), rows)) as _)
                }
            };
            let parts = parts(&Arc::default());
            let answers = split_or_alone(batch(0).schema(), Some(limit), split, alone, parts);
            let answers: Vec<_> = answers.collect().await;
            assert_eq!(answers.len(), 1);
            assert_eq!(*answers[0].as_ref().expect("a row"), batch(returned));
            assert_eq!(starts.load(Ordering::Relaxed), 1);
            assert_eq!(sent.load(Ordering::Relaxed), splits);
        }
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
        let servers = |entries: &[(&str, &str, &str)]| {
            Servers::of(&listed(entries), &this_server, &failed).map(|servers| {
                servers
                    .list
                    .iter()
                    .map(|server| server.url.to_string())
                    .collect::<Vec<_>>()
            })
        };
        let (this, other) = (("a", "[::1]:50052", "1"), ("b", "b.internal:50052", "1"));
        assert_eq!(
            servers(&[this, other, ("c", "c.internal:50052", "2")]),
            Some(vec![
                "https://[::1]:50052/".to_string(),
                "https://b.internal:50052/".to_string()
            ])
        );
        assert_eq!(servers(&[this]), None);
        let lost = DataFusionError::External(Box::new(tonic::Status::unavailable("gone")));
        let b = parse_url("https://b.internal:50052").expect("a URL");
        Parts::new(vec![b], this_server.clone(), Arc::clone(&failed)).failed(0, &lost);
        assert_eq!(servers(&[this, other]), None);
        assert_eq!(servers(&[other, ("c", "c.internal:50052", "1")]), None);
    }

    #[test]
    fn a_part_of_another_builds_plan_is_refused() {
        let build = |value| HeaderValue::from_static(value);
        let from = |sender| HeaderMap::from_iter([(BUILD_HEADER, build(sender))]);
        assert!(from_same_build(&from("2.5.0+a"), &build("2.5.0+a")).is_ok());
        assert!(from_same_build(&from("2.5.0+b"), &build("2.5.0+a")).is_err());
        assert!(from_same_build(&HeaderMap::new(), &build("2.5.0+a")).is_err());
    }

    fn servers_named(count: usize) -> Servers {
        let list = (0..count).map(|server| Server {
            url: self::server(&format!("server-{server}")),
            seed: XxHash3_64::oneshot(format!("server-{server}").as_bytes()),
        });
        Servers {
            list: list.collect(),
            always: false,
        }
    }

    #[test]
    fn a_query_is_split_when_that_saves_more_than_it_costs() {
        for (servers, worth_from) in [(2, SPLIT_COST * 2), (5, SPLIT_COST * 5 / 4)] {
            let mut servers = servers_named(servers);
            assert!(!servers.worth(worth_from));
            assert!(servers.worth(worth_from + Duration::from_micros(10)));
            servers.always = true;
            assert!(servers.worth(Duration::ZERO));
        }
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
