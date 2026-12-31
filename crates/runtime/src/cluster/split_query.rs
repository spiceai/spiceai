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
use std::time::{Duration, Instant};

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
use datafusion::physical_plan::stream::{
    RecordBatchReceiverStreamBuilder, RecordBatchStreamAdapter,
};
use datafusion::physical_plan::{
    ChildrenPropertiesMode, DisplayAs, DisplayFormatType, ExecutionPlan, ExecutionPlanProperties,
    PlanProperties, ReplaceChildrenOptions,
};
use datafusion::prelude::SessionConfig;
use datafusion_datasource::file_groups::FileGroup;
use datafusion_datasource::file_scan_config::FileScanConfig;
use datafusion_datasource::source::DataSourceExec;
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

/// For end-to-end tests: how this server splits its queries, as [`TestSplit`]
/// reads it. It runs its part of the others' whatever this says. Not a setting.
const TEST_SPLIT_ENV: &str = "SPICE_TEST_SPLIT_QUERY";

/// `off`, or any of `not-writer` and `small=BYTES`, separated by commas.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
struct TestSplit {
    off: bool,
    /// The servers that write a query's datasets run no part of it.
    not_writer: bool,
    /// A query that reads data files of fewer bytes than this is not split.
    small: u64,
}

impl TestSplit {
    fn parse(value: &str) -> Result<Self> {
        let mut split = Self::default();
        for rule in value.split(',').filter(|rule| !rule.is_empty()) {
            match (rule, rule.strip_prefix("small=").map(str::parse)) {
                ("off", _) => split.off = true,
                ("not-writer", _) => split.not_writer = true,
                (_, Some(Ok(bytes))) => split.small = bytes,
                _ => return exec_err!("{TEST_SPLIT_ENV} has an unknown rule: '{rule}'"),
            }
        }
        Ok(split)
    }
}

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
        match self.servers.get() {
            Some(servers) => {
                servers
                    .split(logical_plan, plan, self.engine.as_ref())
                    .await
            }
            None => Ok(plan),
        }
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

struct ServerLink {
    runtime: Weak<Runtime>,
    /// Runs this server's own part of its queries, without a connection.
    worker: Worker,
    this_server: Url,
    build: HeaderValue,
    channels: Arc<ServerChannels>,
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
            }),
            planning: SessionStateBuilder::new()
                .with_config(distributed(SessionConfig::new())?)
                .build(),
            test: TestSplit::parse(&std::env::var(TEST_SPLIT_ENV).unwrap_or_default())?,
        };
        Ok((servers, worker))
    }

    async fn split(
        &self,
        logical_plan: &LogicalPlan,
        plan: Arc<dyn ExecutionPlan>,
        engine: &dyn DataAccelerator,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let (files, bytes) = data_files(&plan)?;
        if self.test.off || bytes < self.test.small {
            return Ok(plan);
        }
        let Some(mut servers) = Servers::of(&*self.listed.read().await, &self.link.this_server)
        else {
            return Ok(plan);
        };
        let writers = self.writers(logical_plan)?;
        if self.test.not_writer {
            servers.leave_out(&writers);
        }
        let Some(split) = engine.split_over_servers(&plan, &servers)? else {
            return Ok(plan);
        };
        let alone = one_partition(plan);
        let named = |urls: &mut dyn Iterator<Item = &Url>| {
            urls.map(Url::as_str).collect::<Vec<_>>().join(" ")
        };
        let times = PartTimes::new(
            servers.0.iter().map(|server| server.url.clone()).collect(),
            format!(
                "{files} files, {bytes} bytes, writers {}",
                named(&mut writers.iter())
            ),
        );
        let split = one_partition(run_collection(split, times, &self.planning).await?);
        tracing::debug!("Split a query over {} servers", servers.0.len());
        Ok(Arc::new(SplitQueryExec {
            input: split,
            alone,
            servers: servers.0.into_iter().map(|server| server.url).collect(),
            link: Arc::clone(&self.link),
        }))
    }

    /// The servers that write the datasets `plan` reads, those of them that are known.
    fn writers(&self, plan: &LogicalPlan) -> Result<Vec<Url>> {
        let Some(runtime) = self.link.runtime.upgrade() else {
            return Ok(Vec::new());
        };
        let mut writers = Vec::new();
        plan.apply_with_subqueries(|node| {
            if let LogicalPlan::TableScan(scan) = node
                && let Some(id) =
                    crate::staged_ingest::known_writer(&runtime.df, &scan.table_name.to_string())
                && let Some(endpoint) = util::instance_id::endpoint_of(&id)
            {
                writers.push(parse_url(&endpoint)?);
            }
            Ok(TreeNodeRecursion::Continue)
        })?;
        writers.sort();
        writers.dedup();
        Ok(writers)
    }
}

/// How many data files `plan` reads, and their size in bytes.
fn data_files(plan: &Arc<dyn ExecutionPlan>) -> Result<(usize, u64)> {
    let mut read = (0, 0);
    plan.apply(|node| {
        if let Some(scan) = node.downcast_ref::<DataSourceExec>()
            && let Some(scan) = scan.data_source().downcast_ref::<FileScanConfig>()
        {
            for file in scan.file_groups.iter().flat_map(FileGroup::iter) {
                read = (read.0 + 1, read.1 + file.object_meta.size);
            }
        }
        Ok(TreeNodeRecursion::Continue)
    })?;
    Ok(read)
}

/// `plan` with the library running the nodes that collect the servers' rows and
/// none above them. It ends a stream only when it is done with every server, and
/// an aggregate above returns nothing before that. A server lost at any time then
/// fails the query before its first row, which [`split_or_alone`] makes up for.
async fn run_collection(
    plan: Arc<dyn ExecutionPlan>,
    times: Arc<PartTimes>,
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
    let collection = one_partition(Arc::new(TimedPartsExec {
        input: collection,
        times,
    }));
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
struct Servers(Vec<Server>);

struct Server {
    url: Url,
    seed: u64,
}

impl Servers {
    /// Leaves `writers` out while two servers or more stay.
    fn leave_out(&mut self, writers: &[Url]) {
        for writer in writers {
            if self.0.len() > 2 {
                self.0
                    .retain(|server| address(&server.url) != address(writer));
            }
        }
    }

    /// The servers in `listed` that run the build `this_server` runs, which
    /// alone is sure to read its plans. `None` unless it and another are listed.
    fn of(listed: &SchedulerPeers, this_server: &Url) -> Option<Self> {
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
        servers.retain(|(version, _)| Some(*version) == build);
        servers.sort_by(|(_, a), (_, b)| a.url.cmp(&b.url));
        servers.dedup_by(|(_, a), (_, b)| a.url == b.url);
        (servers.len() > 1).then(|| Self(servers.into_iter().map(|(_, server)| server).collect()))
    }
}

fn address(url: &Url) -> Option<(String, Option<u16>)> {
    Some((url.host_str()?.to_string(), url.port_or_known_default()))
}

impl ServerSplit for Servers {
    fn servers(&self) -> usize {
        self.0.len()
    }

    /// The server with the highest score for the name (rendezvous hashing): a
    /// server that joins or leaves moves only the files it gains or had.
    fn home(&self, file_name: &str) -> usize {
        let file = XxHash3_64::oneshot(file_name.as_bytes());
        self.0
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
            self.0.len(),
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
struct ToServers(Arc<[Url]>);

#[async_trait]
impl RouteTaskHandler for ToServers {
    async fn handle(&self, event: RouteTaskEvent<'_>) -> Option<Result<RouteTaskEventResponse>> {
        let part = event.task_key.task_number;
        let Some(server) = self.0.get(part) else {
            return Some(internal_err!("Part {part} of a query has no server"));
        };
        Some(event.dialer.dial(server.clone()).await)
    }
}

impl WorkerResolver for ToServers {
    fn get_urls(&self) -> Result<Vec<Url>> {
        Ok(self.0.to_vec())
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
struct SplitQueryExec {
    input: Arc<dyn ExecutionPlan>,
    /// The plan before the split, which reads the same files and rows.
    alone: Arc<dyn ExecutionPlan>,
    servers: Arc<[Url]>,
    link: Arc<ServerLink>,
}

impl fmt::Debug for SplitQueryExec {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SplitQueryExec")
            .field("input", &self.input)
            .field("servers", &self.servers)
            .finish_non_exhaustive()
    }
}

impl DisplayAs for SplitQueryExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "SplitQueryExec: servers={}", self.servers.len())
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
            alone: Arc::clone(&self.alone),
            servers: Arc::clone(&self.servers),
            link: Arc::clone(&self.link),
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
        let split = self.execute_split(partition, &context);
        let alone = Arc::clone(&self.alone);
        Ok(split_or_alone(self.schema(), split, move || {
            alone.execute(partition, context)
        }))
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
            .with_distributed_worker_resolver(ToServers(Arc::clone(&self.servers)))
            .with_distributed_route_task_handler(ToServers(Arc::clone(&self.servers)))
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

/// The rows of `split`, or of `alone` when `split` fails before its first row.
/// Once rows were returned a failure is an error: `alone` would return them
/// again.
fn split_or_alone(
    schema: SchemaRef,
    split: Result<SendableRecordBatchStream>,
    alone: impl FnOnce() -> Result<SendableRecordBatchStream> + Send + 'static,
) -> SendableRecordBatchStream {
    let rows = futures::stream::once(async move {
        let failed = match split {
            Ok(mut split) => match split.next().await {
                Some(Err(source)) => source,
                first => return Ok(futures::stream::iter(first).chain(split).boxed()),
            },
            Err(source) => source,
        };
        // One server needs more memory for the whole query than for its part.
        if matches!(failed.find_root(), DataFusionError::ResourcesExhausted(_)) {
            return Err(failed);
        }
        tracing::warn!(
            "A query split over several instances failed, so this instance runs it alone: {failed}"
        );
        alone().map(StreamExt::boxed)
    })
    .try_flatten();
    Box::pin(RecordBatchStreamAdapter::new(schema, rows))
}

/// When each part of one split query had returned its last row.
#[derive(Debug)]
struct PartTimes {
    servers: Vec<Url>,
    /// What the query reads, for the log.
    reads: String,
    started: OnceLock<Instant>,
    ended: Mutex<Vec<Option<Duration>>>,
}

impl PartTimes {
    fn new(servers: Vec<Url>, reads: String) -> Arc<Self> {
        Arc::new(Self {
            ended: Mutex::new(vec![None; servers.len()]),
            servers,
            reads,
            started: OnceLock::new(),
        })
    }

    fn end(&self, part: usize) {
        let elapsed = self.started.get_or_init(Instant::now).elapsed();
        let mut ended = self.ended.lock();
        if let Some(end) = ended.get_mut(part) {
            *end = Some(elapsed);
        }
        if ended.iter().any(Option::is_none) {
            return;
        }
        let parts: Vec<_> = self
            .servers
            .iter()
            .zip(ended.iter().flatten())
            .map(|(server, end)| format!("{server} {:.3}", end.as_secs_f64()))
            .collect();
        tracing::debug!(
            "Parts of a split query ended after seconds: {}; {}",
            parts.join(", "),
            self.reads
        );
    }
}

/// Returns the rows of `input`, whose partition N is part N of a query, and
/// notes when each part ended.
#[derive(Debug)]
struct TimedPartsExec {
    input: Arc<dyn ExecutionPlan>,
    times: Arc<PartTimes>,
}

impl DisplayAs for TimedPartsExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "TimedPartsExec")
    }
}

impl ExecutionPlan for TimedPartsExec {
    fn name(&self) -> &'static str {
        "TimedPartsExec"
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
            return internal_err!("TimedPartsExec takes one child");
        };
        Ok(Arc::new(Self {
            input,
            times: Arc::clone(&self.times),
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
        self.times.started.get_or_init(Instant::now);
        let rows = self.input.execute(partition, context)?;
        let times = Arc::clone(&self.times);
        let end = futures::stream::once(async move {
            times.end(partition);
            None
        });
        let rows = rows.map(Some).chain(end).filter_map(std::future::ready);
        Ok(Box::pin(RecordBatchStreamAdapter::new(self.schema(), rows)))
    }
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
    use arrow::record_batch::RecordBatch;
    use datafusion::physical_plan::empty::EmptyExec;
    use datafusion::physical_plan::limit::LocalLimitExec;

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

    /// The rows returned, then whether the query failed.
    async fn answer(split: Result<SendableRecordBatchStream>) -> (Vec<RecordBatch>, bool) {
        let mut stream = split_or_alone(batch(0).schema(), split, || Ok(rows(vec![Ok(7)])));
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
        let memory = DataFusionError::ResourcesExhausted("no memory left".to_string());
        assert_eq!(answer(Ok(rows(vec![Err(memory)]))).await, (vec![], true));
    }

    #[tokio::test]
    async fn the_library_runs_nothing_above_the_collection() {
        let rows = Arc::new(EmptyExec::new(batch(0).schema()));
        let collection = NetworkCoalesceExec::try_new(rows, 2, 1).expect("a collection");
        let above = Arc::new(LocalLimitExec::new(Arc::new(collection), 1));
        let planning = SessionStateBuilder::new()
            .with_config(distributed(SessionConfig::new()).expect("a configuration"))
            .build();
        let plan = run_collection(above, PartTimes::new(Vec::new(), String::new()), &planning)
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
                "TimedPartsExec",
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
        let servers = |entries: &[(&str, &str, &str)]| {
            Servers::of(&listed(entries), &this_server).map(|servers| {
                servers
                    .0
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
        assert_eq!(servers(&[other, ("c", "c.internal:50052", "1")]), None);
    }

    #[test]
    fn writers_are_left_out_while_two_servers_stay() {
        let left = |servers: &[&str], writers: &[&str]| {
            let url = |name: &&str| parse_url(&format!("https://{name}:50052")).expect("a URL");
            let mut servers = Servers(
                servers
                    .iter()
                    .map(|name| Server {
                        url: url(name),
                        seed: 0,
                    })
                    .collect(),
            );
            servers.leave_out(&writers.iter().map(url).collect::<Vec<_>>());
            servers
                .0
                .iter()
                .map(|server| server.url.host_str().unwrap_or_default().to_string())
                .collect::<Vec<_>>()
        };
        assert_eq!(left(&["a", "b", "c"], &["c"]), ["a", "b"]);
        assert_eq!(left(&["a", "b", "c"], &["b", "c"]), ["a", "c"]);
        assert_eq!(left(&["a", "b", "c"], &["d"]), ["a", "b", "c"]);
        assert_eq!(left(&["a", "b"], &["b"]), ["a", "b"]);
    }

    #[test]
    fn the_test_switch_is_read_strictly() {
        let read = |value| TestSplit::parse(value).ok();
        assert_eq!(read(""), Some(TestSplit::default()));
        assert_eq!(
            read("not-writer,small=5"),
            Some(TestSplit {
                off: false,
                not_writer: true,
                small: 5
            })
        );
        assert!(read("off").is_some_and(|split| split.off));
        assert_eq!(read("not_writer"), None);
        assert_eq!(read("small=x"), None);
    }

    #[test]
    fn a_part_of_another_builds_plan_is_refused() {
        let build = |value| HeaderValue::from_static(value);
        let from = |sender| HeaderMap::from_iter([(BUILD_HEADER, build(sender))]);
        assert!(from_same_build(&from("2.5.0+a"), &build("2.5.0+a")).is_ok());
        assert!(from_same_build(&from("2.5.0+b"), &build("2.5.0+a")).is_err());
        assert!(from_same_build(&HeaderMap::new(), &build("2.5.0+a")).is_err());
    }

    /// A server that joins takes its files from the others and moves none
    /// between them, and every server gets its part of the files.
    #[test]
    fn a_new_server_only_takes_files() {
        let homes = |servers: usize| -> Vec<usize> {
            let servers = Servers(
                (0..servers)
                    .map(|server| Server {
                        url: parse_url(&format!("https://server-{server}:50052")).expect("a URL"),
                        seed: XxHash3_64::oneshot(format!("server-{server}").as_bytes()),
                    })
                    .collect(),
            );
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
