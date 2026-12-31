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

//! Runs a query's partial aggregate, or its top-K, on every server that shares a
//! table.
//!
//! [`split_scan`] rewrites a finished physical plan
//!
//! ```text
//! Final aggregate <- Partial aggregate <- scan of (data files + rows in memory)
//! ```
//!
//! into
//!
//! ```text
//! Final aggregate <- Union
//!                      <- rows collected from the servers, each running
//!                         Partial aggregate <- its own data files
//!                      <- Partial aggregate <- rows in memory, here
//! ```
//!
//! and a top-K into one over each server's top-K and the rows in memory.
//!
//! The server that took the query planned the scan, so its view of the table
//! is the only one the query reads: which data files hold its rows, and which
//! rows are not in a file yet. Every other server is handed file names and
//! never looks up what the table holds, so servers that see a commit at
//! different times cannot disagree about a row. A data file's name is never
//! used again, so a server either reads the file the plan names or fails; it
//! cannot read other rows in its place.
//!
//! A plan is rewritten only when each of its nodes is known here to give the
//! same rows either way. Any other plan runs where it was planned.

use std::fmt;
use std::sync::Arc;
use std::time::Duration;

use arrow_schema::SchemaRef;
use datafusion::execution::TaskContext;
use datafusion::execution::runtime_env::RuntimeEnv;
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::aggregates::{AggregateExec, AggregateMode, GroupClusteringMode};
use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
use datafusion::physical_plan::coop::CooperativeExec;
use datafusion::physical_plan::empty::EmptyExec;
use datafusion::physical_plan::filter::FilterExec;
use datafusion::physical_plan::filter_pushdown::PushedDown;
use datafusion::physical_plan::limit::{GlobalLimitExec, LocalLimitExec};
use datafusion::physical_plan::metrics::MetricsSet;
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::proto::{ExecutionPlanDecodeCtx, ExecutionPlanEncodeCtx};
use datafusion::physical_plan::repartition::RepartitionExec;
use datafusion::physical_plan::sorts::sort::SortExec;
use datafusion::physical_plan::sorts::sort_preserving_merge::SortPreservingMergeExec;
use datafusion::physical_plan::union::UnionExec;
use datafusion::physical_plan::{
    ChildrenPropertiesMode, DisplayAs, DisplayFormatType, ExecutionPlan, ExecutionPlanProperties,
    Partitioning, PlanProperties, ReplaceChildrenOptions, SendableRecordBatchStream,
    StatisticsArgs, StatisticsContext,
};
use datafusion_common::config::ConfigOptions;
use datafusion_common::tree_node::{Transformed, TransformedResult, TreeNode, TreeNodeRecursion};
use datafusion_common::{DataFusionError, Result, Statistics, internal_err};
use datafusion_datasource::file::FileSource;
use datafusion_datasource::file_format::FileFormat;
use datafusion_datasource::file_groups::FileGroup;
use datafusion_datasource::file_scan_config::{FileScanConfig, FileScanConfigBuilder};
use datafusion_datasource::source::DataSourceExec;
use datafusion_datasource::{PartitionedFile, TableSchema};
use datafusion_physical_expr::PhysicalExpr;
use datafusion_physical_expr::expressions::DynamicFilterPhysicalExpr;
use datafusion_physical_expr::utils::split_conjunction;
use datafusion_proto::protobuf::{FileScanExecConf, PhysicalExprNode};
use prost::Message;
use runtime_datafusion::execution_plan::schema_cast::SchemaCastScanExec;
use runtime_datafusion::extension::bytes_processed::BytesProcessedExec;
use vortex_datafusion::{VortexAccessPlan, VortexSource};

use super::file_aggregate_cache::file_name;
use super::file_aggregate_exec::{
    CayenneFileAggregateExec, DeletedRows, deleted_rows, vortex_scan,
};
use super::scan::{CayenneAccelerationExec, SharedTable, SnapshotScanRef};
use super::scan_cost::time_saved;
use super::table::CayenneTableProvider;
use crate::json_shred::{computes_json_key, reads_memory};
use crate::optimizer_rules::{CayenneFileAggregateCacheRewriter, CayenneTopKFileOrder};

/// The servers a plan is split over, and the nodes that reach them.
pub struct SplitOver<'a> {
    /// How many servers there are.
    pub servers: usize,
    /// Which server, below [`Self::servers`], reads the data file of a name.
    pub home: &'a dyn Fn(&str) -> usize,
    /// Whether a split that ends a scan sooner by about this much is worth it.
    pub worth: &'a dyn Fn(Duration) -> bool,
    /// The node every server runs its own share of: `whole`, or by server the
    /// plans in `shares`, which together read each row of `whole` once.
    pub shares: &'a ShareNode<'a>,
    /// The node that runs a plan on every server and returns all their rows.
    pub collect: &'a dyn Fn(Arc<dyn ExecutionPlan>) -> Result<Arc<dyn ExecutionPlan>>,
}

/// See [`SplitOver::shares`]: takes `whole` and `shares`.
pub type ShareNode<'a> = dyn Fn(Arc<dyn ExecutionPlan>, Vec<Arc<dyn ExecutionPlan>>) -> Result<Arc<dyn ExecutionPlan>>
    + 'a;

/// `plan` with its partial aggregate or top-K run on the servers of `over`, or
/// `None` for a plan that is not one of those of one shared table under nodes
/// that only combine its rows, or is not worth splitting.
///
/// # Errors
///
/// Returns an error if a node of the plan cannot be rebuilt over new inputs.
pub fn split_scan(
    plan: &Arc<dyn ExecutionPlan>,
    over: &SplitOver<'_>,
) -> Result<Option<Arc<dyn ExecutionPlan>>> {
    split_beneath(plan, None, over)
}

/// [`split_scan`] for a `plan` that `scan` is above, if any is.
fn split_beneath(
    plan: &Arc<dyn ExecutionPlan>,
    scan: Option<&CayenneAccelerationExec>,
    over: &SplitOver<'_>,
) -> Result<Option<Arc<dyn ExecutionPlan>>> {
    let cached = plan.downcast_ref::<CayenneFileAggregateExec>();
    let plan = cached.map_or(plan, CayenneFileAggregateExec::input);
    if let Some(aggregate) = plan.downcast_ref::<AggregateExec>()
        && *aggregate.mode() == AggregateMode::Partial
        && let Some(split) = split_aggregate(plan, aggregate, cached.is_some(), over)?
    {
        return Ok(Some(split));
    }
    if let Some(sort) = plan.downcast_ref::<SortExec>()
        && let Some(split) = split_top_k(plan, sort, scan, over)?
    {
        return Ok(Some(split));
    }
    if !combines_states(plan) {
        return Ok(None);
    }
    let [input] = plan.children()[..] else {
        return Ok(None);
    };
    let scan = plan.downcast_ref::<CayenneAccelerationExec>().or(scan);
    split_beneath(input, scan, over)?
        .map(|input| over_input(plan, input))
        .transpose()
}

/// `plan` over `input` in place of its one input.
fn over_input(
    plan: &Arc<dyn ExecutionPlan>,
    input: Arc<dyn ExecutionPlan>,
) -> Result<Arc<dyn ExecutionPlan>> {
    Arc::clone(plan).replace_children(
        vec![input],
        ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
    )
}

/// Whether `plan` reads every row of its one input whichever partition holds
/// it, so the input may come in more partitions. An aggregate over another
/// aggregate is one, as `count(DISTINCT ...)` plans it.
fn combines_states(plan: &Arc<dyn ExecutionPlan>) -> bool {
    plan.is::<AggregateExec>()
        || plan.is::<ProjectionExec>()
        || plan.is::<FilterExec>()
        || plan.is::<SortExec>()
        || plan.is::<SortPreservingMergeExec>()
        || plan.is::<CoalescePartitionsExec>()
        || plan.is::<RepartitionExec>()
        || plan.is::<GlobalLimitExec>()
        || plan.is::<LocalLimitExec>()
        || plan.is::<CooperativeExec>()
        || plan.is::<SchemaCastScanExec>()
        || plan.is::<CayenneAccelerationExec>()
}

fn split_aggregate(
    plan: &Arc<dyn ExecutionPlan>,
    aggregate: &AggregateExec,
    cached: bool,
    over: &SplitOver<'_>,
) -> Result<Option<Arc<dyn ExecutionPlan>>> {
    // An aggregate that takes its groups or its rows in the input's order, or
    // feeds a bound back into its own scan, depends on more than which rows it is
    // given. One that returns them in an order may feed a node that relies on it.
    if !matches!(aggregate.group_clustering_mode(), GroupClusteringMode::None)
        || aggregate
            .aggr_expr()
            .iter()
            .any(|expr| !expr.order_bys().is_empty())
        || !plan.dynamic_expressions_produced().is_empty()
        || plan.properties().output_ordering().is_some()
    {
        return Ok(None);
    }
    let Some(mut scan) = Scan::find(aggregate.input()) else {
        return Ok(None);
    };
    scan.cached = cached;
    if !(over.worth)(time_saved(aggregate.input(), over.servers)?) {
        return Ok(None);
    }
    let Some(Parts {
        files: Some(files),
        here,
    }) = parts(aggregate.input(), &scan, over)?
    else {
        return Ok(None);
    };
    let aggregate_over = |input| over_input(plan, input);
    let collected = (over.collect)(aggregate_over(files)?)?;
    // The plan holds the files for the other servers too: they are not known
    // to be in use anywhere else.
    let collected: Arc<dyn ExecutionPlan> = Arc::new(scan.exec.holding_files_for(collected));
    match here {
        Some(here) => UnionExec::try_new(vec![collected, aggregate_over(here)?]).map(Some),
        None => Ok(Some(collected)),
    }
}

/// `sort`, over what the same top-K keeps of each server's files and the rows in
/// memory. The optimizer moves a top-K beneath the node of the scan, which is
/// `above` then, to the union of the files and the rows in memory.
fn split_top_k(
    plan: &Arc<dyn ExecutionPlan>,
    sort: &SortExec,
    above: Option<&CayenneAccelerationExec>,
    over: &SplitOver<'_>,
) -> Result<Option<Arc<dyn ExecutionPlan>>> {
    if sort.fetch().is_none() || plan.output_partitioning().partition_count() > 1 {
        return Ok(None);
    }
    let Some(mut scan) = above.map_or_else(|| Scan::find(sort.input()), Scan::of) else {
        return Ok(None);
    };
    let top_k = |input| {
        let sort = SortExec::new(sort.expr().clone(), input).with_fetch(sort.fetch());
        Arc::new(sort) as Arc<dyn ExecutionPlan>
    };
    // A top-K narrows its filter to the rows before the last one it keeps, which
    // would drop that row from another. So `sort`, the parts and the one above
    // them each have their own.
    let part = top_k(Arc::clone(sort.input()));
    let filter = |sort: &Arc<dyn ExecutionPlan>| sort.dynamic_expressions_produced().pop();
    scan.top_k = filter(plan)
        .and_then(|filter| filter.expression_id())
        .zip(filter(&part));
    if !(over.worth)(time_saved(sort.input(), over.servers)?) {
        return Ok(None);
    }
    let Some(Parts {
        files: Some(files),
        here,
    }) = parts(sort.input(), &scan, over)?
    else {
        return Ok(None);
    };
    if let Some((filter, _)) = &scan.top_k {
        for rows in here.iter().chain([&files]) {
            if rows.exists(|node| holds(node, *filter))? {
                return Ok(None);
            }
        }
    }
    let collected = (over.collect)(over_input(&part, files)?)?;
    let collected: Arc<dyn ExecutionPlan> = match above {
        Some(_) => collected,
        None => Arc::new(scan.exec.holding_files_for(collected)),
    };
    let mut rows = vec![collected];
    rows.extend(here);
    let Some(rows) = union(rows)? else {
        return Ok(None);
    };
    Ok(Some(top_k(Arc::new(CoalescePartitionsExec::new(rows)))))
}

/// Whether `node` itself evaluates the expression with the ID `filter`.
fn holds(node: &Arc<dyn ExecutionPlan>, filter: u64) -> Result<bool> {
    let mut holds = false;
    node.apply_expressions(&mut |root| {
        root.apply(|expr| {
            holds |= expr.expression_id() == Some(filter);
            Ok(TreeNodeRecursion::Continue)
        })
    })?;
    Ok(holds)
}

/// `predicate` with the dynamic filter `own` where it has the one with the ID
/// `filter`.
fn with_own_filter(
    predicate: Arc<dyn PhysicalExpr>,
    filter: u64,
    own: &Arc<dyn PhysicalExpr>,
) -> Result<Arc<dyn PhysicalExpr>> {
    predicate
        .transform_up(|expr| {
            if expr.expression_id() != Some(filter) {
                return Ok(Transformed::no(expr));
            }
            // The scan may have other indices for the columns the top-K compares.
            let columns = expr.children().into_iter().map(Arc::clone).collect();
            Arc::clone(own)
                .with_new_children(columns)
                .map(Transformed::yes)
        })
        .data()
}

/// One server's part of a split plan as that server runs it: its partial
/// aggregate answers files from the per-file aggregate cache of the table, which
/// this server's own queries use too, if the whole plan did, and its top-K reads
/// the best files first.
///
/// # Errors
///
/// Returns an error if a node of the plan cannot be rebuilt over new inputs.
pub fn run_part(part: Arc<dyn ExecutionPlan>) -> Result<Arc<dyn ExecutionPlan>> {
    let part = part
        .transform_down(|node| {
            Ok(match node.downcast_ref::<CayenneFilesScanExec>() {
                Some(files) => {
                    Transformed::new(Arc::clone(&files.scan), true, TreeNodeRecursion::Jump)
                }
                None => Transformed::no(node),
            })
        })
        .data()?;
    let options = ConfigOptions::default();
    let part = CayenneTopKFileOrder::new().optimize(part, &options)?;
    CayenneFileAggregateCacheRewriter.optimize(part, &options)
}

/// The one scan of a shared table beneath a partial aggregate or a top-K.
struct Scan<'a> {
    exec: &'a CayenneAccelerationExec,
    table: &'a Arc<SharedTable>,
    /// Whether the aggregate may answer files from the per-file aggregate cache.
    cached: bool,
    /// The ID of the top-K's dynamic filter, and the one of each server's top-K.
    top_k: Option<(u64, Arc<dyn PhysicalExpr>)>,
}

impl<'a> Scan<'a> {
    fn of(exec: &'a CayenneAccelerationExec) -> Option<Self> {
        Some(Self {
            exec,
            table: exec.shared_table()?,
            cached: false,
            top_k: None,
        })
    }

    fn find(plan: &'a Arc<dyn ExecutionPlan>) -> Option<Self> {
        let mut plan = plan;
        loop {
            if let Some(exec) = plan.downcast_ref::<CayenneAccelerationExec>() {
                return Self::of(exec);
            }
            if !maps_rows(plan) {
                return None;
            }
            let [input] = plan.children()[..] else {
                return None;
            };
            plan = input;
        }
    }
}

/// A plan's rows by where they are read. A part no row can come from is `None`.
#[derive(Default)]
struct Parts {
    /// The rows in data files, over the shares of each file scan.
    files: Option<Arc<dyn ExecutionPlan>>,
    /// The rows only this server has, in memory.
    here: Option<Arc<dyn ExecutionPlan>>,
}

/// The parts of `plan`, or `None` when a node of it is not known to give the
/// rows of its input's parts in parts.
fn parts(
    plan: &Arc<dyn ExecutionPlan>,
    scan: &Scan<'_>,
    over: &SplitOver<'_>,
) -> Result<Option<Parts>> {
    if let Some(source) = plan.downcast_ref::<DataSourceExec>() {
        if reads_memory(source.data_source().as_ref()) {
            return Ok(Some(Parts {
                here: Some(Arc::clone(plan)),
                files: None,
            }));
        }
        return Ok(file_shares(plan, scan, over)?.map(|files| Parts {
            files: Some(files),
            here: None,
        }));
    }
    if plan.is::<EmptyExec>() {
        return Ok(Some(Parts::default()));
    }
    if plan.is::<UnionExec>() {
        let (mut files, mut here) = (Vec::new(), Vec::new());
        for input in plan.children() {
            let Some(input) = parts(input, scan, over)? else {
                return Ok(None);
            };
            files.extend(input.files);
            here.extend(input.here);
        }
        return Ok(Some(Parts {
            files: union(files)?,
            here: union(here)?,
        }));
    }
    let [input] = plan.children()[..] else {
        return Ok(None);
    };
    if let Some(exec) = plan.downcast_ref::<CayenneAccelerationExec>() {
        // The shares hold and account for their own files (see `file_shares`).
        return Ok(parts(input, scan, over)?.map(|input| Parts {
            files: input.files,
            here: input
                .here
                .map(|here| Arc::new(exec.over(here)) as Arc<dyn ExecutionPlan>),
        }));
    }
    if !maps_rows(plan) {
        return Ok(None);
    }
    let Some(input) = parts(input, scan, over)? else {
        return Ok(None);
    };
    let plan_over = |input| over_input(plan, input);
    Ok(Some(Parts {
        files: input.files.map(plan_over).transpose()?,
        here: input.here.map(plan_over).transpose()?,
    }))
}

/// Whether `plan` decides each row of its one input by itself.
fn maps_rows(plan: &Arc<dyn ExecutionPlan>) -> bool {
    plan.is::<ProjectionExec>()
        || plan
            .downcast_ref::<FilterExec>()
            .is_some_and(|filter| filter.fetch().is_none())
        || plan.is::<SchemaCastScanExec>()
        // Every server counts the bytes it processed.
        || plan.is::<BytesProcessedExec>()
        || plan.is::<CooperativeExec>()
        || plan
            .downcast_ref::<CoalescePartitionsExec>()
            .is_some_and(|coalesce| coalesce.fetch().is_none())
        || plan
            .downcast_ref::<RepartitionExec>()
            .is_some_and(|repartition| {
                !repartition.preserve_order()
                    && matches!(repartition.partitioning(), Partitioning::RoundRobinBatch(_))
            })
}

fn union(mut inputs: Vec<Arc<dyn ExecutionPlan>>) -> Result<Option<Arc<dyn ExecutionPlan>>> {
    if inputs.len() > 1 {
        return UnionExec::try_new(inputs).map(Some);
    }
    Ok(inputs.pop())
}

/// The node that stands for `plan`, a scan of data files, on every server, or
/// `None` when a file's rows depend on more than the file.
fn file_shares(
    plan: &Arc<dyn ExecutionPlan>,
    scan: &Scan<'_>,
    over: &SplitOver<'_>,
) -> Result<Option<Arc<dyn ExecutionPlan>>> {
    let Some((config, source)) = vortex_scan(plan) else {
        return Ok(None);
    };
    let top_k = scan.top_k.as_ref();
    let plain_scan = config.limit.is_none()
        && config.output_partitioning.is_none()
        && config.table_partition_cols().is_empty()
        && !config.file_source().filter().is_some_and(|predicate| {
            changes_while_running(&predicate, top_k.map(|(filter, _)| *filter))
        })
        && !reads_json_keys(config);
    if !plain_scan {
        return Ok(None);
    }
    let mut shares = vec![vec![Vec::new(); config.file_groups.len()]; over.servers];
    for (index, group) in config.file_groups.iter().enumerate() {
        for file in group.iter() {
            if !holds_only_live_rows(file) {
                return Ok(None);
            }
            let home = (over.home)(file_name(&file.object_meta.location));
            let Some(group) = shares.get_mut(home).and_then(|share| share.get_mut(index)) else {
                return internal_err!(
                    "Server {home} was given a data file, but there are {} servers",
                    over.servers
                );
            };
            group.push(file.clone());
        }
    }
    let source = match top_k {
        Some((filter, own)) => source
            .clone()
            .map_filters(|predicate| with_own_filter(predicate, *filter, own))?,
        None => source.clone(),
    };
    // The scan's statistics and order describe all of its files.
    let base = FileScanConfigBuilder::from(config.clone())
        .with_source(Arc::new(source))
        .with_file_groups(Vec::new())
        .with_statistics(Statistics::new_unknown(
            config.file_source().table_schema().table_schema(),
        ))
        .with_output_ordering(Vec::new())
        // Only a JSON key needs one (see `reads_json_keys`).
        .with_expr_adapter(None)
        .build();
    let cache = scan
        .exec
        .file_aggregate_cache()
        .filter(|_| scan.cached)
        .cloned();
    let share = |file_groups: Vec<FileGroup>| -> Arc<dyn ExecutionPlan> {
        let files = FileScanConfigBuilder::from(base.clone())
            .with_file_groups(file_groups)
            .build();
        Arc::new(CayenneFilesScanExec {
            table: Arc::clone(scan.table),
            scan: Arc::new(
                scan.exec
                    .holding_files_for(DataSourceExec::from_data_source(files))
                    .with_file_aggregate_cache(cache.clone()),
            ),
        })
    };
    let shares = shares
        .into_iter()
        .map(|groups| share(groups.into_iter().map(FileGroup::new).collect()))
        .collect();
    (over.shares)(share(config.file_groups.clone()), shares).map(Some)
}

/// Whether `config` reads a key of a JSON column, which the scan's own
/// expression adapter does and a plan does not carry.
fn reads_json_keys(config: &FileScanConfig) -> bool {
    let source = config.file_source();
    source
        .projection()
        .is_some_and(|columns| columns.expr_iter().any(|column| computes_json_key(&column)))
        || source
            .filter()
            .is_some_and(|filter| computes_json_key(&filter))
}

/// Whether a query changes `predicate` while it runs, but for the dynamic filter
/// `top_k`.
fn changes_while_running(predicate: &Arc<dyn PhysicalExpr>, top_k: Option<u64>) -> bool {
    predicate.is::<DynamicFilterPhysicalExpr>()
        && (top_k.is_none() || predicate.expression_id() != top_k)
        || predicate
            .children()
            .into_iter()
            .any(|child| changes_while_running(child, top_k))
}

/// Whether every row stored in `file` is a row of the table.
fn holds_only_live_rows(file: &PartitionedFile) -> bool {
    file.partition_values.is_empty()
        && deleted_rows(file.extensions.get::<VortexAccessPlan>()) == Some(DeletedRows::Nothing)
}

/// A scan of the data files of a shared table that the plan names, on whichever
/// server runs it.
#[derive(Debug)]
pub struct CayenneFilesScanExec {
    table: Arc<SharedTable>,
    /// A [`CayenneAccelerationExec`] over the scan of the files.
    scan: Arc<dyn ExecutionPlan>,
}

impl CayenneFilesScanExec {
    /// The table the files belong to.
    #[must_use]
    pub fn table(&self) -> &SharedTable {
        &self.table
    }

    /// The scan written for another server, which
    /// [`CayenneTableProvider::read_named_files`] rebuilds.
    ///
    /// # Errors
    ///
    /// Returns an error if a file or an expression cannot be written.
    pub fn encode(&self, ctx: &ExecutionPlanEncodeCtx<'_>) -> Result<NamedFiles> {
        let Some((scan, (config, source))) = self
            .scan
            .downcast_ref::<CayenneAccelerationExec>()
            .and_then(|scan| Some((scan, vortex_scan(scan.input())?)))
        else {
            return internal_err!("CayenneFilesScanExec does not scan data files");
        };
        Ok(NamedFiles {
            files: config.try_to_proto(ctx)?.encode_to_vec(),
            predicate: source
                .filter()
                .map(|predicate| ctx.encode_expr(&predicate))
                .transpose()?
                .map(|predicate| predicate.encode_to_vec()),
            cached: scan.file_aggregate_cache().is_some(),
        })
    }
}

/// A [`CayenneFilesScanExec`] written for another server.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NamedFiles {
    /// The files, the columns read and their schema: a `FileScanExecConf`.
    pub files: Vec<u8>,
    /// What every row read satisfies: a `PhysicalExprNode` over that schema.
    pub predicate: Option<Vec<u8>>,
    /// Whether an aggregate of the rows may come from the per-file aggregate cache.
    pub cached: bool,
}

impl DisplayAs for CayenneFilesScanExec {
    fn fmt_as(&self, t: DisplayFormatType, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "CayenneFilesScanExec: table={}, ", self.table.name)?;
        match self
            .scan
            .downcast_ref::<CayenneAccelerationExec>()
            .map(CayenneAccelerationExec::input)
        {
            Some(files) => files.fmt_as(t, f),
            None => Ok(()),
        }
    }
}

impl ExecutionPlan for CayenneFilesScanExec {
    fn name(&self) -> &'static str {
        "CayenneFilesScanExec"
    }

    fn schema(&self) -> SchemaRef {
        self.scan.schema()
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        self.scan.properties()
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![]
    }

    fn apply_expressions(
        &self,
        f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        match self
            .scan
            .downcast_ref::<CayenneAccelerationExec>()
            .map(CayenneAccelerationExec::input)
        {
            Some(files) => files.apply_expressions(f),
            None => Ok(TreeNodeRecursion::Continue),
        }
    }

    fn replace_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
        _options: ReplaceChildrenOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        if !children.is_empty() {
            return internal_err!("CayenneFilesScanExec takes no children");
        }
        Ok(self)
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
        self.scan.execute(partition, context)
    }

    fn metrics(&self) -> Option<MetricsSet> {
        self.scan.metrics()
    }

    fn statistics_from_inputs(
        &self,
        _input_stats: &[Arc<Statistics>],
        args: &StatisticsArgs,
    ) -> Result<Arc<Statistics>> {
        StatisticsContext::new().compute(self.scan.as_ref(), args)
    }
}

impl CayenneTableProvider {
    /// The scan another server's plan names: data files of `table`.
    ///
    /// # Errors
    ///
    /// Returns an error if this server has another table by that name, or cannot
    /// evaluate the predicate while reading.
    pub fn read_named_files(
        &self,
        table: SharedTable,
        named: &NamedFiles,
        ctx: &ExecutionPlanDecodeCtx<'_>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        if !self.commits_in_state_location() || self.table_id() != &*table.id {
            return Err(DataFusionError::Execution(format!(
                "Failed to read part of dataset '{}' for another instance: this instance has not loaded the table that instance reads. The dataset may still be loading here, or was recreated. Retry the query.",
                table.name
            )));
        }
        let unreadable = |error: prost::DecodeError| DataFusionError::External(Box::new(error));
        let files = FileScanExecConf::decode(named.files.as_slice()).map_err(unreadable)?;
        let schema = FileScanConfig::parse_table_schema_from_proto(&files)?;
        let runtime_env = ctx.task_ctx().runtime_env();
        self.register_data_store(&runtime_env);
        let mut source = self.data_file_source(schema.clone(), &runtime_env)?;
        if let Some(predicate) = &named.predicate {
            let predicate = PhysicalExprNode::decode(predicate.as_slice()).map_err(unreadable)?;
            let predicate = ctx.decode_expr(&predicate, schema.table_schema())?;
            let conjuncts = split_conjunction(&predicate)
                .into_iter()
                .map(Arc::clone)
                .collect();
            let pushed = source
                .try_pushdown_filters(conjuncts, ctx.task_ctx().session_config().options())?;
            // No other node of the plan drops the rows the predicate leaves out.
            let (true, Some(filtered)) = (
                pushed
                    .filters
                    .iter()
                    .all(|filter| matches!(filter, PushedDown::Yes)),
                pushed.updated_node,
            ) else {
                return Err(DataFusionError::Execution(format!(
                    "Failed to read part of dataset '{}' for another instance: this instance cannot evaluate the filter `{predicate}` while reading. Run the same version of Spice on every instance.",
                    table.name
                )));
            };
            source = filtered;
        }
        let files = FileScanConfig::try_from_proto(&files, ctx, source)?;
        tracing::debug!(
            "Reading {} data files of dataset '{}' for a query of another instance",
            files.file_groups.iter().map(FileGroup::len).sum::<usize>(),
            table.name
        );
        let scan = CayenneAccelerationExec::with_guard(
            DataSourceExec::from_data_source(files),
            // Names no snapshot: the server that planned the scan decided which
            // files it reads, and holds them for as long as the plan runs.
            SnapshotScanRef::new(self.snapshot_scan_refs(), Vec::new()),
        )
        .with_table_name(Arc::clone(&table.name))
        .with_remote_store(
            self.dataset_storage()
                .is_some_and(|storage| storage.is_remote()),
        )
        .with_file_aggregate_cache(
            named
                .cached
                .then(|| Arc::clone(self.context().file_aggregate_cache())),
        );
        Ok(Arc::new(CayenneFilesScanExec {
            table: Arc::new(table),
            scan: Arc::new(scan),
        }))
    }

    /// The source that reads this table's data files in `file_schema`, with the
    /// caches its own scans use.
    fn data_file_source(
        &self,
        file_schema: TableSchema,
        runtime_env: &Arc<RuntimeEnv>,
    ) -> Result<Arc<dyn FileSource>> {
        let source = self.data_file_format().file_source(file_schema);
        let Some(source) = source.downcast_ref::<VortexSource>() else {
            return internal_err!("Cayenne data files are not read by Vortex");
        };
        Ok(Arc::new(source.clone().with_file_metadata_cache(
            runtime_env.cache_manager.get_file_metadata_cache(),
        )))
    }
}
