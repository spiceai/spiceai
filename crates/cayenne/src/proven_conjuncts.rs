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

//! Takes out of a Cayenne file scan the filter conjuncts that every file it
//! lists proves TRUE for every row, from the statistics the files were listed
//! with, and stops reading the columns only those conjuncts needed.
//!
//! A filter on a partition column is the common case: each file holds one
//! partition value, so its listed minimum and maximum of that column are the
//! value, and a filter the listing chose the files with holds for every row of
//! each. Left in the scan, such a filter is re-proven for every file it opens,
//! keeps the column in the scan's projection, and keeps the scan's statistics
//! inexact.

use std::collections::{BTreeSet, HashMap};
use std::sync::Arc;

use datafusion::config::ConfigOptions;
use datafusion::execution::session_state::SessionStateBuilder;
use datafusion::physical_expr_common::physical_expr::is_volatile;
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_optimizer::optimizer::PhysicalOptimizer;
use datafusion::physical_optimizer::projection_pushdown::ProjectionPushdown;
use datafusion_common::Result;
use datafusion_common::tree_node::{Transformed, TransformedResult, TreeNode, TreeNodeRecursion};
use datafusion_datasource::PartitionedFile;
use datafusion_datasource::file_groups::FileGroup;
use datafusion_datasource::file_scan_config::FileScanConfig;
use datafusion_datasource::source::DataSourceExec;
use datafusion_physical_expr::utils::collect_columns;
use datafusion_physical_expr::{DynamicFilterTracking, PhysicalExpr, split_conjunction};
use datafusion_physical_plan::ExecutionPlan;
use datafusion_physical_plan::expressions::Column;
use datafusion_physical_plan::projection::{ProjectionExec, ProjectionExpr};
use vortex_datafusion::VortexSource;

/// `state` with [`CayenneProvenConjunctRemoval`] directly after the first
/// `FilterPushdown`, or last when there is none.
#[must_use]
pub fn with_proven_conjunct_removal(mut state: SessionStateBuilder) -> SessionStateBuilder {
    let physical = state
        .physical_optimizers()
        .get_or_insert_with(PhysicalOptimizer::new);
    let at = physical
        .rules
        .iter()
        .position(|rule| rule.name() == "FilterPushdown")
        .map_or(physical.rules.len(), |index| index + 1);
    physical
        .rules
        .insert(at, Arc::new(CayenneProvenConjunctRemoval::new()));
    state
}

/// Removes from each Vortex file scan the static filter conjuncts that the
/// listed statistics of every file the scan reads prove TRUE for every row, then
/// narrows the scan's projection to the columns the plan above still reads.
///
/// Registered directly after the first `FilterPushdown`, so the filters are in
/// the scans and no distribution or sort decision has yet been built on the
/// constants a removed equality conjunct implied.
///
/// Each scan is decided on its own, and the rule fails closed: a conjunct is
/// removed only when every file proves it (`VortexSource::conjuncts_proven_by_listing`
/// answers `Some(true)` for each), a file whose statistics cannot decide it
/// keeps it in the scan, and a volatile conjunct or one holding a dynamic filter
/// is never removed. Only Vortex file sources are rewritten: a memory source
/// (unflushed rows) keeps its filter, since its rows have no listed statistics.
#[derive(Debug, Default)]
pub struct CayenneProvenConjunctRemoval;

impl CayenneProvenConjunctRemoval {
    /// Create a new `CayenneProvenConjunctRemoval` optimizer rule.
    #[must_use]
    pub fn new() -> Self {
        Self
    }
}

impl PhysicalOptimizerRule for CayenneProvenConjunctRemoval {
    fn name(&self) -> &'static str {
        "CayenneProvenConjunctRemoval"
    }

    fn schema_check(&self) -> bool {
        true
    }

    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        config: &ConfigOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let mut rewritten: Vec<Arc<dyn ExecutionPlan>> = Vec::new();
        let plan = plan
            .transform_up(|node| {
                let Some(scan) = without_proven_conjuncts(&node) else {
                    return Ok(Transformed::no(node));
                };
                rewritten.push(Arc::clone(&scan));
                Ok(Transformed::yes(scan))
            })
            .data()?;
        if rewritten.is_empty() {
            return Ok(plan);
        }
        plan.transform_down(|node| {
            let Some(projection) = node.downcast_ref::<ProjectionExec>() else {
                return Ok(Transformed::no(node));
            };
            if !contains_any(projection.input(), &rewritten) {
                return Ok(Transformed::no(node));
            }
            match narrowed(projection, config)? {
                Some(narrowed) => Ok(Transformed::new(narrowed, true, TreeNodeRecursion::Jump)),
                None => Ok(Transformed::no(node)),
            }
        })
        .data()
    }
}

/// `node`, a Vortex file scan, without the conjuncts of its pushed predicate
/// that every file it reads proves TRUE; `None` when it is not such a scan or
/// none is proven.
fn without_proven_conjuncts(node: &Arc<dyn ExecutionPlan>) -> Option<Arc<dyn ExecutionPlan>> {
    let data_source_exec = node.downcast_ref::<DataSourceExec>()?;
    let config = data_source_exec
        .data_source()
        .downcast_ref::<FileScanConfig>()?;
    let source = config.file_source().downcast_ref::<VortexSource>()?;
    let predicate = source.pushed_predicate()?;
    let files: Vec<&PartitionedFile> = config
        .file_groups
        .iter()
        .flat_map(FileGroup::iter)
        .collect();
    if files.is_empty() {
        return None;
    }
    let proven: Vec<Arc<dyn PhysicalExpr>> = split_conjunction(predicate)
        .into_iter()
        .filter(|conjunct| {
            !is_volatile(conjunct)
                && !DynamicFilterTracking::classify(conjunct).contains_dynamic_filter()
        })
        .filter(|conjunct| {
            source
                .conjuncts_proven_by_listing(&files, std::slice::from_ref(conjunct))
                .into_iter()
                .all(|proven| proven == Some(true))
        })
        .map(Arc::clone)
        .collect();
    if proven.is_empty() {
        return None;
    }
    tracing::debug!(
        proven = proven.len(),
        files = files.len(),
        "Filter conjuncts every listed file proves true are taken out of the scan"
    );
    let mut updated = config.clone();
    updated.file_source = Arc::new(source.without_conjuncts(&proven));
    let updated_exec = data_source_exec.clone().with_data_source(Arc::new(updated));
    Some(Arc::new(updated_exec))
}

/// Whether `plan` holds any of `nodes` (the same node, not an equal one).
fn contains_any(plan: &Arc<dyn ExecutionPlan>, nodes: &[Arc<dyn ExecutionPlan>]) -> bool {
    if nodes.iter().any(|node| Arc::ptr_eq(node, plan)) {
        return true;
    }
    plan.children()
        .into_iter()
        .any(|child| contains_any(child, nodes))
}

/// `projection` over its input narrowed to the columns its expressions read,
/// with that narrowing pushed down as far as the input's operators take it (into
/// the file scan, where it is not blocked); `None` when it reads every input
/// column or the narrowing went nowhere.
fn narrowed(
    projection: &ProjectionExec,
    config: &ConfigOptions,
) -> Result<Option<Arc<dyn ExecutionPlan>>> {
    let input = projection.input();
    let input_schema = input.schema();
    let read: BTreeSet<usize> = projection
        .expr()
        .iter()
        .flat_map(|projected| collect_columns(&projected.expr))
        .map(|column| column.index())
        .collect();
    if read.len() >= input_schema.fields().len() {
        return Ok(None);
    }
    let columns: Vec<ProjectionExpr> = read
        .iter()
        .map(|&index| {
            let name = input_schema.field(index).name();
            ProjectionExpr::new(Arc::new(Column::new(name, index)), name.clone())
        })
        .collect();
    let narrow: Arc<dyn ExecutionPlan> =
        Arc::new(ProjectionExec::try_new(columns, Arc::clone(input))?);
    let pushed = ProjectionPushdown::new().optimize(Arc::clone(&narrow), config)?;
    let went_nowhere = pushed
        .downcast_ref::<ProjectionExec>()
        .is_some_and(|top| Arc::ptr_eq(top.input(), input));
    if went_nowhere || pushed.schema().fields() != narrow.schema().fields() {
        return Ok(None);
    }
    let position: HashMap<usize, usize> = read
        .iter()
        .enumerate()
        .map(|(position, &index)| (index, position))
        .collect();
    let mut remapped = Vec::with_capacity(projection.expr().len());
    for projected in projection.expr() {
        let expr = Arc::clone(&projected.expr)
            .transform_up(|expr| {
                let Some(column) = expr.downcast_ref::<Column>() else {
                    return Ok(Transformed::no(expr));
                };
                let Some(&at) = position.get(&column.index()) else {
                    return Ok(Transformed::no(expr));
                };
                Ok(Transformed::yes(
                    Arc::new(Column::new(column.name(), at)) as Arc<dyn PhysicalExpr>
                ))
            })
            .data()?;
        remapped.push(ProjectionExpr::new(expr, projected.alias.clone()));
    }
    // A projection that passes the narrowed input through unchanged would only
    // stand between the operators above and the scan.
    let identity = remapped.len() == pushed.schema().fields().len()
        && remapped.iter().enumerate().all(|(at, projected)| {
            projected
                .expr
                .downcast_ref::<Column>()
                .is_some_and(|column| column.index() == at)
        })
        && pushed.schema() == projection.schema();
    if identity {
        return Ok(Some(pushed));
    }
    let result = ProjectionExec::try_new_with_schema_metadata(
        remapped,
        pushed,
        projection.schema().as_ref(),
    )?;
    if result.schema().fields() != projection.schema().fields() {
        return Ok(None);
    }
    Ok(Some(Arc::new(result)))
}
