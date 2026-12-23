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

//! Tells a file scan which Top-K reads it.
//!
//! A Top-K keeps its best `fetch` rows and pushes the worst of them down as a
//! threshold. Reading the files that hold the best rows first makes that
//! threshold tight early, and reading its current value inside an open file
//! makes the rest of that file cheap too ([`VortexSource::with_topk_order`]).
//! Both only change which rows reach the sort, never which rows it returns.

use std::sync::Arc;

use arrow::compute::SortOptions;
use arrow_schema::DataType;
use datafusion::physical_plan::coop::CooperativeExec;
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::repartition::RepartitionExec;
use datafusion::physical_plan::sorts::sort::SortExec;
use datafusion::physical_plan::{
    ChildrenPropertiesMode, ExecutionPlan, Partitioning, ReplaceChildrenOptions,
};
use datafusion_common::Result;
use datafusion_common::config::ConfigOptions;
use datafusion_datasource::file::FileSource;
use datafusion_datasource::file_groups::FileGroup;
use datafusion_datasource::file_scan_config::FileScanConfig;
use datafusion_datasource::source::DataSourceExec;
use datafusion_physical_expr::expressions::Column;
use datafusion_physical_expr::projection::ProjectionExprs;
use datafusion_physical_expr::{LexOrdering, split_conjunction};
use runtime_datafusion::execution_plan::schema_cast::SchemaCastScanExec;
use vortex_datafusion::VortexSource;

use super::CayenneAccelerationExec;

pub(super) type Plan = Arc<dyn ExecutionPlan>;

/// A chain of operators that pass every row of one Cayenne file scan through
/// unchanged, and the file column each output column is.
pub(super) struct FileScan<'a> {
    /// The operators above the scan, outermost first.
    layers: Vec<&'a Plan>,
    pub(super) config: &'a FileScanConfig,
    pub(super) source: &'a VortexSource,
    /// For each output column, its index in the file schema.
    pub(super) columns: Vec<usize>,
}

/// `projection` over `columns`, or `None` where it computes an expression.
pub(super) fn project(columns: &[usize], projection: &ProjectionExprs) -> Option<Vec<usize>> {
    projection
        .iter()
        .map(|item| {
            columns
                .get(item.expr.downcast_ref::<Column>()?.index())
                .copied()
        })
        .collect()
}

impl<'a> FileScan<'a> {
    /// `None` unless every row beneath `plan` comes from one file scan: a union
    /// with rows held in memory, a residual filter or a key deletion ends the
    /// search, as does an output column that is not a stored column.
    pub(super) fn find(mut plan: &'a Plan) -> Option<Self> {
        let mut layers: Vec<&Plan> = Vec::new();
        let mut in_cayenne = false;
        let scan = loop {
            if let Some(scan) = plan.downcast_ref::<DataSourceExec>() {
                break scan;
            }
            if plan.is::<CayenneAccelerationExec>() {
                in_cayenne = true;
            } else if let Some(exchange) = plan.downcast_ref::<RepartitionExec>() {
                if !matches!(exchange.partitioning(), Partitioning::RoundRobinBatch(_))
                    || exchange.preserve_order()
                {
                    return None;
                }
            } else if !plan.is::<ProjectionExec>()
                && !plan.is::<SchemaCastScanExec>()
                && !plan.is::<CooperativeExec>()
            {
                return None;
            }
            layers.push(plan);
            plan = match plan.children().as_slice() {
                [child] => *child,
                _ => return None,
            };
        };
        let (config, source) = scan.downcast_to_file_source::<VortexSource>()?;
        if !in_cayenne || config.limit.is_some() || config.output_partitioning.is_some() {
            return None;
        }
        let stored = (0..config.file_schema().fields().len()).collect::<Vec<_>>();
        let mut columns = project(&stored, source.projection()?)?;
        for layer in layers.iter().rev() {
            if let Some(projection) = layer.downcast_ref::<ProjectionExec>() {
                columns = project(&columns, projection.projection_expr())?;
            } else if let Some(cast) = layer.downcast_ref::<SchemaCastScanExec>() {
                columns = (0..cast.schema().fields().len())
                    .map(|i| columns.get(cast.input_column(i)?).copied())
                    .collect::<Option<Vec<_>>>()?;
            }
        }
        Some(Self {
            layers,
            config,
            source,
            columns,
        })
    }

    /// The same chain over `config`.
    fn over(&self, config: FileScanConfig) -> Result<Plan> {
        let mut plan: Plan = DataSourceExec::from_data_source(config);
        for layer in self.layers.iter().rev() {
            plan = with_child(layer, plan)?;
        }
        Ok(plan)
    }
}

pub(super) fn with_child(plan: &Plan, child: Plan) -> Result<Plan> {
    Arc::clone(plan).replace_children(
        vec![child],
        ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
    )
}

/// `order` over the file's columns, or `None` where a key is computed.
pub(super) fn file_order(
    scan: &FileScan<'_>,
    order: &LexOrdering,
) -> Option<Vec<(usize, SortOptions)>> {
    order
        .iter()
        .map(|key| {
            let index = key.expr.downcast_ref::<Column>()?.index();
            Some((*scan.columns.get(index)?, key.options))
        })
        .collect()
}

/// Whether a comparison pushed into the scan orders values of `ty` exactly as
/// the sort does. Floats do not qualify: a comparison may equate `-0.0` with
/// `0.0` and leaves NaN unordered, where the sort follows a total order.
fn compares_as_it_sorts(ty: &DataType) -> bool {
    ty.is_integer()
        || matches!(
            ty,
            DataType::Boolean
                | DataType::Timestamp(..)
                | DataType::Date32
                | DataType::Date64
                | DataType::Time32(_)
                | DataType::Time64(_)
                | DataType::Utf8
                | DataType::Utf8View
                | DataType::LargeUtf8
                | DataType::Binary
                | DataType::BinaryView
                | DataType::LargeBinary
        )
}

/// Whether every key of `order` compares as it sorts, so that a threshold on
/// them can be applied in the scan.
pub(super) fn is_total_order(scan: &FileScan<'_>, order: &[(usize, SortOptions)]) -> bool {
    let fields = scan.config.file_schema().fields();
    order.iter().all(|&(column, _)| {
        fields
            .get(column)
            .is_some_and(|field| compares_as_it_sorts(field.data_type()))
    })
}

/// The identity of `sort`'s threshold, if `scan` filters on it.
pub(super) fn threshold_in_scan(sort: &SortExec, scan: &FileScan<'_>) -> Option<u64> {
    let id = sort
        .dynamic_expressions_produced()
        .first()?
        .expression_id()?;
    let filter = scan.source.filter()?;
    split_conjunction(&filter)
        .into_iter()
        .any(|conjunct| conjunct.expression_id() == Some(id))
        .then_some(id)
}

/// `scan`'s configuration with the scan told of the Top-K above it.
pub(super) fn ordered_config(
    scan: &FileScan<'_>,
    source: VortexSource,
    options: &ConfigOptions,
) -> FileScanConfig {
    let mut config = scan.config.clone();
    // Partitions that share one queue of files order it when they start
    // (`FileSource::reorder_files`). Without the queue each reads its own group.
    if !options.execution.enable_file_stream_work_stealing && !config.preserves_file_order() {
        for group in &mut config.file_groups {
            if group.len() > 1 {
                let old = std::mem::take(group);
                let statistics = old.file_statistics(None).cloned();
                let files = FileGroup::new(source.reorder_files(old.into_inner()));
                *group = match statistics {
                    Some(statistics) => files.with_statistics(Arc::new(statistics)),
                    None => files,
                };
            }
        }
    }
    config.file_source = Arc::new(source);
    config
}

/// If `plan` is a Top-K directly over a Cayenne file scan, the same Top-K over
/// a scan that knows its order and threshold.
pub(crate) fn optimize(plan: &Plan, options: &ConfigOptions) -> Result<Option<Plan>> {
    let Some(sort) = plan.downcast_ref::<SortExec>() else {
        return Ok(None);
    };
    if sort.fetch().is_none_or(|fetch| fetch == 0) {
        return Ok(None);
    }
    let Some(scan) = FileScan::find(sort.input()) else {
        return Ok(None);
    };
    let Some(order) = file_order(&scan, sort.expr()) else {
        return Ok(None);
    };
    let Some(&(column, direction)) = order.first() else {
        return Ok(None);
    };
    let threshold = threshold_in_scan(sort, &scan).filter(|_| is_total_order(&scan, &order));
    // One file has no order to choose, so only a threshold could help it.
    let files = scan
        .config
        .file_groups
        .iter()
        .map(FileGroup::len)
        .sum::<usize>();
    if files == 0 || (files == 1 && threshold.is_none()) {
        return Ok(None);
    }
    let source = scan
        .source
        .clone()
        .with_topk_order(column, direction, threshold);
    let config = ordered_config(&scan, source, options);
    Ok(Some(with_child(plan, scan.over(config)?)?))
}
