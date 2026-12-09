/*
Copyright 2026, Spice AI, Inc.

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

//! Plan-walking helpers shared by the UPDATE and DELETE planners.

use datafusion::error::{DataFusionError, Result as DFResult};
use datafusion::logical_expr::{Expr, LogicalPlan};

/// The row condition of a distributed `DELETE`/`UPDATE`, as predicate
/// expressions.
///
/// An empty result means the statement had no `WHERE` clause and so affects
/// every row — which is why no shape may fall through to "empty" by accident.
/// A restriction this walk does not read is not a narrower delete, it is the
/// whole table: `runtime_datafusion::dml_guard` documents how the same
/// conflation destroys data on the non-distributed path. So the shapes whose
/// condition this walk provably carries are named, and anything else is
/// refused rather than silently widened.
///
/// # Errors
///
/// [`DataFusionError::Plan`] when the input plan restricts rows in a way these
/// predicates cannot express.
pub fn extract_filters(plan: &LogicalPlan, table_name: &str) -> DFResult<Vec<Expr>> {
    match plan {
        LogicalPlan::Filter(filter) => Ok(vec![filter.predicate.clone()]),
        LogicalPlan::Projection(proj) => extract_filters(&proj.input, table_name),
        LogicalPlan::SubqueryAlias(alias) => extract_filters(&alias.input, table_name),
        // The one shape that legitimately affects every row: a statement with
        // no `WHERE`. A filter already pushed into the scan is still a
        // condition and has to be carried, not dropped.
        LogicalPlan::TableScan(scan) => Ok(scan.filters.clone()),
        _ => Err(DataFusionError::Plan(format!(
            "Failed to plan a distributed statement for table '{table_name}': the rows it affects are restricted in a way that cannot be carried to the table as a row condition, \
            so every row would be affected instead of the rows the condition selected. \
            Rewrite the statement so the rows are selected by a condition on the table's own columns. \
            See: https://spiceai.org/docs/reference/sql"
        ))),
    }
}

/// Extract `(column_name, value_expr)` assignment pairs from an UPDATE input
/// plan.
///
/// The UPDATE input is a `Projection` over a (possibly filtered) `TableScan`.
/// Each projection expression is either:
/// - `col AS col` — identity (unchanged column), skipped.
/// - `<expr> AS col` — SET assignment, included.
pub fn extract_update_assignments(
    plan: &LogicalPlan,
    table_name: &datafusion::common::TableReference,
) -> Vec<(String, Expr)> {
    let LogicalPlan::Projection(proj) = plan else {
        return Vec::new();
    };

    let mut assignments = Vec::new();
    for expr in &proj.expr {
        let Expr::Alias(alias) = expr else {
            continue;
        };
        let col_name = &alias.name;

        if let Expr::Column(col) = alias.expr.as_ref()
            && col.name == *col_name
            && col.relation.as_ref().is_none_or(|r| *r == *table_name)
        {
            continue;
        }

        assignments.push((col_name.clone(), alias.expr.as_ref().clone()));
    }
    assignments
}
