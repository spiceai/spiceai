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

//! Leaves out the clauses of a call that ask for what the call does without
//! them, before its SQL is written for a source.
//!
//! The unparser writes `sum(v ORDER BY id)` and `lag(v) RESPECT NULLS` as they
//! are. `MySQL` has no `ORDER BY` inside `sum`, and `PostgreSQL` 17 has no
//! `RESPECT NULLS`, so each would refuse a query it can answer.

use datafusion::{
    common::{
        Result,
        tree_node::{Transformed, TreeNode},
    },
    logical_expr::{Expr, LogicalPlan, expr::NullTreatment, expr_rewriter::NamePreserver},
    optimizer::{ApplyOrder, OptimizerConfig, OptimizerRule},
};
use runtime_udfs_api::order_by_cannot_change_aggregate;

/// Drops an aggregate's `ORDER BY` when it cannot change the aggregate's value,
/// and `RESPECT NULLS`, the default, from any call. Output names are kept.
#[derive(Default, Debug)]
pub struct DefaultCallClauses;

impl OptimizerRule for DefaultCallClauses {
    fn name(&self) -> &'static str {
        "federation_default_call_clauses"
    }

    fn apply_order(&self) -> Option<ApplyOrder> {
        Some(ApplyOrder::TopDown)
    }

    fn rewrite(
        &self,
        plan: LogicalPlan,
        _config: &dyn OptimizerConfig,
    ) -> Result<Transformed<LogicalPlan>> {
        if !matches!(plan, LogicalPlan::Aggregate(_) | LogicalPlan::Window(_)) {
            return Ok(Transformed::no(plan));
        }
        let names = NamePreserver::new_for_projection();
        plan.map_expressions(|expr| {
            let name = names.save(&expr);
            Ok(expr
                .transform_down(|expr| Ok(without_default_clauses(expr)))?
                .update_data(|expr| name.restore(expr)))
        })
    }
}

fn without_default_clauses(expr: Expr) -> Transformed<Expr> {
    match expr {
        Expr::AggregateFunction(mut call) => {
            let order_by =
                !call.params.order_by.is_empty() && order_by_cannot_change_aggregate(&call.func);
            if order_by {
                call.params.order_by.clear();
            }
            let nulls = drop_respect_nulls(&mut call.params.null_treatment);
            Transformed::new_transformed(Expr::AggregateFunction(call), order_by || nulls)
        }
        Expr::WindowFunction(mut call) => {
            let nulls = drop_respect_nulls(&mut call.params.null_treatment);
            Transformed::new_transformed(Expr::WindowFunction(call), nulls)
        }
        expr => Transformed::no(expr),
    }
}

/// Whether there was a `RESPECT NULLS` to drop.
fn drop_respect_nulls(treatment: &mut Option<NullTreatment>) -> bool {
    treatment
        .take_if(|treatment| matches!(treatment, NullTreatment::RespectNulls))
        .is_some()
}
