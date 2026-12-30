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

//! `WITH ... AS MATERIALIZED` in a query that runs as a distributed job.
//!
//! The readers of a materialized CTE share a buffer in memory, and the stages of a
//! distributed job run in different processes.

use std::sync::Arc;

use datafusion::common::tree_node::Transformed;
use datafusion::error::Result as DataFusionResult;
use datafusion::logical_expr::utils::is_volatile_over;
use datafusion::logical_expr::{Expr, LogicalPlan, MaterializedCtePlan, Subquery};

use super::{Error, Result, find_datafusion_root};

/// Puts the body of each materialized CTE where the query reads it.
///
/// Each reader then computes the body itself, as for a CTE without `MATERIALIZED`. A volatile
/// function would give each reader other rows, so a CTE that calls one is refused. Rows that
/// depend on arrival order, such as those of a `LIMIT` without `ORDER BY`, can still differ.
pub(super) fn inline_materialized_ctes(plan: LogicalPlan) -> Result<LogicalPlan> {
    let mut volatile = None;
    let inlined = plan
        // Up, so that a CTE declared inside another one is already gone.
        .transform_up_with_subqueries(|node| {
            let LogicalPlan::MaterializedCte(MaterializedCtePlan::Cte(cte)) = node else {
                return Ok(Transformed::no(node));
            };
            if is_volatile(&cte.cte)? {
                volatile.get_or_insert_with(|| cte.name.clone());
            }
            Arc::unwrap_or_clone(cte.continuation)
                .transform_up_with_subqueries(|node| {
                    Ok(match node {
                        LogicalPlan::MaterializedCte(MaterializedCtePlan::Scan(scan))
                            if scan.id == cte.id =>
                        {
                            Transformed::yes(cte.cte.as_ref().clone())
                        }
                        node => Transformed::no(node),
                    })
                })
                .map(|continuation| Transformed::yes(continuation.data))
        })
        .map_err(|e| Error::UnableToExecuteQuery {
            source: find_datafusion_root(e),
        })?;
    match volatile {
        Some(name) => Err(Error::VolatileCteNotSupportedInDistributedQuery { name }),
        None => Ok(inlined.data),
    }
}

/// Whether `plan` calls a volatile function or table function, also in a subquery.
fn is_volatile(plan: &Arc<LogicalPlan>) -> DataFusionResult<bool> {
    let subquery = Expr::ScalarSubquery(Subquery {
        subquery: Arc::clone(plan),
        outer_ref_columns: vec![],
        spans: datafusion::common::Spans::new(),
    });
    is_volatile_over(&subquery, &[])
}
