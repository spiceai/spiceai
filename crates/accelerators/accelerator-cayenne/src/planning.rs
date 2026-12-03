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

//! Cayenne planning factories and optimizer installation.

use cayenne::{
    CayenneCteMaterialization,
    logical_optimizer::{
        CayenneInListToRangeRewrite, CayennePropagateFilterAcrossEquiJoinKeys,
        CayennePushDownSemiJoin, CayenneReassociateCrossJoin,
    },
};
use datafusion::optimizer::OptimizerRule;
use std::sync::Arc;

pub(super) fn insert_cayenne_cte_materialization(
    rules: &mut Vec<Arc<dyn OptimizerRule + Send + Sync>>,
    is_engine_table: data_accelerator_api::TableProviderPredicate,
) {
    // Run first so the two inlined CTE copies are still identical, before
    // projection/filter pushdown specializes each reference.
    if !rules
        .iter()
        .any(|rule| rule.name() == "cayenne_cte_materialization")
    {
        rules.insert(
            0,
            Arc::new(
                CayenneCteMaterialization::new_with_table_provider_predicate(move |provider| {
                    is_engine_table(provider)
                }),
            ),
        );
    }
}

pub(super) fn insert_cayenne_filter_propagation_rule(
    rules: &mut Vec<Arc<dyn OptimizerRule + Send + Sync>>,
    is_engine_table: data_accelerator_api::TableProviderPredicate,
) {
    if !rules
        .iter()
        .any(|rule| rule.name() == "cayenne_propagate_filter_across_equi_join_keys")
    {
        let insert_at = rules
            .iter()
            .position(|rule| rule.name() == "decorrelate_predicate_subquery")
            .unwrap_or_else(|| {
                rules
                    .iter()
                    .position(|rule| rule.name() == "push_down_filter")
                    .unwrap_or(rules.len())
            });
        rules.insert(
            insert_at,
            Arc::new(
                CayennePropagateFilterAcrossEquiJoinKeys::new_with_table_provider_predicate(
                    move |provider| is_engine_table(provider),
                ),
            ),
        );
    }
}

pub(super) fn insert_cayenne_cross_join_reassociation_rule(
    rules: &mut Vec<Arc<dyn OptimizerRule + Send + Sync>>,
    is_engine_table: data_accelerator_api::TableProviderPredicate,
) {
    // Run after DataFusion has extracted join predicates from SQL `FROM`-order
    // cross joins, but before filter pushdown/physical planning consume the
    // left-deep tree shape.
    if !rules
        .iter()
        .any(|rule| rule.name() == "cayenne_reassociate_cross_join")
    {
        let insert_at = rules
            .iter()
            .position(|rule| rule.name() == "eliminate_cross_join")
            .map_or_else(
                || {
                    rules
                        .iter()
                        .position(|rule| rule.name() == "push_down_filter")
                        .unwrap_or(rules.len())
                },
                |position| position + 1,
            );
        rules.insert(
            insert_at,
            Arc::new(
                CayenneReassociateCrossJoin::new_with_table_provider_predicate(move |provider| {
                    is_engine_table(provider)
                }),
            ),
        );
    }
}

pub(super) fn insert_cayenne_inlist_to_range_rewrite(
    rules: &mut Vec<Arc<dyn OptimizerRule + Send + Sync>>,
    is_engine_table: data_accelerator_api::TableProviderPredicate,
) {
    // Run the IN-list → BETWEEN rewrite ahead of `simplify_expressions` so the
    // downstream simplifier can fold the resulting `Expr::Between` the same way
    // it folds a SQL-parsed BETWEEN.
    if !rules
        .iter()
        .any(|rule| rule.name() == "cayenne_inlist_to_range_rewrite")
    {
        let insert_at = rules
            .iter()
            .position(|rule| rule.name() == "simplify_expressions")
            .unwrap_or(rules.len());
        rules.insert(
            insert_at,
            Arc::new(
                CayenneInListToRangeRewrite::new_with_table_provider_predicate(move |provider| {
                    is_engine_table(provider)
                }),
            ),
        );
    }
}

pub(super) fn insert_cayenne_push_down_semi_join(
    rules: &mut Vec<Arc<dyn OptimizerRule + Send + Sync>>,
    is_engine_table: data_accelerator_api::TableProviderPredicate,
) {
    // Run after `decorrelate_predicate_subquery` has turned `col IN (subquery)`
    // into the `LeftSemi` join this rule pushes down, and before `push_down_filter`
    // consumes the rewritten tree.
    if !rules
        .iter()
        .any(|rule| rule.name() == "cayenne_push_down_semi_join")
    {
        let insert_at = rules
            .iter()
            .position(|rule| rule.name() == "decorrelate_predicate_subquery")
            .map_or_else(
                || {
                    rules
                        .iter()
                        .position(|rule| rule.name() == "push_down_filter")
                        .unwrap_or(rules.len())
                },
                |position| position + 1,
            );
        rules.insert(
            insert_at,
            Arc::new(CayennePushDownSemiJoin::new_with_table_provider_predicate(
                move |provider| is_engine_table(provider),
            )),
        );
    }
}

pub(super) struct CayennePhysicalCodec;

impl data_accelerator_api::EnginePhysicalCodec for CayennePhysicalCodec {
    fn encode(
        &self,
        node: &dyn datafusion::physical_plan::ExecutionPlan,
        buf: &mut Vec<u8>,
    ) -> datafusion::error::Result<bool> {
        use prost::Message;
        if !node.is::<cayenne::provider::CayenneAccelerationExec>() {
            return Ok(false);
        }
        runtime_proto::SpicePhysicalPlanNode {
            node: Some(
                runtime_proto::spice_physical_plan_node::Node::CayenneAcceleration(
                    runtime_proto::CayenneAccelerationExecNode {},
                ),
            ),
        }
        .encode(buf)
        .map_err(|e| datafusion::error::DataFusionError::External(Box::new(e)))?;
        Ok(true)
    }
    fn decode(
        &self,
        inputs: &[Arc<dyn datafusion::physical_plan::ExecutionPlan>],
    ) -> datafusion::error::Result<Arc<dyn datafusion::physical_plan::ExecutionPlan>> {
        let input = inputs.first().ok_or_else(|| {
            datafusion::error::DataFusionError::Internal(
                "a Cayenne acceleration scan in a distributed plan has no input".to_string(),
            )
        })?;
        Ok(Arc::new(cayenne::provider::CayenneAccelerationExec::new(
            Arc::clone(input),
        )))
    }
}
