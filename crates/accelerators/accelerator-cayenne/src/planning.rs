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

use arrow_schema::Schema;
use async_trait::async_trait;
use cayenne::provider::split_scan::{CayenneFilesScanExec, NamedFiles};
use cayenne::{
    CayenneCteMaterialization, CayenneTableProvider,
    json_shred::{
        CayenneJsonKeyRewrite, JsonKeyColumn, JsonKeyColumnScan, JsonKeyScanResolver,
        JsonKeyScanTable,
    },
    logical_optimizer::{
        CayenneInListToRangeRewrite, CayennePropagateFilterAcrossEquiJoinKeys,
        CayennePushDownSemiJoin, CayenneReassociateCrossJoin,
    },
};
use data_accelerator_api::{
    AccelerationRead, AccelerationReadLookup, EngineFilesScan, TableProviderPredicate,
};
use datafusion::catalog::{Session, TableProvider};
use datafusion::optimizer::OptimizerRule;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::proto::{ExecutionPlanDecodeCtx, ExecutionPlanEncodeCtx};
use datafusion::prelude::Expr;
use runtime_datafusion::execution_plan::schema_cast::SchemaCastScanExec;
use spice_table::{LayerWalk, find_concrete};
use std::sync::Arc;

/// `is_engine_table`, which also answers for a scan the JSON key rewrite
/// planned: that scan reads the table it wraps.
pub(super) fn seeing_through_json_key_scans(
    is_engine_table: TableProviderPredicate,
) -> TableProviderPredicate {
    Arc::new(move |provider: &dyn TableProvider| {
        match provider.downcast_ref::<JsonKeyScanTable>() {
            Some(rewritten) => is_engine_table(rewritten.inner().as_ref()),
            None => is_engine_table(provider),
        }
    })
}

pub(super) fn insert_cayenne_json_key_rewrite(
    rules: &mut Vec<Arc<dyn OptimizerRule + Send + Sync>>,
    acceleration_read: AccelerationReadLookup,
) {
    // Runs after leaf-expression extraction has moved each `json_get_*` call
    // over a column into a projection directly above its scan, and after
    // `optimize_projections` has pruned that scan to the columns it reads.
    if !rules
        .iter()
        .any(|rule| rule.name() == "cayenne_json_key_rewrite")
    {
        let insert_at = rules
            .iter()
            .position(|rule| rule.name() == "optimize_projections")
            .map_or(rules.len(), |position| position + 1);
        let resolver = json_key_scan_resolver(move |provider| {
            if let Some(table) =
                find_concrete::<CayenneTableProvider>(provider, LayerWalk::Passthrough)
            {
                return Some(Box::new(table) as Box<dyn JsonKeyColumnScan + '_>);
            }
            acceleration_read(provider).map(|accelerated| {
                Box::new(AcceleratedJsonKeyScan { accelerated }) as Box<dyn JsonKeyColumnScan + '_>
            })
        });
        rules.insert(
            insert_at,
            Arc::new(CayenneJsonKeyRewrite::new_with_resolver(resolver)),
        );
    }
}

/// `resolve` as a [`JsonKeyScanResolver`]; the bound gives the closure the
/// signature the resolver needs.
fn json_key_scan_resolver<F>(resolve: F) -> JsonKeyScanResolver
where
    F: for<'a> Fn(&'a dyn TableProvider) -> Option<Box<dyn JsonKeyColumnScan + 'a>>
        + Send
        + Sync
        + 'static,
{
    Arc::new(resolve)
}

/// The key columns of the Cayenne table an accelerated table reads in its
/// place, cast to the accelerated table's scan schema as its own scans are.
/// While a scan of it may read or fall back to the source, it serves none, and
/// the rewrite computes them from the JSON columns instead.
struct AcceleratedJsonKeyScan<'a> {
    accelerated: &'a dyn AccelerationRead,
}

impl AcceleratedJsonKeyScan<'_> {
    /// The Cayenne table a scan planned now reads in the accelerated table's
    /// place, through layers that change no row, column or type.
    fn table(&self) -> Option<&CayenneTableProvider> {
        let acceleration = self.accelerated.acceleration_read_in_place()?;
        find_concrete::<CayenneTableProvider>(acceleration.as_ref(), LayerWalk::Passthrough)
    }
}

#[async_trait]
impl JsonKeyColumnScan for AcceleratedJsonKeyScan<'_> {
    fn serves_json_keys(&self) -> bool {
        self.table().is_some()
    }

    fn stores_dictionary(&self, key: &JsonKeyColumn) -> bool {
        self.table()
            .is_some_and(|table| table.stores_dictionary(key))
    }

    async fn scan_with_json_keys(
        &self,
        state: &dyn Session,
        projection: &[usize],
        keys: &[JsonKeyColumn],
        filters: &[Expr],
        limit: Option<usize>,
    ) -> datafusion::common::Result<Option<Arc<dyn ExecutionPlan>>> {
        let Some(table) = self.table() else {
            return Ok(None);
        };
        let Some(plan) = table
            .scan_with_json_keys(state, projection, keys, filters, limit)
            .await?
        else {
            return Ok(None);
        };
        // Aligned to the accelerated table's schema as its own scan is, with the
        // key columns carried after the table columns.
        let scanned = self.accelerated.scan_output_schema(projection);
        let mut fields: Vec<_> = scanned.fields().iter().cloned().collect();
        fields.extend(keys.iter().map(JsonKeyColumn::field));
        Ok(Some(Arc::new(SchemaCastScanExec::new(
            plan,
            Arc::new(Schema::new_with_metadata(
                fields,
                scanned.metadata().clone(),
            )),
        ))))
    }
}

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
    fn encode_files_scan(
        &self,
        node: &dyn ExecutionPlan,
        ctx: &ExecutionPlanEncodeCtx<'_>,
    ) -> datafusion::error::Result<Option<EngineFilesScan>> {
        let Some(scan) = node.downcast_ref::<CayenneFilesScanExec>() else {
            return Ok(None);
        };
        let NamedFiles {
            files,
            predicate,
            cached,
        } = scan.encode(ctx)?;
        Ok(Some(EngineFilesScan {
            table: scan.table().name.to_string(),
            table_id: scan.table().id.to_string(),
            files,
            predicate,
            cached,
        }))
    }
    fn decode_files_scan(
        &self,
        table: &dyn TableProvider,
        scan: EngineFilesScan,
        ctx: &ExecutionPlanDecodeCtx<'_>,
    ) -> datafusion::error::Result<Arc<dyn ExecutionPlan>> {
        let Some(provider) =
            find_concrete::<cayenne::CayenneTableProvider>(table, LayerWalk::Write)
        else {
            return Err(datafusion::error::DataFusionError::Execution(format!(
                "Failed to read part of dataset '{}' for another instance: the dataset is not accelerated by Cayenne here. Use the same Spicepod on every instance.",
                scan.table
            )));
        };
        provider.read_named_files(
            cayenne::provider::SharedTable {
                name: Arc::from(scan.table),
                id: Arc::from(scan.table_id),
            },
            &NamedFiles {
                files: scan.files,
                predicate: scan.predicate,
                cached: scan.cached,
            },
            ctx,
        )
    }
}
