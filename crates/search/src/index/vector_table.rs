/*
Copyright 2024-2025 The Spice.ai OSS Authors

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

use spice_table::{LayerWalk, SpiceTable, TableLayer};
use std::{
    collections::{HashMap, HashSet},
    sync::Arc,
};

use arrow::datatypes::SchemaRef;
use arrow_schema::{FieldRef, Fields, Schema};
use async_trait::async_trait;

use datafusion::{
    catalog::Session,
    common::TableReference,
    common::{Column, JoinType},
    datasource::{DefaultTableSource, TableProvider},
    error::{DataFusionError, Result as DataFusionResult},
    execution::SessionState,
    logical_expr::{Expr, LogicalPlan},
    physical_plan::ExecutionPlan,
};
use datafusion_expr::{LogicalPlanBuilder, ident};

use datafusion_optimizer_rules::physical_plan::EmptyHashJoinExecPhysicalOptimization;
use itertools::Itertools;
use util::session_state::builder_from_existing;

use crate::index::VectorIndex;
use datafusion::catalog::{ScanArgs, ScanResult};

/// A [`TableProvider`] that adds one or more embedding columns to an underlying
/// [`TableProvider`] — one listing plan per vector index, joined into the same
/// scan rather than each index wrapping its own nested [`VectorScanTableProvider`]
/// layer.
///
/// Every index on one [`VectorScanTableProvider`] is assumed to share the same
/// primary key: [`Self::try_new`] takes it from the first index and rejects
/// construction if another index disagrees, so this never silently joins on the
/// wrong key for an index whose own key happened to differ.
#[derive(Debug, Clone)]
pub struct VectorScanTableProvider {
    pub table_provider: Arc<dyn TableProvider>,
    pub primary_key: Vec<String>,
    pub index_list_plans: Vec<Arc<LogicalPlan>>,
}

impl VectorScanTableProvider {
    /// The schema this layer presents over `base`: that table's, with the vector
    /// index's own columns merged in.
    ///
    /// Takes the table rather than reading `self.table_provider` because a
    /// rebuild can replace what this layer sits over (metadata enrichment is
    /// pushed to the base), and a schema computed from the stale field would drop
    /// whatever the rebuild added.
    #[must_use]
    pub fn schema_over(&self, base: &Arc<dyn TableProvider>) -> SchemaRef {
        let mut fields_map = base
            .schema()
            .fields()
            .iter()
            .map(|f| (f.name().clone(), Arc::clone(f)))
            .collect::<HashMap<String, FieldRef>>();

        // Only add if key not in base table (we chose base table over index columns in `scan` afterall).
        for plan in &self.index_list_plans {
            for f in plan.schema().fields() {
                if !fields_map.contains_key(f.name()) {
                    // Any field only present in a vector index must be nullable since row may be in `self.table_provider` before that index.
                    fields_map.insert(
                        f.name().clone(),
                        Arc::new(Arc::unwrap_or_clone(Arc::clone(f)).with_nullable(true)),
                    );
                }
            }
        }

        let mut fields = fields_map.values().cloned().collect::<Vec<_>>();
        fields.sort_unstable();
        // Carry the base's schema-level metadata: spicepod table metadata is
        // enriched onto the table beneath this layer, so building a bare schema
        // here drops it from everything that reads the dataset's schema.
        Arc::new(Schema::new_with_metadata(
            fields,
            base.schema().metadata().clone(),
        ))
    }

    /// Presents this layer over the table it augments.
    #[must_use]
    pub fn into_table(self: Arc<Self>) -> Arc<SpiceTable> {
        let below = Arc::clone(&self.table_provider);
        SpiceTable::over(self, below)
    }

    /// Builds a layer over `table_provider` joining in every index in `indexes`.
    /// Callers with a single index pass a one-element slice — `std::slice::from_ref`
    /// works for an owned `Arc<dyn VectorIndex>` already in hand.
    ///
    /// # Errors
    ///
    /// Returns a plan error if `indexes` is non-empty and some index's primary key
    /// disagrees with the first index's — every index on one dataset is assumed to
    /// share a single join key, so a mismatch here would otherwise silently join a
    /// later index on the wrong columns.
    pub fn try_new(
        table_provider: Arc<dyn TableProvider>,
        indexes: &[Arc<dyn VectorIndex>],
    ) -> Result<Self, DataFusionError> {
        let primary_key: Vec<String> = indexes.first().map_or_else(Vec::new, |index| {
            index
                .primary_fields()
                .iter()
                .map(|f| f.name().clone())
                .collect()
        });
        let primary_key_set: HashSet<&String> = primary_key.iter().collect();

        for index in indexes {
            let other: Vec<String> = index
                .primary_fields()
                .iter()
                .map(|f| f.name().clone())
                .collect();
            if other.iter().collect::<HashSet<&String>>() != primary_key_set {
                return Err(DataFusionError::Plan(format!(
                    "Every vector index joined onto one VectorScanTableProvider must share the \
                     same primary key; expected {primary_key:?} but the index over column \
                     '{}' has primary key {other:?}.",
                    index.search_column(),
                )));
            }
        }

        let index_list_plans = indexes
            .iter()
            .map(|index| Ok(Arc::new(index.list_table_provider()?)))
            .collect::<Result<Vec<_>, DataFusionError>>()?;

        Ok(Self {
            table_provider,
            primary_key,
            index_list_plans,
        })
    }

    fn schema_is_sufficient(
        schema: &Fields,
        projection: &HashSet<String>,
        filters: &[Expr],
    ) -> bool {
        if !projection.is_subset(
            &schema
                .iter()
                .map(|f| f.name().clone())
                .collect::<HashSet<String>>(),
        ) {
            // schema does not have all columns.
            return false;
        }
        // Ensure filters do not reference column not in the schema
        columns_missing_from(filters, schema).is_empty()
    }

    fn apply_proj_and_filter(
        input: LogicalPlanBuilder,
        projection: &HashSet<String>,
        filters: &[Expr],
    ) -> Result<LogicalPlanBuilder, DataFusionError> {
        let filtered = if let Some(filter) = filters.iter().cloned().reduce(Expr::and) {
            input.filter(filter)?
        } else {
            input
        };

        filtered.project(projection.iter().sorted_unstable().cloned().map(ident))
    }

    fn columns_projected(
        &self,
        base: &Arc<dyn TableProvider>,
        projection: Option<&Vec<usize>>,
    ) -> Result<HashSet<String>, DataFusionError> {
        let source_schema = match projection {
            None => self.schema_over(base),
            Some(indices) => {
                let projected = self
                    .schema_over(base)
                    .project(indices)
                    .map_err(|e| DataFusionError::ArrowError(Box::new(e), None))?;
                Arc::new(projected)
            }
        };
        let columns_requested: HashSet<String> = source_schema
            .fields()
            .iter()
            .map(|f| f.name().clone())
            .collect();

        Ok(columns_requested)
    }

    /// For every column across all indexes that isn't already on `base`, the single
    /// index that supplies it — the first index (in list order) whose schema
    /// contributes that name, matching the precedence [`Self::schema_over`] merges
    /// by. A later index sharing the same column name (e.g. a fixed metadata field
    /// name shared by every chunked embedding column, such as
    /// `chunking::CHUNKED_INDEX_FULL_SEARCH_FIELD`) is not also asked to supply it —
    /// each shared name is projected and joined in from exactly one place, so the
    /// plan never ends up with two columns under the same unqualified name.
    fn column_owners(&self, base: &Arc<dyn TableProvider>) -> HashMap<String, usize> {
        let table_schema = base.schema();
        let mut owners = HashMap::new();
        for (i, plan) in self.index_list_plans.iter().enumerate() {
            for f in plan.schema().fields() {
                if table_schema.column_with_name(f.name()).is_none() {
                    owners.entry(f.name().clone()).or_insert(i);
                }
            }
        }
        owners
    }

    /// Every column the index at `index_position` (whose listing plan is `plan`)
    /// supplies to the join: the shared [`Self::primary_key`] (needed for the join
    /// predicate regardless of ownership), plus the non-base columns it is the
    /// assigned owner of per [`Self::column_owners`].
    fn columns_needed_from_index(
        &self,
        plan: &Arc<LogicalPlan>,
        index_position: usize,
        owners: &HashMap<String, usize>,
        base: &Arc<dyn TableProvider>,
    ) -> Vec<Expr> {
        let table_schema = base.schema();
        plan.schema()
            .columns()
            .into_iter()
            .filter(|c| {
                self.primary_key.contains(&c.name)
                    || (table_schema.column_with_name(&c.name).is_none()
                        && owners.get(&c.name).copied() == Some(index_position))
            })
            .map(Expr::Column)
            .collect()
    }

    /// Whether a query needing `columns_requested` (with `filters`) requires a join
    /// against the index at `index_position` specifically — i.e. whether any column
    /// only it owns (per [`Self::column_owners`]) is projected or filtered on. An
    /// index whose owned columns are never referenced is skipped rather than joined
    /// unconditionally, so a dataset with several embedding columns pays for only the
    /// joins a given query actually needs.
    fn index_is_needed(
        index_position: usize,
        owners: &HashMap<String, usize>,
        columns_requested: &HashSet<String>,
        filters: &[Expr],
    ) -> bool {
        let owns = |name: &str| owners.get(name).copied() == Some(index_position);
        if columns_requested.iter().any(|c| owns(c)) {
            return true;
        }
        filters
            .iter()
            .any(|f| f.column_refs().iter().any(|col| owns(col.name.as_str())))
    }
}

// Return the unqualified names of columns missing from those referenced by in `expr`.
fn columns_missing_from(expr: &[Expr], schema: &Fields) -> Vec<String> {
    let schema_cols = schema
        .iter()
        .map(|f| f.name().clone())
        .collect::<HashSet<_>>();

    expr.iter()
        .flat_map(|e| {
            let filter_cols = e
                .column_refs()
                .iter()
                .map(|c| c.name().to_string())
                .collect::<HashSet<_>>();
            filter_cols
                .difference(&schema_cols)
                .cloned()
                .collect::<Vec<_>>()
        })
        .collect::<Vec<_>>()
}

impl VectorScanTableProvider {
    /// Builds the plan for a scan of this layer.
    ///
    /// Reached only through this type's `TableLayer::scan_with_args`, which is
    /// the single scan entry point a layer exposes.
    async fn scan_plan(
        &self,
        below: &Arc<dyn TableProvider>,
        state: &dyn Session,
        projection: Option<&Vec<usize>>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> DataFusionResult<Arc<dyn ExecutionPlan>> {
        let columns_requested = self.columns_projected(below, projection)?;

        if Self::schema_is_sufficient(below.schema().fields(), &columns_requested, filters) {
            let mut builder = Self::apply_proj_and_filter(
                LogicalPlanBuilder::scan(
                    "base_table",
                    Arc::new(DefaultTableSource::new(Arc::clone(below))),
                    None,
                )?,
                &columns_requested,
                filters,
            )?;

            // The caller's TableScan may carry a `fetch` that was just pushed down by
            // DataFusion's LimitPushdown. The schema-sufficient branch builds a fresh
            // inner LogicalPlan against the base table, so we must re-apply the limit
            // here — otherwise the inner plan's TableScan keeps `fetch=None` and the
            // underlying provider scans the whole table.
            if limit.is_some() {
                builder = builder.limit(0, limit)?;
            }

            let lp = builder.build()?;

            return state.create_physical_plan(&lp).await;
        }

        // Reenable once we can distinguish between query and indexing `.scan()`.
        // See `<https://github.com/spiceai/spiceai/issues/7404>`
        // if let [plan] = self.index_list_plans.as_slice()
        //     && Self::schema_is_sufficient(
        //         plan.schema().fields(),
        //         &columns_requested,
        //         filters,
        //     )
        // {
        //     let lp = Self::apply_proj_and_filter(
        //         LogicalPlanBuilder::new_from_arc(Arc::clone(plan)),
        //         &columns_requested,
        //         filters,
        //     )?
        //     .build()?;

        //     return state.create_physical_plan(&lp).await;
        // }

        // Join in only the indexes this query actually needs, on primary keys, prefer to use
        // columns from base table, push down filters where we can.
        let owners = self.column_owners(below);
        let needed_indexes: Vec<(usize, &Arc<LogicalPlan>)> = self
            .index_list_plans
            .iter()
            .enumerate()
            .filter(|(index_position, _)| {
                Self::index_is_needed(*index_position, &owners, &columns_requested, filters)
            })
            .collect();

        let mut join = LogicalPlanBuilder::scan(
            "base_table",
            Arc::new(DefaultTableSource::new(Arc::clone(below))),
            None,
        )?;

        // Columns resolvable in the join built so far — starts at the base table's own
        // columns and gains each index's columns once that index has actually been
        // joined in. A filter naming a column only a *later* index supplies cannot be
        // embedded in an *earlier* index's join: that join's schema doesn't have it yet.
        let mut available_columns: HashSet<String> = below
            .schema()
            .fields()
            .iter()
            .map(|f| f.name().clone())
            .collect();

        for (loop_position, (index_position, plan)) in needed_indexes.into_iter().enumerate() {
            // Match the single-index alias exactly (`vector_index`, unsuffixed) so a dataset
            // with one index keeps producing the same plan it always has; only a second and
            // later index needs a distinguishing suffix.
            let alias = if loop_position == 0 {
                "vector_index".to_string()
            } else {
                format!("vector_index_{loop_position}")
            };

            let this_index_projection =
                self.columns_needed_from_index(plan, index_position, &owners, below);
            let this_index_columns: HashSet<String> = this_index_projection
                .iter()
                .filter_map(|e| match e {
                    Expr::Column(c) => Some(c.name.clone()),
                    _ => None,
                })
                .collect();

            join = join.join(
                LogicalPlanBuilder::new_from_arc(Arc::clone(plan))
                    .project(this_index_projection)?
                    .alias(alias.clone())?
                    .build()?,
                JoinType::Left,
                self.primary_key
                    .iter()
                    .map(|pk| (Column::from_name(pk.clone()), Column::from_name(pk.clone())))
                    .collect(),
                // If the filter affects any primary key column, we must apply after we have removed the duplicate primary key columns.
                // Only push a filter into this join if every column it references is already
                // resolvable here (the base table, an index joined earlier, or this index's
                // own columns) — the unconditional filter after all joins below still applies
                // it, so a filter that isn't embeddable yet is simply deferred, not dropped.
                filters
                    .iter()
                    .filter(|f| {
                        let refs = f.column_refs();
                        refs.iter().any(|col| !self.primary_key.contains(&col.name))
                            && refs.iter().all(|col| {
                                available_columns.contains(col.name.as_str())
                                    || this_index_columns.contains(&col.name)
                            })
                    })
                    .cloned()
                    .reduce(Expr::and),
            )?;

            let join_schema = Arc::clone(join.schema());
            join = join.project(
                // DataFusion will not deduplicate the `Join::on` keys. For simplicity with non-join
                // case, we will remove duplicate primary key columns from the right table.
                join_schema
                    .iter()
                    .filter(|(tbl, f)| {
                        !(self.primary_key.contains(f.name())
                            && tbl.is_some_and(|t| *t == TableReference::parse_str(&alias)))
                    })
                    .map(|(tbl, field_ref)| match tbl {
                        Some(table_ref) => Column::new(Some(table_ref.clone()), field_ref.name()),
                        None => Column::new(None::<TableReference>, field_ref.name()),
                    }),
            )?;

            available_columns.extend(this_index_columns);
        }

        if let Some(filter) = filters.iter().cloned().reduce(Expr::and) {
            join = join.filter(filter)?;
        }

        join = join
            .project(columns_requested.into_iter().sorted_unstable().map(ident))?
            .limit(0, limit)?;

        match with_join_optimization(state) {
            Some(state) => state.create_physical_plan(&join.build()?).await,
            None => state.create_physical_plan(&join.build()?).await,
        }
    }
}

#[async_trait]
impl TableLayer for VectorScanTableProvider {
    /// Merges vector-index columns into the schema, so a walk whose query must
    /// not see them stops here: CDC detection looks *for* this layer, and a
    /// source bootstrap `SELECT` must never reference a synthetic column. Reads
    /// and source peeling see past it — the columns it adds are the point of a
    /// read, and the source walk exists to get beneath them.
    fn route<'a>(
        &'a self,
        walk: LayerWalk,
        below: &'a Arc<dyn TableProvider>,
    ) -> Option<&'a Arc<dyn TableProvider>> {
        // Exhaustive on purpose: a wildcard would answer a future walk kind
        // for this layer without anyone deciding what it should say.
        match walk {
            LayerWalk::Read | LayerWalk::Source | LayerWalk::Index => Some(below),
            // The vector-index columns it merges in are not in the table
            // beneath, so that table cannot stand in for this one.
            LayerWalk::CdcDetection
            | LayerWalk::Write
            | LayerWalk::RetentionDelete
            | LayerWalk::Passthrough => None,
        }
    }

    fn schema(&self, below: &Arc<dyn TableProvider>) -> SchemaRef {
        self.schema_over(below)
    }

    async fn scan_with_args<'a>(
        &self,
        below: &Arc<dyn TableProvider>,
        state: &dyn Session,
        args: ScanArgs<'a>,
    ) -> DataFusionResult<ScanResult> {
        let projection = args.projection().map(<[usize]>::to_vec);
        let plan = self
            .scan_plan(
                below,
                state,
                projection.as_ref(),
                args.filters().unwrap_or(&[]),
                args.limit(),
            )
            .await?;
        Ok(plan.into())
    }
}

/// Attempts to add [`EmptyHashJoinExecPhysicalOptimization`] to a given [`Session`].
/// Datafusion does not propagate [`SessionState::physical_optimizers`] into [`TableProvider::scan`].
fn with_join_optimization(state: &dyn Session) -> Option<Arc<dyn Session>> {
    Some(Arc::new(
        builder_from_existing(state.as_any().downcast_ref::<SessionState>()?)
            .with_physical_optimizer_rule(Arc::new(EmptyHashJoinExecPhysicalOptimization {}))
            .build(),
    ) as Arc<dyn Session>)
}

#[cfg(test)]
mod tests {

    use std::{collections::HashMap, sync::Arc};

    use arrow_schema::{DataType, Field, Schema};
    use datafusion::{
        catalog::{MemTable, TableProvider},
        common::TableReference,
    };
    use std::any::Any;

    use arrow::{
        array::{
            ArrayData, ArrayRef, BooleanArray, FixedSizeListArray, Float32Array, Float64Array,
            Int8Array, Int16Array, Int32Array, Int64Array, RecordBatch, StringArray, UInt8Array,
            UInt16Array, UInt32Array, UInt64Array, new_null_array,
        },
        buffer::Buffer,
        util::pretty,
    };
    use arrow_schema::SchemaRef;
    use async_trait::async_trait;
    use datafusion::{
        catalog::Session,
        datasource::{DefaultTableSource, TableType},
        error::DataFusionError,
        logical_expr::TableProviderFilterPushDown,
        physical_plan::{DisplayAs, ExecutionPlan},
        prelude::{Expr, SessionConfig, SessionContext},
    };
    use datafusion_expr::{LogicalPlan, TableScanBuilder};
    use spice_table::Index;

    use crate::{
        SEARCH_SCORE_COLUMN_NAME,
        generation::util::append_fields,
        index::{SearchIndex, VectorIndex, VectorScanTableProvider},
    };
    use snafu::ResultExt;

    /// This is just a [`MemTable`] that pretends it can support all filter pushdowns.
    /// This is useful for testing explain plans.
    #[derive(Debug)]
    pub struct ExplainMemTable(pub MemTable, pub &'static str);
    impl ExplainMemTable {
        #[must_use]
        pub fn new(table: MemTable, name: &'static str) -> Self {
            Self(table, name)
        }
    }
    /// Wraps a [`ExecutionPlan`] with a new [`DisplayAs`] to show what filters have been pushed down.
    /// This is useful for testing explain plans.
    #[derive(Debug)]
    pub struct ExplainExecutionPlan(
        Arc<dyn ExecutionPlan>,
        Vec<Expr>,
        Option<usize>,
        Option<Vec<usize>>,
        &'static str,
    );

    impl ExecutionPlan for ExplainExecutionPlan {
        fn name(&self) -> &'static str {
            self.4
        }

        fn properties(&self) -> &Arc<datafusion::physical_plan::PlanProperties> {
            self.0.properties()
        }

        fn apply_expressions(
            &self,
            f: &mut dyn FnMut(
                &Arc<dyn datafusion::physical_plan::PhysicalExpr>,
            ) -> datafusion::error::Result<
                datafusion::common::tree_node::TreeNodeRecursion,
            >,
        ) -> datafusion::error::Result<datafusion::common::tree_node::TreeNodeRecursion> {
            self.0.apply_expressions(f)
        }

        fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
            self.0.children()
        }

        fn with_new_children(
            self: Arc<Self>,
            children: Vec<Arc<dyn ExecutionPlan>>,
        ) -> datafusion::error::Result<Arc<dyn ExecutionPlan>> {
            Ok(Arc::new(ExplainExecutionPlan(
                Arc::clone(&self.0).replace_children(
                    children,
                    datafusion::physical_plan::ReplaceChildrenOptions::new(
                        datafusion::physical_plan::ChildrenPropertiesMode::Recompute,
                    ),
                )?,
                self.1.clone(),
                self.2,
                self.3.clone(),
                self.4,
            )) as Arc<dyn ExecutionPlan>)
        }

        fn execute(
            &self,
            partition: usize,
            context: Arc<datafusion::execution::TaskContext>,
        ) -> datafusion::error::Result<datafusion::execution::SendableRecordBatchStream> {
            self.0.execute(partition, context)
        }
    }

    impl DisplayAs for ExplainExecutionPlan {
        fn fmt_as(
            &self,
            _t: datafusion::physical_plan::DisplayFormatType,
            f: &mut std::fmt::Formatter,
        ) -> std::fmt::Result {
            let columns: Vec<String> = self
                .schema()
                .fields()
                .iter()
                .map(|f| f.name())
                .cloned()
                .collect();

            write!(
                f,
                "{}: projection={columns:?} filter={:?} limit={:?}",
                self.4, self.1, self.2,
            )?;
            Ok(())
        }
    }

    #[async_trait]
    impl TableProvider for ExplainMemTable {
        fn schema(&self) -> SchemaRef {
            self.0.schema()
        }

        fn table_type(&self) -> TableType {
            self.0.table_type()
        }

        async fn scan(
            &self,
            state: &dyn Session,
            projection: Option<&Vec<usize>>,
            filters: &[Expr],
            limit: Option<usize>,
        ) -> Result<Arc<dyn ExecutionPlan>, DataFusionError> {
            Ok(Arc::new(ExplainExecutionPlan(
                self.0.scan(state, projection, filters, limit).await?,
                filters.to_vec(),
                limit,
                projection.cloned(),
                self.1,
            )) as Arc<dyn ExecutionPlan>)
        }

        fn supports_filters_pushdown(
            &self,
            filters: &[&Expr],
        ) -> Result<Vec<TableProviderFilterPushDown>, DataFusionError> {
            Ok(vec![TableProviderFilterPushDown::Exact; filters.len()])
        }
    }

    /// An implementation of [`SearchIndex`] that has one row. Useful for testing explain plans.
    #[derive(Debug)]
    pub struct PretendVectorIndex {
        embedded_column: String,
        primary_columns: Vec<Field>,
        schema: Schema,
    }
    impl PretendVectorIndex {
        #[must_use]
        pub fn new(embedded_column: String, primary_columns: Vec<Field>, schema: Schema) -> Self {
            Self {
                embedded_column,
                primary_columns,
                schema,
            }
        }
    }

    #[async_trait]
    impl VectorIndex for PretendVectorIndex {
        fn dimension(&self) -> i32 {
            self.schema
                .column_with_name(self.search_column().as_str())
                .map_or_default(|(_, f)| {
                    match f.data_type() {
                        DataType::FixedSizeList(_, dim) => *dim,
                        _ => 0, // Should not be reachable
                    }
                })
        }
        fn list_table_provider(&self) -> Result<LogicalPlan, DataFusionError> {
            let mem_table = MemTable::try_new(
                Arc::new(self.schema.clone()),
                vec![vec![one_row_default_record_batch_for_schema(&Arc::new(
                    self.schema.clone(),
                ))]],
            )?;

            Ok(LogicalPlan::TableScan(
                TableScanBuilder::new(
                    "tbl",
                    Arc::new(DefaultTableSource::new(Arc::new(ExplainMemTable::new(
                        mem_table,
                        "PretendVectorIndex",
                    ))
                        as Arc<dyn TableProvider>)),
                )
                .build()?,
            ))
        }
    }

    #[async_trait]
    impl Index for PretendVectorIndex {
        async fn prepare_publish(
            &self,
        ) -> datafusion::error::Result<Option<Box<dyn spice_table::PreparedPublication>>> {
            Ok(None)
        }

        fn publication(&self, _window: spice_table::WriteWindow) -> spice_table::IndexPublication {
            spice_table::IndexPublication::AsItWrites
        }
        fn name(&self) -> &'static str {
            "PretendVectorIndex"
        }

        fn required_columns(&self) -> Vec<String> {
            self.schema
                .fields
                .iter()
                .filter(|c| *c.name() != format!("{}_embedding", self.search_column()))
                .map(|f| f.name().clone())
                .collect()
        }

        fn as_any(&self) -> &dyn Any {
            self
        }
    }

    #[async_trait]
    impl SearchIndex for PretendVectorIndex {
        fn search_column(&self) -> String {
            self.embedded_column.clone()
        }

        fn primary_fields(&self) -> Vec<Field> {
            self.primary_columns.clone()
        }

        async fn write(
            &self,
            record: RecordBatch,
        ) -> Result<RecordBatch, Box<dyn std::error::Error + Send + Sync>> {
            Ok(record)
        }

        fn query_table_provider(&self, _query: &str) -> Result<Arc<LogicalPlan>, DataFusionError> {
            let schema = append_fields(
                &Arc::new(self.schema.clone()),
                vec![Arc::new(Field::new(
                    SEARCH_SCORE_COLUMN_NAME,
                    DataType::Float64,
                    false,
                ))],
            );
            Ok(LogicalPlan::TableScan(
                TableScanBuilder::new(
                    "explain",
                    Arc::new(DefaultTableSource::new(Arc::new(ExplainMemTable::new(
                        MemTable::try_new(
                            Arc::clone(&schema),
                            vec![vec![one_row_default_record_batch_for_schema(&schema)]],
                        )
                        .boxed()?,
                        "PretendVectorIndex",
                    ))
                        as Arc<dyn TableProvider>)),
                )
                .build()?,
            )
            .into())
        }
    }

    pub async fn test_explain(
        provider: Arc<dyn TableProvider>,
        tbl: TableReference,
        sql: &str,
        snapshot_name: &str,
    ) -> Result<(), String> {
        let session =
            SessionContext::new_with_config(SessionConfig::new().with_target_partitions(3));
        session
            .register_table(tbl, provider)
            .map_err(|e| e.to_string())?;

        let df = session
            .sql(format!("EXPLAIN {sql}").as_str())
            .await
            .map_err(|e| e.to_string())?;

        let col = df.collect().await.map_err(|e| e.to_string())?;
        insta::assert_snapshot!(
            snapshot_name,
            format!(
                "{}",
                pretty::pretty_format_batches(&col).map_err(|e| e.to_string())?
            )
        );
        Ok(())
    }

    #[expect(clippy::cast_sign_loss, clippy::cast_precision_loss)]
    #[must_use]
    pub fn default_value_array(dt: &DataType) -> ArrayRef {
        match dt {
            DataType::Int8 => Arc::new(Int8Array::from(vec![0])) as ArrayRef,
            DataType::Int16 => Arc::new(Int16Array::from(vec![0])) as ArrayRef,
            DataType::Int32 => Arc::new(Int32Array::from(vec![0])) as ArrayRef,
            DataType::Int64 => Arc::new(Int64Array::from(vec![0])) as ArrayRef,
            DataType::UInt8 => Arc::new(UInt8Array::from(vec![0])) as ArrayRef,
            DataType::UInt16 => Arc::new(UInt16Array::from(vec![0])) as ArrayRef,
            DataType::UInt32 => Arc::new(UInt32Array::from(vec![0])) as ArrayRef,
            DataType::UInt64 => Arc::new(UInt64Array::from(vec![0])) as ArrayRef,
            DataType::Float32 => Arc::new(Float32Array::from(vec![0.0])) as ArrayRef,
            DataType::Float64 => Arc::new(Float64Array::from(vec![0.0])) as ArrayRef,
            DataType::Boolean => Arc::new(BooleanArray::from(vec![false])) as ArrayRef,
            DataType::Utf8 => Arc::new(StringArray::from(vec![""])) as ArrayRef,
            DataType::FixedSizeList(_, length) => {
                let list_data_type = DataType::FixedSizeList(
                    Arc::new(Field::new_list_field(DataType::Float32, false)),
                    *length,
                );
                Arc::new(FixedSizeListArray::from(
                    ArrayData::builder(list_data_type)
                        .len(1)
                        .add_child_data(
                            ArrayData::builder(DataType::Float32)
                                .len(*length as usize)
                                .add_buffer(Buffer::from_slice_ref(
                                    (0..(*length as usize))
                                        .map(|s| s as f32)
                                        .collect::<Vec<_>>(),
                                ))
                                .build()
                                .expect("unable to build FixedSizeListArray's ArrayData"),
                        )
                        .build()
                        .expect("unable to build FixedSizeListArray"),
                ))
            }
            _ => new_null_array(dt, 1),
        }
    }

    /// Creates a [`RecordBatch`] with a single row that has default value of types, as per the [`Schema`].
    #[must_use]
    pub fn one_row_default_record_batch_for_schema(schema: &Arc<Schema>) -> RecordBatch {
        let arrays: Vec<ArrayRef> = schema
            .fields()
            .iter()
            .map(|field| default_value_array(field.data_type()))
            .collect();

        RecordBatch::try_new(Arc::clone(schema), arrays)
            .expect("could not build RecordBatch with one row")
    }

    #[tokio::test]
    pub async fn test_vector_scan_basic() -> Result<(), String> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("pk", DataType::Int64, false),
            Field::new("body", DataType::Utf8, false),
            Field::new("another_column", DataType::Utf8, false),
        ]));

        let p = VectorScanTableProvider::try_new(
            Arc::new(ExplainMemTable::new(
                MemTable::try_new(
                    Arc::clone(&schema),
                    vec![vec![one_row_default_record_batch_for_schema(&schema)]],
                )
                .expect("could not make MemTable"),
                "BaseTable",
            )),
            &[Arc::new(PretendVectorIndex::new(
                "body".to_string(),
                vec![Field::new("pk", DataType::Int64, false)],
                Schema::new(vec![
                    Field::new("pk", DataType::Int64, false),
                    Field::new(
                        "body_embedding",
                        DataType::new_fixed_size_list(DataType::Float32, 10, false),
                        false,
                    ),
                ]),
            )) as Arc<dyn VectorIndex>],
        )
        .expect("could not make 'VectorScanTableProvider'");

        let provider: Arc<dyn TableProvider> = Arc::new(p).into_table();

        test_explain(
            Arc::clone(&provider),
            TableReference::parse_str("my_vectored_table"),
            "SELECT pk, body_embedding from my_vectored_table ORDER BY pk desc LIMIT 5",
            "scan_table_basic",
        )
        .await?;

        test_explain(
            Arc::clone(&provider),
            TableReference::parse_str("my_vectored_table"),
            "SELECT pk, another_column, body_embedding from my_vectored_table ORDER BY pk desc LIMIT 5",
            "scan_table_join_for_projection",
        )
        .await?;

        test_explain(
            Arc::clone(&provider),
            TableReference::parse_str("my_vectored_table"),
            "SELECT pk, body_embedding from my_vectored_table WHERE another_column != 'something' ORDER BY pk desc LIMIT 5",
            "scan_table_join_for_filter",
        )
        .await?;

        Ok(())
    }

    /// Regression test for <https://github.com/spiceai/spiceai/issues/8368>: when the
    /// outer query carries a `LIMIT` that DataFusion pushes onto the `TableScan` as
    /// `fetch=N`, `VectorScanTableProvider::scan` receives `limit=Some(N)`. The
    /// schema-sufficient branch must re-apply the limit on the inner plan so it
    /// reaches the base table provider — otherwise the underlying scan runs without
    /// a limit and reads far more data than necessary.
    #[tokio::test]
    pub async fn test_vector_scan_limit_pushdown_schema_sufficient() -> Result<(), String> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("pk", DataType::Int64, false),
            Field::new("body", DataType::Utf8, false),
            Field::new("another_column", DataType::Utf8, false),
        ]));

        let p = VectorScanTableProvider::try_new(
            Arc::new(ExplainMemTable::new(
                MemTable::try_new(
                    Arc::clone(&schema),
                    vec![vec![one_row_default_record_batch_for_schema(&schema)]],
                )
                .expect("could not make MemTable"),
                "BaseTable",
            )),
            &[Arc::new(PretendVectorIndex::new(
                "body".to_string(),
                vec![Field::new("pk", DataType::Int64, false)],
                Schema::new(vec![
                    Field::new("pk", DataType::Int64, false),
                    Field::new(
                        "body_embedding",
                        DataType::new_fixed_size_list(DataType::Float32, 10, false),
                        false,
                    ),
                ]),
            )) as Arc<dyn VectorIndex>],
        )
        .expect("could not make 'VectorScanTableProvider'");

        let provider: Arc<dyn TableProvider> = Arc::new(p).into_table();

        // Schema-sufficient: every selected column is in the base table. The bare
        // `LIMIT` (no `ORDER BY`) lets DataFusion fold the limit into the outer
        // TableScan's `fetch`, so `VectorScanTableProvider::scan` is called with
        // `limit=Some(5)`. After the fix the inner BaseTable plan must show
        // `limit=Some(5)`; before the fix it shows `limit=None`.
        test_explain(
            Arc::clone(&provider),
            TableReference::parse_str("my_vectored_table"),
            "SELECT pk, another_column from my_vectored_table LIMIT 5",
            "scan_table_limit_pushdown_schema_sufficient",
        )
        .await?;

        Ok(())
    }

    // [`VectorScanTableProvider`] cannot use metadata column to get data from vector index.
    #[tokio::test]
    pub async fn test_vector_scan_index_metadata() -> Result<(), String> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("pk", DataType::Int64, false),
            Field::new("body", DataType::Utf8, false),
            Field::new("another_column", DataType::Utf8, false),
            Field::new("a_number", DataType::Int64, false),
            Field::new("not_where", DataType::Utf8, false),
        ]));
        let p = VectorScanTableProvider::try_new(
            Arc::new(ExplainMemTable(
                MemTable::try_new(
                    Arc::clone(&schema),
                    vec![vec![one_row_default_record_batch_for_schema(&schema)]],
                )
                .expect("could not make MemTable"),
                "BaseTable",
            )),
            &[Arc::new(PretendVectorIndex::new(
                "body".to_string(),
                vec![Field::new("pk", DataType::Int64, false)],
                Schema::new(vec![
                    Field::new("pk", DataType::Int64, false),
                    Field::new(
                        "body_embedding",
                        DataType::new_fixed_size_list(DataType::Float32, 10, false),
                        false,
                    ),
                    Field::new("a_number", DataType::Int64, false).with_metadata(HashMap::from([
                        ("filterable".to_string(), "true".to_string()),
                    ])),
                    Field::new("not_where", DataType::Utf8, false).with_metadata(HashMap::from([
                        ("filterable".to_string(), "false".to_string()),
                    ])),
                ]),
            )) as Arc<dyn VectorIndex>],
        )
        .expect("could not make 'VectorScanTableProvider'");

        let provider: Arc<dyn TableProvider> = Arc::new(p).into_table();

        test_explain(
            Arc::clone(&provider),
            TableReference::parse_str("my_vectored_table"),
            "SELECT pk, body_embedding from my_vectored_table ORDER BY pk desc LIMIT 5",
            "scan_table_basic_metadata",
        )
        .await?;

        test_explain(
            Arc::clone(&provider),
            TableReference::parse_str("my_vectored_table"),
            "SELECT pk, another_column, body_embedding from my_vectored_table ORDER BY pk desc LIMIT 5",
            "scan_table_join_for_projection_metadata",
        )
        .await?;

        test_explain(
            Arc::clone(&provider),
            TableReference::parse_str("my_vectored_table"),
            "SELECT pk, another_column, not_where, body_embedding from my_vectored_table ORDER BY pk desc LIMIT 5",
            "scan_table_join_for_projection_use_metadata",
        )
        .await?;

        test_explain(
            Arc::clone(&provider),
            TableReference::parse_str("my_vectored_table"),
            "SELECT pk, body_embedding from my_vectored_table WHERE another_column != 'something' AND a_number > 0 ORDER BY pk desc LIMIT 5",
            "scan_table_join_for_filter_use_metadata",
        )
        .await?;

        test_explain(
            Arc::clone(&provider),
            TableReference::parse_str("my_vectored_table"),
            "SELECT pk, not_where, body_embedding from my_vectored_table ORDER BY pk desc LIMIT 5",
            "scan_table_no_join_for_metadata_projection",
        )
        .await?;

        test_explain(
            Arc::clone(&provider),
            TableReference::parse_str("my_vectored_table"),
            "SELECT pk, body_embedding from my_vectored_table WHERE a_number > 0 ORDER BY pk desc LIMIT 5",
            "scan_table_no_join_for_metadata_filter",
        )
        .await?;

        test_explain(
            Arc::clone(&provider),
            TableReference::parse_str("my_vectored_table"),
            "SELECT pk, a_number from my_vectored_table ORDER BY pk desc LIMIT 5",
            "scan_table_no_embedding_no_join",
        )
        .await?;

        Ok(())
    }

    #[tokio::test]
    pub async fn test_vector_scan_index_multicolumn_pk() -> Result<(), String> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("pk1", DataType::Int64, false),
            Field::new("pk2", DataType::Boolean, false),
            Field::new("pk3", DataType::Utf8, false),
            Field::new("body", DataType::Utf8, false),
            Field::new("another_column", DataType::Utf8, false),
            Field::new("a_number", DataType::Int64, false),
            Field::new("not_where", DataType::Utf8, false),
        ]));
        let p = VectorScanTableProvider::try_new(
            Arc::new(ExplainMemTable(
                MemTable::try_new(
                    Arc::clone(&schema),
                    vec![vec![one_row_default_record_batch_for_schema(&schema)]],
                )
                .expect("could not make MemTable"),
                "BaseTable",
            )),
            &[Arc::new(PretendVectorIndex::new(
                "body".to_string(),
                vec![
                    Field::new("pk1", DataType::Int64, false),
                    Field::new("pk2", DataType::Boolean, false),
                    Field::new("pk3", DataType::Utf8, false),
                ],
                Schema::new(vec![
                    Field::new("pk1", DataType::Int64, false),
                    Field::new("pk2", DataType::Boolean, false),
                    Field::new("pk3", DataType::Utf8, false),
                    Field::new(
                        "body_embedding",
                        DataType::new_fixed_size_list(DataType::Float32, 10, false),
                        false,
                    ),
                    Field::new("a_number", DataType::Int64, false).with_metadata(HashMap::from([
                        ("filterable".to_string(), "true".to_string()),
                    ])),
                    Field::new("not_where", DataType::Utf8, false).with_metadata(HashMap::from([
                        ("filterable".to_string(), "false".to_string()),
                    ])),
                ]),
            )) as Arc<dyn VectorIndex>],
        )
        .expect("could not make 'VectorScanTableProvider'");

        let provider: Arc<dyn TableProvider> = Arc::new(p).into_table();

        test_explain(
            Arc::clone(&provider),
            TableReference::parse_str("my_vectored_table"),
            "SELECT pk1, pk2, pk3, body_embedding from my_vectored_table LIMIT 5",
            "scan_table_basic_multiple_pk",
        )
        .await?;

        test_explain(
            Arc::clone(&provider),
            TableReference::parse_str("my_vectored_table"),
            "SELECT pk1, pk2, pk3, another_column, body_embedding from my_vectored_table LIMIT 5",
            "scan_table_join_for_projection_metadata_multiple_pk",
        )
        .await?;

        test_explain(
            Arc::clone(&provider),
            TableReference::parse_str("my_vectored_table"),
            "SELECT pk1, pk2, pk3, another_column, not_where, body_embedding from my_vectored_table LIMIT 5",
            "scan_table_join_for_projection_use_metadata_multiple_pk",
        )
        .await?;

        test_explain(
            Arc::clone(&provider),
            TableReference::parse_str("my_vectored_table"),
            "SELECT pk1, pk2, pk3, body_embedding from my_vectored_table WHERE another_column != 'something' AND a_number > 0 LIMIT 5",
            "scan_table_join_for_filter_use_metadata_multiple_pk",
        )
        .await?;

        test_explain(
            Arc::clone(&provider),
            TableReference::parse_str("my_vectored_table"),
            "SELECT pk1, pk2, pk3, not_where, body_embedding from my_vectored_table LIMIT 5",
            "scan_table_no_join_for_metadata_projection_multiple_pk",
        )
        .await?;

        test_explain(
            Arc::clone(&provider),
            TableReference::parse_str("my_vectored_table"),
            "SELECT pk1, pk2, pk3, body_embedding from my_vectored_table WHERE a_number > 0 LIMIT 5",
            "scan_table_no_join_for_metadata_filter_multiple_pk",
        )
        .await?;

        Ok(())
    }

    /// Regression test for <https://github.com/spiceai/spiceai/issues/7020>: a dataset
    /// with two embedding columns must produce a *single* `VectorScanTableProvider`
    /// joining both indexes, not one index nested inside the other. A query naming
    /// only one column's embedding joins only that index; a query naming both joins
    /// both, in one flat plan.
    #[tokio::test]
    pub async fn test_vector_scan_multiple_indexes() -> Result<(), String> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("pk", DataType::Int64, false),
            Field::new("body", DataType::Utf8, false),
            Field::new("summary", DataType::Utf8, false),
            Field::new("another_column", DataType::Utf8, false),
        ]));

        let p = VectorScanTableProvider::try_new(
            Arc::new(ExplainMemTable::new(
                MemTable::try_new(
                    Arc::clone(&schema),
                    vec![vec![one_row_default_record_batch_for_schema(&schema)]],
                )
                .expect("could not make MemTable"),
                "BaseTable",
            )),
            &[
                Arc::new(PretendVectorIndex::new(
                    "body".to_string(),
                    vec![Field::new("pk", DataType::Int64, false)],
                    Schema::new(vec![
                        Field::new("pk", DataType::Int64, false),
                        Field::new(
                            "body_embedding",
                            DataType::new_fixed_size_list(DataType::Float32, 10, false),
                            false,
                        ),
                    ]),
                )) as Arc<dyn VectorIndex>,
                Arc::new(PretendVectorIndex::new(
                    "summary".to_string(),
                    vec![Field::new("pk", DataType::Int64, false)],
                    Schema::new(vec![
                        Field::new("pk", DataType::Int64, false),
                        Field::new(
                            "summary_embedding",
                            DataType::new_fixed_size_list(DataType::Float32, 10, false),
                            false,
                        ),
                    ]),
                )) as Arc<dyn VectorIndex>,
            ],
        )
        .expect("could not make 'VectorScanTableProvider' over two indexes");

        assert_eq!(
            p.index_list_plans.len(),
            2,
            "a dataset with two embedding columns must hold both indexes on one provider"
        );

        let provider: Arc<dyn TableProvider> = Arc::new(p).into_table();

        assert!(
            provider.schema().field_with_name("body_embedding").is_ok()
                && provider
                    .schema()
                    .field_with_name("summary_embedding")
                    .is_ok(),
            "the merged schema must expose both indexes' embedding columns"
        );

        // Only the referenced index's join should appear in the plan.
        test_explain(
            Arc::clone(&provider),
            TableReference::parse_str("my_vectored_table"),
            "SELECT pk, body_embedding from my_vectored_table ORDER BY pk desc LIMIT 5",
            "scan_table_multi_index_only_body",
        )
        .await?;

        test_explain(
            Arc::clone(&provider),
            TableReference::parse_str("my_vectored_table"),
            "SELECT pk, summary_embedding from my_vectored_table ORDER BY pk desc LIMIT 5",
            "scan_table_multi_index_only_summary",
        )
        .await?;

        // Both indexes referenced: both joins must appear in one flat plan.
        test_explain(
            Arc::clone(&provider),
            TableReference::parse_str("my_vectored_table"),
            "SELECT pk, body_embedding, summary_embedding from my_vectored_table ORDER BY pk desc LIMIT 5",
            "scan_table_multi_index_both",
        )
        .await?;

        // Neither embedding column referenced: no join at all.
        test_explain(
            Arc::clone(&provider),
            TableReference::parse_str("my_vectored_table"),
            "SELECT pk, another_column from my_vectored_table ORDER BY pk desc LIMIT 5",
            "scan_table_multi_index_no_join",
        )
        .await?;

        Ok(())
    }

    /// Regression test: a filter naming a column that only a *later* index in the join
    /// chain supplies must not be pushed into an *earlier* index's join. Selecting
    /// `body_embedding` (only the `body` index) while filtering on `a_number` (only the
    /// `summary` index's metadata column) makes `summary` a needed index too, but the
    /// `body` join is built first — embedding a filter on `a_number` there references a
    /// column absent from that join's schema and fails to plan.
    #[tokio::test]
    pub async fn test_vector_scan_multiple_indexes_filter_crosses_index_boundary()
    -> Result<(), String> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("pk", DataType::Int64, false),
            Field::new("body", DataType::Utf8, false),
            Field::new("summary", DataType::Utf8, false),
        ]));

        let p = VectorScanTableProvider::try_new(
            Arc::new(ExplainMemTable::new(
                MemTable::try_new(
                    Arc::clone(&schema),
                    vec![vec![one_row_default_record_batch_for_schema(&schema)]],
                )
                .expect("could not make MemTable"),
                "BaseTable",
            )),
            &[
                Arc::new(PretendVectorIndex::new(
                    "body".to_string(),
                    vec![Field::new("pk", DataType::Int64, false)],
                    Schema::new(vec![
                        Field::new("pk", DataType::Int64, false),
                        Field::new(
                            "body_embedding",
                            DataType::new_fixed_size_list(DataType::Float32, 10, false),
                            false,
                        ),
                    ]),
                )) as Arc<dyn VectorIndex>,
                Arc::new(PretendVectorIndex::new(
                    "summary".to_string(),
                    vec![Field::new("pk", DataType::Int64, false)],
                    Schema::new(vec![
                        Field::new("pk", DataType::Int64, false),
                        Field::new(
                            "summary_embedding",
                            DataType::new_fixed_size_list(DataType::Float32, 10, false),
                            false,
                        ),
                        Field::new("a_number", DataType::Int64, false).with_metadata(
                            HashMap::from([("filterable".to_string(), "true".to_string())]),
                        ),
                    ]),
                )) as Arc<dyn VectorIndex>,
            ],
        )
        .expect("could not make 'VectorScanTableProvider' over two indexes");

        let provider: Arc<dyn TableProvider> = Arc::new(p).into_table();

        test_explain(
            Arc::clone(&provider),
            TableReference::parse_str("my_vectored_table"),
            "SELECT pk, body_embedding from my_vectored_table WHERE a_number > 0 ORDER BY pk desc LIMIT 5",
            "scan_table_multi_index_filter_crosses_boundary",
        )
        .await?;

        Ok(())
    }

    /// Repro for a suspected bug: two indexes whose schemas both expose a
    /// non-primary-key column of the *same name* (e.g. `crates/search/src/index/chunking.rs`'s
    /// `CHUNKED_INDEX_FULL_SEARCH_FIELD`, a fixed name added to any chunked embedding column
    /// that also carries its own vector metadata — two chunked columns on one dataset would
    /// both contribute a field under that identical name). Requesting that shared column
    /// should mark both indexes needed; this test checks whether the join loop can actually
    /// build a plan for that case.
    #[tokio::test]
    pub async fn test_vector_scan_multiple_indexes_shared_non_key_column_name() -> Result<(), String>
    {
        let schema = Arc::new(Schema::new(vec![
            Field::new("pk", DataType::Int64, false),
            Field::new("body", DataType::Utf8, false),
            Field::new("summary", DataType::Utf8, false),
        ]));

        let shared_field = || {
            Field::new("shared_meta", DataType::Utf8, false).with_metadata(HashMap::from([(
                "filterable".to_string(),
                "true".to_string(),
            )]))
        };

        let p = VectorScanTableProvider::try_new(
            Arc::new(ExplainMemTable::new(
                MemTable::try_new(
                    Arc::clone(&schema),
                    vec![vec![one_row_default_record_batch_for_schema(&schema)]],
                )
                .expect("could not make MemTable"),
                "BaseTable",
            )),
            &[
                Arc::new(PretendVectorIndex::new(
                    "body".to_string(),
                    vec![Field::new("pk", DataType::Int64, false)],
                    Schema::new(vec![
                        Field::new("pk", DataType::Int64, false),
                        Field::new(
                            "body_embedding",
                            DataType::new_fixed_size_list(DataType::Float32, 10, false),
                            false,
                        ),
                        shared_field(),
                    ]),
                )) as Arc<dyn VectorIndex>,
                Arc::new(PretendVectorIndex::new(
                    "summary".to_string(),
                    vec![Field::new("pk", DataType::Int64, false)],
                    Schema::new(vec![
                        Field::new("pk", DataType::Int64, false),
                        Field::new(
                            "summary_embedding",
                            DataType::new_fixed_size_list(DataType::Float32, 10, false),
                            false,
                        ),
                        shared_field(),
                    ]),
                )) as Arc<dyn VectorIndex>,
            ],
        )
        .expect("could not make 'VectorScanTableProvider' over two indexes sharing a column name");

        let provider: Arc<dyn TableProvider> = Arc::new(p).into_table();

        test_explain(
            Arc::clone(&provider),
            TableReference::parse_str("my_vectored_table"),
            "SELECT pk, body_embedding, summary_embedding, shared_meta from my_vectored_table ORDER BY pk desc LIMIT 5",
            "scan_table_multi_index_shared_non_key_column",
        )
        .await?;

        Ok(())
    }
}
