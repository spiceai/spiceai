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

use std::{any::Any, sync::Arc};

use arrow::array::RecordBatch;
use arrow_schema::Field;
use async_trait::async_trait;
use datafusion::{
    error::{DataFusionError, Result as DataFusionResult},
    logical_expr::{LogicalPlan, LogicalPlanBuilder},
};
use futures::future::try_join_all;
use spice_table::{GroupPruning, Index, WriteWindow};

use crate::index::{SearchIndex, VectorIndex, primary_key_projection};

use super::{
    COMPOUND_WRITE_COMPLETE_FAILURE_IS_FATAL, COMPOUND_WRITE_START_FAILURE_IS_FATAL,
    CompoundReadMode, Error, ReplicaMode, compound_delete_by_keys, compound_delete_by_predicate,
    compound_delete_group_remainder, compound_group_pruning, compound_on_write_complete,
    compound_on_write_start, compound_required_columns, compound_resolve_delete_keys,
    compound_truncate, compound_write, fallback::fallback_on_empty_plan, validate_compatibility,
};
use datafusion::catalog::{Session, TableProvider};
use datafusion::prelude::Expr;

/// A [`VectorIndex`] counterpart of [`super::CompoundSearchIndex`]: writes through to two
/// compatible vector indexes and serves list & query from the primary (optionally falling
/// back to the secondary on empty results).
///
/// See the [module documentation](super) for semantics and compatibility requirements.
#[derive(Debug, Clone)]
pub struct CompoundVectorIndex {
    primary: Arc<dyn VectorIndex>,
    secondary: Arc<dyn VectorIndex>,
    read_mode: CompoundReadMode,
    replica: ReplicaMode,
}

impl CompoundVectorIndex {
    /// Create a compound vector index over `primary` and `secondary`, validating that the two
    /// indexes are compatible (same search column, same primary-key fields, same embedding
    /// dimension).
    ///
    /// # Errors
    ///
    /// Returns an [`Error`] describing the first incompatibility found.
    pub fn try_new(
        primary: Arc<dyn VectorIndex>,
        secondary: Arc<dyn VectorIndex>,
        read_mode: CompoundReadMode,
    ) -> Result<Self, Error> {
        validate_compatibility(
            &(Arc::clone(&primary) as Arc<dyn SearchIndex>),
            &(Arc::clone(&secondary) as Arc<dyn SearchIndex>),
        )?;
        Ok(Self::from_validated(
            primary,
            secondary,
            read_mode,
            ReplicaMode::default(),
        ))
    }

    /// Construct without re-validating compatibility. Callers must have already run
    /// [`validate_compatibility`] over the pair (directly or via
    /// [`super::CompoundSearchIndex::try_new`]).
    pub(super) fn from_validated(
        primary: Arc<dyn VectorIndex>,
        secondary: Arc<dyn VectorIndex>,
        read_mode: CompoundReadMode,
        replica: ReplicaMode,
    ) -> Self {
        Self {
            primary,
            secondary,
            read_mode,
            replica,
        }
    }

    #[must_use]
    pub fn primary(&self) -> &Arc<dyn VectorIndex> {
        &self.primary
    }

    #[must_use]
    pub fn read_mode(&self) -> CompoundReadMode {
        self.read_mode
    }
}

#[deny(clippy::missing_trait_methods)]
impl VectorIndex for CompoundVectorIndex {
    fn list_table_provider(&self) -> Result<LogicalPlan, DataFusionError> {
        match self.read_mode {
            CompoundReadMode::PrimaryOnly => self.primary.list_table_provider(),
            CompoundReadMode::FallbackToSecondary => {
                let primary = Arc::new(self.primary.list_table_provider()?);
                let secondary = Arc::new(self.secondary.list_table_provider()?);
                fallback_on_empty_plan(primary, secondary)
            }
        }
    }

    /// Both halves, unioned — never narrowed by [`Self::read_mode`].
    ///
    /// `list_table_provider` answers "what should a read see", and for
    /// [`CompoundReadMode::PrimaryOnly`] that is the warm primary alone; the primary only holds
    /// rows the write path has passed through it, so it is not authoritative for what is stored.
    /// A union rather than a fallback because the two halves can disagree in *either* direction:
    /// an entry either one holds is an entry a delete still has to resolve, and
    /// [`Index::delete_by_keys`] already fans out to both.
    ///
    /// Each half is projected to the key columns *before* the union. [`validate_compatibility`]
    /// guarantees the halves agree there on name, type and nullability; it guarantees nothing of
    /// the rest of their listings, which is why [`fallback_on_empty_plan`] has to cast and
    /// re-project to reconcile them for reads.
    fn list_all_entry_keys(&self) -> Result<LogicalPlan, DataFusionError> {
        let keys = |half: &Arc<dyn VectorIndex>| {
            LogicalPlanBuilder::from(half.list_all_entry_keys()?)
                .project(primary_key_projection(&half.primary_fields()))?
                .build()
        };

        LogicalPlanBuilder::from(keys(&self.primary)?)
            .union(keys(&self.secondary)?)?
            .build()
    }

    fn dimension(&self) -> i32 {
        self.primary.dimension()
    }

    fn derived_columns(&self) -> Vec<String> {
        // Writes merge the secondary's output columns into the primary's, so columns derived
        // by either index can appear on the write output.
        let mut columns = self.primary.derived_columns();
        for column in self.secondary.derived_columns() {
            if !columns.contains(&column) {
                columns.push(column);
            }
        }
        columns
    }
}

#[async_trait]
#[deny(clippy::missing_trait_methods)]
impl Index for CompoundVectorIndex {
    async fn prepare_publish(
        &self,
    ) -> datafusion::error::Result<Option<Box<dyn spice_table::PreparedPublication>>> {
        if let Some(tier) = self.replica.tier(&self.primary, &self.secondary) {
            return tier.prepare_publish().await;
        }
        // A failure from the secondary drops the primary's answer, which abandons it.
        let primary = self.primary.prepare_publish().await?;
        let secondary = self.secondary.prepare_publish().await?;
        Ok(spice_table::data_publication_api::combine(
            "CompoundVectorIndex",
            primary.into_iter().chain(secondary).collect(),
        ))
    }

    fn publication(&self, window: spice_table::WriteWindow) -> spice_table::IndexPublication {
        // The write reaches both tiers, so the compound shows it as early as either does.
        if self.primary.publication(window) == spice_table::IndexPublication::AfterInputEnds
            && self.secondary.publication(window) == spice_table::IndexPublication::AfterInputEnds
        {
            spice_table::IndexPublication::AfterInputEnds
        } else {
            spice_table::IndexPublication::AsItWrites
        }
    }
    fn name(&self) -> &'static str {
        "CompoundVectorIndex"
    }

    fn required_columns(&self) -> Vec<String> {
        compound_required_columns(self.primary.as_ref(), self.secondary.as_ref())
    }

    fn primary_key_columns(&self) -> Option<Vec<String>> {
        self.primary
            .primary_key_columns()
            .or_else(|| self.secondary.primary_key_columns())
    }

    fn requires_external_sync(&self) -> bool {
        self.primary.requires_external_sync() || self.secondary.requires_external_sync()
    }

    async fn compute_index(
        &self,
        batches: Vec<RecordBatch>,
    ) -> Result<Vec<RecordBatch>, DataFusionError> {
        let futs = batches
            .into_iter()
            .map(|rb| async { self.write(rb).await.map_err(DataFusionError::External) });
        try_join_all(futs).await
    }

    async fn on_write_start(&self, window: WriteWindow) -> Result<(), DataFusionError> {
        if let Some(tier) = self.replica.tier(&self.primary, &self.secondary) {
            return tier.on_write_start(window).await;
        }
        compound_on_write_start(self.primary.as_ref(), self.secondary.as_ref(), window).await
    }

    async fn on_write_failed(&self) -> Result<(), DataFusionError> {
        if let Some(tier) = self.replica.tier(&self.primary, &self.secondary) {
            return tier.on_write_failed().await;
        }
        // Drive both to completion — a failure on one index must not skip the other's
        // cleanup — then surface the primary's error first.
        let (primary_result, secondary_result) = futures::join!(
            self.primary.on_write_failed(),
            self.secondary.on_write_failed()
        );
        primary_result.and(secondary_result)
    }

    async fn on_write_complete(&self) -> Result<(), DataFusionError> {
        if let Some(tier) = self.replica.tier(&self.primary, &self.secondary) {
            return tier.on_write_complete().await;
        }
        compound_on_write_complete(self.primary.as_ref(), self.secondary.as_ref()).await
    }

    async fn truncate(&self) -> DataFusionResult<()> {
        if let Some(tier) = self.replica.tier(&self.primary, &self.secondary) {
            return tier.truncate().await;
        }
        compound_truncate(self.primary.as_ref(), self.secondary.as_ref()).await
    }

    async fn delete_by_keys(&self, keys: RecordBatch) -> DataFusionResult<()> {
        if let Some(tier) = self.replica.tier(&self.primary, &self.secondary) {
            return tier.delete_by_keys(keys).await;
        }
        compound_delete_by_keys(self.primary.as_ref(), self.secondary.as_ref(), keys).await
    }

    async fn delete_group_remainder(
        &self,
        group_columns: &[String],
        members: RecordBatch,
    ) -> DataFusionResult<()> {
        if let Some(tier) = self.replica.tier(&self.primary, &self.secondary) {
            return tier.delete_group_remainder(group_columns, members).await;
        }
        compound_delete_group_remainder(
            self.primary.as_ref(),
            self.secondary.as_ref(),
            group_columns,
            members,
        )
        .await
    }

    async fn resolve_delete_keys(
        &self,
        table: &Arc<dyn TableProvider>,
        session: &dyn Session,
        filters: Vec<Expr>,
    ) -> DataFusionResult<Option<RecordBatch>> {
        compound_resolve_delete_keys(self.required_columns(), table, session, filters).await
    }

    async fn delete_by_predicate(
        &self,
        table: &Arc<dyn TableProvider>,
        session: &dyn Session,
        filters: Vec<Expr>,
    ) -> DataFusionResult<()> {
        if let Some(tier) = self.replica.tier(&self.primary, &self.secondary) {
            return tier.delete_by_predicate(table, session, filters).await;
        }
        compound_delete_by_predicate(
            self.primary.as_ref(),
            self.secondary.as_ref(),
            table,
            session,
            filters,
        )
        .await
    }

    fn deletes_by_partial_key(&self) -> bool {
        // `delete_by_keys` fans out to both halves, so a partial key only clears this compound
        // index when *both* halves act on one.
        self.primary.deletes_by_partial_key() && self.secondary.deletes_by_partial_key()
    }

    fn group_pruning(&self) -> GroupPruning {
        compound_group_pruning(self.primary.as_ref(), self.secondary.as_ref())
    }

    fn write_start_failure_is_fatal(&self) -> bool {
        COMPOUND_WRITE_START_FAILURE_IS_FATAL
    }

    fn write_complete_failure_is_fatal(&self) -> bool {
        COMPOUND_WRITE_COMPLETE_FAILURE_IS_FATAL
    }

    fn requires_rebuild(&self) -> bool {
        // A rebuild replays rows through `compute_index`, which writes both halves, so the
        // compound needs one whenever either half does.
        self.primary.requires_rebuild() || self.secondary.requires_rebuild()
    }

    fn follows_committed_accelerator(&self) -> bool {
        self.primary.follows_committed_accelerator()
            || self.secondary.follows_committed_accelerator()
    }

    fn replica_has_no_stream(&self) {
        self.replica.enable();
        self.primary.replica_has_no_stream();
        self.secondary.replica_has_no_stream();
    }

    fn as_any(&self) -> &dyn Any {
        self
    }
}

#[async_trait]
#[deny(clippy::missing_trait_methods)]
impl SearchIndex for CompoundVectorIndex {
    fn search_column(&self) -> String {
        self.primary.search_column()
    }

    fn primary_fields(&self) -> Vec<Field> {
        self.primary.primary_fields()
    }

    async fn write(
        &self,
        record: RecordBatch,
    ) -> Result<RecordBatch, Box<dyn std::error::Error + Send + Sync>> {
        if let Some(tier) = self.replica.tier(&self.primary, &self.secondary) {
            return tier.write(record).await;
        }
        compound_write(self.primary.as_ref(), self.secondary.as_ref(), record).await
    }

    fn query_table_provider(&self, query: &str) -> Result<Arc<LogicalPlan>, DataFusionError> {
        match self.read_mode {
            CompoundReadMode::PrimaryOnly => self.primary.query_table_provider(query),
            CompoundReadMode::FallbackToSecondary => {
                let primary = self.primary.query_table_provider(query)?;
                let secondary = self.secondary.query_table_provider(query)?;
                Ok(Arc::new(fallback_on_empty_plan(primary, secondary)?))
            }
        }
    }

    fn as_vector_index(self: Arc<Self>) -> Option<Arc<dyn VectorIndex>> {
        Some(self as Arc<dyn VectorIndex>)
    }
}
