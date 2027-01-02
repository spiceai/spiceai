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

use parking_lot::Mutex;

use arrow::array::RecordBatch;
use arrow_schema::Field;
use async_trait::async_trait;
use datafusion::{
    error::{DataFusionError, Result as DataFusionResult},
    logical_expr::LogicalPlan,
};
use futures::future::try_join_all;
use spice_table::{GroupPruning, Index, WriteWindow};

use crate::index::{SearchIndex, VectorIndex};

use super::{
    COMPOUND_WRITE_COMPLETE_FAILURE_IS_FATAL, COMPOUND_WRITE_START_FAILURE_IS_FATAL,
    CompoundReadMode, CompoundVectorIndex, Error, ReplicaMode, compound_delete_by_keys,
    compound_delete_by_predicate, compound_delete_group_remainder, compound_group_pruning,
    compound_on_write_complete, compound_on_write_start, compound_required_columns,
    compound_resolve_delete_keys, compound_truncate, compound_write,
    fallback::fallback_on_empty_plan, validate_compatibility,
};
use datafusion::catalog::{Session, TableProvider};
use datafusion::prelude::Expr;

/// A [`SearchIndex`] that writes through to two compatible underlying indexes and serves
/// reads from the primary (optionally falling back to the secondary on empty results).
///
/// See the [module documentation](super) for semantics and compatibility requirements.
#[derive(Debug, Clone)]
pub struct CompoundSearchIndex {
    primary: Arc<dyn SearchIndex>,
    secondary: Arc<dyn SearchIndex>,
    read_mode: CompoundReadMode,
    replica: ReplicaMode,
    /// See [`Self::with_separate_rebuilds`].
    separate_rebuilds: bool,
    /// The only tier the open [`WriteWindow::Rebuild`] window writes, when one tier needed the
    /// rebuild and the other did not. Shared by clones, which write the same tiers.
    rebuilding: Arc<Mutex<Option<Tier>>>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Tier {
    Primary,
    Secondary,
}

impl CompoundSearchIndex {
    /// Create a compound index over `primary` and `secondary`, validating that the two indexes
    /// are compatible (same search column, same primary-key fields, same index variant).
    ///
    /// # Errors
    ///
    /// Returns an [`Error`] describing the first incompatibility found.
    pub fn try_new(
        primary: Arc<dyn SearchIndex>,
        secondary: Arc<dyn SearchIndex>,
        read_mode: CompoundReadMode,
    ) -> Result<Self, Error> {
        validate_compatibility(&primary, &secondary)?;
        Ok(Self {
            primary,
            secondary,
            read_mode,
            replica: ReplicaMode::default(),
            separate_rebuilds: false,
            rebuilding: Arc::default(),
        })
    }

    /// Limits a [`WriteWindow::Rebuild`] to the tier that requires it. For a tier that starts
    /// empty with every table beside a store other instances share, which the instance writing
    /// the table keeps current: a rebuild on one that lost that role would overwrite its
    /// documents.
    #[must_use]
    pub fn with_separate_rebuilds(mut self) -> Self {
        self.separate_rebuilds = true;
        self
    }

    /// The single tier the open write window reaches, or `None` when it reaches both.
    fn write_tier(&self) -> Option<&Arc<dyn SearchIndex>> {
        self.replica
            .tier(&self.primary, &self.secondary)
            .or_else(|| {
                self.rebuilding.lock().map(|tier| match tier {
                    Tier::Primary => &self.primary,
                    Tier::Secondary => &self.secondary,
                })
            })
    }

    /// The tier reads and writes are served from first.
    #[must_use]
    pub fn primary(&self) -> &Arc<dyn SearchIndex> {
        &self.primary
    }

    /// The tier reads fall back to (in [`CompoundReadMode::FallbackToSecondary`]) and every
    /// write also reaches.
    #[must_use]
    pub fn secondary(&self) -> &Arc<dyn SearchIndex> {
        &self.secondary
    }
}

#[async_trait]
#[deny(clippy::missing_trait_methods)]
impl Index for CompoundSearchIndex {
    fn name(&self) -> &'static str {
        "CompoundSearchIndex"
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
        // Assigned even when `None`: a window that was dropped open never ended.
        *self.rebuilding.lock() = match (
            window,
            self.primary.requires_rebuild(),
            self.secondary.requires_rebuild(),
        ) {
            (WriteWindow::Rebuild, true, false) if self.separate_rebuilds => Some(Tier::Primary),
            (WriteWindow::Rebuild, false, true) if self.separate_rebuilds => Some(Tier::Secondary),
            _ => None,
        };
        if let Some(tier) = self.write_tier() {
            let started = tier.on_write_start(window).await;
            if started.is_err() {
                self.rebuilding.lock().take();
            }
            return started;
        }
        compound_on_write_start(self.primary.as_ref(), self.secondary.as_ref(), window).await
    }

    async fn on_write_failed(&self) -> Result<(), DataFusionError> {
        if let Some(tier) = self.write_tier() {
            let rolled_back = tier.on_write_failed().await;
            self.rebuilding.lock().take();
            return rolled_back;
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
        if let Some(tier) = self.write_tier() {
            let completed = tier.on_write_complete().await;
            self.rebuilding.lock().take();
            return completed;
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
        // `on_write_start` limits the rebuild to the halves that need one.
        self.primary.requires_rebuild() || self.secondary.requires_rebuild()
    }

    fn is_filled(&self) -> bool {
        self.primary.is_filled() && self.secondary.is_filled()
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
impl SearchIndex for CompoundSearchIndex {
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
        if let Some(tier) = self.write_tier() {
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
        // `try_new` guarantees both-or-neither are vector indexes.
        let primary = Arc::clone(&self.primary).as_vector_index()?;
        let secondary = Arc::clone(&self.secondary).as_vector_index()?;
        Some(Arc::new(CompoundVectorIndex::from_validated(
            primary,
            secondary,
            self.read_mode,
            self.replica.clone(),
        )))
    }
}
