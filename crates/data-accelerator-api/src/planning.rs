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

//! Shared engine planning configuration and prepared MERGE input.

use std::sync::Arc;

use datafusion::logical_expr::LogicalPlan;
use datafusion_dml::MergeParams;

/// Whether a table provider is one of the engine's tables, peeling the
/// runtime's own wrapper layers; handed to the engine's logical rules.
pub type TableProviderPredicate =
    std::sync::Arc<dyn Fn(&dyn datafusion::catalog::TableProvider) -> bool + Send + Sync>;

/// A table whose scans read an acceleration in its place: the runtime's
/// accelerated table, which the engine's rules cannot name.
pub trait AccelerationRead: Send + Sync {
    /// The acceleration a scan planned now reads in this table's place, when
    /// that scan returns exactly the acceleration's rows: the acceleration has
    /// loaded, is not a cache, and answers an empty result itself rather than
    /// asking the source. `None` while a scan may read or fall back to the
    /// source.
    fn acceleration_read_in_place(
        &self,
    ) -> Option<&std::sync::Arc<dyn datafusion::catalog::TableProvider>>;

    /// The schema this table's scan of the columns `projection` selects
    /// returns, which a plan reading the acceleration is cast to.
    fn scan_output_schema(&self, projection: &[usize]) -> arrow_schema::SchemaRef;
}

/// The [`AccelerationRead`] a scan of a table provider reads through, peeling
/// the runtime's own wrapper layers that change no row, column or type; handed
/// to the engine's logical rules.
pub type AccelerationReadLookup = std::sync::Arc<
    dyn for<'a> Fn(&'a dyn datafusion::catalog::TableProvider) -> Option<&'a dyn AccelerationRead>
        + Send
        + Sync,
>;

/// Sizing inputs for the engine's optimizer configuration, from the runtime's
/// query settings and memory limit.
#[derive(Clone, Copy, Debug)]
pub struct OptimizerConfigSettings {
    pub sort_merge_min_rows: Option<usize>,
    pub sort_merge_memory_pool_fraction: Option<f64>,
    pub effective_memory_limit: u64,
    pub exact_join_filter_memory_limit: usize,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CayenneOptimizerRules {
    logical: CayenneLogicalOptimizerRules,
    physical: CayennePhysicalOptimizerRules,
}

// Each field toggles one Cayenne logical optimizer rule; a flag bag is the
// natural shape here, so the >3-bools pedantic lint does not apply.
#[expect(clippy::struct_excessive_bools)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct CayenneLogicalOptimizerRules {
    filter_propagation: bool,
    cross_join_reassociation: bool,
    inlist_to_range: bool,
    semi_join_pushdown: bool,
    join_reorder: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct CayennePhysicalOptimizerRules {
    enabled_rules: u8,
}

impl CayennePhysicalOptimizerRules {
    const DYNAMIC_FILTER_SHARING: u8 = 1 << 0;
    const MAINTAINED_AGGREGATE: u8 = 1 << 1;
    const ANTI_JOIN_SORT_MERGE: u8 = 1 << 2;
    const EXACT_JOIN_FILTER: u8 = 1 << 3;
    const STATS_AGGREGATE: u8 = 1 << 4;

    const fn auto_enabled() -> Self {
        Self {
            enabled_rules: Self::DYNAMIC_FILTER_SHARING
                | Self::MAINTAINED_AGGREGATE
                | Self::ANTI_JOIN_SORT_MERGE
                | Self::STATS_AGGREGATE,
        }
    }

    const fn all_enabled() -> Self {
        Self {
            enabled_rules: Self::DYNAMIC_FILTER_SHARING
                | Self::MAINTAINED_AGGREGATE
                | Self::ANTI_JOIN_SORT_MERGE
                | Self::EXACT_JOIN_FILTER
                | Self::STATS_AGGREGATE,
        }
    }

    const fn none() -> Self {
        Self { enabled_rules: 0 }
    }

    const fn is_enabled(self, rule: u8) -> bool {
        self.enabled_rules & rule != 0
    }

    fn set(&mut self, rule: u8, enabled: bool) {
        if enabled {
            self.enabled_rules |= rule;
        } else {
            self.enabled_rules &= !rule;
        }
    }
}

impl CayenneOptimizerRules {
    #[must_use]
    pub const fn auto_enabled() -> Self {
        Self {
            logical: CayenneLogicalOptimizerRules {
                filter_propagation: false,
                cross_join_reassociation: true,
                inlist_to_range: false,
                semi_join_pushdown: true,
                join_reorder: true,
            },
            physical: CayennePhysicalOptimizerRules::auto_enabled(),
        }
    }

    #[must_use]
    pub const fn all_enabled() -> Self {
        Self {
            logical: CayenneLogicalOptimizerRules {
                filter_propagation: true,
                cross_join_reassociation: true,
                inlist_to_range: true,
                semi_join_pushdown: true,
                join_reorder: true,
            },
            physical: CayennePhysicalOptimizerRules::all_enabled(),
        }
    }

    #[must_use]
    pub const fn none() -> Self {
        Self {
            logical: CayenneLogicalOptimizerRules {
                filter_propagation: false,
                cross_join_reassociation: false,
                inlist_to_range: false,
                semi_join_pushdown: false,
                join_reorder: false,
            },
            physical: CayennePhysicalOptimizerRules::none(),
        }
    }

    #[must_use]
    pub const fn filter_propagation(self) -> bool {
        self.logical.filter_propagation
    }

    pub fn set_filter_propagation(&mut self, enabled: bool) {
        self.logical.filter_propagation = enabled;
    }

    #[must_use]
    pub const fn cross_join_reassociation(self) -> bool {
        self.logical.cross_join_reassociation
    }

    pub fn set_cross_join_reassociation(&mut self, enabled: bool) {
        self.logical.cross_join_reassociation = enabled;
    }

    #[must_use]
    pub const fn inlist_to_range(self) -> bool {
        self.logical.inlist_to_range
    }

    pub fn set_inlist_to_range(&mut self, enabled: bool) {
        self.logical.inlist_to_range = enabled;
    }

    #[must_use]
    pub const fn semi_join_pushdown(self) -> bool {
        self.logical.semi_join_pushdown
    }

    pub fn set_semi_join_pushdown(&mut self, enabled: bool) {
        self.logical.semi_join_pushdown = enabled;
    }

    #[must_use]
    pub const fn join_reorder(self) -> bool {
        self.logical.join_reorder
    }

    pub fn set_join_reorder(&mut self, enabled: bool) {
        self.logical.join_reorder = enabled;
    }

    #[must_use]
    pub const fn dynamic_filter_sharing(self) -> bool {
        self.physical
            .is_enabled(CayennePhysicalOptimizerRules::DYNAMIC_FILTER_SHARING)
    }

    pub fn set_dynamic_filter_sharing(&mut self, enabled: bool) {
        self.physical.set(
            CayennePhysicalOptimizerRules::DYNAMIC_FILTER_SHARING,
            enabled,
        );
    }

    #[must_use]
    pub const fn maintained_aggregate(self) -> bool {
        self.physical
            .is_enabled(CayennePhysicalOptimizerRules::MAINTAINED_AGGREGATE)
    }

    pub fn set_maintained_aggregate(&mut self, enabled: bool) {
        self.physical
            .set(CayennePhysicalOptimizerRules::MAINTAINED_AGGREGATE, enabled);
    }

    #[must_use]
    pub const fn stats_aggregate(self) -> bool {
        self.physical
            .is_enabled(CayennePhysicalOptimizerRules::STATS_AGGREGATE)
    }

    pub fn set_stats_aggregate(&mut self, enabled: bool) {
        self.physical
            .set(CayennePhysicalOptimizerRules::STATS_AGGREGATE, enabled);
    }

    #[must_use]
    pub const fn anti_join_sort_merge(self) -> bool {
        self.physical
            .is_enabled(CayennePhysicalOptimizerRules::ANTI_JOIN_SORT_MERGE)
    }

    pub fn set_anti_join_sort_merge(&mut self, enabled: bool) {
        self.physical
            .set(CayennePhysicalOptimizerRules::ANTI_JOIN_SORT_MERGE, enabled);
    }

    #[must_use]
    pub const fn exact_join_filter(self) -> bool {
        self.physical
            .is_enabled(CayennePhysicalOptimizerRules::EXACT_JOIN_FILTER)
    }

    pub fn set_exact_join_filter(&mut self, enabled: bool) {
        self.physical
            .set(CayennePhysicalOptimizerRules::EXACT_JOIN_FILTER, enabled);
    }
}

impl Default for CayenneOptimizerRules {
    fn default() -> Self {
        Self::auto_enabled()
    }
}

/// Prepared local MERGE input for the generic [`datafusion_dml::DmlExtensionNode`].
#[derive(Debug)]
pub struct LocalMergePlanInput {
    /// Typed MERGE metadata consumed by the generic DML extension pipeline.
    pub params: MergeParams,
    /// Joined and projected logical input whose rows match the target schema.
    pub projected_input: LogicalPlan,
}

/// Codec for an engine's scan marker. Runtime dispatches its stable wire tag;
/// the engine owns the encoded wrapper and the concrete execution node.
pub trait EnginePhysicalCodec: Send + Sync {
    /// Returns false for nodes owned by another codec, without changing `buf`.
    /// # Errors
    /// Returns an error if a recognized node cannot be encoded.
    fn encode(
        &self,
        node: &dyn datafusion::physical_plan::ExecutionPlan,
        buf: &mut Vec<u8>,
    ) -> datafusion::error::Result<bool>;
    /// Reconstructs the engine scan marker from its decoded physical inputs.
    /// # Errors
    /// Returns an error if the marker cannot be reconstructed.
    fn decode(
        &self,
        inputs: &[std::sync::Arc<dyn datafusion::physical_plan::ExecutionPlan>],
    ) -> datafusion::error::Result<std::sync::Arc<dyn datafusion::physical_plan::ExecutionPlan>>;

    /// `node` written for another instance when it is the engine's scan of data
    /// files the plan names, `None` for any other node.
    ///
    /// # Errors
    /// Returns an error if a file or an expression of the scan cannot be written.
    fn encode_files_scan(
        &self,
        node: &dyn datafusion::physical_plan::ExecutionPlan,
        ctx: &datafusion::physical_plan::proto::ExecutionPlanEncodeCtx<'_>,
    ) -> datafusion::error::Result<Option<EngineFilesScan>>;

    /// The scan [`Self::encode_files_scan`] wrote, over `table`, the table this
    /// instance serves by the scan's name.
    ///
    /// # Errors
    /// Returns an error if `table` is not the table the scan reads, or the scan
    /// cannot be rebuilt over it.
    fn decode_files_scan(
        &self,
        table: &dyn datafusion::catalog::TableProvider,
        scan: EngineFilesScan,
        ctx: &datafusion::physical_plan::proto::ExecutionPlanDecodeCtx<'_>,
    ) -> datafusion::error::Result<Arc<dyn datafusion::physical_plan::ExecutionPlan>>;
}

/// A scan of data files of one of the engine's tables, written for another
/// instance that serves the table.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EngineFilesScan {
    /// The table's name.
    pub table: String,
    /// The table's ID, which a table recreated under the name does not have.
    pub table_id: String,
    /// The files and the columns read of them, in the engine's own form.
    pub files: Vec<u8>,
    /// What every row read satisfies, in the engine's own form.
    pub predicate: Option<Vec<u8>>,
    /// Whether the engine may answer an aggregate of the rows from its cache.
    pub cached: bool,
}

/// The servers a query's plan is split over, and the nodes that reach them.
pub trait ServerSplit: Send + Sync {
    /// How many servers there are.
    fn servers(&self) -> usize;

    /// Which server, below [`Self::servers`], reads the data file of a name.
    fn home(&self, file_name: &str) -> usize;

    /// Whether a split that ends a scan sooner by about `saved` is worth it.
    fn worth(&self, saved: std::time::Duration) -> bool;

    /// The node each server runs its own plan of: `shares` by server, which
    /// together read each row of `whole` once.
    ///
    /// # Errors
    /// Returns an error if the plans in `shares` differ in more than their files.
    fn shares(
        &self,
        whole: Arc<dyn datafusion::physical_plan::ExecutionPlan>,
        shares: Vec<Arc<dyn datafusion::physical_plan::ExecutionPlan>>,
    ) -> datafusion::error::Result<Arc<dyn datafusion::physical_plan::ExecutionPlan>>;

    /// The node that runs `plan` on every server and returns all their rows.
    ///
    /// # Errors
    /// Returns an error if `plan` cannot run on the servers.
    fn collect(
        &self,
        plan: Arc<dyn datafusion::physical_plan::ExecutionPlan>,
    ) -> datafusion::error::Result<Arc<dyn datafusion::physical_plan::ExecutionPlan>>;
}

/// Structured planning error for operations that require the engine.
#[must_use]
pub fn engine_unavailable(action: &str) -> datafusion::error::DataFusionError {
    datafusion::error::DataFusionError::Configuration(engine_unavailable_message(action))
}

/// The message for an operation that needs the Cayenne engine in a build that
/// does not include it.
#[must_use]
pub fn engine_unavailable_message(action: &str) -> String {
    format!(
        "Failed to {action}: this Spice build does not include the Cayenne accelerator. Use a Spice build that includes it. See: https://spiceai.org/docs/components/data-accelerators/cayenne"
    )
}
