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

use datafusion::common::extensions_options;
use datafusion::config::ConfigExtension;
use datafusion::logical_expr::LogicalPlan;
use datafusion_dml::MergeParams;
use runtime_datafusion::join_accumulator::DEFAULT_MAXIMUM_SHARED_INLIST_MEMORY_BYTES;

const ANTI_JOIN_SORT_MERGE_MIN_ROWS: usize = 10_000_000;
const ANTI_JOIN_SORT_MERGE_MEMORY_POOL_FRACTION: f64 = 0.125;
const EXACT_JOIN_FILTER_MIN_PROBE_ROWS: usize = 100_000;
const EXACT_JOIN_FILTER_MIN_PROBE_TO_BUILD_RATIO: usize = 10;

extensions_options! {
    /// Cayenne optimizer configuration.
    pub struct CayenneOptimizerConfig {
        /// Minimum LEFT/build-side row count before rewriting a hash join to sort-merge. A build side estimated past `sort_merge_memory_pool_fraction` of the pool is rewritten whatever its row count; below that, a build side exceeding only its even share of the pool must also clear this floor.
        pub sort_merge_min_rows: usize, default = ANTI_JOIN_SORT_MERGE_MIN_ROWS

        /// Fraction of the query memory pool that the estimated hash-join build side must exceed before rewriting to sort-merge. Set to 0 to disable the memory gate.
        pub sort_merge_memory_pool_fraction: f64, default = ANTI_JOIN_SORT_MERGE_MEMORY_POOL_FRACTION

        /// Effective query memory pool size in bytes. Runtime wiring sets this from `runtime.query.memory_limit`; direct DataFusion users can leave it unset to use the row-count gate only.
        pub sort_merge_memory_pool_bytes: Option<usize>, default = None

        /// Maximum estimated LEFT/build-side join-key bytes before preserving DataFusion's default hash-join accumulator instead of using Cayenne's exact in-list accumulator.
        pub exact_join_filter_max_bytes: usize, default = DEFAULT_MAXIMUM_SHARED_INLIST_MEMORY_BYTES

        /// Minimum known RIGHT/probe-side row count before using Cayenne's exact in-list accumulator.
        pub exact_join_filter_min_probe_rows: usize, default = EXACT_JOIN_FILTER_MIN_PROBE_ROWS

        /// Minimum known RIGHT/probe-side to LEFT/build-side row-count ratio before using Cayenne's exact in-list accumulator. Set to 0 to disable the ratio gate.
        pub exact_join_filter_min_probe_to_build_ratio: usize, default = EXACT_JOIN_FILTER_MIN_PROBE_TO_BUILD_RATIO
    }
}

impl ConfigExtension for CayenneOptimizerConfig {
    const PREFIX: &'static str = "cayenne";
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
}

/// Structured planning error for operations that require the engine.
#[must_use]
pub fn engine_unavailable() -> datafusion::error::DataFusionError {
    datafusion::error::DataFusionError::Configuration("Cayenne engine is unavailable. Build spiced with accelerator-cayenne to use Cayenne DDL, DML, and MERGE.".to_string())
}
