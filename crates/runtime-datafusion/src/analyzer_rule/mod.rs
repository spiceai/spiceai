/*
Copyright 2025 The Spice.ai OSS Authors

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
pub mod duplicate_plan_node;
pub use duplicate_plan_node::*;

pub mod exact_float_decimal_cast;
pub use exact_float_decimal_cast::ExactFloatLiteralDecimalCast;

pub mod round_decimal_places_literal;
pub use round_decimal_places_literal::RoundDecimalPlacesLiteral;

pub mod partitioned_table_scan_rewrite;
pub use partitioned_table_scan_rewrite::*;

pub mod correlated_filter_push_down;
pub use correlated_filter_push_down::{CorrelatedFilterPushDown, federation_analyzer_rule};

use std::sync::Arc;

use crate::checked_arithmetic::CheckedIntegerOverflow;
use datafusion::optimizer::AnalyzerRule;
use datafusion::optimizer::analyzer::{
    resolve_grouping_function::ResolveGroupingFunction, type_coercion::TypeCoercion,
};

/// Builds the analyzer-rule list Spice runs, in Spice's order.
pub struct AnalyzerRulesBuilder {
    include_federation: bool,
    extra_rules: Vec<Arc<dyn AnalyzerRule + Send + Sync>>,
}

impl AnalyzerRulesBuilder {
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    #[must_use]
    pub fn include_federation(mut self, include: bool) -> Self {
        self.include_federation = include;
        self
    }

    #[must_use]
    pub fn with_extra_rules(
        mut self,
        extra_rules: impl IntoIterator<Item = Arc<dyn AnalyzerRule + Send + Sync>>,
    ) -> Self {
        self.extra_rules.extend(extra_rules);
        self
    }

    /// Spice customizes the order of the analyzer rules, since some of them are only relevant when `DataFusion` is executing the query,
    /// as opposed to when underlying federated query engines will execute the query.
    ///
    /// This list should be kept in sync with the default rules in `Analyzer::new()`, but with the federation analyzer rule added first.
    #[must_use]
    pub fn build(self) -> Vec<Arc<dyn AnalyzerRule + Send + Sync>> {
        let mut rules: Vec<Arc<dyn AnalyzerRule + Send + Sync>> = vec![];
        if self.include_federation {
            rules.push(Arc::new(federation_analyzer_rule()));
        }
        // The rest of these rules are run after the federation analyzer since they only affect internal DataFusion execution.
        rules.push(Arc::new(ResolveGroupingFunction::new()));
        rules.extend(coercion_rules());
        rules.extend([
            // After coercion has placed the float-literal-to-decimal casts, and
            // before the optimizer folds them inexactly (#14970).
            Arc::new(ExactFloatLiteralDecimalCast::new()) as Arc<dyn AnalyzerRule + Send + Sync>,
            // After coercion, before SimplifyExpressions can fold integer
            // literals with wrapping kernels.
            Arc::new(CheckedIntegerOverflow::new()) as Arc<dyn AnalyzerRule + Send + Sync>,
        ]);
        rules.into_iter().chain(self.extra_rules).collect()
    }
}

/// The analyzer rules that settle a plan's types, in the order Spice runs them.
///
/// A plan federated to another Spice runtime as Substrait is cut out before
/// these run (see [`AnalyzerRulesBuilder::build`]), so the sidecar runs them on
/// it before encoding: the types it then expects back, and the plan it sends,
/// are the ones the upstream would derive from the same query.
#[must_use]
pub fn coercion_rules() -> Vec<Arc<dyn AnalyzerRule + Send + Sync>> {
    vec![
        // Before type coercion: `round`'s decimal return type is only
        // `Decimal(p, decimal_places)` when `decimal_places` is a literal.
        // SQL integers are `Int64`, so coercion would wrap them as
        // `CAST(Int64(n) AS Int32)` and analysis would report
        // `Decimal(p+1, s)` while execution produces `Decimal(p, n)`
        // (#15652, #15708; spiceai/datafusion#273).
        Arc::new(RoundDecimalPlacesLiteral::new()),
        Arc::new(TypeCoercion::new()),
    ]
}

impl Default for AnalyzerRulesBuilder {
    fn default() -> Self {
        Self {
            include_federation: true,
            extra_rules: vec![],
        }
    }
}
