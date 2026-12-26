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

//! Helpers for [`ExecutionPlan`]s that wrap another plan.

use std::sync::Arc;

use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::execution_plan::LimitBehavior;

/// [`ExecutionPlan::limit_behavior`] for a wrapper that outputs exactly the rows of `input`,
/// partition for partition.
///
/// A limit moves past the wrapper when `input` takes one in turn, and stays above the wrapper when
/// it would stop at `input` anyway. Over a limit node it always moves: the wrapper reports that
/// node's fetch as its own but cannot tighten it, so a limit that stopped here would be dropped.
#[must_use]
pub fn wrapper_limit_behavior(input: &Arc<dyn ExecutionPlan>) -> LimitBehavior {
    match input.limit_behavior() {
        LimitBehavior::CopyToChildren
        | LimitBehavior::MoveToInput
        | LimitBehavior::Merge
        | LimitBehavior::Limit { .. } => LimitBehavior::MoveToInput,
        LimitBehavior::Stops | LimitBehavior::Window(_) => LimitBehavior::Stops,
    }
}
