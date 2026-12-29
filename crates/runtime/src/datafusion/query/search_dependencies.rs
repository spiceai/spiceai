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

//! The tables a SQL result reads through the search table functions, which the
//! results cache records so a refresh evicts the result as it evicts the search
//! cache's results (see [`cache::with_search_function_dependencies`]).
//!
//! A call is planned as a scan of the provider it returns, which names the table it
//! searches. After `LATERAL` it is planned as a [`TableFunctionApply`], which keeps the
//! call as written. `rrf` and `rerank` are planned as `Temporary` scans, which are never
//! cached.

use std::collections::HashSet;
use std::sync::Arc;

use datafusion::catalog::TableProvider;
use datafusion::common::TableReference;
use datafusion::logical_expr::LogicalPlan;
use datafusion::logical_expr::table_function::TableFunctionApply;
use runtime_search::udtf::{is_search_function, searched_table_argument};

/// The table a `text_search` or `vector_search` provider searches, or `None` for
/// any other provider.
fn searched_table(provider: &dyn TableProvider) -> Option<TableReference> {
    search::provider::searched_table(provider)
        .or_else(|| crate::embeddings::udtf::searched_table(provider))
}

/// The table the `LATERAL` call `apply` searches, when it calls `text_search` or
/// `vector_search`.
fn lateral_searched_table(apply: &TableFunctionApply) -> Option<TableReference> {
    is_search_function(&apply.function_name)
        .then(|| searched_table_argument(&apply.call_arguments))
        .flatten()
}

/// The table the plan node `node` reads through a search table function.
fn node_searched_table(node: &LogicalPlan) -> Option<TableReference> {
    if let LogicalPlan::TableScan(scan) = node {
        let provider = datafusion::datasource::source_as_provider(&scan.source).ok()?;
        return searched_table(provider.as_ref());
    }
    TableFunctionApply::from_plan(node).and_then(lateral_searched_table)
}

/// The table set a results-cache entry for `plan` records: `input_tables` and the
/// tables `plan` reads through a search table function.
pub(super) fn with_searched_tables(
    plan: &LogicalPlan,
    input_tables: &Arc<HashSet<TableReference>>,
) -> Arc<HashSet<TableReference>> {
    cache::with_search_function_dependencies(plan, input_tables, node_searched_table)
}

pub(super) use cache::without_search_function_dependencies;
