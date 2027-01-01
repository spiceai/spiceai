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
//! cached, except after `LATERAL`, where they too are a [`TableFunctionApply`] that holds
//! the searches they fuse or rerank as arguments. A `LATERAL` call is cached only when
//! it names every table it reads ([`lateral_call_names_its_tables`]) and is not
//! volatile, which a `rerank` is.

use std::collections::HashSet;
use std::sync::Arc;

use datafusion::catalog::TableProvider;
use datafusion::common::TableReference;
use datafusion::logical_expr::LogicalPlan;
use datafusion::logical_expr::table_function::TableFunctionApply;
use runtime_search::udtf::tables_named_by_call;

/// The table a `text_search` or `vector_search` provider searches, or `None` for
/// any other provider.
fn searched_table(provider: &dyn TableProvider) -> Option<TableReference> {
    search::provider::searched_table(provider)
        .or_else(|| crate::embeddings::udtf::searched_table(provider))
}

/// The tables the `LATERAL` call `apply` reads, when the call names every one of
/// them (see [`tables_named_by_call`]): the table of a `text_search` or
/// `vector_search` call, or those of the searches an `rrf` or `rerank` call holds.
/// `None` for a call that does not name what it reads.
fn lateral_searched_tables(apply: &TableFunctionApply) -> Option<Vec<TableReference>> {
    tables_named_by_call(&apply.function_name, &apply.call_arguments)
}

/// Whether the results of a plan that holds the `LATERAL` call `apply` may be cached:
/// only when the call names every table it reads, which [`with_searched_tables`]
/// then records. Any other bound table function reads what the plan does not show.
pub(super) fn lateral_call_names_its_tables(apply: &TableFunctionApply) -> bool {
    lateral_searched_tables(apply).is_some()
}

/// The tables the plan node `node` reads through a search table function.
fn node_searched_tables(node: &LogicalPlan) -> Vec<TableReference> {
    if let LogicalPlan::TableScan(scan) = node {
        return datafusion::datasource::source_as_provider(&scan.source)
            .ok()
            .and_then(|provider| searched_table(provider.as_ref()))
            .into_iter()
            .collect();
    }
    TableFunctionApply::from_plan(node)
        .and_then(lateral_searched_tables)
        .unwrap_or_default()
}

/// The table set a results-cache entry for `plan` records: `input_tables` and the
/// tables `plan` reads through a search table function.
pub(super) fn with_searched_tables(
    plan: &LogicalPlan,
    input_tables: &Arc<HashSet<TableReference>>,
) -> Arc<HashSet<TableReference>> {
    cache::with_search_function_dependencies(plan, input_tables, node_searched_tables)
}

pub(super) use cache::without_search_function_dependencies;
