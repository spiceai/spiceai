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
//! `rrf` and `rerank` are planned as `Temporary` scans, which are never cached. A
//! `LATERAL` search call reads its table through a bound function the plan does not
//! expose, so its table is not recorded.

use std::collections::HashSet;
use std::sync::Arc;

use datafusion::catalog::TableProvider;
use datafusion::common::TableReference;
use datafusion::logical_expr::LogicalPlan;
use search::provider::SearchQueryProvider;

/// The table a `text_search` or `vector_search` provider searches, or `None` for
/// any other provider.
fn searched_table(provider: &dyn TableProvider) -> Option<TableReference> {
    if let Some(provider) = provider.downcast_ref::<SearchQueryProvider>() {
        return provider.searched_table();
    }
    runtime_search::full_text_udtf::native_search_source(provider)
        .or_else(|| crate::embeddings::udtf::searched_table(provider))
}

/// The table set a results-cache entry for `plan` records: `input_tables` and the
/// tables `plan` reads through a search table function.
pub(super) fn with_searched_tables(
    plan: &LogicalPlan,
    input_tables: &Arc<HashSet<TableReference>>,
) -> Arc<HashSet<TableReference>> {
    cache::with_search_function_dependencies(plan, input_tables, searched_table)
}

pub(super) use cache::without_search_function_dependencies;
