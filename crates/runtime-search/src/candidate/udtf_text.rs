/*
Copyright 2026 The Spice.ai OSS Authors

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

//! [`CandidateGeneration`] that is index-opaque: it re-issues the `text_search()` UDTF and lets
//! the UDTF's own index probe decide which index serves the query.
//!
//! Originally written for Elasticsearch BM25 search, it is also used for the compound
//! (write-through warm Tantivy + Elasticsearch fallback) full-text index, and for Cayenne's
//! native full-text index. For the compound index the query may be served entirely from the
//! warm Tantivy tier without ever reaching Elasticsearch, so this candidate must not be read as
//! "always Elasticsearch".

use std::sync::Arc;

use datafusion::catalog::TableProvider;
use datafusion::common::TableReference;
use datafusion::error::DataFusionError;
use search::generation::CandidateGeneration;
use tonic::async_trait;

use crate::udtf::{TEXT_SEARCH_UDTF_NAME, TextSearchTableFuncArgs};
use runtime_query_engine::query_engine::QueryEngine;

/// A [`CandidateGeneration`] that issues `text_search()` UDTF calls for a single field on a
/// single table. Which index actually serves the query (Elasticsearch, or a compound's warm
/// Tantivy tier with Elasticsearch fallback) is resolved by the UDTF dispatcher, not here.
pub struct UdtfTextSearchCandidate {
    /// The field (column) to search.
    field: String,
    df: Arc<dyn QueryEngine>,
    tbl: TableReference,
}

impl UdtfTextSearchCandidate {
    pub fn new(field: String, df: Arc<dyn QueryEngine>, tbl: TableReference) -> Self {
        Self { field, df, tbl }
    }
}

#[async_trait]
impl CandidateGeneration for UdtfTextSearchCandidate {
    #[expect(deprecated)] // DF54: TableFunctionImpl::call deferred (needs Session); see follow-up
    fn search(
        &self,
        query: String,
        limit: Option<usize>,
    ) -> Result<Arc<dyn TableProvider>, DataFusionError> {
        let udtf_args = TextSearchTableFuncArgs {
            tbl: self.tbl.clone(),
            query,
            column: Some(self.field.clone()),
            limit: crate::candidate::udtf_candidate_limit(limit),
            include_score: Some(true),
        }
        .to_expr();

        self.df
            .session_context()
            .table_function(TEXT_SEARCH_UDTF_NAME)?
            .create_table_provider(udtf_args.as_slice())
    }

    fn value_derived_from(&self) -> String {
        self.field.clone()
    }
}
