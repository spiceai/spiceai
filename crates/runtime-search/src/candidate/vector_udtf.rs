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
use std::sync::Arc;

use crate::udtf::{VECTOR_SEARCH_UDTF_NAME, VectorSearchTableFuncArgs};
use datafusion::catalog::TableProvider;
use datafusion::error::DataFusionError;

use datafusion::common::TableReference;
use search::generation::CandidateGeneration;

use runtime_query_engine::query_engine::QueryEngine;

pub struct VectorUDTFGeneration {
    df: Arc<dyn QueryEngine>,
    tbl: TableReference,
    embedding_column: String,
    is_chunked: bool,
}

impl VectorUDTFGeneration {
    pub fn new(
        df: &Arc<dyn QueryEngine>,
        tbl: &TableReference,
        embedding_column: &str,
        is_chunked: bool,
    ) -> Self {
        Self {
            df: Arc::clone(df),
            tbl: tbl.clone(),
            embedding_column: embedding_column.to_string(),
            is_chunked,
        }
    }
}

#[async_trait::async_trait]
impl CandidateGeneration for VectorUDTFGeneration {
    #[expect(deprecated)] // DF54: TableFunctionImpl::call deferred (needs Session); see follow-up
    fn search(
        &self,
        query: String,
        limit: Option<usize>,
    ) -> Result<Arc<dyn TableProvider>, DataFusionError> {
        let udtf_args = VectorSearchTableFuncArgs {
            tbl: self.tbl.clone(),
            queries: vec![query.clone()],
            query,
            column: Some(self.embedding_column.clone()),
            limit: crate::candidate::udtf_candidate_limit(limit),
            include_score: Some(true),
            distance_metric: None,
        }
        .to_expr()?;
        self.df
            .session_context()
            .table_function(VECTOR_SEARCH_UDTF_NAME)?
            .create_table_provider(udtf_args.as_slice())
    }

    fn value_derived_from(&self) -> String {
        self.embedding_column.clone()
    }

    fn value_projection_name(&self) -> String {
        if self.is_chunked {
            "_match".to_string()
        } else {
            self.embedding_column.clone()
        }
    }
}
