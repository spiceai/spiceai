/*
Copyright 2024-2025 The Spice.ai OSS Authors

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

use async_trait::async_trait;
use datafusion::{datasource::TableProvider, error::DataFusionError};
use spice_table::Index;

/// What a native text query returns.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NativeTextRequest {
    /// `text_search`: the best hits by score, up to `limit`, with a `_score` column when
    /// `include_score` is set.
    Search {
        limit: Option<usize>,
        include_score: bool,
    },
    /// `text_match`: every matching row, unscored, with the table's schema. Regex clauses are
    /// evaluated, as in the Tantivy-backed `text_match`.
    Match,
}

type Query = dyn Fn(&str, NativeTextRequest) -> Result<Arc<dyn TableProvider>, DataFusionError>
    + Send
    + Sync;

/// A native search provider whose accelerator owns index publication and row access.
#[derive(Clone)]
pub struct NativeTextIndex {
    column: String,
    query: Arc<Query>,
}

impl NativeTextIndex {
    #[must_use]
    pub fn new(
        column: String,
        query: impl Fn(&str, NativeTextRequest) -> Result<Arc<dyn TableProvider>, DataFusionError>
        + Send
        + Sync
        + 'static,
    ) -> Self {
        Self {
            column,
            query: Arc::new(query),
        }
    }

    #[must_use]
    pub fn column(&self) -> &str {
        &self.column
    }

    /// Create the provider for one text search.
    ///
    /// # Errors
    /// Returns the accelerator's query construction error.
    pub fn query(
        &self,
        text: &str,
        limit: Option<usize>,
        score: bool,
    ) -> Result<Arc<dyn TableProvider>, DataFusionError> {
        (self.query)(
            text,
            NativeTextRequest::Search {
                limit,
                include_score: score,
            },
        )
    }

    /// Create the provider for one `text_match`: every row that matches `text`, unscored.
    ///
    /// # Errors
    /// Returns the accelerator's query construction error.
    pub fn matches(&self, text: &str) -> Result<Arc<dyn TableProvider>, DataFusionError> {
        (self.query)(text, NativeTextRequest::Match)
    }
}

impl std::fmt::Debug for NativeTextIndex {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("NativeTextIndex")
            .field("column", &self.column)
            .finish_non_exhaustive()
    }
}

#[async_trait]
impl Index for NativeTextIndex {
    fn name(&self) -> &'static str {
        "native_text"
    }
    fn required_columns(&self) -> Vec<String> {
        vec![self.column.clone()]
    }

    /// The accelerator records the index's runs in the commit that publishes their rows, so
    /// nothing is left to publish outside the table.
    async fn prepare_publish(
        &self,
    ) -> datafusion::error::Result<Option<Box<dyn spice_table::PreparedPublication>>> {
        Ok(None)
    }

    fn publication(&self, window: spice_table::WriteWindow) -> spice_table::IndexPublication {
        // Runs ride the data commit, so they show when the table publishes the write: an
        // overwrite only after its input ends, an append possibly before.
        if window == spice_table::WriteWindow::ReplaceAll {
            spice_table::IndexPublication::AfterInputEnds
        } else {
            spice_table::IndexPublication::AsItWrites
        }
    }

    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
}
