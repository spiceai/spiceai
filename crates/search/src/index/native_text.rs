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

type Query = dyn Fn(&str, Option<usize>, bool) -> Result<Arc<dyn TableProvider>, DataFusionError>
    + Send
    + Sync;

/// A native search provider whose accelerator owns index publication and row access.
pub struct NativeTextIndex {
    column: String,
    query: Arc<Query>,
}

impl NativeTextIndex {
    #[must_use]
    pub fn new(
        column: String,
        query: impl Fn(&str, Option<usize>, bool) -> Result<Arc<dyn TableProvider>, DataFusionError>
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
        (self.query)(text, limit, score)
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
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
}
