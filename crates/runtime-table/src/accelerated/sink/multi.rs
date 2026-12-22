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

use std::{panic::AssertUnwindSafe, sync::Arc};

use datafusion::{
    catalog::TableProvider, execution::SendableRecordBatchStream, logical_expr::dml::InsertOp,
    physical_plan::execute_stream,
};
use futures::FutureExt;
use spice_table::Index;
use util::{RetryError, session_state::CurrentScanView};

use super::{RefreshWrite, SynchronizedTable, TableSink};
use crate::accelerated::{
    Error,
    refresh_task::{inner_err_from_retry_ref, retry_from_df_error},
};

#[cfg(test)]
mod synchronized_refresh;

#[derive(Debug)]
pub(crate) struct MultiSink {
    parent: TableSink,
    synchronized_tables: Vec<SynchronizedTable>,
}

impl MultiSink {
    pub fn new(table_provider: Arc<dyn TableProvider>, dataset_name: String) -> Self {
        Self {
            parent: TableSink::new(table_provider, dataset_name),
            synchronized_tables: Vec::new(),
        }
    }

    pub fn with_sink_indexes(mut self, indexes: Vec<Arc<dyn Index + Send + Sync>>) -> Self {
        self.parent = self.parent.with_sink_indexes(indexes);
        self
    }

    pub fn with_engine_type_rewrites(
        mut self,
        rules: arrow_tools::type_rewrite::TypeRewriteRules,
    ) -> Self {
        self.parent = self.parent.with_engine_type_rewrites(rules);
        self
    }

    pub fn add_synchronized_table(&mut self, synchronized_table: SynchronizedTable) {
        self.synchronized_tables.push(synchronized_table);
    }

    pub fn synchronized_tables(&self) -> &[SynchronizedTable] {
        &self.synchronized_tables
    }

    pub async fn insert_into(
        &self,
        input: SendableRecordBatchStream,
        op: InsertOp,
        write: &RefreshWrite,
    ) -> Result<(), RetryError<Error>> {
        let mut state = write.state(&util::session_state::session_context().state());
        if op == InsertOp::Append && !self.synchronized_tables.is_empty() {
            // A source error must not publish a prefix that no copy will see.
            state
                .config_mut()
                .set_extension(Arc::new(datafusion_dml::InsertAsOneWrite));
        }
        // A copy may already hold its write lock while waiting for the parent's
        // encode permits. Finish the parent before asking any copy to write.
        let mut result = self.parent.insert_into(input, op, &state).await;
        if let Err(error) = &result
            && !matches!(
                inner_err_from_retry_ref(error),
                Error::RefreshFailedAfterCommit { .. }
            )
        {
            return result;
        }

        // Even if an index failed to finalize, the committed rows must reach
        // every copy. Keep the first error while trying the remaining copies.
        for copy in &self.synchronized_tables {
            let replaced = AssertUnwindSafe(self.replace_copy(copy))
                .catch_unwind()
                .await
                .unwrap_or_else(|panic| {
                    Err(RetryError::permanent(Error::RefreshWorkerPanicked {
                        dataset_name: copy.child_dataset_name().to_string(),
                        message: crate::accelerated::RefreshTaskRunner::panic_to_message(panic),
                    }))
                });
            if let Err(error) = replaced {
                tracing::debug!(dataset = %copy.child_dataset_name(), "Failed to refresh synchronized copy: {error}");
                result = result.and(Err(super::after_commit(error, op)));
            }
        }
        result
    }

    async fn replace_copy(&self, copy: &SynchronizedTable) -> Result<(), RetryError<Error>> {
        // The refresh holds the parent's write mutex through every scan. Read
        // the accelerator directly so an empty result cannot fall back to the source.
        let mut state = util::session_state::session_context().state();
        state.config_mut().set_extension(Arc::new(CurrentScanView));
        let plan = self
            .parent
            .table_provider
            .scan(&state, None, &[], None)
            .await
            .map_err(retry_from_df_error)?;
        let rows = execute_stream(plan, state.task_ctx()).map_err(retry_from_df_error)?;
        TableSink::new(
            copy.child_accelerator(),
            copy.child_dataset_name().to_string(),
        )
        .with_engine_type_rewrites(copy.child_type_rewrites())
        .insert_into(rows, InsertOp::Overwrite, &state)
        .await
    }
}
