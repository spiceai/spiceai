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

//! The [`QueryEngine`] trait abstracts the read-path, query-execution, and
//! data-write surface of a query engine.
//!
//! Consumers that only need to run queries, inspect table metadata, or write
//! records can depend on `Arc<dyn QueryEngine>` instead of the concrete
//! `DataFusion` struct, breaking the coupling to the `runtime` crate.

#![allow(clippy::missing_errors_doc)]

use std::fmt::Debug;
use std::sync::Arc;

use arrow::record_batch::RecordBatch;
use arrow_schema::Schema;
use async_trait::async_trait;
use datafusion::common::ParamValues;
use datafusion::common::TableReference;
use datafusion::datasource::TableProvider;
use datafusion::error::DataFusionError;
use datafusion::execution::SendableRecordBatchStream;
use datafusion::logical_expr::logical_plan::information_schema::ColumnsDetail;
use datafusion::logical_expr::{LogicalPlan, Show, ShowKind};
use datafusion::prelude::SessionContext;
use snafu::Snafu;

use crate::allowlist::ResolvedTableAwareAllowlist;

/// Errors returned by [`QueryEngine`] methods.
#[derive(Snafu, Debug)]
#[snafu(visibility(pub))]
pub enum Error {
    #[snafu(display("Failed to retrieve schema for table '{table_ref}': {source}"))]
    GetSchema {
        table_ref: String,
        source: DataFusionError,
    },

    #[snafu(display("Failed to retrieve public table names: {source}"))]
    GetTableNames { source: DataFusionError },

    #[snafu(display("Query execution failed: {source}"))]
    QueryExecution { source: DataFusionError },

    #[snafu(display("Failed to write data to table '{table_ref}': {source}"))]
    WriteData {
        table_ref: String,
        source: DataFusionError,
    },
}

pub type Result<T> = std::result::Result<T, Error>;

/// Options for a SQL query executed via [`QueryEngine::execute_query`].
pub struct QueryRequest {
    /// The SQL text to execute.
    pub sql: String,

    /// When `true`, reject any DDL, DML, COPY, or statement nodes.
    pub read_only: bool,

    /// Bind parameters (`$1`, `$2`, ...) for the query.
    pub parameters: Option<ParamValues>,

    /// Restrict which tables the query may reference.
    pub table_allowlist: Option<ResolvedTableAwareAllowlist>,

    /// The most rows to return, as a `LIMIT` on the query's plan. A statement that writes or
    /// describes is not limited.
    pub fetch: Option<usize>,
}

impl QueryRequest {
    /// Create a new query request with the given SQL.
    #[must_use]
    pub fn new(sql: impl Into<String>) -> Self {
        Self {
            sql: sql.into(),
            read_only: false,
            parameters: None,
            table_allowlist: None,
            fetch: None,
        }
    }

    /// Mark this query as read-only, rejecting any write operations.
    #[must_use]
    pub fn read_only(mut self, read_only: bool) -> Self {
        self.read_only = read_only;
        self
    }

    /// Set bind parameters for the query.
    #[must_use]
    pub fn parameters(mut self, params: ParamValues) -> Self {
        self.parameters = Some(params);
        self
    }

    /// Restrict the query to only reference tables in the allowlist.
    #[must_use]
    pub fn allow_tables(mut self, allowlist: ResolvedTableAwareAllowlist) -> Self {
        self.table_allowlist = Some(allowlist);
        self
    }

    /// Return at most `rows` rows: the query runs as if it ended in `LIMIT rows`, so it
    /// finishes once it has them, and sources that take a limit stop early.
    #[must_use]
    pub fn fetch(mut self, rows: usize) -> Self {
        self.fetch = Some(rows);
        self
    }
}

/// Whether a `fetch` limit applies to `plan`. A query takes one. A statement that writes or
/// describes does not: DML, DDL, `COPY`, `EXPLAIN`, `ANALYZE`, `DESCRIBE`, and the other
/// statements (`SET`, `PREPARE`, `EXECUTE`, transactions). These answer with a few rows of their
/// own, `EXPLAIN` and `ANALYZE` must stay at the root of a plan, and a limit over a write would
/// hide it from the checks that find a write at the root.
#[must_use]
pub fn fetch_applies_to(plan: &LogicalPlan) -> bool {
    !matches!(
        plan,
        LogicalPlan::Dml(_)
            | LogicalPlan::Ddl(_)
            | LogicalPlan::Copy(_)
            | LogicalPlan::Statement(_)
            | LogicalPlan::Explain(_)
            | LogicalPlan::Analyze(_)
            | LogicalPlan::Show(Show {
                kind: ShowKind::Describe { .. }
                    | ShowKind::Columns {
                        detail: ColumnsDetail::Describe,
                        ..
                    },
                ..
            })
    )
}

#[derive(Debug, Clone, PartialEq)]
pub enum UpdateType {
    Append,
    Overwrite,
    Changes,
}

#[derive(Debug, Clone)]
pub struct DataUpdate {
    pub schema: Arc<Schema>,
    pub data: Vec<RecordBatch>,
    /// The type of update to perform.
    /// If `UpdateType::Append`, the runtime will append the data to the existing dataset.
    /// If `UpdateType::Overwrite`, the runtime will overwrite the existing data with the new data.
    /// If `UpdateType::Changes`, the runtime will apply the changes to the existing data.
    pub update_type: UpdateType,
}

/// Trait for components that provide query execution capabilities.
///
/// This trait captures the read-path, query execution, and data write surface
/// of the query engine, allowing consumers to depend on `Arc<dyn QueryEngine>`
/// rather than the concrete `DataFusion` struct from the `runtime` crate.
#[async_trait]
pub trait QueryEngine: Send + Sync + Debug {
    // --- Session access ---

    /// Returns the underlying [`SessionContext`].
    fn session_context(&self) -> &Arc<SessionContext>;

    // --- Table metadata ---

    /// Async table lookup by reference.
    async fn get_table(&self, table_ref: &TableReference) -> Option<Arc<dyn TableProvider>>;

    /// Sync table lookup. Works for tables in `SpiceSchemaProvider`-backed
    /// schemas where the lookup is an in-memory `DashMap` read.
    fn get_table_sync(&self, table_ref: &TableReference) -> Option<Arc<dyn TableProvider>>;

    /// Check if a table exists.
    fn table_exists(&self, table_ref: &TableReference) -> bool;

    /// Get the Arrow schema for a dataset.
    async fn get_arrow_schema(&self, table_ref: TableReference) -> Result<Schema>;

    /// Get user-visible table names (excludes internal schemas like `runtime`).
    fn get_user_table_names(&self) -> Vec<TableReference>;

    /// Get all public table names as fully-qualified strings.
    ///
    /// # Errors
    ///
    /// Returns an error if the underlying table metadata cannot be read.
    fn get_public_table_names(&self) -> Result<Vec<String>>;

    // --- Access control ---

    /// Check if a specific table is writable.
    fn is_writable(&self, table_ref: &TableReference) -> bool;

    /// Check if the catalog containing a table reference is writable.
    fn is_path_catalog_writable(&self, table_ref: &TableReference) -> bool;

    // --- Query execution ---

    /// Execute a SQL query and return the result stream.
    ///
    /// This is the primary query execution entry point. The implementation
    /// handles planning, validation, caching, and telemetry internally.
    async fn execute_query(&self, request: QueryRequest) -> Result<SendableRecordBatchStream>;

    /// Execute an already-planned [`LogicalPlan`] and return the result stream.
    async fn execute_plan(&self, plan: LogicalPlan) -> Result<SendableRecordBatchStream>;

    // --- Data write ---

    /// Write record batches to a table.
    ///
    /// `schema` is provided explicitly so callers can specify the
    /// intended schema even when `data` is empty.
    async fn write_data(
        &self,
        table_ref: &TableReference,
        schema: Arc<Schema>,
        data: Vec<RecordBatch>,
        update_type: UpdateType,
    ) -> Result<()>;
}
