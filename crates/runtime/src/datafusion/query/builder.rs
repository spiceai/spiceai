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

use std::{collections::HashSet, sync::Arc};

use datafusion::common::ParamValues;
use datafusion::execution::SessionState;
use datafusion::logical_expr::LogicalPlan;
use runtime_query_engine::allowlist::ResolvedTableAwareAllowlist;
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use crate::datafusion::{DataFusion, query::QueryMethod};

use super::{Query, QueryRuntimeBinding, ResultsCacheMode, tracker::QueryTracker};

/// A random (version 4) query id drawn from the thread-local generator.
///
/// `Uuid::new_v4` reads the operating system's entropy source, a system call on
/// every query. The thread-local generator is a cryptographic generator seeded from
/// that same source, so ids stay unpredictable without a system call each.
pub(crate) fn new_query_id() -> Uuid {
    uuid::Builder::from_random_bytes(rand::random()).into_uuid()
}

enum SqlOrPlan {
    Sql(Arc<str>),
    /// Pre-parsed plan with the original SQL retained for cache key compatibility.
    Plan(Box<LogicalPlan>, Arc<str>),
}

pub struct QueryBuilder {
    df: Arc<DataFusion>,
    method: SqlOrPlan,
    parameters: Option<ParamValues>,
    table_allowlist: Option<ResolvedTableAwareAllowlist>,
    query_id: Uuid,
    cancellation_token: Option<CancellationToken>,
    read_only: bool,
    read_only_for_every_caller: bool,
    results_cache_mode: ResultsCacheMode,
    runtime_binding: QueryRuntimeBinding,
    emit_tracker: bool,
    serialized_plan_cache_key: Option<Arc<str>>,
    planning_session: Option<Box<SessionState>>,
    fetch: Option<usize>,
}

impl QueryBuilder {
    pub fn new(sql: &str, df: Arc<DataFusion>) -> Self {
        Self {
            df,
            method: SqlOrPlan::Sql(Arc::from(sql)),
            parameters: None,
            query_id: new_query_id(),
            table_allowlist: None,
            cancellation_token: None,
            read_only: false,
            read_only_for_every_caller: false,
            results_cache_mode: ResultsCacheMode::default(),
            runtime_binding: QueryRuntimeBinding::QueryRuntime,
            emit_tracker: true,
            serialized_plan_cache_key: None,
            planning_session: None,
            fetch: None,
        }
    }

    /// Build a query from an already-owned [`Arc<str>`] SQL string.
    ///
    /// Prefer this over [`Self::new`] when the caller already holds an
    /// `Arc<str>` (for example after decoding an HTTP body) so the SQL is not
    /// copied again.
    pub fn new_arc(sql: Arc<str>, df: Arc<DataFusion>) -> Self {
        Self {
            df,
            method: SqlOrPlan::Sql(sql),
            parameters: None,
            query_id: new_query_id(),
            table_allowlist: None,
            cancellation_token: None,
            read_only: false,
            read_only_for_every_caller: false,
            results_cache_mode: ResultsCacheMode::default(),
            runtime_binding: QueryRuntimeBinding::QueryRuntime,
            emit_tracker: true,
            serialized_plan_cache_key: None,
            planning_session: None,
            fetch: None,
        }
    }

    /// Build a `QueryBuilder` from a pre-parsed [`LogicalPlan`] and its original SQL.
    ///
    /// The SQL string is retained so that results-cache lookups use the same key
    /// as an equivalent [`QueryBuilder::new`] call, meaning cached SELECT results
    /// written by one path are visible to the other.
    ///
    /// Use this when the plan has already been parsed externally (e.g. for
    /// read-only auth validation) to avoid re-parsing.
    pub fn from_plan(plan: LogicalPlan, sql: impl Into<Arc<str>>, df: Arc<DataFusion>) -> Self {
        Self {
            df,
            method: SqlOrPlan::Plan(Box::new(plan), sql.into()),
            parameters: None,
            query_id: new_query_id(),
            table_allowlist: None,
            read_only: false,
            read_only_for_every_caller: false,
            cancellation_token: None,
            results_cache_mode: ResultsCacheMode::default(),
            runtime_binding: QueryRuntimeBinding::QueryRuntime,
            emit_tracker: true,
            serialized_plan_cache_key: None,
            planning_session: None,
            fetch: None,
        }
    }

    /// A wire plan is keyed by its serialized digest only in plan cache mode.
    pub(crate) fn from_substrait_plan(
        plan: LogicalPlan,
        digest: String,
        session: Option<SessionState>,
        df: Arc<DataFusion>,
    ) -> Self {
        let mut builder = Self::from_plan(plan, digest.clone(), df);
        builder.serialized_plan_cache_key = Some(digest.into());
        builder.planning_session = session.map(Box::new);
        builder
    }

    #[must_use]
    pub fn allow_tables(mut self, allowed_tables: ResolvedTableAwareAllowlist) -> Self {
        self.table_allowlist = Some(allowed_tables);
        self
    }

    #[must_use]
    pub fn query_id(mut self, query_id: Uuid) -> Self {
        self.query_id = query_id;
        self
    }

    #[must_use]
    pub fn parameters(mut self, parameters: Option<ParamValues>) -> Self {
        self.parameters = parameters;
        self
    }

    /// Supplies a cancellation token that this query will observe. When the
    /// token is cancelled, any in-flight stream produced by this query yields
    /// a cancellation error and terminates.
    ///
    /// If this is unset, the query attempts to observe the current
    /// [`runtime_request_context::RequestContext`]'s cancellation token.
    #[must_use]
    pub fn cancellation_token(mut self, token: CancellationToken) -> Self {
        self.cancellation_token = Some(token);
        self
    }

    /// Enforce read-only SQL execution.
    ///
    /// When enabled, the planned query is additionally checked with
    /// [`crate::datafusion::sql_validator::validate_sql_query_read_only`] and rejected if it
    /// contains any DDL, DML, COPY, or `LogicalPlan::Statement` node (including
    /// `PREPARE`/`EXECUTE`/`DEALLOCATE`) — regardless of whether the target
    /// catalogs/datasets are individually marked writable.
    ///
    /// Used by surfaces that execute SQL on behalf of an LLM or unauthenticated caller
    /// (the built-in `sql` tool, `/v1/nsql`).
    #[must_use]
    pub fn read_only(mut self, read_only: bool) -> Self {
        self.read_only = read_only;
        self
    }

    /// Enforce read-only SQL execution, as [`Self::read_only`] does, for a query that is
    /// read-only whoever asks (SQL a model generated, a peer's read): a refusal does not tell
    /// the caller to use credentials that may write, which would not help.
    #[must_use]
    pub fn read_only_for_every_caller(mut self) -> Self {
        self.read_only = true;
        self.read_only_for_every_caller = true;
        self
    }

    /// Returns at most `rows` rows: the query runs as if it ended in `LIMIT rows`, so sources
    /// and operators stop early and the query finishes once it has them. A statement that writes
    /// or describes (DML, DDL, `COPY`, `EXPLAIN`, `SET`) is not limited. The limit is part of the
    /// planned query, so the results cache keeps a limited answer apart from the full one.
    ///
    /// Used by the built-in `sql` tool, which shows a model only the first rows of a result.
    #[must_use]
    pub fn fetch(mut self, rows: usize) -> Self {
        self.fetch = Some(rows);
        self
    }

    /// Sets how this query interacts with the SQL results cache.
    ///
    /// [`ResultsCacheMode::Bypass`] skips both lookup and storage, ensuring the
    /// query executes against the current table state.
    #[must_use]
    pub fn results_cache_mode(mut self, results_cache_mode: ResultsCacheMode) -> Self {
        self.results_cache_mode = results_cache_mode;
        self
    }

    /// Skip query admission for a read that serves a peer scheduler's query;
    /// see [`QueryRuntimeBinding::QueryRuntimeUngated`].
    #[must_use]
    pub(crate) fn for_peer_scheduler_read(mut self) -> Self {
        self.runtime_binding = QueryRuntimeBinding::QueryRuntimeUngated;
        self
    }

    /// Run this query on the current Tokio runtime without taking a query
    /// admission permit or emitting query metrics / task-history rows.
    ///
    /// Used by SQL results-cache warming so replay stays on the refresh
    /// runtime and cannot stall user queries. Also enforces read-only SQL so
    /// a corrupted or tampered warmup catalog cannot run DDL/DML at startup.
    #[must_use]
    pub(crate) fn for_results_cache_warming(mut self) -> Self {
        self.runtime_binding = QueryRuntimeBinding::CurrentRuntimeUngated;
        self.emit_tracker = false;
        self.read_only = true;
        self
    }

    #[must_use]
    pub fn build(self) -> Query {
        // The tracker is the only emitter of the query metrics. Background
        // cache warming skips it so replay does not inflate query_count.
        // `runtime.task_history.enabled` only controls what a built tracker reports.
        let tracker = self.emit_tracker.then(|| QueryTracker {
            accelerator_engine: self.df.accelerator_engine.clone(),
            task_history_enabled: self.df.task_history_enabled,
            log_errors: self.df.query_error_logging,
            captured_output_enabled: self.df.task_history_captured_output,
            schema: None,
            query_duration_secs: None,
            query_execution_duration_secs: None,
            rows_produced: 0,
            results_cache_hit: None,
            writes: None,
            sql: Some(Arc::clone(match &self.method {
                SqlOrPlan::Sql(sql) | SqlOrPlan::Plan(_, sql) => sql,
            })),
            is_accelerated: None,
            error_message: None,
            error_code: None,
            query_duration_timer: Instant::now(),
            query_execution_duration_timer: Instant::now(),
            datasets: Arc::new(HashSet::default()),
        });

        let query_method = match self.method {
            SqlOrPlan::Sql(sql) => QueryMethod::Text {
                sql,
                parameters: self.parameters,
                table_allowlist: self.table_allowlist,
                pre_parsed_plan: None,
            },
            SqlOrPlan::Plan(plan, sql) => QueryMethod::Text {
                sql,
                parameters: self.parameters,
                table_allowlist: self.table_allowlist,
                pre_parsed_plan: Some(plan),
            },
        };

        Query {
            df: Arc::clone(&self.df),
            sql: query_method,
            tracker,
            query_id: self.query_id,
            cancellation_token: self.cancellation_token,
            read_only: self.read_only,
            read_only_for_every_caller: self.read_only_for_every_caller,
            results_cache_mode: self.results_cache_mode,
            runtime_binding: self.runtime_binding,
            serialized_plan_cache_key: self.serialized_plan_cache_key,
            planning_session: self.planning_session,
            fetch: self.fetch,
        }
    }
}

#[cfg(test)]
mod tests {
    use tokio::runtime::Handle;

    use crate::{
        dataaccelerator::AcceleratorEngineRegistry, datafusion::builder::DataFusionBuilder,
        status::RuntimeStatus,
    };

    use super::{DataFusion, QueryBuilder};
    use std::sync::Arc;

    fn datafusion_with_task_history(enabled: bool) -> Arc<DataFusion> {
        Arc::new(
            DataFusionBuilder::new(
                RuntimeStatus::new(),
                Arc::new(AcceleratorEngineRegistry::new()),
                Handle::current(),
            )
            .with_task_history(enabled)
            .build(),
        )
    }

    /// Query metrics are emitted from `QueryTracker::finish`, so the tracker must
    /// be built even when task history is disabled. End-to-end coverage:
    /// `crates/runtime-http/tests/metrics.rs`.
    #[tokio::test]
    async fn tracker_is_built_when_task_history_is_disabled() {
        let query = QueryBuilder::new("SELECT 1", datafusion_with_task_history(false)).build();

        let tracker = query
            .tracker
            .expect("tracker must be built when task history is disabled");
        assert!(
            !tracker.task_history_enabled,
            "tracker must not write task history rows when it is disabled"
        );
    }

    #[tokio::test]
    async fn tracker_writes_task_history_when_enabled() {
        let query = QueryBuilder::new("SELECT 1", datafusion_with_task_history(true)).build();

        let tracker = query
            .tracker
            .expect("tracker must be built when task history is enabled");
        assert!(tracker.task_history_enabled);
    }

    /// Query ids come from the thread-local generator rather than a system call per
    /// query, and must still be distinct random (version 4) UUIDs.
    #[test]
    fn query_ids_are_distinct_version_4_uuids() {
        let ids: std::collections::HashSet<uuid::Uuid> =
            (0..10_000).map(|_| super::new_query_id()).collect();
        assert_eq!(ids.len(), 10_000, "query ids must not repeat");
        for id in &ids {
            assert_eq!(id.get_version_num(), 4, "{id} is not a version 4 UUID");
            assert_eq!(
                id.get_variant(),
                uuid::Variant::RFC4122,
                "{id} is not an RFC 4122 UUID"
            );
        }
    }
}
