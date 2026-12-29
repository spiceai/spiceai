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

//! Transport-neutral gated-transaction orchestrator.
//!
//! A transaction (`BEGIN; SELECT assert(<gate>); UPDATE …; COMMIT;`) is a single
//! SQL body whose statements must all run through [`QueryBuilder`] — the one
//! place authz, masking, logging, and tracing are applied — while still being
//! atomic. [`run_transaction`] is called identically by the HTTP `/v1/sql` and
//! `FlightSQL` entry points; each maps the returned [`TransactionOutcome`] /
//! [`TransactionError`] into its own transport (HTTP status / gRPC `Status`), so
//! no transport concern lives here.
//!
//! Atomicity and lost-update prevention come from the Cayenne write path, not
//! from intercepting the plan:
//!
//! 1. [`prepare_transaction`] resolves every table the body reads or writes to
//!    its underlying Cayenne provider, captures each participant's
//!    optimistic-concurrency token **before** the gate read, and installs a
//!    engine transaction on the request context.
//! 2. Every statement runs through [`QueryBuilder`] with the results cache
//!    bypassed (gate reads must see live committed state). Each write's sink
//!    detects the active transaction and *stages* its rows off-lock instead of
//!    publishing; a failed `assert()` gate (or any error) aborts.
//! 3. At COMMIT every staged write is published in one shared metastore
//!    transaction (validating each participant's read footprint + write-set
//!    first); on any conflict or error, all staged writes roll back.

use std::sync::Arc;

use arrow::array::RecordBatch;
use cache::result::CacheOutcome;
use data_accelerator_api::{AcceleratedStore, EngineTransaction, TransactionCommitError};
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::common::{DataFusionError, ParamValues, TableReference};
use datafusion::execution::memory_pool::{MemoryConsumer, MemoryReservation};
use datafusion::logical_expr::LogicalPlan;
use datafusion::sql::parser::{DFParser, Statement as DFStatement};
use datafusion::sql::sqlparser::{ast::Statement as SqlStatement, dialect::PostgreSqlDialect};
use runtime_datafusion::table_function_params::bind_table_function_args;
use runtime_request_context::{AsyncMarker, RequestContext};

use super::{Error as QueryError, QueryBuilder, ResultsCacheMode};
use crate::accelerated::{
    AcceleratedTable,
    write::{CayenneWriteTarget, dual_write::extract_cayenne_write_target},
};
use crate::datafusion::DataFusion;
use crate::egress::{CollectError, collect_reserved};

/// The result of a committed transaction: the final statement's batches and
/// cache outcome, or `None` for a body that produced no result (bare COMMIT).
pub struct TransactionOutcome {
    pub result: Option<(Vec<RecordBatch>, CacheOutcome)>,
    /// The query memory pool's reservation for `result`'s batches.
    pub reservation: MemoryReservation,
}

/// A transaction failure, carrying enough to let each transport pick its own
/// status. Every variant except [`TransactionError::Conflict`] is terminal;
/// `Conflict` is a retryable optimistic-concurrency loss.
pub enum TransactionError {
    /// The body is not a valid v1 transaction (bad write target, unsupported
    /// write op).
    Rejected(String),
    /// A statement failed to plan.
    Plan(DataFusionError),
    /// A statement (including the `assert()` gate) failed during execution.
    Query(QueryError),
    /// A statement's result stream errored while draining.
    Stream(DataFusionError),
    /// The query memory pool refused to hold the final statement's result.
    ResultTooLarge(DataFusionError),
    /// An optimistic-concurrency conflict on `table` — retryable at the newest
    /// committed state.
    Conflict { table: String },
    /// The staged writes failed to publish at COMMIT.
    Publish(String),
}

/// Whether `sql` can be a `BEGIN … COMMIT` body, judged from its first word.
///
/// Every such body opens with `BEGIN` or `START TRANSACTION`, so text opening
/// with any other word is not one, and saying so needs no parse. Every
/// `/v1/sql` request and every Flight SQL statement asks, so parsing each one in
/// full only to learn it is an ordinary query is paid on every query, results
/// cache hits included.
///
/// Only a leading ASCII word is judged. Anything else the tokenizer might skip
/// or read differently — a comment, a semicolon, a quote, a bracket — answers
/// `true`, leaving the decision to the parser.
fn may_open_transaction(sql: &str) -> bool {
    let sql = sql.trim_start();
    let Some(first) = sql.bytes().next() else {
        // No statements at all, so no transaction.
        return false;
    };
    if !first.is_ascii_alphabetic() {
        return true;
    }
    let word_len = sql
        .bytes()
        .take_while(|b| b.is_ascii_alphanumeric() || *b == b'_')
        .count();
    sql.get(..word_len).is_some_and(|word| {
        word.eq_ignore_ascii_case("begin") || word.eq_ignore_ascii_case("start")
    })
}

/// Returns the statements inside a well-formed `BEGIN … COMMIT` transaction.
/// Transaction-control statements are stripped. A single statement or a
/// multi-statement string not wrapped in `BEGIN … COMMIT` returns `None` and is
/// handled by the ordinary query path.
#[must_use]
pub fn transaction_statements(sql: &str) -> Option<Vec<String>> {
    if !may_open_transaction(sql) {
        return None;
    }
    parse_transaction_statements(sql)
}

/// [`transaction_statements`] without the leading-word check: parses `sql` in
/// full to find out.
fn parse_transaction_statements(sql: &str) -> Option<Vec<String>> {
    crate::datafusion::sql_depth_guard::ensure_data_types_within_depth_limit(
        sql,
        &PostgreSqlDialect {},
    )
    .ok()?;
    let statements: Vec<DFStatement> = DFParser::parse_sql_with_dialect(sql, &PostgreSqlDialect {})
        .ok()?
        .into_iter()
        .collect();
    if statements.len() < 2 {
        return None;
    }
    let first_is_begin = matches!(
        statements.first(),
        Some(DFStatement::Statement(s)) if matches!(s.as_ref(), SqlStatement::StartTransaction { .. })
    );
    let last_is_commit = matches!(
        statements.last(),
        Some(DFStatement::Statement(s)) if matches!(s.as_ref(), SqlStatement::Commit { .. })
    );
    if !(first_is_begin && last_is_commit) {
        return None;
    }
    let inner: Vec<String> = statements[1..statements.len() - 1]
        .iter()
        .map(ToString::to_string)
        .collect();
    if inner.is_empty() {
        return None;
    }
    Some(inner)
}

/// The statement whose schema a `FlightSQL` `GetFlightInfo` /
/// `CreatePreparedStatement` should advertise for `sql`: the FINAL statement of
/// a `BEGIN … COMMIT` body (planned for its schema without executing — the body
/// itself is not a single plannable statement), or `sql` unchanged otherwise.
#[must_use]
pub fn schema_statement(sql: &str) -> String {
    transaction_statements(sql)
        .and_then(|statements| statements.last().cloned())
        .unwrap_or_else(|| sql.to_string())
}

/// Execute a transaction body atomically across every table it touches.
///
/// See the module docs for the protocol. v1 supports one INSERT/UPDATE write per
/// table (no DELETE/MERGE, no PK reassignment). Reads of Cayenne tables outside
/// the participant set fail the transaction closed. Bound parameters are
/// supported across statements via [`normalize_transaction_parameters`]. Durable
/// propagation of the committed writes back to the federated source is tracked
/// separately.
///
/// # Errors
///
/// Returns a [`TransactionError`] if the body is not a valid v1 transaction, a
/// statement fails to plan or execute, the final result (plus the
/// `render_bytes` the caller needs to encode it) cannot be reserved from the
/// query memory pool, the optimistic-concurrency re-check loses (retryable
/// [`TransactionError::Conflict`]), or the staged writes fail to publish. Every
/// one of these is raised before anything is published.
pub async fn run_transaction(
    df: &Arc<DataFusion>,
    statements: &[String],
    parameters: Option<ParamValues>,
    read_only: bool,
    render_bytes: impl Fn(&[RecordBatch]) -> usize + Send,
) -> Result<TransactionOutcome, TransactionError> {
    // Prepare the transaction: identify every participant table, validate the
    // write targets, capture their begin tokens, and install the transaction on
    // the request context. A body with no write is a plain read-only transaction.
    let parameters = normalize_transaction_parameters(parameters);
    let handle = prepare_transaction(df, statements, parameters.as_ref()).await?;

    let mut last: Option<(Vec<RecordBatch>, CacheOutcome)> = None;
    let reservation =
        MemoryConsumer::new("transaction_result").register(&df.ctx.runtime_env().memory_pool);
    let statement_count = statements.len();
    for (index, statement) in statements.iter().enumerate() {
        let query_res =
            match run_transaction_statement(df, statement, parameters.clone(), read_only).await {
                Ok(result) => result,
                Err(error) => {
                    abort_transaction(handle.as_ref()).await;
                    return Err(TransactionError::Query(error));
                }
            };

        let cache_outcome = query_res.cache_outcome();
        // Every statement must run to completion so its writes stage and any error
        // (including a gate abort) surfaces before the next statement — and before
        // COMMIT. Only the FINAL statement's batches are kept: its result can be
        // emitted to the caller only once the commit is confirmed (a conflict must
        // surface as an error, never as a truncated result), so it is materialized
        // here and returned after commit. Intermediate statements (the gate,
        // earlier writes) are drained without keeping their batches.
        let consume = if index + 1 == statement_count {
            match collect_reserved(query_res.into_record_batch_stream(), &reservation).await {
                Ok(batches) => reservation
                    .try_grow(render_bytes(&batches))
                    .map(|()| last = Some((batches, cache_outcome)))
                    .map_err(TransactionError::ResultTooLarge),
                Err(CollectError::Refused(e)) => Err(TransactionError::ResultTooLarge(e)),
                Err(CollectError::Stream(e)) => Err(TransactionError::Stream(e)),
            }
        } else {
            query_res.drain().await.map_err(TransactionError::Stream)
        };
        if let Err(e) = consume {
            abort_transaction(handle.as_ref()).await;
            return Err(e);
        }
    }

    // Every statement succeeded (the gate passed). Publish all staged writes
    // atomically; the orchestrator rolls back internally on a conflict or error.
    if let Some(handle) = &handle {
        match handle.txn.commit().await {
            Ok(()) => {}
            Err(TransactionCommitError::WriteConflict { table }) => {
                return Err(TransactionError::Conflict { table });
            }
            Err(TransactionCommitError::Publish(message)) => {
                return Err(TransactionError::Publish(message));
            }
        }
        // Each write's plan-time cache invalidation ran before the rows were
        // visible, so a concurrent SELECT could have repopulated the cache with
        // pre-commit state. Re-invalidate now that the writes are published.
        for (_table_id, table_ref) in &handle.written {
            if let Err(e) = df.caching().invalidate_for_table(table_ref.clone()).await {
                tracing::warn!(
                    "transaction: post-commit cache invalidation for {table_ref} failed: {e}"
                );
            }
        }
    }

    Ok(TransactionOutcome {
        result: last,
        reservation,
    })
}

/// Makes positional parameters reusable across transaction statements.
///
/// Each statement is planned independently, so a positional list containing
/// `$1` and `$2` would otherwise fail validation when one statement references
/// only a subset. Named values preserve the transaction-wide placeholder
/// indexes while allowing each statement to bind the values it uses.
fn normalize_transaction_parameters(parameters: Option<ParamValues>) -> Option<ParamValues> {
    match parameters {
        Some(ParamValues::List(values)) => Some(ParamValues::Map(
            values
                .into_iter()
                .enumerate()
                .map(|(index, value)| ((index + 1).to_string(), value))
                .collect(),
        )),
        parameters => parameters,
    }
}

async fn run_transaction_statement(
    df: &Arc<DataFusion>,
    sql: &str,
    parameters: Option<ParamValues>,
    read_only: bool,
) -> Result<cache::result::query::QueryResult, QueryError> {
    QueryBuilder::new(sql, Arc::clone(df))
        .parameters(parameters)
        .read_only(read_only)
        // Gate + inner reads must see live committed state, not a (stale) cached
        // result — the transaction is the serialization point, not the cache.
        .results_cache_mode(ResultsCacheMode::Bypass)
        .build()
        .run()
        .await
}

/// A prepared transaction: the installed engine transaction plus each
/// written table's [`TableReference`] (for the post-commit results-cache
/// invalidation).
struct TransactionHandle {
    /// The transaction shared with the write path via the request context.
    txn: Arc<dyn EngineTransaction>,
    /// `(table_id, table_ref)` for every written table, invalidated after commit.
    written: Vec<(String, TableReference)>,
}

/// Identify every table the body reads or writes, validate each write target as
/// a non-partitioned accelerator-only Cayenne table, capture each participant's
/// begin token, and install the engine transaction on the current request
/// context.
///
/// Returns `Ok(None)` for a body with no write (a read-only transaction), or a
/// [`TransactionError`] if a write target is not a valid v1 transaction table.
async fn prepare_transaction(
    df: &Arc<DataFusion>,
    inner_sqls: &[String],
    parameters: Option<&ParamValues>,
) -> Result<Option<TransactionHandle>, TransactionError> {
    let session = df.ctx.state();
    let mut write_refs: Vec<TableReference> = Vec::new();
    let mut read_refs: Vec<TableReference> = Vec::new();
    let dialect = session.config().options().sql_parser.dialect;
    for stmt_sql in inner_sqls {
        // Table functions run during planning, so substitute their parameters first.
        let mut statement = session
            .sql_to_statement(stmt_sql, &dialect)
            .map_err(TransactionError::Plan)?;
        crate::datafusion::sql_depth_guard::ensure_statement_within_depth_limits(&statement)
            .map_err(TransactionError::Plan)?;
        let _ =
            bind_table_function_args(&mut statement, parameters).map_err(TransactionError::Plan)?;
        let plan = session
            .statement_to_plan(statement)
            .await
            .map_err(TransactionError::Plan)?;
        #[cfg(feature = "adbc")]
        if crate::datafusion::ducklake_ddl::changes_ducklake(&plan, session.catalog_list().as_ref())
        {
            return Err(TransactionError::Rejected(
                "transactions do not support CREATE or DROP in a DuckLake catalog, because they cannot be undone. Run the statement outside the transaction".to_string(),
            ));
        }
        // A read-only body (`None`) contributes no write ref; a write target
        // must be a valid v1 transaction table (`Err` → rejected).
        if let Some(result) = classify_transaction_write(&plan) {
            let table = result.map_err(|op| {
                TransactionError::Rejected(format!(
                    "transactions do not support {op} (v1 supports gated INSERT/UPDATE writes)"
                ))
            })?;
            if !write_refs.contains(&table) {
                write_refs.push(table);
            }
        }
        // Collect every scanned table (including gate/subquery reads) so each is
        // registered as a participant; an unregistered Cayenne read fails closed.
        let _ = plan.apply_with_subqueries(|node| {
            if let LogicalPlan::TableScan(scan) = node
                && !read_refs.contains(&scan.table_name)
            {
                read_refs.push(scan.table_name.clone());
            }
            Ok(TreeNodeRecursion::Continue)
        });
    }

    if write_refs.is_empty() {
        // No write: a read-only transaction has nothing to serialize or publish.
        return Ok(None);
    }

    let Some(engine) = df.accelerator_engine.as_ref() else {
        return Err(TransactionError::Rejected(
            data_accelerator_api::planning::engine_unavailable("run the transaction").to_string(),
        ));
    };
    let txn = engine.begin_transaction();
    let mut written: Vec<(String, TableReference)> = Vec::new();

    // Register every write target. It must be an accelerator-only, non-partitioned
    // Cayenne table — other dataset modes route writes to the federated source,
    // where the gate would not govern them. The begin token is captured here,
    // before any statement (gate read) runs.
    for table_ref in &write_refs {
        let Some(provider) = resolve_cayenne_staged(df, table_ref).await else {
            return Err(TransactionError::Rejected(format!(
                "transaction target '{table_ref}' must be a non-partitioned Cayenne dataset with 'acceleration.write_mode: acceleration', or 'write_mode: write_back' with 'refresh_mode: changes'; other modes route writes to the federated source"
            )));
        };
        let table_id = txn
            .register(provider)
            .await
            .map_err(TransactionError::Plan)?;
        written.push((table_id, table_ref.clone()));
    }

    // Register read-only Cayenne participants (validated at commit by version).
    // A Cayenne table that does not resolve here (partitioned, or a non
    // accelerator-only mode) is not registered; if the body reads it, its scan
    // marks the transaction for a fail-closed abort.
    for table_ref in &read_refs {
        if let Some(provider) = resolve_cayenne_staged(df, table_ref).await {
            txn.register_read(provider)
                .await
                .map_err(TransactionError::Plan)?;
        }
    }

    txn.install(&RequestContext::current(AsyncMarker::new().await));
    Ok(Some(TransactionHandle { txn, written }))
}

/// Resolve a table reference to its non-partitioned, accelerator-only Cayenne
/// provider, or `None` if the table is not such a Cayenne table (and so is not a
/// transaction participant).
async fn resolve_cayenne_staged(
    df: &Arc<DataFusion>,
    table: &TableReference,
) -> Option<Arc<dyn AcceleratedStore>> {
    let provider = df.get_accelerated_table_provider_of(table).await.ok()?;
    let accel = spice_table::find_layer::<AcceleratedTable>(
        provider.as_ref(),
        spice_table::LayerWalk::Read,
    )?;
    // Accelerator-only (the gate governs the sole accelerator write) OR durable
    // write-back (the write stages to the accelerator, marks its keys, and a
    // per-table worker reconciles them to the source — see #11838). Both stage
    // through the Cayenne write path, so a gated transaction is safe.
    if !accel.is_accelerator_only() && !accel.is_durable_write_back() {
        return None;
    }
    match extract_cayenne_write_target(&accel.get_accelerator()) {
        Some(CayenneWriteTarget::Staged(store)) => Some(store),
        _ => None,
    }
}

/// Classify an inner statement for a transaction:
/// `None` for a read, `Some(Ok(table))` for a stageable INSERT/UPDATE write, or
/// `Some(Err(op))` for a write form v1 cannot stage atomically (its sink is not
/// transaction-aware), which must abort the transaction rather than publish.
fn classify_transaction_write(plan: &LogicalPlan) -> Option<Result<TableReference, &'static str>> {
    use datafusion::common::tree_node::TreeNode;
    use datafusion::logical_expr::WriteOp;
    match plan {
        LogicalPlan::Dml(dml) => {
            return Some(match &dml.op {
                WriteOp::Insert(_) | WriteOp::Update => Ok(dml.table_name.clone()),
                WriteOp::Delete => Err("DELETE"),
                // `WriteOp` is non-exhaustive (DataFusion 55 added MERGE INTO): any
                // other write cannot be staged atomically, so it aborts the transaction.
                _ => Err("this operation"),
            });
        }
        LogicalPlan::Extension(ext) => {
            if let Some(dml) = ext
                .node
                .as_any()
                .downcast_ref::<datafusion_dml::DmlExtensionNode>()
            {
                return Some(match &dml.op {
                    datafusion_dml::DmlNodeOp::Insert(p) => Ok(p.table_name.clone()),
                    datafusion_dml::DmlNodeOp::Update(p) => Ok(p.table_name.clone()),
                    datafusion_dml::DmlNodeOp::Delete(_) => Err("DELETE"),
                    datafusion_dml::DmlNodeOp::Merge(_) => Err("MERGE"),
                });
            }
        }
        // Runs the plan its session prepared, which is not known here.
        LogicalPlan::Statement(datafusion::logical_expr::Statement::Execute(_)) => {
            return Some(Err("EXECUTE of a prepared statement"));
        }
        // Plans its statement and runs nothing.
        LogicalPlan::Explain(_) => return None,
        _ => {}
    }
    // Anything else that changes data runs when its statement does, where
    // nothing stages it. A plan that cannot be walked is taken to change data.
    let changes_data = plan
        .exists(|node| {
            Ok(match node {
                LogicalPlan::Dml(_) | LogicalPlan::Ddl(_) | LogicalPlan::Copy(_) => true,
                LogicalPlan::Extension(ext) => {
                    ::cache::WRITE_CAPABLE_EXTENSION_NAMES.contains(&ext.node.name())
                }
                _ => false,
            })
        })
        .unwrap_or(true);
    changes_data.then_some(Err(match plan {
        LogicalPlan::Analyze(_) => "EXPLAIN ANALYZE of a write",
        // Binding parameters to a PREPARE runs the statement it holds.
        LogicalPlan::Statement(datafusion::logical_expr::Statement::Prepare(_)) => {
            "PREPARE of a statement that changes data"
        }
        LogicalPlan::Ddl(_) => "CREATE and DROP statements",
        LogicalPlan::Copy(_) => "COPY",
        _ => "a write inside another statement",
    }))
}

/// Roll back a transaction before commit: discard every staged write (removing
/// its staged snapshot directory) and drop all transaction state.
async fn abort_transaction(handle: Option<&TransactionHandle>) {
    if let Some(handle) = handle {
        handle.txn.abort().await;
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow::datatypes::{DataType, Field, Schema};
    use datafusion::common::TableReference;
    use datafusion::datasource::MemTable;
    use datafusion::prelude::SessionContext;

    use super::{
        classify_transaction_write, may_open_transaction, parse_transaction_statements,
        transaction_statements,
    };

    /// A write that runs below the root of its statement is refused, because only
    /// a write at the root is staged.
    #[tokio::test]
    async fn a_write_that_runs_inside_another_statement_is_refused() {
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
        let ctx = SessionContext::new();
        let table =
            MemTable::try_new(Arc::clone(&schema), vec![vec![]]).expect("memtable should build");
        ctx.register_table("t", Arc::new(table))
            .expect("table should register");
        let classify = async |sql: &str| {
            let plan = ctx
                .state()
                .create_logical_plan(sql)
                .await
                .expect("statement should plan");
            classify_transaction_write(&plan)
        };

        assert_eq!(
            classify("INSERT INTO t VALUES (1)").await,
            Some(Ok(TableReference::bare("t")))
        );
        assert_eq!(
            classify("DELETE FROM t WHERE id = 1").await,
            Some(Err("DELETE"))
        );
        assert_eq!(
            classify("EXPLAIN ANALYZE INSERT INTO t VALUES (1)").await,
            Some(Err("EXPLAIN ANALYZE of a write"))
        );
        assert_eq!(
            classify("EXECUTE p(1)").await,
            Some(Err("EXECUTE of a prepared statement"))
        );
        for ddl in [
            "CREATE TABLE u AS SELECT * FROM t",
            "CREATE TABLE u (id BIGINT)",
            "DROP TABLE t",
        ] {
            assert_eq!(
                classify(ddl).await,
                Some(Err("CREATE and DROP statements")),
                "{ddl}"
            );
        }
        for prepare in [
            "PREPARE p AS INSERT INTO t VALUES ($1)",
            "PREPARE p AS DROP TABLE t",
        ] {
            assert_eq!(
                classify(prepare).await,
                Some(Err("PREPARE of a statement that changes data")),
                "{prepare}"
            );
        }
        for runs_nothing_or_reads in [
            "EXPLAIN INSERT INTO t VALUES (1)",
            "EXPLAIN DROP TABLE t",
            "EXPLAIN ANALYZE SELECT * FROM t",
            "PREPARE q AS SELECT * FROM t WHERE id = $1",
            "SELECT * FROM t",
        ] {
            assert_eq!(
                classify(runs_nothing_or_reads).await,
                None,
                "{runs_nothing_or_reads}"
            );
        }
    }

    /// Judging the leading word may only ever spare a parse, never change the
    /// answer: each body gets the same result through the check as through the
    /// full parse, including the bodies the check hands on to the parser.
    #[test]
    fn the_leading_word_check_never_changes_the_answer() {
        let bodies = [
            "",
            "   ",
            "SELECT 1",
            "select * from t where id = 1",
            "  \n\tSELECT 1; COMMIT",
            "WITH x AS (SELECT 1) SELECT * FROM x",
            "INSERT INTO t VALUES (1)",
            "BEGIN; SELECT 1; COMMIT;",
            "begin; insert into t values (1); commit",
            "BEGIN TRANSACTION; UPDATE t SET a = 1; COMMIT",
            "START TRANSACTION; DELETE FROM t; COMMIT;",
            "start transaction; select 1; commit",
            "Begin; SELECT 1; Commit;",
            "  BEGIN;SELECT 1;COMMIT",
            "-- leading comment\nBEGIN; SELECT 1; COMMIT;",
            "/* block */ BEGIN; SELECT 1; COMMIT;",
            ";BEGIN; SELECT 1; COMMIT;",
            "\u{00A0}BEGIN; SELECT 1; COMMIT;",
            "\u{2003}BEGIN; SELECT 1; COMMIT;",
            "BEGINNING; SELECT 1; COMMIT;",
            "_begin; SELECT 1; COMMIT;",
            "\"begin\"; SELECT 1; COMMIT;",
            "(SELECT 1)",
            "1; BEGIN; SELECT 1; COMMIT;",
            "BEGIN; COMMIT;",
            "BEGIN; SELECT 1;",
            "SELECT 1; BEGIN; SELECT 2; COMMIT;",
            "EXPLAIN SELECT 1",
        ];

        for body in bodies {
            assert_eq!(
                transaction_statements(body),
                parse_transaction_statements(body),
                "the leading-word check changed the answer for {body:?}"
            );
        }
    }

    /// What the check exists to spare: an ordinary query never reaches the
    /// parser, while a body that could open a transaction always does — and
    /// still parses as one.
    #[test]
    fn only_a_body_that_could_open_a_transaction_is_parsed() {
        for ordinary in [
            "",
            "SELECT 1",
            "  with x as (select 1) select * from x",
            "INSERT INTO t VALUES (1)",
        ] {
            assert!(
                !may_open_transaction(ordinary),
                "{ordinary:?} cannot open a transaction, so it must not be parsed"
            );
        }

        for undecided in [
            "BEGIN; SELECT 1; COMMIT",
            "start transaction; select 1; commit",
            "-- comment\nBEGIN; SELECT 1; COMMIT",
            ";BEGIN; SELECT 1; COMMIT",
            "\"begin\"; SELECT 1; COMMIT",
        ] {
            assert!(
                may_open_transaction(undecided),
                "{undecided:?} must be left to the parser"
            );
        }

        assert_eq!(
            transaction_statements("BEGIN; SELECT 1; COMMIT;"),
            Some(vec!["SELECT 1".to_string()]),
            "a transaction body must still be recognized"
        );
    }
}
