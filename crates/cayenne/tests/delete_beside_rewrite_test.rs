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

//! `DELETE` statements beside rewrites of the table they delete from.
//!
//! One task runs full rewrites and small-file passes of a table without a
//! pause. Another runs a seeded series of inserts and `DELETE` statements on
//! it and keeps a model of the rows: the ids the table holds and the kind of
//! time each has. Every statement's count is compared with the model before
//! the statement's rows leave it. After every statement, and after every pass
//! before the next one starts, the rows a scan shows are compared with the
//! model's, and at the end the rows the table stores are.
//!
//! A rewrite keeps the rows a scan shows, so a table with a retention period
//! may or may not still store a row its period hides. A statement's count
//! does not turn on that: it counts, of the rows it removes, those a scan
//! shows. At the end a statement that deletes every row must count the rows
//! the model says a scan shows, and leave no row stored.
//!
//! A statement that fails its count does not stop the run: each iteration's
//! failures are collected and the test reports how many iterations failed,
//! then asserts that none did. It also asserts that rewrites committed and
//! that statements ran while a pass ran, so a run in which no rewrite met a
//! statement is not a pass.
//!
//! The seed is `CAYENNE_TEST_SEED`, or a fixed one, and is printed.

use crate::common;

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;

use arrow::array::{Int64Array, RecordBatch, TimestampMicrosecondArray, UInt64Array};
use arrow::datatypes::{DataType, Field, Schema, TimeUnit};
use cayenne::metadata::{CreateTableOptions, DeletionMode, VortexConfig};
use cayenne::{CayenneTableProvider, MetadataCatalog};
use common::{BackendType, TestFixture};
use datafusion::datasource::TableProvider;
use datafusion::execution::context::SessionContext;
use datafusion::prelude::{Expr, col, lit};
use datafusion_common::ScalarValue;
use datafusion_table_providers::util::{
    column_reference::ColumnReference, on_conflict::OnConflict,
};
use futures::future::BoxFuture;

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

/// Iterations of one table shape, before `CAYENNE_PROPTEST_SCALE`.
const ITERATIONS: u64 = 25;
const FILES_AT_START: i64 = 6;
const ROWS_PER_FILE: i64 = 25;
const STATEMENTS: usize = 40;
const DEFAULT_SEED: u64 = 0x0001_5542_c0de;

/// 2019-12-31T00:00:00Z and 2100-01-01T00:00:00Z, in microseconds: far on
/// either side of any cutoff a period of one hour gives while a test runs.
const EXPIRED_MICROS: i64 = 1_577_750_400_000_000;
const LIVE_MICROS: i64 = 4_102_444_800_000_000;
/// 2050-01-01T00:00:00Z: after every expired time and before every live one.
const BETWEEN_MICROS: i64 = 2_524_608_000_000_000;

/// The time a row holds.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Kind {
    /// Before the cutoff of any period: a table with a period hides the row.
    Expired,
    Live,
    NoTime,
}

impl Kind {
    fn micros(self, id: i64) -> Option<i64> {
        match self {
            Self::Expired => Some(EXPIRED_MICROS + id),
            Self::Live => Some(LIVE_MICROS + id),
            Self::NoTime => None,
        }
    }
}

/// The rows the table holds: the kind of each id.
type Model = BTreeMap<i64, Kind>;

/// `SplitMix64`: a seeded sequence with no dependency.
struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }

    /// A value in `0..bound`.
    fn below(&mut self, bound: i64) -> i64 {
        let bound = u64::try_from(bound).expect("a positive bound");
        i64::try_from(self.next() % bound).expect("below an i64 bound")
    }

    fn kind(&mut self) -> Kind {
        match self.below(4) {
            0 => Kind::Expired,
            1 => Kind::NoTime,
            _ => Kind::Live,
        }
    }
}

fn schema() -> Arc<Schema> {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new(
            "t",
            DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
            true,
        ),
    ]))
}

fn config(keyed: bool) -> VortexConfig {
    VortexConfig {
        deletion_mode: if keyed {
            DeletionMode::Key
        } else {
            DeletionMode::Position
        },
        target_vortex_file_size_mb: 1,
        compaction_trigger_files: 4,
        compaction_background_interval_ms: 0,
        inline_max_rows: 0,
        inline_max_bytes: 0,
        inline_max_buffer_bytes: 0,
        ..VortexConfig::default()
    }
}

fn options(fixture: &TestFixture, name: &str, keyed: bool) -> CreateTableOptions {
    CreateTableOptions {
        table_name: name.to_string(),
        schema: schema(),
        primary_key: if keyed {
            vec!["id".to_string()]
        } else {
            Vec::new()
        },
        on_conflict: keyed
            .then(|| OnConflict::Upsert(ColumnReference::new(vec!["id".to_string()]))),
        base_path: fixture.data_store.base_path(name),
        partition_column: None,
        vortex_config: config(keyed),
    }
}

/// How one kind of table is made and what its `DELETE` statements count.
#[derive(Clone, Copy)]
struct Shape {
    label: &'static str,
    keyed: bool,
    /// Whether scans hide the expired rows, and a statement does not count them.
    period: bool,
    create: for<'a> fn(
        &'a TestFixture,
        String,
        bool,
    ) -> BoxFuture<'a, TestResult<Arc<CayenneTableProvider>>>,
    /// The session a `DELETE` statement runs in.
    statement: fn() -> SessionContext,
}

fn create_plain(
    fixture: &TestFixture,
    name: String,
    keyed: bool,
) -> BoxFuture<'_, TestResult<Arc<CayenneTableProvider>>> {
    Box::pin(async move {
        let catalog = Arc::clone(&fixture.catalog) as Arc<dyn MetadataCatalog>;
        let ctx = SessionContext::new();
        Ok(Arc::new(
            fixture
                .data_store
                .create(catalog, ctx.runtime_env(), options(fixture, &name, keyed))
                .await?,
        ))
    })
}

fn batch(rows: &[(i64, Kind)]) -> TestResult<RecordBatch> {
    Ok(RecordBatch::try_new(
        schema(),
        vec![
            Arc::new(Int64Array::from_iter_values(rows.iter().map(|(id, _)| *id))),
            Arc::new(
                TimestampMicrosecondArray::from_iter(
                    rows.iter().map(|(id, kind)| kind.micros(*id)),
                )
                .with_timezone("UTC"),
            ),
        ],
    )?)
}

/// What a statement deletes.
#[derive(Debug)]
enum Statement {
    /// `id >= first AND id <= last`.
    Range(i64, i64),
    /// `id IN (…)`.
    List(Vec<i64>),
    /// `t < 2050-01-01 AND id <= last`: expired rows only, none with no time.
    ExpiredUpTo(i64),
    /// `t < 2050-01-01` alone.
    Expired,
}

fn before_2050() -> Expr {
    col("t").lt(lit(ScalarValue::TimestampMicrosecond(
        Some(BETWEEN_MICROS),
        Some("UTC".into()),
    )))
}

impl Statement {
    fn drawn(rng: &mut Rng, ids: i64) -> Self {
        match rng.below(10) {
            0..=4 => {
                let first = rng.below(ids);
                Self::Range(first, first + rng.below(30))
            }
            5..=7 => Self::List((0..=rng.below(12)).map(|_| rng.below(ids)).collect()),
            8 => Self::ExpiredUpTo(rng.below(ids)),
            _ => Self::Expired,
        }
    }

    fn filter(&self) -> Expr {
        match self {
            Self::Range(first, last) => col("id")
                .gt_eq(lit(*first))
                .and(col("id").lt_eq(lit(*last))),
            Self::List(ids) => col("id").in_list(ids.iter().map(|id| lit(*id)).collect(), false),
            Self::ExpiredUpTo(last) => before_2050().and(col("id").lt_eq(lit(*last))),
            Self::Expired => before_2050(),
        }
    }

    /// Whether the statement's predicate is TRUE for a row, by SQL's rules.
    fn matches(&self, id: i64, kind: Kind) -> bool {
        match self {
            Self::Range(first, last) => (*first..=*last).contains(&id),
            Self::List(ids) => ids.contains(&id),
            Self::ExpiredUpTo(last) => kind == Kind::Expired && id <= *last,
            Self::Expired => kind == Kind::Expired,
        }
    }
}

/// Runs a `DELETE` of the rows `filter` selects in `ctx` and returns its count.
async fn delete(
    ctx: &SessionContext,
    table: &CayenneTableProvider,
    filter: Expr,
) -> TestResult<u64> {
    let plan = table.delete_from(&ctx.state(), vec![filter]).await?;
    let batches = datafusion::physical_plan::collect(plan, ctx.task_ctx()).await?;
    let count = batches
        .first()
        .and_then(|batch| batch.column(0).as_any().downcast_ref::<UInt64Array>())
        .and_then(|counts| counts.values().first().copied())
        .ok_or("a DELETE returns one count")?;
    Ok(count)
}

/// A row as a scan returns it: its id and its time in microseconds.
type Row = (i64, Option<i64>);

/// The rows a scan of `table` shows, in the order of their ids.
async fn shown_rows(table: &Arc<CayenneTableProvider>) -> TestResult<Vec<Row>> {
    let ctx = SessionContext::new();
    ctx.register_table("t", Arc::clone(table) as Arc<dyn TableProvider>)?;
    let batches = ctx
        .sql("SELECT id, t FROM t ORDER BY id")
        .await?
        .collect()
        .await?;
    let mut rows = Vec::new();
    for batch in &batches {
        let ids = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .ok_or("an Int64 id column")?;
        let times = batch
            .column(1)
            .as_any()
            .downcast_ref::<TimestampMicrosecondArray>()
            .ok_or("a microsecond time column")?;
        rows.extend(ids.values().iter().copied().zip(times.iter()));
    }
    Ok(rows)
}

/// The rows the model says a scan shows: every row, but on a table with a
/// period the expired ones.
fn shown_by(model: &Model, period: bool) -> Vec<Row> {
    model
        .iter()
        .filter(|(_, kind)| !period || **kind != Kind::Expired)
        .map(|(id, kind)| (*id, kind.micros(*id)))
        .collect()
}

/// `None` when a scan of `table` shows the model's rows, each once; what
/// differs otherwise.
async fn scan_differs(
    table: &Arc<CayenneTableProvider>,
    model: &Model,
    period: bool,
) -> TestResult<Option<String>> {
    let scanned = shown_rows(table).await?;
    let shown = shown_by(model, period);
    if scanned == shown {
        return Ok(None);
    }
    let first = scanned
        .iter()
        .zip(&shown)
        .position(|(scanned, shown)| scanned != shown)
        .unwrap_or_else(|| scanned.len().min(shown.len()));
    Ok(Some(format!(
        "a scan shows {} rows, the model says {}; first difference at row {first}: the scan \
         has {:?}, the model {:?}",
        scanned.len(),
        shown.len(),
        scanned.get(first),
        shown.get(first)
    )))
}

/// What the passes beside an iteration's statements did.
#[derive(Default)]
struct Passes {
    stop: AtomicBool,
    running: AtomicBool,
    committed: AtomicU64,
    /// Set when a pass ends. The next pass starts once the statements' task
    /// has compared a scan with its model and cleared it.
    ended_unchecked: AtomicBool,
    errors: parking_lot::Mutex<Vec<String>>,
}

/// Runs full rewrites and small-file passes of `table` in turn until told to
/// stop. After each pass it waits for the statements' task to check a scan.
fn rewrite_without_pause(
    table: Arc<CayenneTableProvider>,
    passes: Arc<Passes>,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let mut full = true;
        while !passes.stop.load(Ordering::Acquire) {
            passes.running.store(true, Ordering::Release);
            let pass = if full {
                table.force_full_compaction().await
            } else {
                table.maybe_compact_small_files().await
            };
            passes.running.store(false, Ordering::Release);
            match pass {
                Ok(true) => {
                    passes.committed.fetch_add(1, Ordering::AcqRel);
                }
                Ok(false) => {}
                Err(error) => passes.errors.lock().push(error.to_string()),
            }
            full = !full;
            passes.ended_unchecked.store(true, Ordering::Release);
            while passes.ended_unchecked.load(Ordering::Acquire)
                && !passes.stop.load(Ordering::Acquire)
            {
                tokio::time::sleep(Duration::from_micros(200)).await;
            }
        }
    })
}

/// What one iteration saw.
#[derive(Default)]
struct Seen {
    failures: Vec<String>,
    statements: u64,
    passes: u64,
    /// Statements that ran while a pass ran or across a pass's commit.
    beside_a_pass: u64,
    /// Scans compared with the model after a pass ended and before the next.
    scans_after_a_pass: u64,
}

async fn iteration(
    fixture: &TestFixture,
    shape: Shape,
    seed: u64,
    number: u64,
) -> TestResult<Seen> {
    let mut rng = Rng(seed ^ number.wrapping_mul(0x9e37_79b9_7f4a_7c15));
    let name = format!("delete_beside_rewrite_{}_{number}", shape.label);
    let table = (shape.create)(fixture, name, shape.keyed).await?;
    let statement_ctx = (shape.statement)();
    let mut model = Model::new();
    let mut next_id = 0_i64;
    let mut seen = Seen::default();

    let insert_file = |rng: &mut Rng, model: &mut Model, next_id: &mut i64| {
        let mut rows: Vec<(i64, Kind)> = (0..ROWS_PER_FILE)
            .map(|offset| (*next_id + offset, rng.kind()))
            .collect();
        *next_id += ROWS_PER_FILE;
        // A keyed table also takes new versions of ids it holds or held.
        if shape.keyed {
            for _ in 0..3 {
                let id = rng.below(*next_id - ROWS_PER_FILE + 1);
                if rows.iter().all(|(held, _)| *held != id) {
                    rows.push((id, rng.kind()));
                }
            }
        }
        for (id, kind) in &rows {
            model.insert(*id, *kind);
        }
        rows
    };

    for _ in 0..FILES_AT_START {
        let rows = insert_file(&mut rng, &mut model, &mut next_id);
        common::insert_batch(&table, batch(&rows)?).await?;
    }

    let passes = Arc::new(Passes::default());
    let rewriting = rewrite_without_pause(Arc::clone(&table), Arc::clone(&passes));

    for index in 0..STATEMENTS {
        if rng.below(4) == 0 {
            let rows = insert_file(&mut rng, &mut model, &mut next_id);
            common::insert_batch(&table, batch(&rows)?).await?;
        }
        let statement = Statement::drawn(&mut rng, next_id);
        let matched: Vec<i64> = model
            .iter()
            .filter(|(id, kind)| statement.matches(**id, **kind))
            .map(|(id, _)| *id)
            .collect();
        let expected = matched
            .iter()
            .filter(|id| !shape.period || model.get(*id) != Some(&Kind::Expired))
            .count();
        let expected = u64::try_from(expected)?;

        let committed_before = passes.committed.load(Ordering::Acquire);
        let running_before = passes.running.load(Ordering::Acquire);
        let counted = delete(&statement_ctx, &table, statement.filter()).await;
        let beside = running_before
            || passes.running.load(Ordering::Acquire)
            || passes.committed.load(Ordering::Acquire) != committed_before;
        seen.beside_a_pass += u64::from(beside);
        seen.statements += 1;

        match counted {
            Ok(counted) if counted == expected => {}
            Ok(counted) => seen.failures.push(format!(
                "statement {index} {statement:?}: counted {counted}, the model says {expected} \
                 (beside a pass: {beside})"
            )),
            Err(error) => seen.failures.push(format!(
                "statement {index} {statement:?}: failed: {error} (beside a pass: {beside})"
            )),
        }
        // The rows leave the model whether or not the count was right: what
        // a scan shows is compared apart.
        for id in matched {
            model.remove(&id);
        }
        // A pass that ended before this scan starts is checked by it.
        let after_a_pass = passes.ended_unchecked.load(Ordering::Acquire);
        if let Some(differs) = scan_differs(&table, &model, shape.period).await? {
            seen.failures.push(format!(
                "after statement {index} {statement:?} (after a pass: {after_a_pass}): {differs}"
            ));
        }
        if after_a_pass {
            seen.scans_after_a_pass += 1;
            passes.ended_unchecked.store(false, Ordering::Release);
        }
        tokio::time::sleep(Duration::from_millis(
            u64::try_from(rng.below(3)).expect("a pause"),
        ))
        .await;
    }

    passes.stop.store(true, Ordering::Release);
    rewriting.await?;
    seen.passes = passes.committed.load(Ordering::Acquire);
    for error in passes.errors.lock().drain(..) {
        seen.failures.push(format!("a pass failed: {error}"));
    }
    // One more rewrite, with no statement beside it, must change no row either.
    table.force_full_compaction().await?;

    let shown = shown_by(&model, shape.period);
    if let Some(differs) = scan_differs(&table, &model, shape.period).await? {
        seen.failures
            .push(format!("after the last rewrite: {differs}"));
    }
    let every_row = || col("id").gt_eq(lit(0_i64));
    if shape.period {
        let counted = delete(&statement_ctx, &table, every_row()).await?;
        if counted != u64::try_from(shown.len())? {
            seen.failures.push(format!(
                "a statement that deletes every row counted {counted}, the model says {}",
                shown.len()
            ));
        }
    }
    // Every stored row, hidden or not: a delete that is no statement counts
    // each row it removes.
    let stored = delete(&SessionContext::new(), &table, every_row()).await?;
    let expected = if shape.period { 0 } else { model.len() };
    if stored != u64::try_from(expected)? {
        seen.failures.push(format!(
            "the rows the table stores: {stored}, the model says {expected}"
        ));
    }
    Ok(seen)
}

fn seed() -> u64 {
    std::env::var("CAYENNE_TEST_SEED")
        .ok()
        .and_then(|seed| seed.parse().ok())
        .unwrap_or(DEFAULT_SEED)
}

fn iterations() -> u64 {
    let scaled = f64::from(u32::try_from(ITERATIONS).expect("a small count"))
        * common::env_scale("CAYENNE_PROPTEST_SCALE");
    #[expect(
        clippy::cast_possible_truncation,
        clippy::cast_sign_loss,
        reason = "a small positive count"
    )]
    let scaled = scaled.round().max(1.0) as u64;
    scaled
}

/// Runs the iterations of `shape` on `backend` and asserts that none failed.
async fn deletes_beside_rewrites(backend: BackendType, shape: Shape) -> TestResult {
    let fixture = TestFixture::new(backend).await?;
    let seed = seed();
    let iterations = iterations();
    let mut failed = 0_u64;
    let (mut statements, mut passes, mut beside, mut scans) = (0_u64, 0_u64, 0_u64, 0_u64);
    for number in 0..iterations {
        let seen = match tokio::time::timeout(
            Duration::from_secs(120),
            iteration(&fixture, shape, seed, number),
        )
        .await
        {
            Ok(Ok(seen)) => seen,
            Ok(Err(error)) => Seen {
                failures: vec![format!("the iteration failed: {error}")],
                ..Seen::default()
            },
            Err(_) => Seen {
                failures: vec!["the iteration did not end in 120 s".to_string()],
                ..Seen::default()
            },
        };
        statements += seen.statements;
        passes += seen.passes;
        beside += seen.beside_a_pass;
        scans += seen.scans_after_a_pass;
        if !seen.failures.is_empty() {
            failed += 1;
            for failure in &seen.failures {
                eprintln!("{} seed {seed} iteration {number}: {failure}", shape.label);
            }
        }
    }
    eprintln!(
        "{} on {}: seed {seed}: {failed} of {iterations} iterations failed; {statements} \
         statements; {passes} passes committed; {beside} statements ran beside a pass; {scans} \
         scans checked after a pass",
        shape.label,
        backend.name(),
    );
    assert!(
        passes >= iterations && beside >= 1 && scans >= 1,
        "{}: rewrites must meet statements ({passes} passes committed, {beside} statements \
         beside a pass, {scans} scans checked after a pass, {iterations} iterations)",
        shape.label
    );
    assert_eq!(
        failed, 0,
        "{}: {failed} of {iterations} iterations failed (seed {seed})",
        shape.label
    );
    Ok(())
}

const NO_KEY: Shape = Shape {
    label: "no_key",
    keyed: false,
    period: false,
    create: create_plain,
    statement: SessionContext::new,
};

const KEYED: Shape = Shape {
    label: "keyed",
    keyed: true,
    period: false,
    create: create_plain,
    statement: SessionContext::new,
};

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn deletes_beside_rewrites_count_and_remove_their_rows_no_key_sqlite() -> TestResult {
    deletes_beside_rewrites(BackendType::Sqlite, NO_KEY).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn deletes_beside_rewrites_count_and_remove_their_rows_keyed_sqlite() -> TestResult {
    deletes_beside_rewrites(BackendType::Sqlite, KEYED).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn deletes_beside_rewrites_count_and_remove_their_rows_no_key_object_native() -> TestResult {
    deletes_beside_rewrites(BackendType::ObjectNative, NO_KEY).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn deletes_beside_rewrites_count_and_remove_their_rows_keyed_object_native() -> TestResult {
    deletes_beside_rewrites(BackendType::ObjectNative, KEYED).await
}

mod period {
    //! The same on a table with a retention period of one hour: its scans hide
    //! the expired rows, and a `DELETE` statement removes them and does not
    //! count them.

    use super::{
        Arc, BackendType, BoxFuture, CayenneTableProvider, MetadataCatalog, SessionContext, Shape,
        TestFixture, TestResult, deletes_beside_rewrites, options, schema,
    };
    use cayenne::TimeRetentionFilterBuilder;
    use datafusion::prelude::SessionConfig;

    fn create_with_period(
        fixture: &TestFixture,
        name: String,
        keyed: bool,
    ) -> BoxFuture<'_, TestResult<Arc<CayenneTableProvider>>> {
        Box::pin(async move {
            let catalog = Arc::clone(&fixture.catalog) as Arc<dyn MetadataCatalog>;
            let ctx = SessionContext::new();
            let period = TimeRetentionFilterBuilder::try_new("t", 3600, &schema())?;
            Ok(Arc::new(
                fixture
                    .data_store
                    .create_with(
                        catalog,
                        ctx.runtime_env(),
                        options(fixture, &name, keyed),
                        |builder| builder.with_time_retention_filter_builder(period),
                    )
                    .await?,
            ))
        })
    }

    fn statement() -> SessionContext {
        SessionContext::new_with_config(util::session_state::with_statement_delete(
            SessionConfig::new(),
        ))
    }

    const NO_KEY: Shape = Shape {
        label: "no_key_period",
        keyed: false,
        period: true,
        create: create_with_period,
        statement,
    };

    const KEYED: Shape = Shape {
        label: "keyed_period",
        keyed: true,
        period: true,
        create: create_with_period,
        statement,
    };

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn statements_beside_rewrites_count_the_rows_a_scan_shows_no_key_sqlite() -> TestResult {
        deletes_beside_rewrites(BackendType::Sqlite, NO_KEY).await
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn statements_beside_rewrites_count_the_rows_a_scan_shows_keyed_sqlite() -> TestResult {
        deletes_beside_rewrites(BackendType::Sqlite, KEYED).await
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn statements_beside_rewrites_count_the_rows_a_scan_shows_no_key_object_native()
    -> TestResult {
        deletes_beside_rewrites(BackendType::ObjectNative, NO_KEY).await
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn statements_beside_rewrites_count_the_rows_a_scan_shows_keyed_object_native()
    -> TestResult {
        deletes_beside_rewrites(BackendType::ObjectNative, KEYED).await
    }
}
