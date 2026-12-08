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

//! A Vortex file scan leaves out a filter conjunct that the file's footer
//! statistics prove TRUE for every row of the file.
//!
//! Every query here runs against a Cayenne table of four files and against
//! plain `DataFusion` over the same rows in memory, and the two answers must
//! hold the same rows. The table's files lie in disjoint time ranges, one of
//! them with NULL timestamps, and one has deleted rows; each query runs with
//! one split per file and with files split by byte range.
//!
//! The scans' internal counter of conjuncts left out must equal, for each
//! conjunct the scan evaluates, the number of files on which `DataFusion` finds
//! every row satisfies it — so a conjunct is never left out of a file on which
//! some row fails it or is NULL, and is left out wherever the rule covers it.

use crate::common;

use common::lookup_index::{TableSpec, open_table, query, rendered};

use std::collections::HashSet;
use std::sync::Arc;

use arrow::array::{
    ArrayRef, BinaryArray, DictionaryArray, Int32Array, Int64Array, RecordBatch, StringArray,
    StringViewArray, TimestampMicrosecondArray, TimestampNanosecondArray,
};
use arrow::datatypes::{DataType, Field, Int32Type, Schema, SchemaRef, TimeUnit};
use cayenne::CayenneTableProvider;
use cayenne::metadata::VortexConfig;
use datafusion::datasource::{MemTable, TableProvider};
use datafusion::execution::runtime_env::RuntimeEnv;
use datafusion::physical_plan::metrics::MetricsSet;
use datafusion::physical_plan::{ExecutionPlan, collect, displayable};
use datafusion::prelude::{Expr, SessionConfig, SessionContext, col, lit};
use vortex_datafusion::CONJUNCTS_PROVEN_TRUE_METRIC;
use vortex_datafusion::metrics::VortexMetricsFinder;

/// Rows per file: enough for the writer to close several zones per file, so
/// a file has natural splits a byte range can own.
const ROWS: i64 = 24_000;
const FILES: i64 = 4;
/// 2024-06-01T00:00:00Z. File `k` holds the seconds `[k * ROWS, (k + 1) * ROWS)`
/// after it, one per row.
const T0: i64 = 1_717_200_000;
/// The file whose `ts` has NULLs: every seventh row.
const NULL_FILE: i64 = 3;
/// The file with deleted rows: every row whose `id` is a multiple of 3.
const DELETE_FILE: i64 = 1;
/// Bytes of incompressible `pad` per row. They take the table past the size
/// below which Cayenne keeps each file in one split, so that a session with
/// several partitions splits the files by byte range.
const PAD_BYTES: usize = 160;
/// Bytes Vortex keeps of a string column's values in its footer bounds; a
/// longer minimum is cut to a prefix and a longer maximum is cut and rounded up.
const STRING_BOUND_BYTES: usize = 64;
/// Bytes appended to each `ls` value, which take it past
/// [`STRING_BOUND_BYTES`], so `ls` has truncated footer bounds.
const LONG_SUFFIX_BYTES: usize = 80;
/// Every column but `pad`, which the queries leave out.
const COLUMNS: &str = "id, ts, ts_ns, k, n, s, sv, sd, sev";

fn schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new(
            "ts",
            DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
            true,
        ),
        Field::new(
            "ts_ns",
            DataType::Timestamp(TimeUnit::Nanosecond, None),
            false,
        ),
        Field::new("k", DataType::Int32, false),
        Field::new("n", DataType::Int32, false),
        Field::new("s", DataType::Utf8, false),
        Field::new("sv", DataType::Utf8View, false),
        Field::new(
            "sd",
            DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8)),
            false,
        ),
        Field::new("sev", DataType::Utf8, false),
        Field::new("ls", DataType::Utf8, false),
        Field::new("pad", DataType::Binary, false),
    ]))
}

/// [`PAD_BYTES`] pseudo-random bytes for row `id` (`SplitMix64`).
fn pad(id: i64) -> Vec<u8> {
    let mut state = id.cast_unsigned();
    let mut bytes = Vec::with_capacity(PAD_BYTES);
    while bytes.len() < PAD_BYTES {
        state = state.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = state;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        bytes.extend_from_slice(&(z ^ (z >> 31)).to_le_bytes());
    }
    bytes.truncate(PAD_BYTES);
    bytes
}

/// Row `row`'s `ls` in the file whose `s` starts with `letter`: its `s`
/// followed by [`LONG_SUFFIX_BYTES`] of `~`.
fn long_text(letter: char, row: i64) -> String {
    format!("{letter}{row:06}{}", "~".repeat(LONG_SUFFIX_BYTES))
}

/// The rows of file `k`.
fn file_batch(k: i64) -> RecordBatch {
    let rows = 0..ROWS;
    let second = |row: i64| T0 + k * ROWS + row;
    let letter = char::from(b'a' + u8::try_from(k).expect("file index fits u8"));
    let text: Vec<String> = rows
        .clone()
        .map(|row| format!("{letter}{row:06}"))
        .collect();
    let ts: TimestampMicrosecondArray = rows
        .clone()
        .map(|row| (k != NULL_FILE || row % 7 != 0).then(|| second(row) * 1_000_000))
        .collect::<TimestampMicrosecondArray>()
        .with_timezone("UTC");
    let columns: Vec<ArrayRef> = vec![
        Arc::new(Int64Array::from_iter_values(
            rows.clone().map(|row| k * ROWS + row),
        )),
        Arc::new(ts),
        Arc::new(TimestampNanosecondArray::from_iter_values(
            rows.clone().map(|row| second(row) * 1_000_000_000),
        )),
        Arc::new(Int32Array::from_iter_values(
            rows.clone().map(|_| i32::try_from(k).expect("fits")),
        )),
        Arc::new(Int32Array::from_iter_values(
            rows.clone()
                .map(|row| i32::try_from(row % 100).expect("fits")),
        )),
        Arc::new(StringArray::from(text.clone())),
        Arc::new(StringViewArray::from(text)),
        Arc::new(
            rows.clone()
                .map(|row| format!("{letter}{:02}", row % 50))
                .collect::<Vec<_>>()
                .iter()
                .map(String::as_str)
                .collect::<DictionaryArray<Int32Type>>(),
        ),
        Arc::new(StringArray::from_iter_values(
            rows.clone()
                .map(|row| if row % 13 == 0 { "ERROR" } else { "INFO" }),
        )),
        Arc::new(StringArray::from_iter_values(
            rows.clone().map(|row| long_text(letter, row)),
        )),
        Arc::new(BinaryArray::from_iter_values(
            rows.map(|row| pad(k * ROWS + row)),
        )),
    ];
    RecordBatch::try_new(schema(), columns).expect("file batch")
}

fn is_deleted(id: i64) -> bool {
    id / ROWS == DELETE_FILE && id % 3 == 0
}

/// `batch` without its deleted rows.
fn without_deleted(batch: &RecordBatch) -> RecordBatch {
    let ids = batch
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .expect("id is Int64");
    let keep: arrow::array::BooleanArray =
        ids.iter().map(|id| id.map(|id| !is_deleted(id))).collect();
    arrow::compute::filter_record_batch(batch, &keep).expect("filter")
}

/// A `TIMESTAMP` literal `offset` seconds after [`T0`].
fn ts_lit(offset: i64) -> String {
    let instant = chrono::DateTime::from_timestamp(T0 + offset, 0).expect("in range");
    format!("TIMESTAMP '{}'", instant.format("%Y-%m-%d %H:%M:%S"))
}

/// One query: its `WHERE` clause, the conjuncts the scan evaluates for it,
/// and whether the rule covers each of them.
struct Case {
    name: &'static str,
    predicate: String,
    /// The conjuncts the scan receives, as SQL, each with whether the rule can
    /// prove it (`false` for a form it does not cover, such as `LIKE`).
    conjuncts: Vec<(String, bool)>,
}

fn case(name: &'static str, predicate: &str) -> Case {
    Case {
        name,
        predicate: predicate.to_string(),
        conjuncts: vec![(predicate.to_string(), true)],
    }
}

fn cases() -> Vec<Case> {
    let r = ROWS;
    let mut cases = vec![
        case("gt_all_files", &format!("ts > {}", ts_lit(-1))),
        case("gte_all_files", &format!("ts >= {}", ts_lit(0))),
        case("gt_cuts_a_file", &format!("ts > {}", ts_lit(r + r / 2))),
        case("lt_none", &format!("ts < {}", ts_lit(0))),
        case("lt", &format!("ts < {}", ts_lit(3 * r))),
        case("lte", &format!("ts <= {}", ts_lit(2 * r - 1))),
        case("only_the_null_file", &format!("ts >= {}", ts_lit(3 * r))),
        case("eq", "k = 2"),
        case("in", "k IN (0, 1, 7)"),
        case(
            "and_inside_or",
            &format!("(k = 0 AND ts >= {}) OR sev = 'ERROR'", ts_lit(0)),
        ),
        case("cast_to_double", "CAST(k AS DOUBLE) > -0.5"),
        case("cast_to_bigint", "CAST(n AS BIGINT) >= 0"),
        case(
            "offset_time_zone",
            "ts >= arrow_cast('2024-06-01T02:00:00+02:00', 'Timestamp(Microsecond, Some(\"+02:00\"))')",
        ),
        case("nanosecond_naive", &format!("ts_ns >= {}", ts_lit(r))),
        case("now_window", "ts > now() - INTERVAL '36500 days'"),
        case("utf8_range", "s >= 'b'"),
        case("utf8view_range", "sv < 'c'"),
        case("dictionary_range", "sd >= 'b'"),
        // `ls`'s footer bounds are truncated: a prefix of its minimum, which
        // still proves a lower range, and its maximum cut and rounded up,
        // which still proves an upper one.
        case("truncated_min_range", "ls >= 'b'"),
        case("truncated_max_range", "ls < 'e'"),
        // The cut of the first file's largest `ls` sorts below that value, so
        // `ls <= cut` holds for every row of that file but its largest: it is
        // not proven, and the largest row must not be returned. A maximum cut
        // without rounding up would prove it and return that row.
        case(
            "truncated_max_is_not_the_max",
            &format!("ls <= '{}'", &long_text('a', r - 1)[..STRING_BOUND_BYTES]),
        ),
    ];
    let between = Case {
        name: "between",
        predicate: format!("ts BETWEEN {} AND {}", ts_lit(0), ts_lit(3 * r - 1)),
        conjuncts: vec![
            (format!("ts >= {}", ts_lit(0)), true),
            (format!("ts <= {}", ts_lit(3 * r - 1)), true),
        ],
    };
    let residual = Case {
        name: "residual_conjunct",
        predicate: format!("sev = 'ERROR' AND ts >= {}", ts_lit(0)),
        conjuncts: vec![
            ("sev = 'ERROR'".to_string(), true),
            (format!("ts >= {}", ts_lit(0)), true),
        ],
    };
    // `DataFusion` rewrites a short `NOT IN` list as one inequality per value,
    // and the scan receives each as a conjunct of its own.
    let not_in = Case {
        name: "not_in",
        predicate: "k NOT IN (5, 6)".to_string(),
        conjuncts: vec![("k <> 5".to_string(), true), ("k <> 6".to_string(), true)],
    };
    let like = Case {
        name: "like_is_not_covered",
        predicate: "s LIKE 'b%'".to_string(),
        conjuncts: vec![("s LIKE 'b%'".to_string(), false)],
    };
    cases.extend([between, residual, not_in, like]);
    cases
}

struct Oracle {
    /// Every row of the table after the deletes.
    table: Arc<MemTable>,
    /// Each file's rows as written, deleted ones included: the rows its footer
    /// statistics describe.
    files: Vec<Arc<MemTable>>,
    /// Each file's rows after the deletes.
    live_files: Vec<Arc<MemTable>>,
}

fn mem(batches: Vec<RecordBatch>) -> Arc<MemTable> {
    Arc::new(MemTable::try_new(schema(), vec![batches]).expect("mem table"))
}

async fn count_where<T: TableProvider + 'static>(table: &Arc<T>, predicate: &str) -> usize {
    let batches = query(
        table,
        "t",
        &format!("SELECT count(*) FROM t WHERE {predicate}"),
    )
    .await;
    let count = batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .expect("count is Int64")
        .value(0);
    usize::try_from(count).expect("count fits")
}

impl Oracle {
    /// The table with every row written, for a table with no deletes.
    fn new_without_deletes() -> Self {
        let written: Vec<RecordBatch> = (0..FILES).map(file_batch).collect();
        Self {
            table: mem(written.clone()),
            files: written
                .iter()
                .map(|batch| mem(vec![batch.clone()]))
                .collect(),
            live_files: written.into_iter().map(|batch| mem(vec![batch])).collect(),
        }
    }

    fn new() -> Self {
        let written: Vec<RecordBatch> = (0..FILES).map(file_batch).collect();
        let live: Vec<RecordBatch> = written.iter().map(without_deleted).collect();
        Self {
            table: mem(live.clone()),
            files: written.into_iter().map(|batch| mem(vec![batch])).collect(),
            live_files: live.into_iter().map(|batch| mem(vec![batch])).collect(),
        }
    }

    /// The bounds on how many conjuncts the scans may leave out for `case`.
    ///
    /// A covered conjunct is left out of a file exactly when every row the
    /// file was written with satisfies it. A file is opened, and so counted,
    /// for certain when one of its live rows matches the whole predicate, and
    /// may be skipped without opening it otherwise: such files give the upper
    /// bound.
    async fn expected_proven(&self, case: &Case) -> (usize, usize) {
        let (mut low, mut high) = (0, 0);
        for (file, live) in self.files.iter().zip(&self.live_files) {
            let mut all_true = 0;
            for (conjunct, covered) in &case.conjuncts {
                if *covered
                    && count_where(file, conjunct).await == usize::try_from(ROWS).expect("fits")
                {
                    all_true += 1;
                }
            }
            high += all_true;
            if count_where(live, &case.predicate).await > 0 {
                low += all_true;
            }
        }
        (low, high)
    }
}

/// Runs `sql`, returning its rows and the conjuncts the scans left out.
async fn run(ctx: &SessionContext, sql: &str) -> (Vec<RecordBatch>, usize, Arc<dyn ExecutionPlan>) {
    let plan = ctx
        .sql(sql)
        .await
        .unwrap_or_else(|e| panic!("plan {sql}: {e}"))
        .create_physical_plan()
        .await
        .unwrap_or_else(|e| panic!("physical plan {sql}: {e}"));
    let batches = collect(Arc::clone(&plan), ctx.task_ctx())
        .await
        .unwrap_or_else(|e| panic!("run {sql}: {e}"));
    let proven = VortexMetricsFinder::find_all(plan.as_ref())
        .iter()
        .flat_map(MetricsSet::iter)
        .filter(|metric| metric.value().name() == CONJUNCTS_PROVEN_TRUE_METRIC)
        .map(|metric| metric.value().as_usize())
        .sum();
    (batches, proven, plan)
}

fn session(target_partitions: usize) -> SessionContext {
    SessionContext::new_with_config(
        SessionConfig::new()
            .with_target_partitions(target_partitions)
            .with_repartition_file_scans(true)
            .with_repartition_file_min_size(0),
    )
}

async fn build_table(fixture: &common::TestFixture) -> Arc<CayenneTableProvider> {
    let config = VortexConfig {
        // One writer and no background compaction, so the table keeps one
        // file per write, holding exactly that write's rows.
        write_concurrency: Some(1),
        compaction_background_interval_ms: 0,
        ..VortexConfig::default()
    };
    let table = open_table(
        fixture,
        Arc::new(RuntimeEnv::default()),
        TableSpec::new("t", schema(), &[]).config(config),
    )
    .await;
    for k in 0..FILES {
        common::insert_batch(table.as_ref(), file_batch(k))
            .await
            .expect("append file");
    }
    let ctx = SessionContext::new();
    let delete: Expr = col("k")
        .eq(lit(i32::try_from(DELETE_FILE).expect("fits")))
        .and((col("id") % lit(3_i64)).eq(lit(0_i64)));
    let plan = table
        .delete_from(&ctx.state(), vec![delete])
        .await
        .expect("delete plan");
    collect(plan, ctx.task_ctx()).await.expect("delete");
    table
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn conjuncts_proven_true_by_file_statistics_keep_answers_exact() {
    let fixture = common::TestFixture::new(common::BackendType::Sqlite)
        .await
        .expect("fixture");
    let table = build_table(&fixture).await;
    let oracle = Oracle::new();

    let one_split = session(1);
    let byte_splits = session(8);
    for ctx in [&one_split, &byte_splits] {
        ctx.register_table("t", Arc::clone(&table) as Arc<dyn TableProvider>)
            .expect("register");
    }

    // The table is the four files written, and the byte-split session reads
    // parts of a file in separate splits.
    let (_, _, plan) = run(&byte_splits, &format!("SELECT {COLUMNS} FROM t")).await;
    let rendered_plan = displayable(plan.as_ref()).indent(true).to_string();
    let ranges: Vec<&str> = rendered_plan
        .split(|c: char| c == '[' || c == ']' || c == ',' || c.is_whitespace())
        .filter(|part| part.contains(".vortex"))
        .collect();
    let files: HashSet<&str> = ranges
        .iter()
        .map(|range| range.split(".vortex").next().unwrap_or(range))
        .collect();
    assert_eq!(files.len(), 4, "expected four files:\n{rendered_plan}");
    assert!(
        ranges.len() > files.len(),
        "expected byte-range splits of a file:\n{rendered_plan}"
    );

    let mut failures = Vec::new();
    let mut proven_total = 0;
    for case in cases() {
        let (low, high) = oracle.expected_proven(&case).await;
        let expected = rendered(
            &query(
                &oracle.table,
                "t",
                &format!("SELECT {COLUMNS} FROM t WHERE {}", case.predicate),
            )
            .await,
        );
        let expected_count = expected.len();
        for (label, ctx) in [("one split", &one_split), ("byte splits", &byte_splits)] {
            for sql in [
                format!("SELECT {COLUMNS} FROM t WHERE {}", case.predicate),
                format!("SELECT id, sev FROM t WHERE {}", case.predicate),
                format!("SELECT count(*) FROM t WHERE {}", case.predicate),
            ] {
                let (batches, proven, _) = run(ctx, &sql).await;
                proven_total += proven;
                let actual = rendered(&batches);
                eprintln!(
                    "{:<20} {label:<11} rows={:<6} left_out={proven} expected={low}..={high} `{sql}`",
                    case.name,
                    actual.len()
                );
                let wanted = if sql.starts_with(&format!("SELECT {COLUMNS} ")) {
                    expected.clone()
                } else if sql.starts_with("SELECT id, sev") {
                    rendered(&query(&oracle.table, "t", &sql).await)
                } else {
                    vec![expected_count.to_string()]
                };
                if actual != wanted {
                    let (have, want): (HashSet<&String>, HashSet<&String>) =
                        (actual.iter().collect(), wanted.iter().collect());
                    let missing = want.difference(&have).count();
                    let extra = have.difference(&want).count();
                    failures.push(format!(
                        "{} ({label}): `{sql}` returned {} rows, DataFusion {} ({missing} missing, \
                         {extra} extra; first rows {:?} vs {:?})",
                        case.name,
                        actual.len(),
                        wanted.len(),
                        actual.first(),
                        wanted.first()
                    ));
                }
                if proven < low || proven > high {
                    failures.push(format!(
                        "{} ({label}): `{sql}` left out {proven} conjuncts, expected {low}..={high}",
                        case.name
                    ));
                }
            }
        }
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
    // The run is not vacuous: the scans left conjuncts out.
    assert!(proven_total > 0, "no conjunct was left out of any file");
}

/// A `LIMIT` with no `ORDER BY` over files whose filter is left out entirely:
/// the scan of such a file takes the limit itself, and must still skip the
/// rows its deletes removed.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn limit_over_a_file_read_unfiltered_keeps_deletes() {
    let fixture = common::TestFixture::new(common::BackendType::Sqlite)
        .await
        .expect("fixture");
    let table = build_table(&fixture).await;
    let ctx = session(1);
    ctx.register_table("t", Arc::clone(&table) as Arc<dyn TableProvider>)
        .expect("register");

    for (sql, file, proven) in [
        // Only the file with deletes matches `k = 1`; both conjuncts hold for
        // all its rows, so its scan has no filter left.
        (
            format!(
                "SELECT id FROM t WHERE k = 1 AND ts >= {} LIMIT 37",
                ts_lit(0)
            ),
            Some(DELETE_FILE),
            2,
        ),
        (
            format!("SELECT id FROM t WHERE ts >= {} LIMIT 37", ts_lit(0)),
            None,
            0,
        ),
    ] {
        let (batches, left_out, _) = run(&ctx, &sql).await;
        let ids: Vec<i64> = batches
            .iter()
            .flat_map(|batch| {
                batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .expect("id is Int64")
                    .values()
                    .to_vec()
            })
            .collect();
        assert_eq!(ids.len(), 37, "{sql}: {ids:?}");
        assert_eq!(
            ids.iter().collect::<HashSet<_>>().len(),
            37,
            "{sql}: duplicate ids {ids:?}"
        );
        for id in &ids {
            assert!(!is_deleted(*id), "{sql}: returned deleted row {id}");
            assert!(
                (0..FILES * ROWS).contains(id),
                "{sql}: returned unknown id {id}"
            );
            if let Some(file) = file {
                assert_eq!(id / ROWS, file, "{sql}: returned id {id} of another file");
            }
            // The NULL-timestamp rows never satisfy `ts >= ...`.
            assert!(
                !(id / ROWS == NULL_FILE && (id % ROWS) % 7 == 0),
                "{sql}: returned row {id}, whose ts is NULL"
            );
        }
        if file.is_some() {
            assert_eq!(left_out, proven, "{sql}: conjuncts left out");
        } else {
            assert!(left_out > 0, "{sql}: no conjunct left out");
        }
    }
}

/// A cast into a dictionary whose keys cannot index every value fails on a
/// batch with more distinct values than its keys hold, so a conjunct that
/// casts so is never left out of a file's scan: the query fails, as it does
/// over the same rows without Cayenne. Every file holds 24,000 distinct `s`
/// values, past the 128 an `Int8` key indexes.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_cast_into_a_dictionary_its_keys_cannot_index_still_fails() {
    const OVERFLOW: &str = "Dictionary key bigger than the key type";
    let fixture = common::TestFixture::new(common::BackendType::Sqlite)
        .await
        .expect("fixture");
    let table = build_table(&fixture).await;
    let ctx = session(1);
    ctx.register_table("t", Arc::clone(&table) as Arc<dyn TableProvider>)
        .expect("register");
    let oracle = SessionContext::new();
    oracle
        .register_table("t", Oracle::new().table as Arc<dyn TableProvider>)
        .expect("register the oracle");

    let sql = "SELECT count(*) FROM t WHERE arrow_cast(s, 'Dictionary(Int8, Utf8)') >= 'a'";
    let expected = oracle
        .sql(sql)
        .await
        .expect("the oracle plans the query")
        .collect()
        .await
        .expect_err("DataFusion fails the cast");
    assert!(
        expected.to_string().contains(OVERFLOW),
        "the oracle's error: {expected}"
    );

    let plan = ctx
        .sql(sql)
        .await
        .expect("plan")
        .create_physical_plan()
        .await
        .expect("physical plan");
    let result = collect(Arc::clone(&plan), ctx.task_ctx()).await;
    let left_out: usize = VortexMetricsFinder::find_all(plan.as_ref())
        .iter()
        .flat_map(MetricsSet::iter)
        .filter(|metric| metric.value().name() == CONJUNCTS_PROVEN_TRUE_METRIC)
        .map(|metric| metric.value().as_usize())
        .sum();
    let error = match result {
        Ok(batches) => panic!(
            "the query answered instead of failing ({left_out} conjuncts left out): {:?}",
            rendered(&batches)
        ),
        Err(error) => error,
    };
    assert!(error.to_string().contains(OVERFLOW), "{error}");
    assert_eq!(left_out, 0, "no conjunct with the cast is left out");
}

/// A key lookup on a table with a primary key: the scan answers `id = K` from
/// the file's key blocks and reads only their rows (a point read), while the
/// time window beside it is proven for every row of the file and left out.
/// The remaining filter, `id = K` alone, must still select exactly the key's
/// row, on the first scan and on a later one that finds the key blocks cached.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn key_lookup_beside_a_proven_window_returns_the_key_row() {
    let fixture = common::TestFixture::new(common::BackendType::Sqlite)
        .await
        .expect("fixture");
    let config = VortexConfig {
        write_concurrency: Some(1),
        compaction_background_interval_ms: 0,
        ..VortexConfig::default()
    };
    let table = open_table(
        &fixture,
        Arc::new(RuntimeEnv::default()),
        TableSpec::new("t", schema(), &[])
            .config(config)
            .upsert_key("id"),
    )
    .await;
    for k in 0..FILES {
        common::insert_batch(table.as_ref(), file_batch(k))
            .await
            .expect("append file");
    }
    let oracle = Oracle::new_without_deletes();
    let ctx = session(1);
    ctx.register_table("t", Arc::clone(&table) as Arc<dyn TableProvider>)
        .expect("register");

    // A key in each file, and in the NULL-timestamp file one whose `ts` is
    // NULL (no row) and one whose `ts` is set.
    let keys = [
        5,
        ROWS + 11,
        2 * ROWS + 12_345,
        NULL_FILE * ROWS + 7,
        NULL_FILE * ROWS + 8,
    ];
    for key in keys {
        let sql = format!(
            "SELECT {COLUMNS} FROM t WHERE id = {key} AND ts >= {}",
            ts_lit(0)
        );
        let wanted = rendered(&query(&oracle.table, "t", &sql).await);
        assert_eq!(
            wanted.len(),
            usize::from(key != NULL_FILE * ROWS + 7),
            "oracle rows for {sql}"
        );
        // The window is proven for the key's file unless it holds NULL
        // timestamps; `id = K` never is, as no file holds one key alone.
        let proven = usize::from(key / ROWS != NULL_FILE);
        for scan in ["first", "repeat"] {
            let (batches, left_out, _) = run(&ctx, &sql).await;
            assert_eq!(rendered(&batches), wanted, "{scan} scan: {sql}");
            assert_eq!(
                left_out, proven,
                "{scan} scan: conjuncts left out for {sql}"
            );
        }
    }
}
