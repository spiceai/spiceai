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

//! End-to-end integration test for the Postgres logical-replication path,
//! driven through the full Spice Runtime (Spicepod datasets on the `DuckDB`
//! and Cayenne accelerators) using a TPC-H-shaped schema.
//!
//! What this test validates that the pure-library test at `replication.rs`
//! does not:
//!   - A real `AcceleratedTable` pipeline with `refresh_mode: changes`.
//!   - Multiple datasets in one Spice instance, each with its own slot.
//!   - Actual SQL queries through `Runtime::datafusion()` (not raw
//!     `ChangeBatch` assertions) — so we prove end users can query the
//!     replicated data.
//!   - A range of Postgres data types (`int4`, `int8`, `text`, `float8`,
//!     `date`) surviving INSERT/UPDATE/DELETE across the WAL path.
//!
//! After the bootstrap and after each committed insert, update, and delete,
//! the statements in `ORACLE_QUERIES` run on Spice and on the source, and the
//! schema and row multiset must match: each table, a three-way join with a
//! `LEFT JOIN`, a grouped aggregation, and a date filter. Pausing the source
//! container at the end proves those answers came from the acceleration.
//!
//! Uses a minimal hand-seeded TPC-H subset (nation, region, customer, orders)
//! so the test stays fast and self-contained — no dbgen / external fixtures.

#![allow(clippy::expect_used)]

use std::collections::HashMap;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use anyhow::anyhow;
use app::AppBuilder;
use arrow::array::{Array, ArrayRef, AsArray, RecordBatch};
use arrow::datatypes::{DataType, Date32Type, Float64Type, Int64Type};
use futures::TryStreamExt;
use runtime::Runtime;
use secrecy::ExposeSecret;
use spicepod::acceleration::{Acceleration, Mode, OnConflictBehavior, RefreshMode};
use spicepod::component::caching::SQLResultsCacheConfig;
use spicepod::component::dataset::Dataset;
use spicepod::param::Params;
use spicepod::partitioning::PartitionedBy;
use tokio::time::sleep;
use tokio_postgres::NoTls;
use tokio_postgres::types::Type;

use crate::postgres::common;
use crate::utils::{register_test_connectors, runtime_ready_check, test_request_context};
use crate::{configure_test_datafusion, init_tracing};

/// How long to wait for the replication stream to apply a change before failing.
const CHANGE_PROPAGATION_TIMEOUT: Duration = Duration::from_secs(30);

// ---------------------------------------------------------------------------
// Schema + seed (minimal TPC-H subset).
// ---------------------------------------------------------------------------

const DDL_STATEMENTS: &[&str] = &[
    r"CREATE TABLE public.tpch_region (
        r_regionkey int4 PRIMARY KEY,
        r_name      text NOT NULL,
        r_comment   text
    )",
    r"CREATE TABLE public.tpch_nation (
        n_nationkey int4 PRIMARY KEY,
        n_name      text NOT NULL,
        n_regionkey int4 NOT NULL,
        n_comment   text
    )",
    r"CREATE TABLE public.tpch_customer (
        c_custkey     int8 PRIMARY KEY,
        c_name        text NOT NULL,
        c_nationkey   int4 NOT NULL,
        c_acctbal     float8 NOT NULL,
        c_mktsegment  text
    )",
    r"CREATE TABLE public.tpch_orders (
        o_orderkey    int8 PRIMARY KEY,
        o_custkey     int8 NOT NULL,
        o_orderstatus text NOT NULL,
        o_totalprice  float8 NOT NULL,
        o_orderdate   date NOT NULL
    )",
];

const SEED_STATEMENTS: &[&str] = &[
    // 3 regions
    "INSERT INTO public.tpch_region VALUES \
     (0, 'AFRICA',       'lar deposits. blithely final packages'),\
     (1, 'AMERICA',      'hs use ironic, even requests. s'),\
     (2, 'ASIA',         'ges. thinly even pinto beans ca')",
    // 5 nations
    "INSERT INTO public.tpch_nation VALUES \
     (0, 'ALGERIA', 0, NULL),\
     (1, 'ARGENTINA', 1, 'al foxes promise slyly'),\
     (2, 'BRAZIL',   1, 'y alongside of the pend'),\
     (3, 'CHINA',    2, 'c dependencies. furiously express'),\
     (4, 'JAPAN',    2, 'ously. final, express gifts')",
    // 8 customers (spread across nations, varying acctbal)
    "INSERT INTO public.tpch_customer VALUES \
     (1, 'Customer#000000001', 0,  711.56, 'BUILDING'),\
     (2, 'Customer#000000002', 1,  121.65, 'AUTOMOBILE'),\
     (3, 'Customer#000000003', 1, 7498.12, 'AUTOMOBILE'),\
     (4, 'Customer#000000004', 2, 2866.83, 'MACHINERY'),\
     (5, 'Customer#000000005', 2,  794.47, 'HOUSEHOLD'),\
     (6, 'Customer#000000006', 3, 7638.57, 'AUTOMOBILE'),\
     (7, 'Customer#000000007', 3, 9561.95, 'FURNITURE'),\
     (8, 'Customer#000000008', 4, 6819.74, 'BUILDING')",
    // 10 orders (date values exercise the Date32 path)
    "INSERT INTO public.tpch_orders VALUES \
     (1,  1, 'O', 172799.49, DATE '1996-01-02'),\
     (2,  2, 'O',  38426.09, DATE '1996-12-01'),\
     (3,  3, 'F', 205654.30, DATE '1993-10-14'),\
     (4,  4, 'O',  56000.91, DATE '1995-10-11'),\
     (5,  5, 'F', 105367.67, DATE '1994-07-30'),\
     (6,  6, 'F',  45523.10, DATE '1992-02-21'),\
     (7,  7, 'O', 271885.66, DATE '1996-01-10'),\
     (8,  8, 'O', 116363.16, DATE '1995-07-16'),\
     (9,  3, 'F',  99734.51, DATE '1993-10-14'),\
     (10, 7, 'F',  41613.00, DATE '1993-02-25')",
];

struct TpchDataset {
    dataset_name: &'static str,
    pg_table: &'static str,
    primary_key: &'static str,
    expected_initial_count: u64,
}

const TPCH_DATASETS: &[TpchDataset] = &[
    TpchDataset {
        dataset_name: "tpch_region",
        pg_table: "public.tpch_region",
        primary_key: "r_regionkey",
        expected_initial_count: 3,
    },
    TpchDataset {
        dataset_name: "tpch_nation",
        pg_table: "public.tpch_nation",
        primary_key: "n_nationkey",
        expected_initial_count: 5,
    },
    TpchDataset {
        dataset_name: "tpch_customer",
        pg_table: "public.tpch_customer",
        primary_key: "c_custkey",
        expected_initial_count: 8,
    },
    TpchDataset {
        dataset_name: "tpch_orders",
        pg_table: "public.tpch_orders",
        primary_key: "o_orderkey",
        expected_initial_count: 10,
    },
];

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

async fn connect(port: u16) -> Result<tokio_postgres::Client, anyhow::Error> {
    let mut cfg = tokio_postgres::Config::new();
    cfg.host("localhost")
        .port(port)
        .user("postgres")
        .password(common::PG_PASSWORD)
        .dbname("postgres");
    let (client, connection) = cfg.connect(NoTls).await?;
    tokio::spawn(async move {
        let _: Result<(), tokio_postgres::Error> = connection.await;
    });
    Ok(client)
}

async fn exec(client: &tokio_postgres::Client, sql: &str) -> Result<(), anyhow::Error> {
    client
        .simple_query(sql)
        .await
        .map_err(|e| anyhow!("postgres error running `{sql}`: {e}"))?;
    Ok(())
}

async fn setup_schema_and_seed(port: u16) -> Result<tokio_postgres::Client, anyhow::Error> {
    let client = connect(port).await?;
    for ddl in DDL_STATEMENTS {
        exec(&client, ddl).await?;
    }
    for seed in SEED_STATEMENTS {
        exec(&client, seed).await?;
    }
    Ok(client)
}

/// A replicated dataset. With `partitioned_in`, the acceleration is a file-mode
/// one partitioned into four buckets of its primary key, stored under that
/// directory.
fn make_dataset(
    ds: &TpchDataset,
    pg_params: &HashMap<String, String>,
    engine: &str,
    partitioned_in: Option<&Path>,
) -> Dataset {
    let mut dataset = Dataset::new(
        format!("postgres:{}", ds.pg_table),
        ds.dataset_name.to_string(),
    );
    dataset.params = Some(Params::from_string_map(pg_params.clone()));
    let mut acceleration = Acceleration {
        enabled: true,
        engine: Some(engine.to_string()),
        refresh_mode: Some(RefreshMode::Changes),
        primary_key: Some(ds.primary_key.to_string()),
        // Cayenne keeps one row per primary key on its own; the other engines
        // replace a row only through an `on_conflict` upsert keyed on it.
        on_conflict: if engine == "cayenne" {
            HashMap::new()
        } else {
            HashMap::from([(ds.primary_key.to_string(), OnConflictBehavior::Upsert)])
        },
        ..Acceleration::default()
    };
    if let Some(dir) = partitioned_in {
        acceleration.mode = Some(Mode::File);
        acceleration.partition_by = vec![PartitionedBy {
            name: "bucket".to_string(),
            expression: format!("bucket(4, {})", ds.primary_key),
        }];
        acceleration.params = Some(Params::from_string_map(HashMap::from([
            (
                "cayenne_file_path".to_string(),
                dir.join("data").to_string_lossy().into_owned(),
            ),
            (
                "cayenne_metadata_dir".to_string(),
                dir.join("metadata").to_string_lossy().into_owned(),
            ),
        ])));
    }
    dataset.acceleration = Some(acceleration);
    dataset
}

/// Fail unless every dataset holds exactly one row per primary key.
async fn assert_one_row_per_key(rt: &Runtime) -> Result<(), anyhow::Error> {
    for ds in TPCH_DATASETS {
        assert_scalar_i64(
            rt,
            &format!(
                "SELECT count(*) - count(DISTINCT {}) FROM {}",
                ds.primary_key, ds.dataset_name
            ),
            0,
        )
        .await?;
    }
    Ok(())
}

async fn run_query(rt: &Runtime, sql: &str) -> Result<Vec<RecordBatch>, anyhow::Error> {
    let result = rt
        .datafusion()
        .query_builder(sql)
        .build()
        .run()
        .await
        .map_err(|e| anyhow!("query `{sql}` failed: {e}"))?;
    let data = result
        .data
        .try_collect::<Vec<RecordBatch>>()
        .await
        .map_err(|e| anyhow!("collect `{sql}` failed: {e}"))?;
    Ok(data)
}

/// Poll `SELECT count(*) FROM <dataset>` until the accelerator reports the
/// expected count, or time out. This is the primary back-pressure signal that
/// the replication stream has applied changes end-to-end.
async fn wait_for_row_count(
    rt: &Runtime,
    dataset_name: &str,
    expected: u64,
) -> Result<(), anyhow::Error> {
    let deadline = std::time::Instant::now() + CHANGE_PROPAGATION_TIMEOUT;
    let sql = format!("SELECT count(*) AS c FROM {dataset_name}");
    loop {
        let batches = run_query(rt, &sql).await?;
        // Surface schema/type regressions as explicit test errors instead of
        // letting them turn into a 60-second timeout — they'd look like
        // "missing rows" otherwise.
        let batch = batches.first().ok_or_else(|| {
            anyhow!(
                "Query `{sql}` returned no record batches while waiting for \
                 {dataset_name} to reach {expected} rows"
            )
        })?;
        if batch.num_rows() == 0 {
            return Err(anyhow!(
                "Query `{sql}` returned an empty record batch while waiting for \
                 {dataset_name} to reach {expected} rows"
            ));
        }
        let column = batch.column(0);
        let count_i64 = column
            .as_any()
            .downcast_ref::<arrow::array::Int64Array>()
            .ok_or_else(|| {
                anyhow!(
                    "Query `{sql}` returned unexpected count column type while \
                     waiting for {dataset_name}: expected Int64, got {}",
                    column.data_type()
                )
            })?
            .value(0);
        let count = u64::try_from(count_i64).map_err(|_| {
            anyhow!(
                "Query `{sql}` returned negative count {count_i64} while waiting \
                 for {dataset_name} to reach {expected} rows"
            )
        })?;
        if count == expected {
            return Ok(());
        }
        if std::time::Instant::now() >= deadline {
            return Err(anyhow!(
                "Timed out waiting for {dataset_name} to reach {expected} rows; last saw {count}"
            ));
        }
        sleep(Duration::from_millis(250)).await;
    }
}

async fn assert_scalar_i64(rt: &Runtime, sql: &str, expected: i64) -> Result<(), anyhow::Error> {
    let batches = run_query(rt, sql).await?;
    let Some(batch) = batches.first() else {
        return Err(anyhow!("no rows from `{sql}`"));
    };
    let actual = batch
        .column(0)
        .as_any()
        .downcast_ref::<arrow::array::Int64Array>()
        .ok_or_else(|| anyhow!("non-Int64 result from `{sql}`"))?
        .value(0);
    if actual != expected {
        return Err(anyhow!(
            "unexpected result for `{sql}`: got {actual}, want {expected}"
        ));
    }
    Ok(())
}

async fn assert_scalar_f64_approx(
    rt: &Runtime,
    sql: &str,
    expected: f64,
    tolerance: f64,
) -> Result<(), anyhow::Error> {
    let batches = run_query(rt, sql).await?;
    let Some(batch) = batches.first() else {
        return Err(anyhow!("no rows from `{sql}`"));
    };
    let actual = batch
        .column(0)
        .as_any()
        .downcast_ref::<arrow::array::Float64Array>()
        .ok_or_else(|| anyhow!("non-Float64 result from `{sql}`"))?
        .value(0);
    if (actual - expected).abs() > tolerance {
        return Err(anyhow!(
            "unexpected result for `{sql}`: got {actual}, want {expected} ± {tolerance}"
        ));
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// PostgreSQL as the oracle
// ---------------------------------------------------------------------------

/// Statements run with the same text on Spice and on the source, whose
/// `search_path` resolves `tpch_*` to the replicated `public` tables. Each
/// answer is compared as a schema and a row multiset, so no statement orders
/// rows and collation or NULL placement cannot decide a comparison. `SUM` over
/// `int8` is cast back to `bigint` because `PostgreSQL` widens it to `numeric`.
/// No statement sums a `float8`, whose result depends on the order rows are
/// added in.
const ORACLE_QUERIES: &[(&str, &str)] = &[
    ("region", "SELECT * FROM tpch_region"),
    ("nation", "SELECT * FROM tpch_nation"),
    ("customer", "SELECT * FROM tpch_customer"),
    ("orders", "SELECT * FROM tpch_orders"),
    (
        "customer_orders",
        "SELECT c.c_custkey, c.c_name, n.n_name, r.r_name, o.o_orderkey, \
         o.o_totalprice, o.o_orderdate \
         FROM tpch_customer c \
         JOIN tpch_nation n ON c.c_nationkey = n.n_nationkey \
         JOIN tpch_region r ON n.n_regionkey = r.r_regionkey \
         LEFT JOIN tpch_orders o ON o.o_custkey = c.c_custkey",
    ),
    (
        "nation_balances",
        "SELECT n.n_name, COUNT(*) AS customers, \
         CAST(SUM(c.c_custkey) AS BIGINT) AS custkey_sum, \
         MIN(c.c_acctbal) AS min_acctbal, MAX(c.c_acctbal) AS max_acctbal \
         FROM tpch_customer c \
         JOIN tpch_nation n ON c.c_nationkey = n.n_nationkey \
         GROUP BY n.n_name",
    ),
    (
        "orders_since_1995",
        "SELECT o_orderkey, o_orderstatus, o_orderdate FROM tpch_orders \
         WHERE o_orderdate >= DATE '1995-01-01'",
    ),
];

/// How long a query may take to answer from the acceleration while the source
/// is paused. A query that reads the source instead gets no response at all.
const PAUSED_SOURCE_QUERY_TIMEOUT: Duration = Duration::from_secs(20);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Kind {
    Int,
    Float,
    Text,
    Date,
}

/// `Float` holds the `f64` bits, so values compare exactly. `Date` is days
/// since the Unix epoch.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
enum Cell {
    Null,
    Int(i64),
    Float(u64),
    Text(String),
    Date(i32),
}

/// `rows` is sorted when the answer is built, so equal multisets compare equal.
#[derive(Debug)]
struct Answer {
    columns: Vec<String>,
    kinds: Vec<Kind>,
    rows: Vec<Vec<Cell>>,
}

/// Fail unless Spice returns the rows the source returns for every statement
/// in [`ORACLE_QUERIES`]. Returns the source's answers.
async fn assert_matches_source(
    rt: &Runtime,
    source: &tokio_postgres::Client,
    engine: &str,
    stage: &str,
) -> Result<Vec<Answer>, anyhow::Error> {
    let mut answers = Vec::with_capacity(ORACLE_QUERIES.len());
    for (name, sql) in ORACLE_QUERIES {
        let postgres = answer_from_postgres(source, sql).await?;
        let spice = answer_from_batches(&run_query(rt, sql).await?)?;
        assert_same_answer(engine, stage, name, sql, &spice, &postgres)?;
        answers.push(postgres);
    }
    Ok(answers)
}

/// Pause the source, then fail unless every statement in [`ORACLE_QUERIES`]
/// still answers with `expected`. A query that reads the source rather than
/// the acceleration gets no response from a paused container, so this proves
/// the rows compared at the earlier stages came from the acceleration.
async fn assert_answers_from_acceleration(
    rt: &Runtime,
    container: &crate::docker::RunningContainer,
    engine: &str,
    expected: &[Answer],
) -> Result<(), anyhow::Error> {
    container.pause().await?;
    let outcome = async {
        for ((name, sql), postgres) in ORACLE_QUERIES.iter().zip(expected) {
            let batches = tokio::time::timeout(PAUSED_SOURCE_QUERY_TIMEOUT, run_query(rt, sql))
                .await
                .map_err(|_| {
                    anyhow!(
                        "{engine} paused-source {name}: no answer within \
                         {PAUSED_SOURCE_QUERY_TIMEOUT:?} while the source was paused, so \
                         the query did not read the acceleration\n  sql: {sql}"
                    )
                })??;
            let spice = answer_from_batches(&batches)?;
            assert_same_answer(engine, "paused-source", name, sql, &spice, postgres)?;
        }
        Ok(())
    }
    .await;
    container.unpause().await?;
    outcome
}

fn assert_same_answer(
    engine: &str,
    stage: &str,
    name: &str,
    sql: &str,
    spice: &Answer,
    postgres: &Answer,
) -> Result<(), anyhow::Error> {
    if spice.rows.is_empty() || postgres.rows.is_empty() {
        return Err(anyhow!(
            "{engine} {stage} {name}: an empty answer compares nothing\n  sql: {sql}\n  \
             spice: {spice:?}\n  postgres: {postgres:?}"
        ));
    }
    if (&spice.columns, &spice.kinds) != (&postgres.columns, &postgres.kinds) {
        return Err(anyhow!(
            "{engine} {stage} {name}: schema differs\n  sql: {sql}\n  spice: {:?} {:?}\n  \
             postgres: {:?} {:?}",
            spice.columns,
            spice.kinds,
            postgres.columns,
            postgres.kinds
        ));
    }
    if spice.rows != postgres.rows {
        return Err(anyhow!(
            "{engine} {stage} {name}: rows differ\n  sql: {sql}\n  spice: {:?}\n  \
             postgres: {:?}",
            spice.rows,
            postgres.rows
        ));
    }
    eprintln!(
        "compared engine={engine} stage={stage} query={name} rows={} columns={:?}",
        spice.rows.len(),
        spice.columns
    );
    Ok(())
}

async fn answer_from_postgres(
    source: &tokio_postgres::Client,
    sql: &str,
) -> Result<Answer, anyhow::Error> {
    let statement = source
        .prepare(sql)
        .await
        .map_err(|e| anyhow!("prepare `{sql}` on PostgreSQL: {e}"))?;
    let rows = source
        .query(&statement, &[])
        .await
        .map_err(|e| anyhow!("query `{sql}` on PostgreSQL: {e}"))?;
    let columns = statement
        .columns()
        .iter()
        .map(|column| column.name().to_string())
        .collect();
    let kinds = statement
        .columns()
        .iter()
        .map(|column| pg_kind(column.type_()))
        .collect::<Result<Vec<_>, _>>()?;
    let mut rows = rows
        .iter()
        .map(|row| {
            (0..row.len())
                .map(|idx| pg_cell(row, idx))
                .collect::<Result<Vec<_>, _>>()
        })
        .collect::<Result<Vec<_>, _>>()?;
    rows.sort();
    Ok(Answer {
        columns,
        kinds,
        rows,
    })
}

fn pg_kind(ty: &Type) -> Result<Kind, anyhow::Error> {
    match *ty {
        Type::INT2 | Type::INT4 | Type::INT8 => Ok(Kind::Int),
        Type::FLOAT8 => Ok(Kind::Float),
        Type::TEXT | Type::VARCHAR | Type::BPCHAR => Ok(Kind::Text),
        Type::DATE => Ok(Kind::Date),
        _ => Err(anyhow!("unsupported PostgreSQL type {}", ty.name())),
    }
}

fn pg_cell(row: &tokio_postgres::Row, idx: usize) -> Result<Cell, anyhow::Error> {
    let cell = match *row.columns()[idx].type_() {
        Type::INT2 => row
            .try_get::<_, Option<i16>>(idx)?
            .map(|v| Cell::Int(i64::from(v))),
        Type::INT4 => row
            .try_get::<_, Option<i32>>(idx)?
            .map(|v| Cell::Int(i64::from(v))),
        Type::INT8 => row.try_get::<_, Option<i64>>(idx)?.map(Cell::Int),
        Type::FLOAT8 => row
            .try_get::<_, Option<f64>>(idx)?
            .map(|v| Cell::Float(v.to_bits())),
        Type::TEXT | Type::VARCHAR | Type::BPCHAR => {
            row.try_get::<_, Option<String>>(idx)?.map(Cell::Text)
        }
        Type::DATE => row
            .try_get::<_, Option<chrono::NaiveDate>>(idx)?
            .map(|date| {
                let days = date
                    .signed_duration_since(chrono::DateTime::UNIX_EPOCH.date_naive())
                    .num_days();
                i32::try_from(days).map(Cell::Date)
            })
            .transpose()?,
        ref other => return Err(anyhow!("unsupported PostgreSQL type {}", other.name())),
    };
    Ok(cell.unwrap_or(Cell::Null))
}

fn answer_from_batches(batches: &[RecordBatch]) -> Result<Answer, anyhow::Error> {
    let Some(first) = batches.first() else {
        return Ok(Answer {
            columns: Vec::new(),
            kinds: Vec::new(),
            rows: Vec::new(),
        });
    };
    let schema = first.schema();
    let batch = arrow::compute::concat_batches(&schema, batches)
        .map_err(|e| anyhow!("concat Spice batches: {e}"))?;
    let mut columns = Vec::with_capacity(batch.num_columns());
    let mut kinds = Vec::with_capacity(batch.num_columns());
    let mut column_cells = Vec::with_capacity(batch.num_columns());
    for (field, array) in schema.fields().iter().zip(batch.columns()) {
        let (kind, cells) = arrow_cells(field.name(), array)?;
        columns.push(field.name().clone());
        kinds.push(kind);
        column_cells.push(cells);
    }
    let mut rows: Vec<Vec<Cell>> = (0..batch.num_rows())
        .map(|row| {
            column_cells
                .iter()
                .map(|cells| cells[row].clone())
                .collect()
        })
        .collect();
    rows.sort();
    Ok(Answer {
        columns,
        kinds,
        rows,
    })
}

fn arrow_cells(name: &str, array: &ArrayRef) -> Result<(Kind, Vec<Cell>), anyhow::Error> {
    let value_type = match array.data_type() {
        DataType::Dictionary(_, value) => value.as_ref().clone(),
        other => other.clone(),
    };
    let (kind, target) = match value_type {
        DataType::Int8
        | DataType::Int16
        | DataType::Int32
        | DataType::Int64
        | DataType::UInt8
        | DataType::UInt16
        | DataType::UInt32 => (Kind::Int, DataType::Int64),
        DataType::Float64 => (Kind::Float, DataType::Float64),
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => (Kind::Text, DataType::Utf8),
        DataType::Date32 => (Kind::Date, DataType::Date32),
        other => return Err(anyhow!("column '{name}' has unsupported type {other}")),
    };
    let casted = arrow::compute::cast(array.as_ref(), &target)
        .map_err(|e| anyhow!("cast column '{name}' to {target}: {e}"))?;
    let cell_at = |idx: usize| -> Result<Cell, anyhow::Error> {
        if casted.is_null(idx) {
            return Ok(Cell::Null);
        }
        Ok(match kind {
            Kind::Int => Cell::Int(casted.as_primitive::<Int64Type>().value(idx)),
            Kind::Float => Cell::Float(casted.as_primitive::<Float64Type>().value(idx).to_bits()),
            Kind::Text => Cell::Text(casted.as_string::<i32>().value(idx).to_string()),
            Kind::Date => Cell::Date(casted.as_primitive::<Date32Type>().value(idx)),
        })
    };
    let cells = (0..casted.len())
        .map(cell_at)
        .collect::<Result<Vec<_>, _>>()?;
    Ok((kind, cells))
}

// ---------------------------------------------------------------------------
// Test
// ---------------------------------------------------------------------------

/// The same lifecycle on Cayenne, keyed by `primary_key` alone.
#[tokio::test(flavor = "multi_thread")]
async fn tpch_postgres_replication_end_to_end_cayenne() -> Result<(), anyhow::Error> {
    run_tpch_postgres_replication("cayenne", false).await
}

/// The same lifecycle on Cayenne file accelerations partitioned on their
/// primary key, then a restart. Regression test for #14947: each update kept
/// the row's earlier versions, and a restart read every partition's earlier
/// snapshots again.
#[tokio::test(flavor = "multi_thread")]
async fn tpch_postgres_replication_end_to_end_cayenne_partitioned() -> Result<(), anyhow::Error> {
    run_tpch_postgres_replication("cayenne", true).await
}

async fn run_tpch_postgres_replication(
    engine: &str,
    partitioned: bool,
) -> Result<(), anyhow::Error> {
    let _tracing = init_tracing(Some(
        "integration=debug,runtime=debug,data_components=debug,\
         data_components::postgres_replication=trace,info",
    ));
    register_test_connectors().await;

    test_request_context()
        .scope(async {
            let container = common::start_postgres_docker_container_with_logical_wal()
                .await
                .map_err(|e| anyhow!("start container: {e}"))?;
            let port = usize::from(container.host_port(5432)?);

            // -------------------------------------------------------------
            // 1. Create schema + seed on the source.
            // -------------------------------------------------------------
            let source = setup_schema_and_seed(u16::try_from(port)?).await?;

            // -------------------------------------------------------------
            // 2. Build a Spice app with 4 replicated datasets.
            // -------------------------------------------------------------
            let pg_params: HashMap<String, String> = common::get_pg_params(port)
                .into_iter()
                .map(|(k, v)| (k, v.expose_secret().to_string()))
                .collect();

            let acceleration_dir = tempfile::tempdir()?;
            let partitioned_in = partitioned.then_some(acceleration_dir.path());
            let app = || {
                // With the SQL results cache on, a repeated statement can be
                // answered from a cached result instead of the acceleration.
                let mut builder = AppBuilder::new(format!("tpch_replication_integration_{engine}"))
                    .with_sql_cache(SQLResultsCacheConfig {
                        enabled: false,
                        ..Default::default()
                    });
                for ds in TPCH_DATASETS {
                    builder =
                        builder.with_dataset(make_dataset(ds, &pg_params, engine, partitioned_in));
                }
                builder.build()
            };

            configure_test_datafusion();
            let rt = Arc::new(Runtime::builder().with_app(app()).build().await);

            // Wait for initial load with a generous timeout — bootstrap of 4
            // tables plus slot setup takes a few seconds.
            tokio::select! {
                () = tokio::time::sleep(Duration::from_secs(90)) => {
                    return Err(anyhow!("Timed out waiting for datasets to load"));
                }
                () = Arc::clone(&rt).load_components() => {}
            }
            runtime_ready_check(&rt).await;

            // -------------------------------------------------------------
            // 3. Bootstrap validation — every dataset should reach its
            //    expected count from the initial snapshot.
            // -------------------------------------------------------------
            for ds in TPCH_DATASETS {
                wait_for_row_count(&rt, ds.dataset_name, ds.expected_initial_count).await?;
            }
            assert_matches_source(&rt, &source, engine, "bootstrap").await?;

            // Snapshot a few aggregations to prove type fidelity across the
            // WAL → Arrow → accelerator path.
            assert_scalar_i64(
                &rt,
                "SELECT count(*) FROM tpch_customer WHERE c_mktsegment = 'AUTOMOBILE'",
                3,
            )
            .await?;
            assert_scalar_f64_approx(
                &rt,
                "SELECT sum(o_totalprice) FROM tpch_orders",
                1_153_367.89,
                0.01,
            )
            .await?;
            // Seeded orders with dates < 1995-01-01: ids 3, 5, 6, 9, 10 = 5 rows.
            assert_scalar_i64(
                &rt,
                "SELECT count(*) FROM tpch_orders WHERE o_orderdate < DATE '1995-01-01'",
                5,
            )
            .await?;
            assert_scalar_i64(
                &rt,
                "SELECT count(*) FROM tpch_nation WHERE n_regionkey = 1",
                2,
            )
            .await?;

            // -------------------------------------------------------------
            // 4. INSERT path — add rows via the source and assert they
            //    appear.
            // -------------------------------------------------------------
            exec(
                &source,
                "INSERT INTO public.tpch_customer VALUES \
                 (9,  'Customer#000000009', 4, 8324.07, 'FURNITURE'),\
                 (10, 'Customer#000000010', 0, 2753.54, 'HOUSEHOLD')",
            )
            .await?;
            wait_for_row_count(&rt, "tpch_customer", 10).await?;
            assert_scalar_i64(
                &rt,
                "SELECT count(*) FROM tpch_customer WHERE c_custkey IN (9, 10)",
                2,
            )
            .await?;

            exec(
                &source,
                "INSERT INTO public.tpch_orders VALUES \
                 (11, 9,  'P', 55555.00, DATE '2024-03-15'),\
                 (12, 10, 'O', 12345.67, DATE '2024-03-20')",
            )
            .await?;
            wait_for_row_count(&rt, "tpch_orders", 12).await?;
            assert_scalar_i64(
                &rt,
                "SELECT count(*) FROM tpch_orders WHERE o_orderdate >= DATE '2024-01-01'",
                2,
            )
            .await?;
            assert_matches_source(&rt, &source, engine, "insert").await?;

            // -------------------------------------------------------------
            // 5. UPDATE path — change string, float, and date columns.
            //    (REPLICA IDENTITY DEFAULT gives us the PK in the old image.)
            // -------------------------------------------------------------
            exec(
                &source,
                "UPDATE public.tpch_customer SET c_acctbal = 9999.99, \
                 c_mktsegment = 'UPDATED' WHERE c_custkey = 1",
            )
            .await?;
            // Poll until the row reflects the update — upsert semantics keep
            // the row count at 10 but modify the row in place.
            let deadline = std::time::Instant::now() + CHANGE_PROPAGATION_TIMEOUT;
            loop {
                let batch = run_query(
                    &rt,
                    "SELECT c_mktsegment FROM tpch_customer WHERE c_custkey = 1",
                )
                .await?;
                let seg = batch
                    .first()
                    .and_then(|b| {
                        b.column(0)
                            .as_any()
                            .downcast_ref::<arrow::array::StringArray>()
                    })
                    .map(|a| a.value(0).to_string());
                if seg.as_deref() == Some("UPDATED") {
                    break;
                }
                if std::time::Instant::now() >= deadline {
                    return Err(anyhow!(
                        "Timed out waiting for UPDATE on customer=1; saw segment={seg:?}"
                    ));
                }
                sleep(Duration::from_millis(250)).await;
            }
            assert_scalar_f64_approx(
                &rt,
                "SELECT c_acctbal FROM tpch_customer WHERE c_custkey = 1",
                9999.99,
                0.01,
            )
            .await?;

            exec(
                &source,
                "UPDATE public.tpch_orders SET o_totalprice = 1.00, \
                 o_orderdate = DATE '2024-01-01' WHERE o_orderkey = 5",
            )
            .await?;
            let deadline = std::time::Instant::now() + CHANGE_PROPAGATION_TIMEOUT;
            loop {
                let batch = run_query(
                    &rt,
                    "SELECT o_totalprice FROM tpch_orders WHERE o_orderkey = 5",
                )
                .await?;
                let price = batch
                    .first()
                    .and_then(|b| {
                        b.column(0)
                            .as_any()
                            .downcast_ref::<arrow::array::Float64Array>()
                    })
                    .map(|a| a.value(0));
                if (price.unwrap_or_default() - 1.00).abs() < 0.01 {
                    break;
                }
                if std::time::Instant::now() >= deadline {
                    return Err(anyhow!(
                        "Timed out waiting for UPDATE on order=5; saw price={price:?}"
                    ));
                }
                sleep(Duration::from_millis(250)).await;
            }
            assert_matches_source(&rt, &source, engine, "update").await?;

            // -------------------------------------------------------------
            // 6. DELETE path.
            // -------------------------------------------------------------
            exec(
                &source,
                "DELETE FROM public.tpch_orders WHERE o_orderkey IN (1, 2, 3)",
            )
            .await?;
            wait_for_row_count(&rt, "tpch_orders", 9).await?;
            assert_scalar_i64(
                &rt,
                "SELECT count(*) FROM tpch_orders WHERE o_orderkey IN (1, 2, 3)",
                0,
            )
            .await?;

            // Delete from the smaller table too, to exercise different PK type (int4).
            exec(
                &source,
                "DELETE FROM public.tpch_nation WHERE n_nationkey = 4",
            )
            .await?;
            wait_for_row_count(&rt, "tpch_nation", 4).await?;

            // -------------------------------------------------------------
            // 7. JOIN across replicated tables — proves multiple datasets
            //    are consistently replicated at the same point in time.
            // -------------------------------------------------------------
            assert_scalar_i64(
                &rt,
                "SELECT count(*) FROM tpch_customer c \
                 JOIN tpch_nation n  ON c.c_nationkey = n.n_nationkey \
                 JOIN tpch_region r  ON n.n_regionkey = r.r_regionkey \
                 WHERE r.r_name = 'AMERICA'",
                // customers 2, 3, 4, 5 are in AMERICA (nations 1, 2).
                // After the UPDATE, customer 1 still has c_nationkey=0 (AFRICA),
                // so AMERICA count is still {2,3,4,5} = 4.
                4,
            )
            .await?;

            let final_answers = assert_matches_source(&rt, &source, engine, "delete").await?;
            assert_answers_from_acceleration(&rt, &container, engine, &final_answers).await?;
            assert_one_row_per_key(&rt).await?;
            rt.shutdown().await;

            if partitioned {
                // Reopen the accelerations from their directories, resuming each
                // replication slot, and read the same rows back.
                let rt = Arc::new(Runtime::builder().with_app(app()).build().await);
                tokio::select! {
                    () = tokio::time::sleep(Duration::from_secs(90)) => {
                        return Err(anyhow!("Timed out waiting for datasets to reload"));
                    }
                    () = Arc::clone(&rt).load_components() => {}
                }
                runtime_ready_check(&rt).await;
                for (dataset, expected) in [
                    ("tpch_region", 3),
                    ("tpch_nation", 4),
                    ("tpch_customer", 10),
                    ("tpch_orders", 9),
                ] {
                    wait_for_row_count(&rt, dataset, expected).await?;
                }
                assert_one_row_per_key(&rt).await?;
                assert_scalar_f64_approx(
                    &rt,
                    "SELECT c_acctbal FROM tpch_customer WHERE c_custkey = 1",
                    9999.99,
                    0.01,
                )
                .await?;
                assert_matches_source(&rt, &source, engine, "restart").await?;
                rt.shutdown().await;
            }
            Ok(())
        })
        .await
}

/// File-mode snapshots bypass CDC sub-batches; WAL changes still use that sink.
#[tokio::test(flavor = "multi_thread")]
async fn postgres_snapshot_bulk_append_cayenne_file() -> Result<(), anyhow::Error> {
    run_snapshot_append(Mode::File).await
}

/// Memory-mode acceleration keeps applying snapshot envelopes through CDC.
#[tokio::test(flavor = "multi_thread")]
async fn postgres_snapshot_append_cayenne_memory_fallback() -> Result<(), anyhow::Error> {
    run_snapshot_append(Mode::Memory).await
}

fn snapshot_cdc_paths(registry: &prometheus::Registry) -> f64 {
    registry
        .gather()
        .into_iter()
        .filter(|family| family.name() == "dataset_acceleration_cdc_apply_path_total")
        .flat_map(|family| family.get_metric().to_vec())
        .filter(|series| {
            series
                .get_label()
                .iter()
                .any(|label| label.name() == "dataset" && label.value() == "snapshot_composite")
        })
        .map(|series| series.get_counter().value())
        .sum()
}

fn snapshot_dataset(port: usize, mode: Mode, dir: &Path) -> Dataset {
    let mut params: HashMap<String, String> = common::get_pg_params(port)
        .into_iter()
        .map(|(key, value)| (key, value.expose_secret().to_string()))
        .collect();
    // Exercise several reader batches and an empty holder-final batch.
    params.insert("pg_replication_bootstrap_batch_size".into(), "256".into());
    params.insert("pg_replication_slot".into(), "snapshot_bulk_test".into());
    let mut dataset = Dataset::new("postgres:public.snapshot_composite", "snapshot_composite");
    dataset.params = Some(Params::from_string_map(params));
    dataset.acceleration = Some(Acceleration {
        enabled: true,
        engine: Some("cayenne".into()),
        mode: Some(mode),
        refresh_mode: Some(RefreshMode::Changes),
        primary_key: Some("(tenant, id)".into()),
        params: Some(Params::from_string_map(HashMap::from([
            (
                "cayenne_file_path".into(),
                dir.join("data").to_string_lossy().into_owned(),
            ),
            (
                "cayenne_metadata_dir".into(),
                dir.join("metadata").to_string_lossy().into_owned(),
            ),
        ]))),
        ..Acceleration::default()
    });
    dataset
}

async fn wait_snapshot_matches_source(
    rt: &Runtime,
    source: &tokio_postgres::Client,
    stage: &str,
) -> Result<(), anyhow::Error> {
    let sql = "SELECT tenant, id, payload FROM snapshot_composite";
    let expected = answer_from_postgres(source, sql).await?;
    let deadline = tokio::time::Instant::now() + CHANGE_PROPAGATION_TIMEOUT;
    loop {
        let actual = answer_from_batches(&run_query(rt, sql).await?)?;
        let comparison = assert_same_answer(
            "cayenne",
            stage,
            "snapshot_composite",
            sql,
            &actual,
            &expected,
        );
        if comparison.is_ok() || tokio::time::Instant::now() >= deadline {
            return comparison;
        }
        sleep(Duration::from_millis(50)).await;
    }
}

async fn run_snapshot_append(mode: Mode) -> Result<(), anyhow::Error> {
    crate::utils::require_process_per_test("the snapshot test installs a global metrics provider");
    let registry = prometheus::Registry::new();
    let provider = opentelemetry_sdk::metrics::SdkMeterProvider::builder()
        .with_resource(opentelemetry_sdk::Resource::builder().build())
        .with_reader(runtime::prometheus_reader(registry.clone())?)
        .build();
    opentelemetry::global::set_meter_provider(provider);
    let _tracing = init_tracing(Some("integration=debug,runtime_table=debug,info"));
    register_test_connectors().await;
    test_request_context().scope(async {
        let container = common::start_postgres_docker_container_with_logical_wal().await?;
        let port = container.host_port(5432)?;
        let source = connect(port).await?;
        exec(&source, "CREATE TABLE snapshot_composite (tenant int NOT NULL, id int NOT NULL, payload text, PRIMARY KEY (tenant, id));
            INSERT INTO snapshot_composite SELECT t, i, CASE WHEN i % 7 = 0 THEN NULL ELSE 'value-' || t || '-' || i END
            FROM generate_series(1, 4) t CROSS JOIN generate_series(1, 1024) i").await?;
        let dir = tempfile::tempdir()?;
        let bulk = matches!(mode, Mode::File);
        let dataset = snapshot_dataset(usize::from(port), mode, dir.path());
        let app = AppBuilder::new("snapshot_bulk_append")
            .with_sql_cache(SQLResultsCacheConfig { enabled: false, ..Default::default() })
            .with_dataset(dataset).build();
        configure_test_datafusion();
        let rt = Arc::new(Runtime::builder().with_app(app).build().await);
        let outcome = async {
            tokio::time::timeout(Duration::from_secs(90), Arc::clone(&rt).load_components()).await?;
            runtime_ready_check(&rt).await;
            wait_snapshot_matches_source(&rt, &source, "snapshot").await?;
            let paths = snapshot_cdc_paths(&registry);
            if bulk {
                assert!(paths.abs() < f64::EPSILON, "snapshot must bypass CDC apply paths, got {paths}");
            } else {
                assert!(paths > 0.0, "ineligible memory snapshot must use CDC apply paths");
            }
            exec(&source, "BEGIN;
                INSERT INTO snapshot_composite VALUES (5, 1, NULL);
                UPDATE snapshot_composite SET payload = 'changed' WHERE tenant = 2 AND id = 7;
                DELETE FROM snapshot_composite WHERE tenant = 3 AND id = 11;
                COMMIT").await?;
            wait_snapshot_matches_source(&rt, &source, "WAL insert/update/delete").await?;
            assert!(snapshot_cdc_paths(&registry) > paths, "WAL must use the CDC sink; the metric must be live");
            // Prove the equal answers are read from the acceleration.
            container.pause().await?;
            let accelerated = tokio::time::timeout(PAUSED_SOURCE_QUERY_TIMEOUT,
                run_query(&rt, "SELECT tenant, id, payload FROM snapshot_composite")).await;
            container.unpause().await?;
            let accelerated = answer_from_batches(&accelerated??)?;
            let expected = answer_from_postgres(&source, "SELECT tenant, id, payload FROM snapshot_composite").await?;
            assert_same_answer("cayenne", "paused source", "snapshot_composite", "SELECT *", &accelerated, &expected)
        }.await;
        rt.shutdown().await;
        outcome
    }).await
}
