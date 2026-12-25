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

//! Regression test for a `Postgres` `NUMERIC` decimal-scale mismatch on a
//! pushed-down aggregate.
//!
//! Federation pushes `AVG`/division on a `NUMERIC` column down to `Postgres`
//! as a single query. The caller's schema commits to a scale ahead of
//! execution (e.g. `DataFusion`'s own decimal type-coercion for `AVG` widens
//! the source column's scale by a fixed few digits), but `Postgres` computes
//! the actual average with its own, wider `NUMERIC` scale. `rows_to_arrow`
//! used to treat that as a hard error (`NumericScaleTooWide` / #13349)
//! instead of rounding to the declared scale, which broke every benchmark
//! query dividing a `NUMERIC` column against a live `Postgres` source
//! (`tpch_q1`'s `avg_qty`, `tpch_q8`'s `mkt_share`).
//!
//! This drives the exact conversion function the query engine calls
//! (`rows_to_arrow`) with rows a real `Postgres` server returned for `AVG`,
//! so the "more decimal places than declared" scale mismatch is genuine —
//! `Postgres` computes it, this test doesn't synthesize it — rather than
//! going through the full federation optimizer just to reach the same rows.

use std::sync::Arc;

use arrow::array::{Array, AsArray, Decimal128Array, RecordBatch};
use arrow::datatypes::{DataType, Field, Float64Type, Int64Type, Schema, SchemaRef};
use arrow::util::display::array_value_to_string;
use datafusion_table_providers::sql::arrow_sql_gen::postgres::rows_to_arrow;

use spicepod::component::access::AccessMode;

use crate::postgres::common;
use crate::postgres::dml::{start_runtime, write_through_dataset};
use crate::{
    init_tracing,
    utils::{pushed_down_sql, run_query, test_request_context},
};

#[tokio::test]
async fn test_postgres_avg_rounds_to_declared_scale_instead_of_erroring()
-> Result<(), anyhow::Error> {
    let _tracing = init_tracing(Some("integration=debug,info"));

    test_request_context()
        .scope(async {
            let running_container = common::start_postgres_docker_container().await?;
            let port = usize::from(running_container.host_port(5432)?);

            let pool = common::get_postgres_connection_pool(port, None).await?;
            let db_conn = pool
                .connect_direct()
                .await
                .expect("connection can be established");

            db_conn
                .conn
                .execute("CREATE TABLE numeric_avg_test (qty NUMERIC(15,2));", &[])
                .await
                .expect("table is created");
            // 5 / 3 = 1.66666... : the 7th fractional digit (6) forces a
            // carry when rounded to 6 places (-> ...667), so this value
            // actually distinguishes rounding from truncation -- unlike
            // 4 / 3 = 1.333..., whose 7th digit (3) rounds the same as it
            // truncates.
            db_conn
                .conn
                .execute(
                    "INSERT INTO numeric_avg_test (qty) VALUES (1.00), (2.00), (2.00);",
                    &[],
                )
                .await
                .expect("inserted data");

            // Mirrors what DataFusion's own decimal type-coercion computes for
            // `AVG` on a `NUMERIC(15,2)` column ahead of pushing the query
            // down: `Decimal128(38, 6)`, a fixed few digits wider than the
            // source column's own scale of 2 -- narrower than what Postgres
            // will actually compute.
            let declared_schema: SchemaRef = Arc::new(Schema::new(vec![Field::new(
                "avg_qty",
                DataType::Decimal128(38, 6),
                true,
            )]));

            let rows = db_conn
                .conn
                .query("SELECT AVG(qty) AS avg_qty FROM numeric_avg_test", &[])
                .await
                .expect("query executes");

            // Postgres's own rounding at the declared scale is the ground
            // truth this test cross-checks against, rather than hand-deriving
            // the expected rounded value.
            let rounded_rows = db_conn
                .conn
                .query(
                    "SELECT ROUND(AVG(qty), 6) AS avg_qty FROM numeric_avg_test",
                    &[],
                )
                .await
                .expect("query executes");
            let expected_batch = rows_to_arrow(&rounded_rows, &Some(Arc::clone(&declared_schema)))
                .expect(
                    "a value Postgres already rounded to 6 places fits Decimal128(38, 6) exactly",
                );
            let expected_coefficient = expected_batch.columns()[0]
                .as_any()
                .downcast_ref::<Decimal128Array>()
                .expect("array can be cast")
                .value(0);

            let batch = rows_to_arrow(&rows, &Some(declared_schema)).expect(
                "a value with more decimal places than the declared scale should be rounded, \
                 not refused (regression test for #13349)",
            );
            let actual_coefficient = batch.columns()[0]
                .as_any()
                .downcast_ref::<Decimal128Array>()
                .expect("array can be cast")
                .value(0);

            assert_eq!(
                expected_coefficient, actual_coefficient,
                "AVG(qty) rounded to the declared scale should match Postgres's own ROUND()"
            );

            running_container.cleanup().await;

            Ok(())
        })
        .await
}

/// A `NUMERIC` with no declared scale keeps up to 20 decimals of every row, not
/// only as many as the first row has.
#[tokio::test]
async fn test_postgres_undeclared_numeric_keeps_every_rows_decimals() -> Result<(), anyhow::Error> {
    let _tracing = init_tracing(Some("integration=debug,info"));

    test_request_context()
        .scope(async {
            let container = common::start_postgres_docker_container().await?;
            let client = common::connect(container.host_port(5432)?).await?;
            client
                .batch_execute(
                    "CREATE TABLE undeclared (id INT, v NUMERIC); \
                     INSERT INTO undeclared VALUES \
                     (1, 1), (2, 2.5), (3, NULL), (4, -0.123456789), (5, 0.00000000000000000001)",
                )
                .await?;

            let rows = client
                .query("SELECT v FROM undeclared ORDER BY id", &[])
                .await?;
            let batch = rows_to_arrow(&rows, &None)?;
            let column = batch.column(0);
            let actual = (0..column.len())
                .map(|row| {
                    (!column.is_null(row))
                        .then(|| array_value_to_string(column, row))
                        .transpose()
                })
                .collect::<Result<Vec<_>, _>>()?;

            // PostgreSQL writes the same values at 20 decimals itself.
            let expected = client
                .query(
                    "SELECT CAST(CAST(v AS NUMERIC(38, 20)) AS TEXT) FROM undeclared ORDER BY id",
                    &[],
                )
                .await?
                .iter()
                .map(|row| row.get(0))
                .collect::<Vec<Option<String>>>();
            assert_eq!(actual, expected);

            container.cleanup().await;
            Ok(())
        })
        .await
}

/// `PostgreSQL` answers `avg` and `sum` over a `bigint` column with a `NUMERIC`
/// named after the function, while the plan expects a `Float64` and an `Int64`.
/// A query that sends the aggregates to the source reads each value into the type
/// the plan expects, also when it has 19 digits.
#[tokio::test]
async fn test_postgres_bigint_aggregates_read_into_the_planned_types() -> Result<(), anyhow::Error>
{
    let _tracing = init_tracing(Some("integration=debug,info"));

    test_request_context()
        .scope(async {
            let container = common::start_postgres_docker_container().await?;
            let port = container.host_port(5432)?;
            let client = common::connect(port).await?;
            client
                .batch_execute(
                    "CREATE TABLE big (v BIGINT); \
                     INSERT INTO big VALUES (9223372036854774807), (1000)",
                )
                .await?;

            // Aggregates run in the source only for a read-only dataset.
            let mut dataset = write_through_dataset(usize::from(port), "big", "big");
            dataset.access = AccessMode::Read;
            let rt = start_runtime(dataset).await?;
            let query = "SELECT avg(v), sum(v) FROM big";
            let plan = run_query(&rt, &format!("EXPLAIN {query}")).await?;
            let sent = pushed_down_sql(&plan)?;
            assert!(
                sent.contains("avg(") && sent.contains("sum("),
                "the aggregates have to run in PostgreSQL: {sent}"
            );

            let batches = run_query(&rt, query).await?;
            assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 1);
            let row = &batches[0];
            let actual = (
                row.column(0)
                    .as_primitive_opt::<Float64Type>()
                    .and_then(|v| v.is_valid(0).then(|| v.value(0))),
                row.column(1)
                    .as_primitive_opt::<Int64Type>()
                    .and_then(|v| v.is_valid(0).then(|| v.value(0))),
            );

            // PostgreSQL casts the same results itself.
            let expected = client
                .query_one(
                    "SELECT CAST(avg(v) AS DOUBLE PRECISION), CAST(sum(v) AS BIGINT) FROM big",
                    &[],
                )
                .await?;
            assert_eq!(actual, (Some(expected.get(0)), Some(expected.get(1))));
            assert_eq!(actual.1, Some(i64::MAX));

            rt.shutdown().await;
            container.cleanup().await;
            Ok(())
        })
        .await
}
