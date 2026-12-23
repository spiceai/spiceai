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

//! Federated queries that rename or compute over the rows of an ordered, limited
//! subquery. The unparser reads those rows from a named derived table (`derived_limit`)
//! and writes every reference above it, and the `ORDER BY`, against that name
//! (spiceai/datafusion#269). A reference left on the scanned table's name is refused by
//! `PostgreSQL` with `missing FROM-clause entry for table`, so the query fails. Each
//! query has to reach `PostgreSQL` whole, as one statement, and return exactly the rows
//! `PostgreSQL` returns, in the subquery's order.

use std::{collections::HashMap, sync::Arc, time::Duration};

use app::AppBuilder;
use arrow::array::{Array, Int64Array};
use arrow::record_batch::RecordBatch;
use runtime::Runtime;
use secrecy::ExposeSecret;
use spicepod::{component::dataset::Dataset, param::Params};

use crate::{
    configure_test_datafusion, init_tracing,
    postgres::common::{self, get_pg_params},
    utils::{
        pushed_down_sql, register_test_connectors, run_query, runtime_ready_check,
        test_request_context,
    },
};

/// Twenty rows. `v` takes every value from 0 to 19 once, so an order on it has no
/// ties; `w` repeats, so an order on it is broken by `id`.
const SEED: &str = "DROP TABLE IF EXISTS derived_rows;
     CREATE TABLE derived_rows (id bigint PRIMARY KEY, v bigint NOT NULL, w bigint NOT NULL);
     INSERT INTO derived_rows SELECT g, (g * 7) % 20, (g * 3) % 11 FROM generate_series(1, 20) g;";

/// Each query as Spice plans it, over `derived_fed`, and the same question asked of
/// `PostgreSQL` without a subquery, over `derived_rows`, which states the order its rows
/// are compared in.
const CASES: [(&str, &str); 3] = [
    // Renamed columns over the top five by `v`.
    (
        "SELECT id AS a, v AS b FROM (SELECT id, v FROM derived_fed ORDER BY v DESC LIMIT 5)",
        "SELECT id AS a, v AS b FROM derived_rows ORDER BY v DESC LIMIT 5",
    ),
    // A computed column, ordered by a column that is not returned.
    (
        "SELECT id + 1 AS x FROM (SELECT id, v FROM derived_fed ORDER BY v LIMIT 6)",
        "SELECT id + 1 AS x FROM derived_rows ORDER BY v LIMIT 6",
    ),
    // Two sort keys and an offset.
    (
        "SELECT id + 1 AS x, w FROM (SELECT id, v, w FROM derived_fed ORDER BY w, id LIMIT 4 OFFSET 2)",
        "SELECT id + 1 AS x, w FROM derived_rows ORDER BY w, id LIMIT 4 OFFSET 2",
    ),
];

/// Every row of `batches`, each column read as `Int64`.
fn spice_rows(batches: &[RecordBatch]) -> Result<Vec<Vec<i64>>, anyhow::Error> {
    let mut rows = Vec::new();
    for batch in batches {
        let columns = batch
            .columns()
            .iter()
            .map(|column| {
                column
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .ok_or_else(|| anyhow::anyhow!("a column is not Int64"))
            })
            .collect::<Result<Vec<_>, _>>()?;
        for row in 0..batch.num_rows() {
            rows.push(
                columns
                    .iter()
                    .map(|column| {
                        anyhow::ensure!(!column.is_null(row), "unexpected NULL");
                        Ok(column.value(row))
                    })
                    .collect::<Result<Vec<_>, _>>()?,
            );
        }
    }
    Ok(rows)
}

#[tokio::test]
async fn a_projection_over_limited_rows_reads_a_named_derived_table() -> Result<(), anyhow::Error> {
    let _tracing = init_tracing(Some("integration=debug,info"));

    test_request_context()
        .scope(async {
            let (port, _container) = common::test_database().await?;
            let client = common::connect(u16::try_from(port)?).await?;
            client.batch_execute(SEED).await?;

            let mut ds = Dataset::new(
                "postgres:public.derived_rows".to_string(),
                "derived_fed".to_string(),
            );
            ds.params = Some(Params::from_string_map(
                get_pg_params(port)
                    .into_iter()
                    .map(|(k, v)| (k, v.expose_secret().to_string()))
                    .collect::<HashMap<String, String>>(),
            ));

            register_test_connectors().await;
            let app = AppBuilder::new("postgres_derived_table_pushdown")
                .with_dataset(ds)
                .build();
            configure_test_datafusion();
            let rt = Arc::new(Runtime::builder().with_app(app).build().await);
            tokio::select! {
                () = tokio::time::sleep(Duration::from_mins(2)) => {
                    anyhow::bail!("Timed out waiting for the dataset to load");
                }
                () = Arc::clone(&rt).load_components() => {}
            }
            runtime_ready_check(&rt).await;

            let mut failures = Vec::new();
            for (spice_sql, postgres_sql) in CASES {
                let expected = client
                    .query(postgres_sql, &[])
                    .await?
                    .iter()
                    .map(|row| (0..row.len()).map(|i| row.get::<_, i64>(i)).collect())
                    .collect::<Vec<Vec<i64>>>();
                if expected.is_empty() {
                    failures.push(format!("{postgres_sql}: PostgreSQL returned no rows"));
                }
                match run_query(&rt, spice_sql).await {
                    Ok(batches) => {
                        let rows = spice_rows(&batches)?;
                        if rows != expected {
                            failures.push(format!(
                                "{spice_sql}: Spice returned {rows:?}, PostgreSQL {expected:?}"
                            ));
                        }
                    }
                    Err(error) => failures.push(format!("{spice_sql}: Spice failed: {error}")),
                }

                let plan = run_query(&rt, &format!("EXPLAIN {spice_sql}")).await?;
                let pushed = pushed_down_sql(&plan)?;
                let scans = pushed.lines().count();
                let found = pushed.matches("ORDER BY").count();
                if scans != 1 || found != 1 {
                    failures.push(format!(
                        "{spice_sql}: expected one federated scan with 1 ORDER BY clause, got {scans} scan(s) with {found}: {pushed}"
                    ));
                }
            }

            anyhow::ensure!(failures.is_empty(), "{}", failures.join("\n"));
            Ok(())
        })
        .await
}
