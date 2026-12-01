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

//! Float equality pushed into a Cayenne file's Vortex scan.
//!
//! Before vortex-data/vortex#11401, Vortex compared floats by their bits, so
//! a pushed-down `x = 0.0` could drop the rows holding `-0.0`, which
//! `DataFusion` keeps. `-0.0`, `+0.0`, `NaN` and `-NaN` sit in one column here,
//! in a repeating layout and in one that has Vortex encode the column with ALP
//! and patches, and every equality, inequality, `IN` and `IS [NOT] DISTINCT
//! FROM` over them has to keep exactly the rows an in-memory `DataFusion` table
//! keeps. The equalities that convert also have to reach the scan with no
//! `FilterExec` left above it, so the answer is Vortex's alone.

#![allow(clippy::expect_used)]

use crate::common;

use common::lookup_index::{
    TableSpec, file_mode_config, memory_mode_config, open_table, overwrite, query, rendered,
};

use std::sync::Arc;

use arrow::array::{ArrayRef, Float32Array, Float64Array, Int64Array, RecordBatch};
use arrow::datatypes::{DataType, Field, Schema};
use datafusion::datasource::{MemTable, TableProvider};
use datafusion::execution::runtime_env::RuntimeEnv;
use datafusion::prelude::SessionContext;

/// Enough rows to be written to files.
const ROWS: usize = 20_000;

/// The column's values in two layouts: the special values repeating, and the
/// same values sprinkled among distinct decimals.
fn layouts() -> Vec<(&'static str, Vec<Option<f64>>)> {
    let special = [
        Some(-0.0),
        Some(0.0),
        Some(f64::NAN),
        Some(-f64::NAN),
        Some(1.5),
        Some(-1.5),
        Some(f64::INFINITY),
        None,
    ];
    let repeating = special.into_iter().cycle().take(ROWS).collect();
    let decimals = (0..ROWS)
        .map(|row| {
            if row % 50 == 0 {
                special[(row / 50) % special.len()]
            } else {
                Some(f64::from(u32::try_from(row).expect("fits")) * 0.01)
            }
        })
        .collect();
    vec![("repeating", repeating), ("decimals", decimals)]
}

#[expect(clippy::cast_possible_truncation, reason = "narrowed on purpose")]
fn batch(values: &[Option<f64>]) -> RecordBatch {
    let schema = Arc::new(Schema::new(vec![
        Field::new("AutoId", DataType::Int64, false),
        Field::new("F32", DataType::Float32, true),
        Field::new("F64", DataType::Float64, true),
    ]));
    let ids = Int64Array::from_iter_values(0..i64::try_from(values.len()).expect("fits"));
    let f32s: Float32Array = values.iter().map(|v| v.map(|v| v as f32)).collect();
    let f64s: Float64Array = values.iter().copied().collect();
    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(ids),
            Arc::new(f32s) as ArrayRef,
            Arc::new(f64s) as ArrayRef,
        ],
    )
    .expect("batch")
}

/// A literal of the column's type.
fn typed(column: &str, value: &str) -> String {
    let data_type = if column == "F32" {
        "Float32"
    } else {
        "Float64"
    };
    format!("arrow_cast({value}, '{data_type}')")
}

/// The predicates over `column` that convert into a Vortex predicate, and so
/// have to reach the scan.
fn pushed_predicates(column: &str) -> Vec<String> {
    let zero = typed(column, "0.0");
    let neg_zero = typed(column, "-0.0");
    let nan = typed(column, "CAST('NaN' AS DOUBLE)");
    let one_and_a_half = typed(column, "1.5");
    vec![
        format!("\"{column}\" = {zero}"),
        format!("\"{column}\" = {neg_zero}"),
        format!("{zero} = \"{column}\""),
        format!("\"{column}\" <> {zero}"),
        format!("\"{column}\" <> {neg_zero}"),
        format!("\"{column}\" = {nan}"),
        format!("\"{column}\" <> {nan}"),
        format!("\"{column}\" = {one_and_a_half}"),
        format!("\"{column}\" IN ({zero})"),
        format!("\"{column}\" IN ({neg_zero}, {nan})"),
    ]
}

/// Every predicate over `column` whose answer is checked against `DataFusion`.
fn predicates(column: &str) -> Vec<String> {
    let zero = typed(column, "0.0");
    let neg_zero = typed(column, "-0.0");
    let nan = typed(column, "CAST('NaN' AS DOUBLE)");
    let one_and_a_half = typed(column, "1.5");
    let mut predicates = pushed_predicates(column);
    predicates.extend([
        // Untyped literals, which `DataFusion` coerces to the column's type.
        format!("\"{column}\" = 0.0"),
        format!("\"{column}\" = -0.0"),
        format!("\"{column}\" <> 0.0"),
        format!("\"{column}\" NOT IN ({neg_zero})"),
        format!("\"{column}\" NOT IN ({nan}, {one_and_a_half})"),
        format!("\"{column}\" IS NOT DISTINCT FROM {zero}"),
        format!("\"{column}\" IS NOT DISTINCT FROM {neg_zero}"),
        format!("\"{column}\" IS NOT DISTINCT FROM {nan}"),
        format!("\"{column}\" IS DISTINCT FROM {zero}"),
        format!("\"{column}\" IS DISTINCT FROM {nan}"),
        format!("\"{column}\" = {zero} OR \"{column}\" = {nan}"),
    ]);
    predicates
}

fn select(predicate: &str) -> String {
    format!("SELECT \"AutoId\" FROM t WHERE {predicate} ORDER BY \"AutoId\"")
}

/// The physical plan of `sql` over `provider`, rendered.
async fn physical_plan(provider: &Arc<dyn TableProvider>, sql: &str) -> String {
    let ctx = SessionContext::new();
    ctx.register_table("t", Arc::clone(provider))
        .expect("register");
    let batches = ctx
        .sql(&format!("EXPLAIN {sql}"))
        .await
        .unwrap_or_else(|e| panic!("plan {sql}: {e}"))
        .collect()
        .await
        .unwrap_or_else(|e| panic!("explain {sql}: {e}"));
    arrow::util::pretty::pretty_format_batches(&batches)
        .expect("plan renders")
        .to_string()
}

/// The rows of the oracle's `= 0.0`, `= NaN` answers: both zeros, and the
/// positive `NaN` alone.
fn expected_counts(values: &[Option<f64>]) -> (usize, usize) {
    let zeros = values.iter().filter(|v| **v == Some(0.0)).count();
    let nans = values
        .iter()
        .filter(|v| v.is_some_and(|v| v.is_nan() && v.is_sign_positive()))
        .count();
    (zeros, nans)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn float_equality_pushed_into_cayenne_keeps_signed_zeros_and_nan() {
    let fixture = common::TestFixture::new(common::BackendType::Sqlite)
        .await
        .expect("fixture");
    let runtime_env = Arc::new(RuntimeEnv::default());
    let mut mismatches = Vec::new();
    let mut not_pushed = Vec::new();
    for (layout, values) in layouts() {
        let batch = batch(&values);
        let oracle =
            Arc::new(MemTable::try_new(batch.schema(), vec![vec![batch.clone()]]).expect("oracle"));
        let (zeros, nans) = expected_counts(&values);
        for column in ["F32", "F64"] {
            // The oracle keeps both zeros for `= 0.0` and the positive `NaN` for
            // `= NaN`, so a scan that compared bits would answer differently.
            let both_zeros = query(&oracle, "t", &select(&pushed_predicates(column)[0])).await;
            assert_eq!(
                rendered(&both_zeros).len(),
                zeros,
                "{layout} {column}: DataFusion's `= 0.0` keeps -0.0 and +0.0"
            );
            let nan_rows = query(&oracle, "t", &select(&pushed_predicates(column)[5])).await;
            assert_eq!(
                rendered(&nan_rows).len(),
                nans,
                "{layout} {column}: DataFusion's `= NaN` keeps the NaN rows"
            );
        }
        for (mode, config) in [
            ("file", file_mode_config()),
            ("memory", memory_mode_config()),
        ] {
            let name = format!("float_eq_{layout}_{mode}");
            let table = open_table(
                &fixture,
                Arc::clone(&runtime_env),
                TableSpec::new(&name, batch.schema(), &[]).config(config),
            )
            .await;
            overwrite(&table, vec![batch.clone()]).await;
            for column in ["F32", "F64"] {
                for predicate in predicates(column) {
                    let sql = select(&predicate);
                    let expected = rendered(&query(&oracle, "t", &sql).await);
                    let got = rendered(&query(&table, "t", &sql).await);
                    if got != expected {
                        mismatches.push(format!(
                            "{layout}, {mode} mode: {sql}: {} rows, expected {}",
                            got.len(),
                            expected.len()
                        ));
                    }
                }
                if mode == "file" {
                    let provider: Arc<dyn TableProvider> = Arc::clone(&table) as _;
                    for predicate in pushed_predicates(column) {
                        let plan = physical_plan(&provider, &select(&predicate)).await;
                        if !plan.contains("predicate") || plan.contains("FilterExec") {
                            not_pushed.push(format!("{layout}: {predicate}\n{plan}"));
                        }
                    }
                }
            }
        }
    }
    assert!(
        mismatches.is_empty(),
        "{} queries disagree with DataFusion:\n{}",
        mismatches.len(),
        mismatches.join("\n")
    );
    assert!(
        not_pushed.is_empty(),
        "{} equalities did not reach the Vortex scan alone:\n{}",
        not_pushed.len(),
        not_pushed.join("\n\n")
    );
}
