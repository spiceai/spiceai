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

//! A whole-table `AVG` over a decimal column answered from file statistics must
//! equal the same `AVG` computed by a scan, bit for bit.
//!
//! `CayenneStatsAggregateRewriter` folds `SELECT avg(col) FROM t` from the
//! footer's exact sum and null count (the plan shows `MaintainedAggregateExec`).
//! It used to divide in `f64` and cast the quotient to the decimal output type,
//! which keeps only ~17 significant digits and rounds where `DataFusion`'s
//! `AvgAccumulator` truncates. On TPC-H `customer`, `avg(c_acctbal)` came back
//! as `4495.512332` while the scan returned `4495.512331`.
//!
//! Each case asserts three things, so the test cannot pass vacuously:
//! - the unfiltered query is folded from statistics (plan gate);
//! - the `WHERE id + 0 >= 0` query is not folded, so it is a real scan;
//! - both return the same value, and that value is the exact truncated quotient.

use crate::common;

use std::sync::Arc;

use arrow::array::{Decimal128Array, Int64Array, RecordBatch};
use arrow::datatypes::{DataType, Field, Schema, i256};
use cayenne::MetadataCatalog;
use cayenne::metadata::{CreateTableOptions, VortexConfig};
use cayenne::optimizer_rules::CayenneStatsAggregateRewriter;
use common::TestFixture;
use datafusion::datasource::TableProvider;
use datafusion::execution::session_state::SessionStateBuilder;
use datafusion::physical_plan::displayable;
use datafusion::prelude::SessionContext;
use datafusion_common::ScalarValue;

type TestResult<T> = Result<T, Box<dyn std::error::Error>>;

const TABLE: &str = "decimal_avg";

/// TPC-H `customer` row count, and the exact `SUM(c_acctbal)` of the public
/// data set in cents (674326849.74).
const CUSTOMER_ROWS: i64 = 150_000;
const CUSTOMER_ACCTBAL_SUM_CENTS: i128 = 67_432_684_974;

/// The `DECIMAL(38,10)` case: 19999 non-null values summing to
/// -139628283172.3247345130 (backing value at scale 10).
const BIG_NON_NULL: i64 = 19_999;
const BIG_SUM: i128 = -1_396_282_831_723_247_345_130;
const BIG_VALUE: i128 = -69_817_632_467_785_756_544;

fn schema() -> Arc<Schema> {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("amt", DataType::Decimal128(15, 2), false),
        Field::new("big", DataType::Decimal128(38, 10), true),
    ]))
}

/// `amt` reproduces TPC-H `customer.c_acctbal`'s count and sum: every row is
/// 4495.51 except the last, which carries the remainder. `big` is non-null on
/// the first `BIG_NON_NULL` rows only, with the last of them carrying the
/// remainder of `BIG_SUM`.
fn batch() -> TestResult<RecordBatch> {
    let rows = usize::try_from(CUSTOMER_ROWS)?;
    let common_amt: i128 = 449_551;
    let last_amt = CUSTOMER_ACCTBAL_SUM_CENTS - common_amt * i128::from(CUSTOMER_ROWS - 1);
    let big_rows = usize::try_from(BIG_NON_NULL)?;
    let last_big = BIG_SUM - BIG_VALUE * i128::from(BIG_NON_NULL - 1);

    let ids: Vec<i64> = (0..CUSTOMER_ROWS).collect();
    let amts: Vec<i128> = (0..rows)
        .map(|row| {
            if row + 1 == rows {
                last_amt
            } else {
                common_amt
            }
        })
        .collect();
    let bigs: Vec<Option<i128>> = (0..rows)
        .map(|row| match row {
            row if row + 1 < big_rows => Some(BIG_VALUE),
            row if row + 1 == big_rows => Some(last_big),
            _ => None,
        })
        .collect();

    Ok(RecordBatch::try_new(
        schema(),
        vec![
            Arc::new(Int64Array::from(ids)),
            Arc::new(Decimal128Array::from(amts).with_precision_and_scale(15, 2)?),
            Arc::new(Decimal128Array::from(bigs).with_precision_and_scale(38, 10)?),
        ],
    )?)
}

fn ctx() -> SessionContext {
    let state = SessionStateBuilder::new()
        .with_default_features()
        .with_physical_optimizer_rule(Arc::new(CayenneStatsAggregateRewriter::new()))
        .build();
    SessionContext::new_with_state(state)
}

async fn plan(ctx: &SessionContext, sql: &str) -> TestResult<String> {
    let plan = ctx.sql(sql).await?.create_physical_plan().await?;
    Ok(displayable(plan.as_ref()).indent(true).to_string())
}

async fn scalar(ctx: &SessionContext, sql: &str) -> TestResult<ScalarValue> {
    let batches = ctx.sql(sql).await?.collect().await?;
    let batch = batches
        .iter()
        .find(|batch| batch.num_rows() > 0)
        .ok_or("query returned no rows")?;
    Ok(ScalarValue::try_from_array(batch.column(0), 0)?)
}

/// Assert `avg(column)` is folded from statistics, its scan twin is not, and
/// both equal `expected`.
async fn assert_served_avg_matches_scan(
    ctx: &SessionContext,
    column: &str,
    expected: ScalarValue,
) -> TestResult<()> {
    let served_sql = format!("SELECT avg({column}) FROM {TABLE}");
    let scan_sql = format!("SELECT avg({column}) FROM {TABLE} WHERE id + 0 >= 0");

    let served_plan = plan(ctx, &served_sql).await?;
    assert!(
        served_plan.contains("MaintainedAggregateExec"),
        "avg({column}) must be folded from statistics, or this test checks nothing. Plan:\n{served_plan}"
    );
    let scan_plan = plan(ctx, &scan_sql).await?;
    assert!(
        !scan_plan.contains("MaintainedAggregateExec"),
        "the filtered avg({column}) must be a real scan. Plan:\n{scan_plan}"
    );

    let served = scalar(ctx, &served_sql).await?;
    let scanned = scalar(ctx, &scan_sql).await?;
    assert_eq!(
        served, scanned,
        "avg({column}) folded from statistics must equal the scan"
    );
    assert_eq!(
        scanned, expected,
        "avg({column}) must be the exact truncated quotient"
    );
    Ok(())
}

test_with_backends!(test_stats_folded_decimal_avg_matches_scan_impl);

async fn test_stats_folded_decimal_avg_matches_scan_impl(fixture: TestFixture) -> TestResult<()> {
    let ctx = ctx();
    let catalog: Arc<dyn MetadataCatalog> =
        Arc::clone(&fixture.catalog) as Arc<dyn MetadataCatalog>;
    let options = CreateTableOptions {
        table_name: TABLE.to_string(),
        schema: schema(),
        primary_key: vec!["id".to_string()],
        on_conflict: None,
        base_path: fixture.data_store.base_path(TABLE),
        partition_column: None,
        // File-backed, so the scan reports the Vortex footer statistics.
        vortex_config: VortexConfig {
            inline_max_rows: 0,
            ..VortexConfig::default()
        },
    };
    let table = Arc::new(
        fixture
            .data_store
            .create(catalog, ctx.runtime_env(), options)
            .await?,
    );
    let inserted = common::insert_batch(table.as_ref(), batch()?).await?;
    assert_eq!(inserted, u64::try_from(CUSTOMER_ROWS)?);
    ctx.register_table(TABLE, table as Arc<dyn TableProvider>)?;

    // DECIMAL(15,2) -> AVG is DECIMAL(19,6). 674326849.74 / 150000 = 4495.5123316,
    // truncated to 4495.512331 (an f64 divide rounded it to 4495.512332).
    assert_served_avg_matches_scan(
        &ctx,
        "amt",
        ScalarValue::Decimal128(Some(4_495_512_331), 19, 6),
    )
    .await?;

    // DECIMAL(38,10) -> AVG is DECIMAL(42,14), a Decimal256. The exact quotient is
    // -6981763.24677857565443272..., truncated at 14 places; an f64 divide gave
    // -6981763.24677857574912.
    assert_served_avg_matches_scan(
        &ctx,
        "big",
        ScalarValue::Decimal256(Some(i256::from_i128(-698_176_324_677_857_565_443)), 42, 14),
    )
    .await?;

    Ok(())
}
