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

//! A filter conjunct every file a Cayenne scan lists proves TRUE for every row
//! leaves the scan, and the scan stops reading the columns only it needed.
//!
//! Every answer is compared with a `DataFusion` memory table of the same rows,
//! queried without the Cayenne rules, which shares none of the code under test.
//! Each plan is asserted too: an answer is only evidence for the removal when
//! the removal ran, and only evidence for a refusal when the conjunct stayed.

use std::sync::Arc;

use arrow::array::{Array, Int64Array, StringArray};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use arrow::util::pretty::pretty_format_batches;
use cayenne::CayenneTableProvider;
use cayenne::MetadataCatalog;
use cayenne::maintained_aggregate::{
    MaintainedAggregateExpr, MaintainedAggregateFunction, MaintainedAggregateSpec,
};
use cayenne::metadata::{CreateTableOptions, VortexConfig};
use cayenne::optimizer_rules::{CayenneMaintainedAggregateRewriter, CayenneStatsAggregateRewriter};
use cayenne::proven_conjuncts::with_proven_conjunct_removal;
use cayenne::provider::partition_key::PartitionKeyField;
use datafusion::datasource::{MemTable, TableProvider};
use datafusion::execution::session_state::SessionStateBuilder;
use datafusion::physical_plan::{ExecutionPlan, displayable};
use datafusion::prelude::{SessionConfig, SessionContext, col};

use crate::common;

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

const TABLE: &str = "accounts";
const REGIONS: [&str; 4] = ["r0", "r1", "r2", "r3"];

fn schema() -> Arc<Schema> {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("region", DataType::Utf8, true),
        Field::new("v", DataType::Int64, true),
    ]))
}

/// Rows `ids`, each in the region `region_of` gives. Every ninth `v` is NULL.
fn batch(ids: std::ops::Range<i64>, region_of: impl Fn(i64) -> Option<String>) -> RecordBatch {
    let ids: Vec<i64> = ids.collect();
    let regions: Vec<Option<String>> = ids.iter().map(|id| region_of(*id)).collect();
    let values: Vec<Option<i64>> = ids
        .iter()
        .map(|id| (id % 9 != 0).then_some(id % 1_000))
        .collect();
    RecordBatch::try_new(
        schema(),
        vec![
            Arc::new(Int64Array::from(ids)),
            Arc::new(StringArray::from(regions)),
            Arc::new(Int64Array::from(values)),
        ],
    )
    .expect("batch")
}

fn region(id: i64) -> String {
    let index = usize::try_from(id.rem_euclid(4)).expect("a remainder of 4 fits");
    REGIONS[index].to_string()
}

#[expect(
    clippy::unnecessary_wraps,
    reason = "the shape `batch` takes for a region that may be NULL"
)]
fn in_region(id: i64) -> Option<String> {
    Some(region(id))
}

fn region_or_null(id: i64) -> Option<String> {
    (id % 10 != 0).then(|| region(id))
}

fn key() -> Vec<PartitionKeyField> {
    vec![PartitionKeyField {
        name: "region".to_string(),
        expression: "region".to_string(),
        expr: col("region"),
    }]
}

/// A session with the default rules and, when `cayenne`, the rule under test
/// installed as the accelerator installs it, followed by the statistics fold.
fn session(cayenne: bool) -> SessionContext {
    let mut builder = SessionStateBuilder::new()
        .with_config(SessionConfig::new())
        .with_default_features();
    if cayenne {
        builder = with_proven_conjunct_removal(builder)
            .with_physical_optimizer_rule(Arc::new(CayenneStatsAggregateRewriter::new()));
    }
    SessionContext::new_with_state(builder.build())
}

async fn keyed_table(
    fixture: &common::TestFixture,
    ctx: &SessionContext,
) -> TestResult<Arc<CayenneTableProvider>> {
    create_table(fixture, ctx, key()).await
}

async fn create_table(
    fixture: &common::TestFixture,
    ctx: &SessionContext,
    key: Vec<PartitionKeyField>,
) -> TestResult<Arc<CayenneTableProvider>> {
    let catalog: Arc<dyn MetadataCatalog> = Arc::clone(&fixture.catalog) as _;
    Ok(Arc::new(
        fixture
            .data_store
            .create_with(
                catalog,
                ctx.runtime_env(),
                CreateTableOptions {
                    table_name: TABLE.to_string(),
                    schema: schema(),
                    primary_key: vec![],
                    on_conflict: None,
                    base_path: fixture.data_store.base_path(TABLE),
                    partition_column: None,
                    vortex_config: VortexConfig {
                        compaction_background_interval_ms: 0,
                        ..VortexConfig::default()
                    },
                },
                |builder| builder.with_partition_key(key),
            )
            .await?,
    ))
}

/// A table of files of 4,000 rows each, registered in `ctx`, and the oracle
/// session over the same rows.
async fn filed_table(
    fixture: &common::TestFixture,
    ctx: &SessionContext,
    region_of: impl Fn(i64) -> Option<String> + Copy,
) -> TestResult<(Arc<CayenneTableProvider>, Vec<RecordBatch>)> {
    let table = keyed_table(fixture, ctx).await?;
    let batches = vec![batch(0..4_000, region_of), batch(4_000..8_000, region_of)];
    for batch in &batches {
        common::insert_batch(&table, batch.clone()).await?;
    }
    ctx.register_table(TABLE, Arc::clone(&table) as Arc<dyn TableProvider>)?;
    Ok((table, batches))
}

fn oracle(schema: Arc<Schema>, batches: Vec<RecordBatch>) -> TestResult<SessionContext> {
    let oracle = session(false);
    oracle.register_table(TABLE, Arc::new(MemTable::try_new(schema, vec![batches])?))?;
    Ok(oracle)
}

async fn answer(ctx: &SessionContext, sql: &str) -> TestResult<String> {
    let batches = ctx.sql(sql).await?.collect().await?;
    Ok(pretty_format_batches(&batches)?.to_string())
}

/// The one `COUNT` value `sql` answers.
async fn count(ctx: &SessionContext, sql: &str) -> TestResult<i64> {
    let batches = ctx.sql(sql).await?.collect().await?;
    let [batch] = batches.as_slice() else {
        return Err(format!("{sql}: expected one batch, got {}", batches.len()).into());
    };
    let counts = batch
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .ok_or("the count is Int64")?;
    if counts.len() != 1 {
        return Err(format!("{sql}: expected one row, got {}", counts.len()).into());
    }
    Ok(counts.value(0))
}

async fn physical_plan(ctx: &SessionContext, sql: &str) -> TestResult<String> {
    let plan = ctx.sql(sql).await?.create_physical_plan().await?;
    Ok(displayable(plan.as_ref()).indent(true).to_string())
}

/// The plan's Vortex file scan lines.
fn file_scans(plan: &str) -> Vec<&str> {
    plan.lines()
        .filter(|line| line.contains("DataSourceExec: file_groups"))
        .collect()
}

/// Whether a file scan line reads `region` or filters on it.
fn reads_region(scan: &str) -> bool {
    scan.contains("region")
}

/// Whether the plan answers from statistics: the fold's one-row result stands
/// where the scan was.
fn folded(plan: &str) -> bool {
    file_scans(plan).is_empty() && plan.contains("MaintainedAggregateExec")
}

/// Filters every row of every file the listing keeps satisfies, on a table with
/// no NULL key: each is taken out of the scan. Planning drops the NULL from the
/// `IN` list of a filter (<https://github.com/apache/datafusion/pull/24258>).
const PROVEN: [&str; 8] = [
    "region = 'r1'",
    "region IN ('r1', NULL)",
    "region <> 'r1'",
    "region NOT IN ('r1')",
    "region IN ('r1', 'r3')",
    "region = 'r0' OR region = 'r2'",
    "region IN ('r0', 'r2') OR region NOT IN ('r0', 'r1', 'r2', 'r3')",
    "region IN ('r1', 'r2') AND region <> 'r2'",
];

/// Filters the listed statistics do not prove for every row of every listed
/// file: each stays in the scan.
const UNPROVEN: [&str; 4] = [
    "region IS NOT NULL",
    "region <> 'r1' OR v > 500",
    "(region IN ('r1', NULL)) IS NULL",
    "region >= 'r1' AND upper(region) = 'R2'",
];

/// Filters planning simplifies to a constant before any scan sees them:
/// `NOT IN` a list holding NULL is never TRUE. Their answers are compared only.
const SIMPLIFIED: [&str; 2] = ["region NOT IN ('r1', NULL)", "region NOT IN (NULL)"];

/// Query shapes over a filter `{f}` that read no `region`: a top-K, an
/// aggregate, and a sorted read.
fn shapes(filter: &str) -> [String; 3] {
    [
        format!("SELECT v + id AS n FROM {TABLE} WHERE {filter} ORDER BY n DESC LIMIT 3"),
        format!("SELECT COUNT(*) AS c, COUNT(v) AS cv, SUM(v) AS s FROM {TABLE} WHERE {filter}"),
        format!("SELECT id, v FROM {TABLE} WHERE {filter} ORDER BY id DESC LIMIT 7"),
    ]
}

/// Every filter answers as the memory table of the same rows does. A proven
/// filter leaves each file scan, which then reads no `region`; an unproven one
/// stays.
#[tokio::test]
async fn a_proven_filter_leaves_the_scan_and_its_column() -> TestResult {
    let fixture = common::TestFixture::new(common::BackendType::ObjectNative).await?;
    let ctx = session(true);
    let (_table, batches) = filed_table(&fixture, &ctx, in_region).await?;
    let oracle = oracle(schema(), batches)?;

    for filter in PROVEN.iter().chain(&UNPROVEN) {
        for sql in shapes(filter) {
            assert_eq!(
                answer(&ctx, &sql).await?,
                answer(&oracle, &sql).await?,
                "{sql}"
            );
            let plan = physical_plan(&ctx, &sql).await?;
            let scans = file_scans(&plan);
            let removed = PROVEN.contains(filter);
            // An aggregate with no filter left folds, and scans nothing.
            assert!(
                !scans.is_empty() || (removed && folded(&plan)),
                "{sql}\n{plan}"
            );
            for scan in scans {
                assert_eq!(!reads_region(scan), removed, "{sql}\n{plan}");
            }
        }
    }
    for filter in SIMPLIFIED {
        for sql in shapes(filter) {
            assert_eq!(
                answer(&ctx, &sql).await?,
                answer(&oracle, &sql).await?,
                "{sql}"
            );
        }
    }
    Ok(())
}

/// `region IN ('r1', NULL)`: TRUE on a row of `r1`, and NULL on every other.
fn in_r1_or_null(region: Option<&str>) -> Option<bool> {
    (region == Some("r1")).then_some(true)
}

fn and(left: Option<bool>, right: Option<bool>) -> Option<bool> {
    match (left, right) {
        (Some(false), _) | (_, Some(false)) => Some(false),
        (Some(true), Some(true)) => Some(true),
        _ => None,
    }
}

fn or(left: Option<bool>, right: Option<bool>) -> Option<bool> {
    and(left.map(|value| !value), right.map(|value| !value)).map(|value| !value)
}

/// A filter around `region IN ('r1', NULL)`, and its value for that list's value
/// and the value of `v > 500`.
type NullListFilter = (&'static str, fn(Option<bool>, Option<bool>) -> Option<bool>);

const NULL_LIST_FILTERS: [NullListFilter; 9] = [
    ("region IN ('r1', NULL)", |list, _| list),
    ("NOT (region IN ('r1', NULL))", |list, _| list.map(|is| !is)),
    ("region IN ('r1', NULL) AND v > 500", and),
    ("NOT (region IN ('r1', NULL) AND v > 500)", |list, v| {
        and(list, v).map(|is| !is)
    }),
    ("region IN ('r1', NULL) OR v > 500", or),
    ("NOT (region IN ('r1', NULL) OR v > 500)", |list, v| {
        or(list, v).map(|is| !is)
    }),
    ("(region IN ('r1', NULL)) IS NULL", |list, _| {
        Some(list.is_none())
    }),
    ("(region IN ('r1', NULL)) IS NOT TRUE", |list, _| {
        Some(list != Some(true))
    }),
    ("NOT ((region IN ('r1', NULL)) IS NOT TRUE)", |list, _| {
        Some(list == Some(true))
    }),
];

/// `region IN ('r1', NULL)` keeps the rows SQL keeps, alone and under `NOT`,
/// `AND`, `OR` and `IS`, whatever mix of regions a file holds. Alone, it leaves
/// the scan only when every file the scan lists holds nothing but `r1`.
///
/// The memory table is planned by the same `DataFusion` rules, so the expected ids
/// are computed from the rows by SQL's three-valued logic instead.
#[tokio::test]
async fn a_null_in_an_in_list_keeps_exactly_the_rows_it_matches() -> TestResult {
    type RegionOf = fn(i64) -> Option<String>;
    let r1: RegionOf = |_| Some("r1".to_string());
    let r1_or_null: RegionOf = |id| (id % 10 != 0).then(|| "r1".to_string());
    let r1_or_r2: RegionOf = |id| Some(if id % 10 == 0 { "r2" } else { "r1" }.to_string());
    let one_other_file: RegionOf = |id| Some(if id < 4_000 { "r1" } else { "r2" }.to_string());
    let one_mixed_file: RegionOf =
        |id| (id < 4_000 || id % 10 != 0).then(|| if id < 7_000 { "r1" } else { "r2" }.to_string());
    // Whether the bare filter leaves the scan; `None` where it depends on which
    // files the listing skips.
    let layouts: [(&str, Vec<PartitionKeyField>, RegionOf, Option<bool>); 8] = [
        ("every row r1", vec![], r1, Some(true)),
        ("r1 and NULL in each file", vec![], r1_or_null, Some(false)),
        ("r1 and r2 in each file", vec![], r1_or_r2, Some(false)),
        (
            "r1 in one file, r2 in the other",
            vec![],
            one_other_file,
            None,
        ),
        ("one mixed file", vec![], one_mixed_file, Some(false)),
        (
            "four regions and NULL in each file",
            vec![],
            region_or_null,
            Some(false),
        ),
        ("one region a file", key(), in_region, Some(true)),
        ("one region or NULL a file", key(), region_or_null, None),
    ];

    for (layout, key, region_of, leaves) in layouts {
        let fixture = common::TestFixture::new(common::BackendType::ObjectNative).await?;
        let ctx = session(true);
        let table = create_table(&fixture, &ctx, key).await?;
        for ids in [0..4_000, 4_000..8_000] {
            common::insert_batch(&table, batch(ids, region_of)).await?;
        }
        ctx.register_table(TABLE, table as Arc<dyn TableProvider>)?;

        for (filter, value) in NULL_LIST_FILTERS {
            let expected: Vec<i64> = (0..8_000)
                .filter(|id| {
                    let list = in_r1_or_null(region_of(*id).as_deref());
                    let v = (id % 9 != 0).then_some(id % 1_000 > 500);
                    value(list, v) == Some(true)
                })
                .collect();
            let sql = format!("SELECT id FROM {TABLE} WHERE {filter} ORDER BY id");
            let mut ids = Vec::with_capacity(expected.len());
            for batch in ctx.sql(&sql).await?.collect().await? {
                let column = batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .ok_or("id is Int64")?;
                assert_eq!(column.null_count(), 0, "{layout}: {sql}");
                ids.extend_from_slice(column.values());
            }
            assert_eq!(ids, expected, "{layout}: {sql}");
        }

        if let Some(leaves) = leaves {
            let sql = format!(
                "SELECT id FROM {TABLE} WHERE {} ORDER BY id",
                NULL_LIST_FILTERS[0].0
            );
            let plan = physical_plan(&ctx, &sql).await?;
            let scans = file_scans(&plan);
            assert!(!scans.is_empty(), "{layout}: {sql}\n{plan}");
            for scan in scans {
                assert_eq!(!reads_region(scan), leaves, "{layout}: {sql}\n{plan}");
            }
        }
    }
    Ok(())
}

/// A conjunct the statistics cannot prove stays beside a proven one, and keeps
/// its own columns in the scan.
#[tokio::test]
async fn an_unproven_conjunct_stays_beside_a_proven_one() -> TestResult {
    let fixture = common::TestFixture::new(common::BackendType::ObjectNative).await?;
    let ctx = session(true);
    let (_table, batches) = filed_table(&fixture, &ctx, in_region).await?;
    let oracle = oracle(schema(), batches)?;

    let filter = "region = 'r1' AND v > 500";
    for sql in shapes(filter) {
        assert_eq!(
            answer(&ctx, &sql).await?,
            answer(&oracle, &sql).await?,
            "{sql}"
        );
        let plan = physical_plan(&ctx, &sql).await?;
        let scans = file_scans(&plan);
        assert!(!scans.is_empty(), "{sql}\n{plan}");
        for scan in scans {
            assert!(!reads_region(scan), "{sql}\n{plan}");
            assert!(
                scan.contains("v@") && scan.contains("> 500"),
                "{sql}\n{plan}"
            );
        }
    }
    Ok(())
}

/// A whole-table aggregate whose only filter is proven has no filter left in
/// its scan, so it is answered from the listed files' exact statistics.
#[tokio::test]
async fn a_proven_filter_lets_an_aggregate_fold() -> TestResult {
    let fixture = common::TestFixture::new(common::BackendType::ObjectNative).await?;
    let ctx = session(true);
    let (_table, batches) = filed_table(&fixture, &ctx, in_region).await?;
    let oracle = oracle(schema(), batches)?;

    for filter in ["region = 'r1'", "region IN ('r0', 'r2')"] {
        let sql = format!(
            "SELECT COUNT(*) AS c, COUNT(v) AS cv, SUM(v) AS s, MIN(v) AS lo, MAX(v) AS hi FROM {TABLE} WHERE {filter}"
        );
        assert_eq!(
            answer(&ctx, &sql).await?,
            answer(&oracle, &sql).await?,
            "{sql}"
        );
        let plan = physical_plan(&ctx, &sql).await?;
        assert!(folded(&plan), "{sql}\n{plan}");
    }
    Ok(())
}

/// A file whose key is NULL is never proven, since the filter is NULL on its
/// rows. `IS NULL` reads only that file and stays.
#[tokio::test]
async fn a_listed_file_with_a_null_key_keeps_the_filter() -> TestResult {
    let fixture = common::TestFixture::new(common::BackendType::ObjectNative).await?;
    let ctx = session(true);
    let (_table, batches) = filed_table(&fixture, &ctx, region_or_null).await?;
    let oracle = oracle(schema(), batches)?;

    for filter in PROVEN
        .iter()
        .chain(&UNPROVEN)
        .chain(&["region IS NULL", "region IS NULL OR region = 'r1'"])
    {
        for sql in shapes(filter) {
            assert_eq!(
                answer(&ctx, &sql).await?,
                answer(&oracle, &sql).await?,
                "{sql}"
            );
        }
    }
    for filter in ["region IS NULL", "region IS NULL OR region = 'r1'"] {
        for sql in shapes(filter) {
            let plan = physical_plan(&ctx, &sql).await?;
            let scans = file_scans(&plan);
            assert!(!scans.is_empty(), "{sql}\n{plan}");
            for scan in scans {
                assert!(reads_region(scan), "{sql}\n{plan}");
            }
        }
    }
    Ok(())
}

/// Rows small enough to stay inline are read from memory, beside the files.
/// Their branch keeps the filter, since they list no statistics; the file
/// branch drops it.
#[tokio::test]
async fn inline_rows_keep_the_filter_the_files_drop() -> TestResult {
    let fixture = common::TestFixture::new(common::BackendType::ObjectNative).await?;
    let ctx = session(true);
    let (table, mut batches) = filed_table(&fixture, &ctx, in_region).await?;
    // 40 rows, under the inline limit of 1,024: ten in each region.
    let inline = batch(8_000..8_040, in_region);
    common::insert_batch(&table, inline.clone()).await?;
    batches.push(inline);
    let oracle = oracle(schema(), batches)?;

    for filter in PROVEN {
        for sql in shapes(filter) {
            assert_eq!(
                answer(&ctx, &sql).await?,
                answer(&oracle, &sql).await?,
                "{sql}"
            );
            let plan = physical_plan(&ctx, &sql).await?;
            let scans = file_scans(&plan);
            assert!(!scans.is_empty(), "{sql}\n{plan}");
            for scan in &scans {
                assert!(!reads_region(scan), "{sql}\n{plan}");
            }
            assert!(
                plan.lines()
                    .any(|line| line.trim_start().starts_with("FilterExec:")
                        && line.contains("region@")),
                "the inline branch filters on `region`\n{sql}\n{plan}"
            );
        }
    }
    Ok(())
}

/// A filter the Vortex scan cannot evaluate stays in a `FilterExec` above it,
/// with the columns it reads, and a limit over it counts only the rows it
/// keeps.
#[tokio::test]
async fn a_residual_filter_and_a_limit_above_it_answer_as_a_scan_does() -> TestResult {
    let fixture = common::TestFixture::new(common::BackendType::ObjectNative).await?;
    let ctx = session(true);
    let (_table, batches) = filed_table(&fixture, &ctx, in_region).await?;
    let oracle = oracle(schema(), batches)?;

    for (filter, rows) in [
        ("region = 'r1' AND md5(region) = md5('r1')", 10),
        ("region = 'r1' AND md5(region) <> md5('r1')", 0),
        ("region = 'r1' AND md5(CAST(id AS VARCHAR)) < '8'", 10),
    ] {
        let limited = format!(
            "SELECT COUNT(*) AS c FROM (SELECT id FROM {TABLE} WHERE {filter} LIMIT 10) AS limited"
        );
        assert_eq!(count(&ctx, &limited).await?, rows, "{limited}");
        for sql in shapes(filter) {
            assert_eq!(
                answer(&ctx, &sql).await?,
                answer(&oracle, &sql).await?,
                "{sql}"
            );
            let plan = physical_plan(&ctx, &sql).await?;
            assert!(
                plan.contains("FilterExec") && plan.contains("md5"),
                "{sql}\n{plan}"
            );
        }
    }
    Ok(())
}

/// Sorting by the key a proven equality fixes: the rows come back in the order
/// asked for, by `id` within the one region.
#[tokio::test]
async fn order_by_the_key_under_a_proven_equality() -> TestResult {
    let fixture = common::TestFixture::new(common::BackendType::ObjectNative).await?;
    let ctx = session(true);
    let (_table, batches) = filed_table(&fixture, &ctx, in_region).await?;
    let oracle = oracle(schema(), batches)?;

    for sql in [
        format!(
            "SELECT region, id, v FROM {TABLE} WHERE region = 'r3' ORDER BY region, id LIMIT 5"
        ),
        format!(
            "SELECT region, id, v FROM {TABLE} WHERE region = 'r3' ORDER BY region DESC, id DESC LIMIT 5"
        ),
        format!(
            "SELECT id, v FROM {TABLE} WHERE region = 'r3' ORDER BY region, v DESC, id LIMIT 5"
        ),
        format!(
            "SELECT region, id FROM {TABLE} WHERE region IN ('r1', 'r3') ORDER BY region DESC, id LIMIT 5"
        ),
    ] {
        assert_eq!(
            answer(&ctx, &sql).await?,
            answer(&oracle, &sql).await?,
            "{sql}"
        );
        let plan = physical_plan(&ctx, &sql).await?;
        assert!(plan.contains("TopK(fetch=5)"), "{sql}\n{plan}");
        assert!(plan.contains("id@"), "{sql}\n{plan}");
    }
    Ok(())
}

/// Rows deleted from a partition stay deleted when its filter leaves the scan.
#[tokio::test]
async fn a_partition_with_deleted_rows_answers_without_them() -> TestResult {
    let fixture = common::TestFixture::new(common::BackendType::ObjectNative).await?;
    let ctx = session(true);
    let (_table, batches) = filed_table(&fixture, &ctx, in_region).await?;
    ctx.sql(&format!(
        "DELETE FROM {TABLE} WHERE region = 'r1' AND id % 3 = 0"
    ))
    .await?
    .collect()
    .await?;
    let left: Vec<RecordBatch> = batches
        .iter()
        .map(|batch| {
            let ids = batch
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("id is Int64");
            let keep: arrow::array::BooleanArray = ids
                .iter()
                .map(|id| {
                    let id = id.expect("id is not null");
                    Some(!(id.rem_euclid(4) == 1 && id % 3 == 0))
                })
                .collect();
            arrow::compute::filter_record_batch(batch, &keep).expect("filter")
        })
        .collect();
    let oracle = oracle(schema(), left)?;

    for filter in ["region = 'r1'", "region IN ('r1', 'r3')", "region = 'r3'"] {
        for sql in shapes(filter) {
            assert_eq!(
                answer(&ctx, &sql).await?,
                answer(&oracle, &sql).await?,
                "{sql}"
            );
            // A file with deleted rows lists inexact counts, which prove
            // nothing, so only the partition without deletes drops its filter.
            if filter == "region = 'r3'" {
                let plan = physical_plan(&ctx, &sql).await?;
                let scans = file_scans(&plan);
                assert!(!scans.is_empty(), "{sql}\n{plan}");
                for scan in scans {
                    assert!(!reads_region(scan), "{sql}\n{plan}");
                }
            }
        }
    }
    Ok(())
}

/// A column added after files were written is missing from those files, which
/// list no statistics for it: a filter on it stays, and a proven key filter
/// beside it still leaves.
#[tokio::test]
async fn a_filter_on_an_added_column_stays() -> TestResult {
    let fixture = common::TestFixture::new(common::BackendType::ObjectNative).await?;
    let ctx = session(true);
    let (table, batches) = filed_table(&fixture, &ctx, in_region).await?;

    let widened = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("region", DataType::Utf8, true),
        Field::new("v", DataType::Int64, true),
        Field::new("w", DataType::Int64, true),
    ]));
    let evolution_ctx = arrow_tools::schema_evolution::EvolutionContext {
        constraint_columns: &[],
    };
    let plan = match arrow_tools::schema_evolution::classify(&schema(), &widened, &evolution_ctx) {
        arrow_tools::schema_evolution::SchemaEvolution::Widening(plan) => plan,
        other => panic!("expected a widening classification, got {other:?}"),
    };
    table.evolve_schema_live(&plan).await?;

    let widen = |batch: &RecordBatch, w: Option<Vec<Option<i64>>>| -> RecordBatch {
        let rows = batch.num_rows();
        let mut columns = batch.columns().to_vec();
        columns.push(Arc::new(Int64Array::from(
            w.unwrap_or_else(|| vec![None; rows]),
        )));
        RecordBatch::try_new(Arc::clone(&widened), columns).expect("widened batch")
    };
    let mut rows: Vec<RecordBatch> = batches.iter().map(|batch| widen(batch, None)).collect();
    let newer = widen(
        &batch(8_000..12_000, in_region),
        Some((8_000..12_000).map(|id| Some(id % 7)).collect()),
    );
    common::insert_batch(&table, newer.clone()).await?;
    rows.push(newer);
    let oracle = oracle(Arc::clone(&widened), rows)?;

    for filter in [
        "w IS NULL",
        "w IS NOT NULL",
        "w > 3",
        "region = 'r1' AND w IS NULL",
        "region = 'r1' AND w > 3",
        "region = 'r1' AND (w IS NULL OR w < 100)",
    ] {
        let sql = format!(
            "SELECT COUNT(*) AS c, COUNT(w) AS cw, SUM(w) AS s, MIN(id) AS lo, MAX(id) AS hi FROM {TABLE} WHERE {filter}"
        );
        assert_eq!(
            answer(&ctx, &sql).await?,
            answer(&oracle, &sql).await?,
            "{sql}"
        );
        let plan = physical_plan(&ctx, &sql).await?;
        let scans = file_scans(&plan);
        assert!(!scans.is_empty(), "{sql}\n{plan}");
        for scan in scans {
            assert!(
                scan.contains("w@"),
                "the filter on `w` stays\n{sql}\n{plan}"
            );
        }
    }
    Ok(())
}

/// A plan built before an append reads the files it listed, so the conjunct it
/// dropped holds for every row it reads, and a plan built after sees the new
/// rows.
#[tokio::test]
async fn a_plan_answers_for_the_files_it_listed() -> TestResult {
    let fixture = common::TestFixture::new(common::BackendType::ObjectNative).await?;
    let ctx = session(true);
    let table = keyed_table(&fixture, &ctx).await?;
    let first = batch(0..4_000, in_region);
    common::insert_batch(&table, first.clone()).await?;
    ctx.register_table(TABLE, Arc::clone(&table) as Arc<dyn TableProvider>)?;

    let sql = format!("SELECT id, v FROM {TABLE} WHERE region IN ('r1', 'r3') ORDER BY id");
    let early = ctx.sql(&sql).await?.create_physical_plan().await?;
    let shown = displayable(early.as_ref()).indent(true).to_string();
    let scans = file_scans(&shown);
    assert!(!scans.is_empty(), "{sql}\n{shown}");
    for scan in scans {
        assert!(!reads_region(scan), "{sql}\n{shown}");
    }

    let second = batch(4_000..8_000, in_region);
    common::insert_batch(&table, second.clone()).await?;

    let run = |plan: Arc<dyn ExecutionPlan>| {
        let task = ctx.task_ctx();
        async move {
            let batches = datafusion::physical_plan::collect(plan, task).await?;
            Ok::<_, Box<dyn std::error::Error>>(pretty_format_batches(&batches)?.to_string())
        }
    };
    let before = oracle(schema(), vec![first.clone()])?;
    assert_eq!(run(early).await?, answer(&before, &sql).await?, "{sql}");

    let after = oracle(schema(), vec![first, second])?;
    assert_eq!(
        answer(&ctx, &sql).await?,
        answer(&after, &sql).await?,
        "{sql}"
    );
    Ok(())
}

/// A maintained aggregate over the whole table answers only a scan of every
/// live row. A scan that lists the files of one partition and drops the proven
/// filter still reads only that partition, so the view must not answer it.
#[tokio::test]
async fn a_whole_table_maintained_aggregate_does_not_answer_a_listed_partition() -> TestResult {
    let fixture = common::TestFixture::new(common::BackendType::ObjectNative).await?;
    let ctx = session(true);
    let (table, batches) = filed_table(&fixture, &ctx, in_region).await?;
    drop(table);
    ctx.deregister_table(TABLE)?;

    let whole_table = MaintainedAggregateSpec {
        group_by: vec!["region".to_string()],
        aggregates: vec![
            MaintainedAggregateExpr {
                function: MaintainedAggregateFunction::Sum,
                column: Some("v".to_string()),
            },
            MaintainedAggregateExpr {
                function: MaintainedAggregateFunction::Count,
                column: None,
            },
        ],
        filter: None,
    };
    let catalog: Arc<dyn MetadataCatalog> = Arc::clone(&fixture.catalog) as _;
    let reopened = fixture
        .data_store
        .open_with(catalog, ctx.runtime_env(), TABLE, |builder| {
            builder
                .with_partition_key(key())
                .with_maintained_aggregates(vec![whole_table])
        })
        .await?;
    let maintained = maintained_session();
    maintained.register_table(TABLE, Arc::new(reopened) as Arc<dyn TableProvider>)?;
    let oracle = oracle(schema(), batches)?;

    // The view answers the unfiltered query, so it is fresh and the rewrite runs.
    let whole = format!(
        "SELECT region, SUM(v) AS s, COUNT(*) AS c FROM {TABLE} GROUP BY region ORDER BY region"
    );
    let plan = physical_plan(&maintained, &whole).await?;
    assert!(plan.contains("MaintainedAggregateExec"), "{whole}\n{plan}");
    assert_eq!(
        answer(&maintained, &whole).await?,
        answer(&oracle, &whole).await?,
        "{whole}"
    );

    for filter in PROVEN {
        let sql = format!(
            "SELECT region, SUM(v) AS s, COUNT(*) AS c FROM {TABLE} WHERE {filter} GROUP BY region ORDER BY region"
        );
        assert_eq!(
            answer(&maintained, &sql).await?,
            answer(&oracle, &sql).await?,
            "{sql}\n{}",
            physical_plan(&maintained, &sql).await?
        );
    }
    Ok(())
}

/// The session of [`session`] with the maintained-aggregate rewrite after the
/// rule under test, as the accelerator orders them.
fn maintained_session() -> SessionContext {
    let builder = SessionStateBuilder::new()
        .with_config(SessionConfig::new())
        .with_default_features();
    let builder = with_proven_conjunct_removal(builder)
        .with_physical_optimizer_rule(Arc::new(CayenneMaintainedAggregateRewriter::new()));
    SessionContext::new_with_state(builder.build())
}
