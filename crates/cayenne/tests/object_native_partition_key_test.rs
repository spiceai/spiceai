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

//! A table in the object-native location partitioned by a key: every data file
//! holds the rows of one key and its manifest entry records that key, through
//! appends, compaction and reopening, and a query fixing the key reads only that
//! key's files and returns exactly the rows it selects.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use arrow::array::{Array, Int64Array, StringArray};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use cayenne::MetadataCatalog;
use cayenne::metadata::{CreateTableOptions, VortexConfig};
use cayenne::provider::partition_key::PartitionKeyField;
use datafusion::datasource::TableProvider;
use datafusion::logical_expr::dml::InsertOp;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::prelude::{SessionContext, col, lit};

use crate::common;

type TestResult = Result<(), Box<dyn std::error::Error>>;

const TABLE: &str = "events";

fn schema() -> Arc<Schema> {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("tenant", DataType::Utf8, true),
    ]))
}

/// The tenant of row `id`: one of three, or NULL for every seventh row.
fn tenant_of(id: i64) -> Option<String> {
    (id % 7 != 0).then(|| format!("t{}", id % 3))
}

fn batch(ids: std::ops::Range<i64>) -> RecordBatch {
    let ids: Vec<i64> = ids.collect();
    let tenants: Vec<Option<String>> = ids.iter().map(|id| tenant_of(*id)).collect();
    RecordBatch::try_new(
        schema(),
        vec![
            Arc::new(Int64Array::from(ids)),
            Arc::new(StringArray::from(tenants)),
        ],
    )
    .expect("batch")
}

/// Keyed by tenant and by `id % 4`.
fn key() -> Vec<PartitionKeyField> {
    vec![
        PartitionKeyField {
            name: "tenant".to_string(),
            expression: "tenant".to_string(),
            expr: col("tenant"),
        },
        PartitionKeyField {
            name: "slot".to_string(),
            expression: "id % 4".to_string(),
            expr: col("id") % lit(4_i64),
        },
    ]
}

/// Small files and a low trigger and pick, so a key's handful of appended files
/// compacts. A table without a primary key merges small files that hold less than
/// a small file's worth of data once a key has a full pick of them.
fn config() -> VortexConfig {
    VortexConfig {
        target_vortex_file_size_mb: 1,
        compaction_trigger_files: 4,
        compaction_max_levels: 3,
        compaction_max_files_per_pick: 4,
        compaction_background_interval_ms: 0,
        ..VortexConfig::default()
    }
}

/// The key each file of the table's current snapshot records.
async fn file_tags(
    fixture: &common::TestFixture,
) -> Result<Vec<Option<Vec<String>>>, Box<dyn std::error::Error>> {
    let table = fixture.catalog.get_table(TABLE).await?;
    Ok(fixture
        .catalog
        .get_snapshot_files(&table.table_id, &table.current_snapshot_id)
        .await?
        .into_iter()
        .map(|file| file.partition_values)
        .collect())
}

fn planned_files(plan: &dyn ExecutionPlan) -> usize {
    use datafusion::datasource::physical_plan::FileScanConfig;
    use datafusion::datasource::source::DataSourceExec;
    if let Some(config) = plan
        .downcast_ref::<DataSourceExec>()
        .and_then(|scan| scan.data_source().downcast_ref::<FileScanConfig>())
    {
        return config
            .file_groups
            .iter()
            .map(datafusion_datasource::file_groups::FileGroup::len)
            .sum();
    }
    plan.children()
        .iter()
        .map(|child| planned_files(child.as_ref()))
        .sum()
}

/// The ids `WHERE {filter}` returns, sorted, and the files its plan opens.
async fn ids_and_files_where(
    ctx: &SessionContext,
    filter: &str,
) -> Result<(Vec<i64>, usize), Box<dyn std::error::Error>> {
    ids_and_files_where_in(ctx, TABLE, filter).await
}

/// [`ids_and_files_where`] on `table`.
async fn ids_and_files_where_in(
    ctx: &SessionContext,
    table: &str,
    filter: &str,
) -> Result<(Vec<i64>, usize), Box<dyn std::error::Error>> {
    let frame = ctx
        .sql(&format!("SELECT id FROM {table} WHERE {filter}"))
        .await?;
    let files = planned_files(frame.clone().create_physical_plan().await?.as_ref());
    let mut ids = Vec::new();
    for batch in frame.collect().await? {
        let column = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("id is Int64");
        ids.extend(column.iter().map(|id| id.expect("id is not null")));
    }
    ids.sort_unstable();
    Ok((ids, files))
}

/// The tag tuple every row with `id` gets, as the files record it.
fn expected_tags(id: i64) -> Vec<String> {
    use datafusion::scalar::ScalarValue;
    use runtime_table_partition::creator::filename::encode_key;
    vec![
        encode_key(&ScalarValue::Utf8(tenant_of(id))).expect("tenant tag"),
        encode_key(&ScalarValue::Int64(Some(id % 4))).expect("slot tag"),
    ]
}

#[tokio::test]
async fn a_keyed_table_keeps_one_key_per_file_through_compaction() -> TestResult {
    const APPEND: i64 = 1_500;
    const APPENDS: i64 = 8;
    const DRAIN: std::time::Duration = std::time::Duration::from_mins(2);
    let fixture = common::TestFixture::new(common::BackendType::ObjectNative).await?;
    let catalog: Arc<dyn MetadataCatalog> = Arc::clone(&fixture.catalog) as _;
    let ctx = SessionContext::new();
    let table = Arc::new(
        fixture
            .data_store
            .create_with(
                Arc::clone(&catalog),
                ctx.runtime_env(),
                CreateTableOptions {
                    table_name: TABLE.to_string(),
                    schema: schema(),
                    primary_key: vec![],
                    on_conflict: None,
                    base_path: fixture.data_store.base_path(TABLE),
                    partition_column: None,
                    vortex_config: config(),
                },
                |builder| builder.with_partition_key(key()),
            )
            .await?,
    );
    ctx.register_table(TABLE, Arc::clone(&table) as Arc<dyn TableProvider>)?;

    // Appends over the inline threshold, each splitting into every key. The first
    // writes exactly one file per key.
    let keys: BTreeSet<Vec<String>> = (0..APPEND).map(expected_tags).collect();
    common::insert_batch(&table, batch(0..APPEND)).await?;
    let first = file_tags(&fixture).await?;
    let first_keys: BTreeMap<Vec<String>, usize> =
        first.iter().fold(BTreeMap::new(), |mut counts, tags| {
            *counts
                .entry(tags.clone().expect("every appended file records its key"))
                .or_default() += 1;
            counts
        });
    assert_eq!(
        (
            first_keys.keys().cloned().collect::<BTreeSet<_>>(),
            first.len()
        ),
        (keys.clone(), keys.len()),
        "one file per key, recording the key its rows have: {first_keys:?}"
    );
    for append in 1..APPENDS {
        common::insert_batch(&table, batch(append * APPEND..(append + 1) * APPEND)).await?;
    }
    let loaded = 0..APPEND * APPENDS;
    let written = keys.len() * usize::try_from(APPENDS).expect("small");

    // A write schedules compaction itself, so settle it before reading the files
    // the queries below plan over: no pass in flight, and none left to run.
    let mut settled = false;
    for _ in 0..32 {
        tokio::time::timeout(DRAIN, table.drain_in_flight_maintenance()).await??;
        if !table.compact_current_snapshot_small_files().await? {
            settled = true;
            break;
        }
    }
    assert!(settled, "compaction settles");
    tokio::time::timeout(DRAIN, table.drain_in_flight_maintenance()).await??;
    let after = file_tags(&fixture).await?;
    assert!(
        after.len() < written,
        "the {written} appended files compacted, to {}",
        after.len()
    );
    assert_eq!(
        after
            .iter()
            .map(|tags| tags.clone().expect("every compacted file records its key"))
            .collect::<BTreeSet<_>>(),
        keys,
        "compaction merged files of one key, keeping it"
    );

    // Expected rows come from the generated ids, never from the table.
    let expect = |keep: &dyn Fn(i64) -> bool| -> Vec<i64> {
        loaded.clone().filter(|id| keep(*id)).collect()
    };
    let files_of = |keep: &dyn Fn(&Vec<String>) -> bool| {
        after.iter().flatten().filter(|tags| keep(tags)).count()
    };
    let t1 = expected_tags(1)[0].clone();
    let null_tenant = expected_tags(7)[0].clone();
    let slot2 = expected_tags(2)[1].clone();
    for (filter, expected, files, why) in [
        ("true", expect(&|_| true), after.len(), "every file"),
        (
            "tenant = 't1'",
            expect(&|id| tenant_of(id).as_deref() == Some("t1")),
            files_of(&|tags| tags[0] == t1),
            "one tenant's files",
        ),
        (
            "tenant = 't1' AND id % 4 = 2",
            expect(&|id| tenant_of(id).as_deref() == Some("t1") && id % 4 == 2),
            files_of(&|tags| tags[0] == t1 && tags[1] == slot2),
            "one key's files",
        ),
        (
            "tenant IS NULL",
            expect(&|id| tenant_of(id).is_none()),
            files_of(&|tags| tags[0] == null_tenant),
            "IS NULL fixes no key; footer statistics skip the files without NULLs",
        ),
        (
            "tenant = 't9'",
            Vec::new(),
            0,
            "a tenant with no rows reads no file",
        ),
    ] {
        assert_eq!(
            ids_and_files_where(&ctx, filter).await?,
            (expected, files),
            "{why} (WHERE {filter})"
        );
    }
    drop(table);

    // A reopen with the same key serves every row; without it the table refuses.
    let reopened = fixture
        .data_store
        .open_with(Arc::clone(&catalog), ctx.runtime_env(), TABLE, |builder| {
            builder.with_partition_key(key())
        })
        .await?;
    let ctx = SessionContext::new();
    ctx.register_table(TABLE, Arc::new(reopened) as Arc<dyn TableProvider>)?;
    assert_eq!(
        ids_and_files_where(&ctx, "true").await?,
        (expect(&|_| true), after.len())
    );
    let refused = fixture
        .data_store
        .open(Arc::clone(&catalog), ctx.runtime_env(), TABLE)
        .await
        .expect_err("a reopen without the key is refused");
    assert!(
        refused.to_string().contains(
            r#"its files are partitioned by ["tenant", {"slot": "id % 4"}], but it is configured to partition by []"#
        ),
        "{refused}"
    );
    Ok(())
}

/// The SQLite metastore keeps a partitioned table in a child table per key, and
/// has no record for a key its files carry: such a table is refused there.
#[tokio::test]
async fn the_sqlite_metastore_refuses_a_keyed_table() -> TestResult {
    let fixture = common::TestFixture::new(common::BackendType::Sqlite).await?;
    let catalog: Arc<dyn MetadataCatalog> = Arc::clone(&fixture.catalog) as _;
    let ctx = SessionContext::new();
    let error = fixture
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
                vortex_config: config(),
            },
            |builder| builder.with_partition_key(key()),
        )
        .await
        .expect_err("SQLite refuses a keyed table");
    assert!(
        error
            .to_string()
            .contains("has a partition spec, which only the object-native metastore keeps"),
        "{error}"
    );
    Ok(())
}

const MIXED: &str = "mixed";

/// 2026-11-01T00:00:00Z, the first hour of [`mixed_batch`]'s times.
const MIXED_BASE_MICROS: i64 = 1_793_491_200_000_000;

fn mixed_schema() -> Arc<Schema> {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("f", DataType::Float64, true),
        Field::new("tenant", DataType::Utf8, true),
        Field::new(
            "ts",
            DataType::Timestamp(arrow::datatypes::TimeUnit::Microsecond, Some("UTC".into())),
            true,
        ),
    ]))
}

/// Rows whose float holds both zeros, NaN, infinity and NULL, whose tenant
/// differs from another only by case or is NULL, and whose time crosses hours or
/// is NULL: the values on which SQL equality and the key's text can disagree.
fn mixed_batch(ids: std::ops::Range<i64>) -> RecordBatch {
    const FLOATS: [Option<f64>; 8] = [
        Some(-0.0),
        Some(0.0),
        Some(1.5),
        Some(-1.5),
        Some(f64::NAN),
        Some(f64::INFINITY),
        None,
        Some(2.0),
    ];
    const TENANTS: [Option<&str>; 5] = [Some("t0"), Some("t1"), Some("t2"), None, Some("T1")];
    const BASE_MICROS: i64 = MIXED_BASE_MICROS;
    let ids: Vec<i64> = ids.collect();
    let index =
        |id: i64, modulus: i64| usize::try_from(id.rem_euclid(modulus)).expect("small index");
    let floats: Vec<Option<f64>> = ids.iter().map(|id| FLOATS[index(id * 7, 8)]).collect();
    let tenants: Vec<Option<&str>> = ids.iter().map(|id| TENANTS[index(id * 3, 5)]).collect();
    let times: Vec<Option<i64>> = ids
        .iter()
        .map(|id| (id % 11 != 0).then(|| BASE_MICROS + (id * 37 % (4 * 3600)) * 1_000_000))
        .collect();
    RecordBatch::try_new(
        mixed_schema(),
        vec![
            Arc::new(Int64Array::from(ids)),
            Arc::new(arrow::array::Float64Array::from(floats)),
            Arc::new(StringArray::from(tenants)),
            Arc::new(arrow::array::TimestampMicrosecondArray::from(times).with_timezone("UTC")),
        ],
    )
    .expect("mixed batch")
}

/// Keyed by the float's text, the tenant, and the hour.
fn mixed_key() -> Vec<PartitionKeyField> {
    vec![
        PartitionKeyField {
            name: "f_text".to_string(),
            expression: "CAST(f AS VARCHAR)".to_string(),
            expr: datafusion::prelude::cast(col("f"), DataType::Utf8),
        },
        PartitionKeyField {
            name: "tenant".to_string(),
            expression: "tenant".to_string(),
            expr: col("tenant"),
        },
        PartitionKeyField {
            name: "hour".to_string(),
            expression: "date_trunc('hour', ts)".to_string(),
            expr: datafusion::functions::expr_fn::date_trunc(lit("hour"), col("ts")),
        },
    ]
}

/// A keyed table answers every filter as an unkeyed copy of its rows does: a
/// file the key skips never holds a row the filter selects. The copy is a
/// `DataFusion` memory table, which shares none of the key's pruning.
#[tokio::test]
async fn a_keyed_table_answers_every_filter_as_an_unkeyed_copy_does() -> TestResult {
    let fixture = common::TestFixture::new(common::BackendType::ObjectNative).await?;
    let catalog: Arc<dyn MetadataCatalog> = Arc::clone(&fixture.catalog) as _;
    let ctx = SessionContext::new();
    let table = Arc::new(
        fixture
            .data_store
            .create_with(
                Arc::clone(&catalog),
                ctx.runtime_env(),
                CreateTableOptions {
                    table_name: MIXED.to_string(),
                    schema: mixed_schema(),
                    primary_key: vec![],
                    on_conflict: None,
                    base_path: fixture.data_store.base_path(MIXED),
                    partition_column: None,
                    vortex_config: config(),
                },
                |builder| builder.with_partition_key(mixed_key()),
            )
            .await?,
    );
    // The third append is late: its rows are in the first hour, which earlier
    // appends already wrote files for.
    let batches = vec![
        mixed_batch(0..1_200),
        mixed_batch(1_200..2_400),
        late_batch(2_400..3_600),
    ];
    for batch in &batches {
        common::insert_batch(&table, batch.clone()).await?;
    }
    ctx.register_table(MIXED, Arc::clone(&table) as Arc<dyn TableProvider>)?;
    ctx.register_table(
        "oracle",
        Arc::new(datafusion::datasource::MemTable::try_new(
            mixed_schema(),
            vec![batches],
        )?),
    )?;

    let ids_where = |table: &'static str, filter: &'static str| {
        let ctx = ctx.clone();
        async move {
            let mut ids = Vec::new();
            for batch in ctx
                .sql(&format!("SELECT id FROM {table} WHERE {filter}"))
                .await?
                .collect()
                .await?
            {
                let column = batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .expect("id is Int64");
                ids.extend(column.iter().map(|id| id.expect("id is not null")));
            }
            ids.sort_unstable();
            Ok::<_, Box<dyn std::error::Error>>(ids)
        }
    };
    let mut selected = 0;
    for filter in [
        "true",
        "f = 0.0",
        "f = -0.0",
        "f = 0",
        "f IN (0.0, 1.5)",
        "f = 0.0 OR f = 2.0",
        "f = CAST('NaN' AS DOUBLE)",
        "f = CAST('inf' AS DOUBLE)",
        "f = 1.5",
        "f IS NULL",
        "CAST(f AS VARCHAR) = '0'",
        "CAST(f AS VARCHAR) = '-0'",
        "CAST(f AS VARCHAR) IN ('0', '-0', 'NaN')",
        "tenant = 't1'",
        "tenant = 'T1'",
        "tenant IN ('t1', 't2')",
        "tenant = 't1' OR tenant = 't2'",
        "tenant = 't1' OR f = 1.5",
        "tenant <> 't1'",
        "NOT (tenant = 't1')",
        "tenant IS NULL",
        "tenant = CAST(NULL AS VARCHAR)",
        "tenant = 't1' AND f = 1.5",
        "tenant = 't1' AND f = 0.0",
        "ts = TIMESTAMP '2026-11-01 00:00:37'",
        "ts IN (TIMESTAMP '2026-11-01 00:00:37', TIMESTAMP '2026-11-01 01:01:51')",
        "date_trunc('hour', ts) = TIMESTAMP '2026-11-01 01:00:00'",
        "ts >= TIMESTAMP '2026-11-01 01:00:00' AND ts < TIMESTAMP '2026-11-01 02:00:00'",
        "ts IS NULL",
        "tenant = 't2' AND date_trunc('hour', ts) = TIMESTAMP '2026-11-01 03:00:00'",
        "ts >= TIMESTAMP '2026-11-01 01:30:00'",
        "ts > TIMESTAMP '2026-11-01 02:00:00'",
        "ts >= TIMESTAMP '2026-11-01 02:00:00'",
        "ts < TIMESTAMP '2026-11-01 02:00:00'",
        "ts <= TIMESTAMP '2026-11-01 01:59:59.999999'",
        "ts BETWEEN TIMESTAMP '2026-11-01 01:15:00' AND TIMESTAMP '2026-11-01 02:45:00'",
        "TIMESTAMP '2026-11-01 03:00:00' <= ts",
        "ts >= TIMESTAMP '2026-11-01T03:00:00+02:00'",
        "ts >= TIMESTAMP '2026-11-01 01:00:00.0000005'",
        "CAST(ts AS TIMESTAMP) >= TIMESTAMP '2026-11-01 02:00:00'",
        "ts > TIMESTAMP '2026-11-01 05:00:00'",
        "ts < TIMESTAMP '2026-11-01 00:00:00'",
        "ts >= TIMESTAMP '2026-11-01 02:00:00' AND ts < TIMESTAMP '2026-11-01 01:00:00'",
        "ts >= TIMESTAMP '2026-11-01 00:30:00' AND ts < TIMESTAMP '2026-11-01 00:45:00'",
        "ts IS NULL OR ts >= TIMESTAMP '2026-11-01 03:00:00'",
        "ts NOT BETWEEN TIMESTAMP '2026-11-01 01:00:00' AND TIMESTAMP '2026-11-01 02:00:00'",
        "NOT (ts >= TIMESTAMP '2026-11-01 02:00:00')",
        "tenant = 't1' AND ts >= TIMESTAMP '2026-11-01 02:30:00'",
        "date_trunc('hour', ts) >= TIMESTAMP '2026-11-01 02:00:00'",
        "ts >= now() - INTERVAL '1 hour'",
    ] {
        let expected = ids_where("oracle", filter).await?;
        selected += expected.len();
        assert_eq!(ids_where(MIXED, filter).await?, expected, "WHERE {filter}");
    }
    assert!(selected > 0, "the filters select rows");

    // The comparison is not vacuous: the key skips files.
    let (_, every_file) = ids_and_files_where_in(&ctx, MIXED, "true").await?;
    let (_, one_tenant) = ids_and_files_where_in(&ctx, MIXED, "tenant = 't1'").await?;
    assert!(
        one_tenant < every_file,
        "one tenant's filter opens {one_tenant} of {every_file} files"
    );

    // Without footer statistics only the key can skip a file: a range of the
    // time column opens exactly the files of the hours it reaches. Compaction
    // the writes triggered settles first, so the manifest read is the one the
    // scans list.
    table.drain_in_flight_maintenance().await?;
    let unrestricted = SessionContext::new_with_config(
        datafusion::prelude::SessionConfig::new().with_collect_statistics(false),
    );
    unrestricted.register_table(MIXED, Arc::clone(&table) as Arc<dyn TableProvider>)?;
    let mixed = fixture.catalog.get_table(MIXED).await?;
    let hour_tags: Vec<String> = fixture
        .catalog
        .get_snapshot_files(&mixed.table_id, &mixed.current_snapshot_id)
        .await?
        .into_iter()
        .map(|file| file.partition_values.expect("every file records its key")[2].clone())
        .collect();
    let hour = |hour: i64| {
        use runtime_table_partition::creator::filename::encode_key;
        encode_key(&datafusion::scalar::ScalarValue::TimestampMicrosecond(
            Some(MIXED_BASE_MICROS + hour * 3_600_000_000),
            Some("UTC".into()),
        ))
        .expect("hour tag")
    };
    for (filter, hours) in [
        ("ts >= TIMESTAMP '2026-11-01 03:00:00'", vec![3]),
        (
            "ts >= TIMESTAMP '2026-11-01 01:30:00' AND ts < TIMESTAMP '2026-11-01 02:00:00'",
            vec![1, 2],
        ),
        ("ts < TIMESTAMP '2026-11-01 00:59:00'", vec![0]),
    ] {
        let expected_files = hour_tags
            .iter()
            .filter(|tag| hours.iter().any(|&h| **tag == hour(h)))
            .count();
        let (ids, files) = ids_and_files_where_in(&unrestricted, MIXED, filter).await?;
        assert_eq!(
            (ids, files),
            (ids_where("oracle", filter).await?, expected_files),
            "WHERE {filter} opens the files of hours {hours:?}"
        );
        assert!(
            expected_files > 0 && expected_files < hour_tags.len(),
            "WHERE {filter}: {expected_files} of {} files",
            hour_tags.len()
        );
    }
    // A window relative to the query's time, after every row, opens no file:
    // the planner folds `now()` to a literal the key range reads.
    assert_eq!(
        ids_and_files_where_in(&unrestricted, MIXED, "ts >= now() - INTERVAL '1 hour'").await?,
        (Vec::new(), 0),
        "the last hour opens no file of 2026-11-01"
    );
    Ok(())
}

/// Rows of [`mixed_batch`] whose times are all in the first hour.
fn late_batch(ids: std::ops::Range<i64>) -> RecordBatch {
    let batch = mixed_batch(ids.clone());
    let times: Vec<Option<i64>> = ids
        .map(|id| (id % 11 != 0).then(|| MIXED_BASE_MICROS + (id * 7 % 3_600) * 1_000_000))
        .collect();
    let mut columns = batch.columns().to_vec();
    columns[3] =
        Arc::new(arrow::array::TimestampMicrosecondArray::from(times).with_timezone("UTC"));
    RecordBatch::try_new(mixed_schema(), columns).expect("late batch")
}

const ZONED: &str = "zoned";

/// In New York, clocks went back at 2026-11-01T06:00Z, so the local hour 01:00
/// came twice. A key `date_trunc('hour', ts)` in that zone is not monotonic in
/// `ts`; every range answers as an unkeyed copy does.
#[tokio::test]
async fn a_key_in_a_zone_whose_clocks_go_back_answers_ranges_as_an_unkeyed_copy_does() -> TestResult
{
    // 2026-11-01T04:00Z to 08:00Z, a row every 30 s, and a NULL.
    const START_MICROS: i64 = MIXED_BASE_MICROS + 4 * 3_600_000_000;
    let fixture = common::TestFixture::new(common::BackendType::ObjectNative).await?;
    let catalog: Arc<dyn MetadataCatalog> = Arc::clone(&fixture.catalog) as _;
    let ctx = SessionContext::new();
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new(
            "ts",
            DataType::Timestamp(
                arrow::datatypes::TimeUnit::Microsecond,
                Some("America/New_York".into()),
            ),
            true,
        ),
    ]));
    let ids: Vec<i64> = (0..481).collect();
    let times: Vec<Option<i64>> = ids
        .iter()
        .map(|id| (*id != 480).then(|| START_MICROS + id * 30_000_000))
        .collect();
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int64Array::from(ids)),
            Arc::new(
                arrow::array::TimestampMicrosecondArray::from(times)
                    .with_timezone("America/New_York"),
            ),
        ],
    )?;
    let table = Arc::new(
        fixture
            .data_store
            .create_with(
                Arc::clone(&catalog),
                ctx.runtime_env(),
                CreateTableOptions {
                    table_name: ZONED.to_string(),
                    schema: Arc::clone(&schema),
                    primary_key: vec![],
                    on_conflict: None,
                    base_path: fixture.data_store.base_path(ZONED),
                    partition_column: None,
                    vortex_config: VortexConfig {
                        inline_max_rows: 0,
                        inline_max_bytes: 0,
                        ..config()
                    },
                },
                |builder| {
                    builder.with_partition_key(vec![PartitionKeyField {
                        name: "hour".to_string(),
                        expression: "date_trunc('hour', ts)".to_string(),
                        expr: datafusion::functions::expr_fn::date_trunc(lit("hour"), col("ts")),
                    }])
                },
            )
            .await?,
    );
    common::insert_batch(&table, batch.clone()).await?;
    ctx.register_table(ZONED, Arc::clone(&table) as Arc<dyn TableProvider>)?;
    ctx.register_table(
        "oracle",
        Arc::new(datafusion::datasource::MemTable::try_new(
            schema,
            vec![vec![batch]],
        )?),
    )?;
    let mut selected = 0;
    for filter in [
        "ts >= TIMESTAMP '2026-11-01T05:45:00Z'",
        "ts >= TIMESTAMP '2026-11-01T06:15:00Z'",
        "ts < TIMESTAMP '2026-11-01T06:15:00Z'",
        "ts BETWEEN TIMESTAMP '2026-11-01T05:30:00Z' AND TIMESTAMP '2026-11-01T06:30:00Z'",
        "ts >= TIMESTAMP '2026-11-01T01:30:00-05:00'",
    ] {
        let oracle = ids_and_files_where_in(&ctx, "oracle", filter).await?.0;
        selected += oracle.len();
        assert_eq!(
            ids_and_files_where_in(&ctx, ZONED, filter).await?.0,
            oracle,
            "WHERE {filter}"
        );
    }
    assert!(selected > 0, "the filters select rows");
    let (_, files) = ids_and_files_where_in(&ctx, ZONED, "true").await?;
    assert!(files > 1, "the rows are in files of their keys: {files}");
    Ok(())
}

const LOCAL_TIMES: &str = "local_times";

/// A key whose function reads the session's settings, here the time zone that
/// `to_unixtime` parses a zoneless string in, gives a row one key when the
/// writer computes it and another when a query with other settings does. A
/// filter on such a key narrows nothing, so a session in another time zone
/// still gets every row its filter selects, as an unkeyed copy gives them.
#[tokio::test]
async fn a_key_that_reads_the_session_time_zone_answers_as_an_unkeyed_copy_does() -> TestResult {
    let fixture = common::TestFixture::new(common::BackendType::ObjectNative).await?;
    let catalog: Arc<dyn MetadataCatalog> = Arc::clone(&fixture.catalog) as _;
    let writer = SessionContext::new();
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("at", DataType::Utf8, false),
    ]));
    // Over the inline threshold, so the rows are in files the key tags.
    let ids: Vec<i64> = (0..2_400).collect();
    let times: Vec<String> = ids
        .iter()
        .map(|id| format!("2026-11-01T{:02}:{:02}:00", id % 24, (id / 24) % 60))
        .collect();
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int64Array::from(ids)),
            Arc::new(StringArray::from(times)),
        ],
    )?;
    let table = Arc::new(
        fixture
            .data_store
            .create_with(
                Arc::clone(&catalog),
                writer.runtime_env(),
                CreateTableOptions {
                    table_name: LOCAL_TIMES.to_string(),
                    schema: Arc::clone(&schema),
                    primary_key: vec![],
                    on_conflict: None,
                    base_path: fixture.data_store.base_path(LOCAL_TIMES),
                    partition_column: None,
                    vortex_config: config(),
                },
                |builder| {
                    builder.with_partition_key(vec![PartitionKeyField {
                        name: "at_epoch".to_string(),
                        expression: "to_unixtime(at)".to_string(),
                        expr: datafusion::functions::expr_fn::to_unixtime(vec![col("at")]),
                    }])
                },
            )
            .await?,
    );
    common::insert_batch(&table, batch.clone()).await?;

    let reader = SessionContext::new_with_config(
        datafusion::prelude::SessionConfig::new()
            .set_str("datafusion.execution.time_zone", "+05:00"),
    );
    reader.register_table(LOCAL_TIMES, Arc::clone(&table) as Arc<dyn TableProvider>)?;
    reader.register_table(
        "oracle",
        Arc::new(datafusion::datasource::MemTable::try_new(
            schema,
            vec![vec![batch]],
        )?),
    )?;
    let mut selected = 0;
    // 2026-11-01T03:15:00 at +05:00 is 2026-10-31T22:15:00Z.
    for filter in [
        "to_unixtime(at) = 1793484900",
        "to_unixtime(at) IN (1793484900, 1793488500)",
        "at = '2026-11-01T03:15:00'",
    ] {
        let oracle = ids_and_files_where_in(&reader, "oracle", filter).await?.0;
        selected += oracle.len();
        assert_eq!(
            ids_and_files_where_in(&reader, LOCAL_TIMES, filter)
                .await?
                .0,
            oracle,
            "WHERE {filter}"
        );
    }
    assert!(selected > 0, "the filters select rows");
    let (_, files) = ids_and_files_where_in(&reader, LOCAL_TIMES, "true").await?;
    assert!(files > 1, "the rows are in files of their keys: {files}");
    Ok(())
}

const SORTED: &str = "sorted_keyed";

/// The values of column `column` of the data file at `path`, in the order the file
/// holds its rows.
async fn file_values_in_order(
    fixture: &common::TestFixture,
    path: &str,
    column: &str,
) -> Result<Vec<Option<i64>>, Box<dyn std::error::Error>> {
    use arrow::array::AsArray;
    use futures::StreamExt;
    use vortex::VortexSessionDefault;
    use vortex::array::VortexSessionExecute;
    use vortex::arrow::ArrowSessionExt;
    use vortex::file::OpenOptionsSessionExt;
    use vortex_session::VortexSession;

    let session = cayenne_bloom_filter::with_filters(VortexSession::default());
    let file = session
        .open_options()
        .open_buffer(fixture.data_store.read(path).await?.to_vec())?;
    let stream = file.scan()?.into_array_stream()?;
    futures::pin_mut!(stream);
    let mut values = Vec::new();
    while let Some(chunk) = stream.next().await {
        let mut ctx = session.create_execution_ctx();
        let arrow_session = ctx.session().clone();
        let arrow = arrow_session
            .arrow()
            .execute_arrow(chunk?, None, &mut ctx)?;
        let batch = RecordBatch::from(arrow.as_struct().clone());
        let column = batch
            .column_by_name(column)
            .ok_or("the file holds the column")?
            .as_any()
            .downcast_ref::<Int64Array>()
            .ok_or("the column is Int64")?;
        values.extend(column.iter());
    }
    Ok(values)
}

/// A full compaction of a table sorted by `k` rewrites its rows in `k` order and
/// marks the snapshot sorted, so a scan may report each file as ordered by `k`. A
/// keyed table splits that sorted run into files of each key, whose ranges of `k`
/// overlap, and has more keys than a write keeps files open for, so the rewrite
/// holds the rows of some keys: every file must still hold its rows in `k` order,
/// and `ORDER BY k` answers as an unkeyed copy does.
#[tokio::test]
async fn a_sorted_keyed_table_keeps_each_file_sorted_through_a_full_rewrite() -> TestResult {
    use arrow::array::BinaryArray;
    use common::lookup_index::SplitMix64;

    /// Incompressible padding, so the rows span files of several keys at 1 MB.
    const PAD_BYTES: usize = 200;
    const INSERTS: i64 = 6;
    const ROWS: i64 = 5_000;
    const KEYS: i64 = 48;

    let fixture = common::TestFixture::new(common::BackendType::ObjectNative).await?;
    let catalog: Arc<dyn MetadataCatalog> = Arc::clone(&fixture.catalog) as _;
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("k", DataType::Int64, true),
        Field::new("pad", DataType::Binary, false),
    ]));
    let writer = SessionContext::new();
    let table = Arc::new(
        fixture
            .data_store
            .create_with(
                Arc::clone(&catalog),
                writer.runtime_env(),
                CreateTableOptions {
                    table_name: SORTED.to_string(),
                    schema: Arc::clone(&schema),
                    primary_key: vec![],
                    on_conflict: None,
                    base_path: fixture.data_store.base_path(SORTED),
                    partition_column: None,
                    vortex_config: VortexConfig {
                        sort_columns: vec!["k".to_string()],
                        target_vortex_file_size_mb: 1,
                        compaction_background_interval_ms: 0,
                        ..VortexConfig::default()
                    },
                },
                |builder| {
                    builder.with_partition_key(vec![PartitionKeyField {
                        name: "slot".to_string(),
                        expression: format!("id % {KEYS}"),
                        expr: col("id") % lit(KEYS),
                    }])
                },
            )
            .await?,
    );

    // Every insert spans the whole range of `k`, with NULLs.
    let k_of = |id: i64| (id % 37 != 0).then(|| (id * 7_919) % 500);
    let mut rng = SplitMix64(0x5EED_50F7_4E1D);
    let mut inserted = Vec::new();
    for insert in 0..INSERTS {
        let ids: Vec<i64> = (0..ROWS).map(|i| i * INSERTS + insert).collect();
        let ks: Vec<Option<i64>> = ids.iter().map(|id| k_of(*id)).collect();
        let pads: Vec<Vec<u8>> = ids
            .iter()
            .map(|_| {
                (0..PAD_BYTES / 8)
                    .flat_map(|_| rng.next_u64().to_le_bytes())
                    .collect()
            })
            .collect();
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int64Array::from(ids)),
                Arc::new(Int64Array::from(ks)),
                Arc::new(BinaryArray::from_iter_values(pads.iter())),
            ],
        )?;
        common::insert_batch(&table, batch.clone()).await?;
        inserted.push(batch);
    }
    assert!(
        table.force_full_compaction().await?,
        "the full rewrite commits"
    );

    let snapshot = fixture.catalog.get_table(SORTED).await?;
    let tags: BTreeSet<Vec<String>> = fixture
        .catalog
        .get_snapshot_files(&snapshot.table_id, &snapshot.current_snapshot_id)
        .await?
        .into_iter()
        .map(|file| {
            file.partition_values
                .ok_or("every rewritten file records its key")
        })
        .collect::<Result<_, _>>()?;
    assert_eq!(
        tags.len(),
        usize::try_from(KEYS)?,
        "the rewrite keeps one key per file"
    );
    let files = fixture
        .data_store
        .snapshot_data_files(
            fixture.catalog.as_ref(),
            table.table_id(),
            &table.metadata().path,
            &[table.current_snapshot_id()],
        )
        .await?;
    let rank = |k: &Option<i64>| (k.is_none(), k.unwrap_or(0));
    let mut rows = 0;
    for file in &files {
        let ks = file_values_in_order(&fixture, &file.path, "k").await?;
        rows += ks.len();
        assert!(
            ks.windows(2).all(|pair| rank(&pair[0]) <= rank(&pair[1])),
            "{} holds its rows in `k` order, NULLs last",
            file.relative
        );
    }
    assert_eq!(
        rows,
        inserted.iter().map(RecordBatch::num_rows).sum::<usize>(),
        "every row once"
    );

    for partitions in [1, 4] {
        let ctx = SessionContext::new_with_config(
            datafusion::prelude::SessionConfig::new().with_target_partitions(partitions),
        );
        ctx.register_table(SORTED, Arc::clone(&table) as Arc<dyn TableProvider>)?;
        ctx.register_table(
            "oracle",
            Arc::new(datafusion::datasource::MemTable::try_new(
                Arc::clone(&schema),
                vec![inserted.clone()],
            )?),
        )?;
        for query in [
            "SELECT k, id FROM {} ORDER BY k, id",
            "SELECT k, k AS k_again FROM {} ORDER BY k",
            "SELECT k, id FROM {} ORDER BY k DESC NULLS LAST, id LIMIT 100",
        ] {
            let mut answers = Vec::new();
            for source in [SORTED, "oracle"] {
                let mut pairs: Vec<(Option<i64>, Option<i64>)> = Vec::new();
                for batch in ctx
                    .sql(&query.replace("{}", source))
                    .await?
                    .collect()
                    .await?
                {
                    let first = batch
                        .column(0)
                        .as_any()
                        .downcast_ref::<Int64Array>()
                        .ok_or("k is Int64")?;
                    let second = batch
                        .column(1)
                        .as_any()
                        .downcast_ref::<Int64Array>()
                        .ok_or("the second column is Int64")?;
                    pairs.extend(first.iter().zip(second.iter()));
                }
                answers.push(pairs);
            }
            assert!(!answers[1].is_empty(), "the oracle answers rows: {query}");
            assert_eq!(answers[0], answers[1], "{query} at {partitions} partitions");
        }
    }
    Ok(())
}

const DELETED: &str = "keyed_deletes";

/// The ids `SELECT id FROM {table}` returns, sorted.
async fn ids_of(ctx: &SessionContext, table: &str) -> Result<Vec<i64>, Box<dyn std::error::Error>> {
    let mut ids = Vec::new();
    for batch in ctx
        .sql(&format!("SELECT id FROM {table}"))
        .await?
        .collect()
        .await?
    {
        let column = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .ok_or("id is Int64")?;
        ids.extend(column.iter().map(|id| id.expect("id is not null")));
    }
    ids.sort_unstable();
    Ok(ids)
}

/// A keyed table without a primary key deletes by row position, and a delete's
/// positions name rows of the files it was planned over. Deletes across every key,
/// between appends, survive the merges of a key's small files, a full rewrite that
/// splits the whole table into files of each key, and a reopen: the table holds
/// exactly the rows written and not deleted.
#[tokio::test]
async fn a_keyed_table_keeps_its_position_deletes_through_every_rewrite() -> TestResult {
    const APPEND: i64 = 1_500;
    const ROUNDS: i64 = 8;
    let fixture = common::TestFixture::new(common::BackendType::ObjectNative).await?;
    let catalog: Arc<dyn MetadataCatalog> = Arc::clone(&fixture.catalog) as _;
    let options = || CreateTableOptions {
        table_name: DELETED.to_string(),
        schema: schema(),
        primary_key: vec![],
        on_conflict: None,
        base_path: fixture.data_store.base_path(DELETED),
        partition_column: None,
        vortex_config: config(),
    };
    let ctx = SessionContext::new();
    let table = Arc::new(
        fixture
            .data_store
            .create_with(
                Arc::clone(&catalog),
                ctx.runtime_env(),
                options(),
                |builder| builder.with_partition_key(key()),
            )
            .await?,
    );
    assert!(
        table.is_position_based(),
        "a table without a primary key deletes by position"
    );
    ctx.register_table(DELETED, Arc::clone(&table) as Arc<dyn TableProvider>)?;

    // Each append writes one file per key.
    let keys_per_append = (0..APPEND)
        .map(expected_tags)
        .collect::<BTreeSet<_>>()
        .len();
    let mut left_by_last_merge = 0;
    let mut live = BTreeSet::new();
    for round in 0..ROUNDS {
        let ids = round * APPEND..(round + 1) * APPEND;
        common::insert_batch(&table, batch(ids.clone())).await?;
        live.extend(ids);
        // Every key loses rows, those of this round's append and of earlier ones.
        let filter = format!("id % 11 = {} OR id % 13 = {}", round % 11, (round + 5) % 13);
        ctx.sql(&format!("DELETE FROM {DELETED} WHERE {filter}"))
            .await?
            .collect()
            .await?;
        live.retain(|id| id % 11 != round % 11 && id % 13 != (round + 5) % 13);
        // Every fourth round each key has a file from each of four appends: merge
        // them, alternately as a key's small files and as the whole table.
        if round % 4 == 3 {
            let written = left_by_last_merge + 4 * keys_per_append;
            let pass = if round % 8 == 3 {
                // A write schedules a merge itself, so settle whatever it started.
                table.drain_in_flight_maintenance().await?;
                while table.compact_current_snapshot_small_files().await? {
                    table.drain_in_flight_maintenance().await?;
                }
                "small-file merge"
            } else {
                assert!(
                    table.force_full_compaction().await?,
                    "the full rewrite commits"
                );
                "full rewrite"
            };
            table.drain_in_flight_maintenance().await?;
            let after = file_tags_of(&fixture, DELETED).await?.len();
            assert!(
                after < written,
                "the {pass} merged the {written} files written to {after}"
            );
            left_by_last_merge = after;
        }
        assert_eq!(
            ids_of(&ctx, DELETED).await?,
            live.iter().copied().collect::<Vec<_>>(),
            "after round {round}"
        );
    }
    let tags = file_tags_of(&fixture, DELETED).await?;
    assert!(
        tags.iter().all(Option::is_some),
        "every file records its key: {tags:?}"
    );
    drop(table);

    let reopened_ctx = SessionContext::new();
    let reopened = Arc::new(
        fixture
            .data_store
            .open_with(
                Arc::clone(&catalog),
                reopened_ctx.runtime_env(),
                DELETED,
                |builder| builder.with_partition_key(key()),
            )
            .await?,
    );
    reopened_ctx.register_table(DELETED, reopened as Arc<dyn TableProvider>)?;
    assert_eq!(
        ids_of(&reopened_ctx, DELETED).await?,
        live.into_iter().collect::<Vec<_>>(),
        "after a reopen"
    );
    Ok(())
}

/// The key each file of `table`'s current snapshot records.
async fn file_tags_of(
    fixture: &common::TestFixture,
    table: &str,
) -> Result<Vec<Option<Vec<String>>>, Box<dyn std::error::Error>> {
    let table = fixture.catalog.get_table(table).await?;
    Ok(fixture
        .catalog
        .get_snapshot_files(&table.table_id, &table.current_snapshot_id)
        .await?
        .into_iter()
        .map(|file| file.partition_values)
        .collect())
}

/// A table whose files spread over many keys, each holding fewer small files than
/// would merge on its own, still merges them once the table as a whole holds
/// enough small files to merge, as an unpartitioned table with the same files
/// would, and settles where that table would: below a full pick of small files.
/// Each key keeps files of its own.
#[tokio::test]
async fn a_keyed_table_merges_the_small_files_no_one_key_has_enough_of() -> TestResult {
    const DRAIN: std::time::Duration = std::time::Duration::from_mins(2);
    const SPREAD: &str = "spread_keys";
    const APPEND: i64 = 1_500;
    const APPENDS: i64 = 3;
    let fixture = common::TestFixture::new(common::BackendType::ObjectNative).await?;
    let catalog: Arc<dyn MetadataCatalog> = Arc::clone(&fixture.catalog) as _;
    let ctx = SessionContext::new();
    let table = Arc::new(
        fixture
            .data_store
            .create_with(
                Arc::clone(&catalog),
                ctx.runtime_env(),
                CreateTableOptions {
                    table_name: SPREAD.to_string(),
                    schema: schema(),
                    primary_key: vec![],
                    on_conflict: None,
                    base_path: fixture.data_store.base_path(SPREAD),
                    partition_column: None,
                    // A key merges its small files on its own only once it has
                    // 8 of them, or a full pick of 32; the table merges once it
                    // has a full pick, as an unpartitioned one would.
                    vortex_config: VortexConfig {
                        compaction_trigger_files: 8,
                        compaction_max_files_per_pick: 32,
                        ..config()
                    },
                },
                |builder| builder.with_partition_key(key()),
            )
            .await?,
    );
    ctx.register_table(SPREAD, Arc::clone(&table) as Arc<dyn TableProvider>)?;

    let keys: BTreeSet<Vec<String>> = (0..APPEND).map(expected_tags).collect();
    for append in 0..APPENDS {
        common::insert_batch(&table, batch(append * APPEND..(append + 1) * APPEND)).await?;
    }
    let written = file_tags_of(&fixture, SPREAD).await?;
    let per_key = usize::try_from(APPENDS).expect("small");
    assert_eq!(
        written.len(),
        keys.len() * per_key,
        "premise: each append wrote a file per key, {per_key} each, below the key's own trigger"
    );

    let mut settled = false;
    for _ in 0..64 {
        tokio::time::timeout(DRAIN, table.drain_in_flight_maintenance()).await??;
        if !table.compact_current_snapshot_small_files().await? {
            settled = true;
            break;
        }
    }
    assert!(settled, "compaction settles");
    tokio::time::timeout(DRAIN, table.drain_in_flight_maintenance()).await??;

    let mut files_per_key: BTreeMap<Vec<String>, usize> = BTreeMap::new();
    for tags in file_tags_of(&fixture, SPREAD).await? {
        *files_per_key
            .entry(tags.expect("every merged file records its key"))
            .or_default() += 1;
    }
    let settled_files: usize = files_per_key.values().sum();
    println!(
        "{} small files over {} keys settled to {settled_files}: {files_per_key:?}",
        written.len(),
        keys.len()
    );
    assert!(
        settled_files < 32,
        "the {} small files merged below a full pick of 32, as an unpartitioned table's would: \
         {settled_files} left, {files_per_key:?}",
        written.len()
    );
    assert_eq!(
        files_per_key.keys().cloned().collect::<BTreeSet<_>>(),
        keys,
        "every key keeps files of its own"
    );
    assert!(
        files_per_key.values().any(|files| *files == 1),
        "some key's {per_key} small files merged into one: {files_per_key:?}"
    );
    assert_eq!(
        ids_of(&ctx, SPREAD).await?,
        (0..APPEND * APPENDS).collect::<Vec<_>>(),
        "every row once"
    );
    // Each key's rows through its own filter, which skips every file recording
    // another key: a merged file recording a key its rows do not have loses them
    // here, though the files' keys and every row unfiltered stay the same.
    // Expected rows come from the generated ids, never from the table.
    for tenant in [Some("t0"), Some("t1"), Some("t2"), None] {
        for slot in 0..4_i64 {
            let expected: Vec<i64> = (0..APPEND * APPENDS)
                .filter(|id| tenant_of(*id).as_deref() == tenant && id % 4 == slot)
                .collect();
            let filter = match tenant {
                Some(tenant) => format!("tenant = '{tenant}' AND id % 4 = {slot}"),
                None => format!("tenant IS NULL AND id % 4 = {slot}"),
            };
            let (ids, files) = ids_and_files_where_in(&ctx, SPREAD, &filter).await?;
            assert!(
                !expected.is_empty(),
                "premise: key ({tenant:?}, {slot}) has rows"
            );
            // `IS NULL` fixes no key, so only an equality's files are counted.
            if tenant.is_some() {
                assert_eq!(
                    files,
                    files_per_key[&expected_tags(expected[0])],
                    "WHERE {filter} reads only its key's files"
                );
            }
            assert_eq!(ids, expected, "WHERE {filter}");
        }
    }
    Ok(())
}

/// A key too large to record (`MAX_REPORTED_PARTITION_KEY_BYTES`) leaves its
/// files untagged: they hold one key each, but their keys are unknown, so every
/// scan reads them and compaction never merges them. Once each such key has one
/// file, merging them writes them back as as many files, so a pass that picked
/// them would pick them again forever; compaction settles instead, merging only
/// the recorded key's files, and every filter returns exactly the rows it selects.
#[tokio::test]
async fn a_key_too_large_to_record_leaves_its_files_unmerged_and_every_row_readable() -> TestResult
{
    const DRAIN: std::time::Duration = std::time::Duration::from_mins(2);
    const WIDE: &str = "wide_keys";
    // Over the inline threshold, as every append of the tests above.
    const APPEND: i64 = 1_500;
    // As many as the trigger: untagged files never count toward it, so the
    // recorded key's own files must qualify the pass that merges them.
    const APPENDS: i64 = 4;
    // One recorded key and four too large to record.
    const KEYS: i64 = 5;
    let wide = |id: i64| -> String {
        if id % KEYS == 0 {
            "short".to_string()
        } else {
            format!(
                "{}{}",
                id % KEYS,
                "x".repeat(vortex_datafusion::MAX_REPORTED_PARTITION_KEY_BYTES)
            )
        }
    };
    let wide_batch = |ids: std::ops::Range<i64>| -> RecordBatch {
        let ids: Vec<i64> = ids.collect();
        let tenants: Vec<String> = ids.iter().map(|id| wide(*id)).collect();
        RecordBatch::try_new(
            schema(),
            vec![
                Arc::new(Int64Array::from(ids)),
                Arc::new(StringArray::from(tenants)),
            ],
        )
        .expect("batch")
    };
    let fixture = common::TestFixture::new(common::BackendType::ObjectNative).await?;
    let catalog: Arc<dyn MetadataCatalog> = Arc::clone(&fixture.catalog) as _;
    let ctx = SessionContext::new();
    let table = Arc::new(
        fixture
            .data_store
            .create_with(
                Arc::clone(&catalog),
                ctx.runtime_env(),
                CreateTableOptions {
                    table_name: WIDE.to_string(),
                    schema: schema(),
                    primary_key: vec![],
                    on_conflict: None,
                    base_path: fixture.data_store.base_path(WIDE),
                    partition_column: None,
                    vortex_config: config(),
                },
                |builder| {
                    builder.with_partition_key(vec![PartitionKeyField {
                        name: "tenant".to_string(),
                        expression: "tenant".to_string(),
                        expr: col("tenant"),
                    }])
                },
            )
            .await?,
    );
    ctx.register_table(WIDE, Arc::clone(&table) as Arc<dyn TableProvider>)?;
    for append in 0..APPENDS {
        common::insert_batch(&table, wide_batch(append * APPEND..(append + 1) * APPEND)).await?;
    }
    let appends = usize::try_from(APPENDS).expect("small");
    let wide_keys = usize::try_from(KEYS - 1).expect("small");
    let short_tag = {
        use datafusion::scalar::ScalarValue;
        use runtime_table_partition::creator::filename::encode_key;
        vec![encode_key(&ScalarValue::Utf8(Some("short".to_string()))).expect("tag")]
    };
    let written = file_tags_of(&fixture, WIDE).await?;
    assert_eq!(
        (
            written.iter().filter(|tags| tags.is_none()).count(),
            written
                .iter()
                .filter(|tags| tags.as_ref() == Some(&short_tag))
                .count(),
            written.len()
        ),
        (wide_keys * appends, appends, (wide_keys + 1) * appends),
        "premise: each append wrote a file per key, the wide keys' untagged: {written:?}"
    );

    let mut settled = false;
    for _ in 0..64 {
        tokio::time::timeout(DRAIN, table.drain_in_flight_maintenance()).await??;
        if !table.compact_current_snapshot_small_files().await? {
            settled = true;
            break;
        }
    }
    assert!(settled, "compaction settles");
    tokio::time::timeout(DRAIN, table.drain_in_flight_maintenance()).await??;
    let after = file_tags_of(&fixture, WIDE).await?;
    let untagged = after.iter().filter(|tags| tags.is_none()).count();
    let short = after
        .iter()
        .filter(|tags| tags.as_ref() == Some(&short_tag))
        .count();
    assert_eq!(
        (untagged, short, untagged + short),
        (wide_keys * appends, 1, after.len()),
        "the untagged files stay as written and the short key's files merged into one: {after:?}"
    );

    // Expected rows come from the generated ids, never from the table.
    let loaded = 0..APPEND * APPENDS;
    assert_eq!(
        ids_of(&ctx, WIDE).await?,
        loaded.clone().collect::<Vec<_>>(),
        "every row once"
    );
    for residue in 0..KEYS {
        let tenant = wide(residue);
        let expected: Vec<i64> = loaded.clone().filter(|id| id % KEYS == residue).collect();
        let (ids, _) = ids_and_files_where_in(&ctx, WIDE, &format!("tenant = '{tenant}'")).await?;
        assert_eq!(ids, expected, "the rows of key {residue}");
    }
    Ok(())
}

const SMALL: &str = "small_keyed";

/// A write small enough to keep in the inline tier is kept there only when the
/// key of each of its rows can be computed. A flush writes the inline rows to
/// files by key, so rows whose key fails on them would be acknowledged and then
/// fail every flush, with the rows written before them. Such a write goes to
/// files and is refused there, as an append and as a replace of the whole
/// table; the rows already inline are still flushed, and the table still reads
/// and writes.
#[tokio::test]
async fn a_small_write_whose_key_cannot_be_computed_is_refused_and_the_inline_rows_still_flush()
-> TestResult {
    use datafusion::scalar::ScalarValue;
    use runtime_table_partition::creator::filename::encode_key;

    let fixture = common::TestFixture::new(common::BackendType::ObjectNative).await?;
    let catalog: Arc<dyn MetadataCatalog> = Arc::clone(&fixture.catalog) as _;
    let ctx = SessionContext::new();
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("divisor", DataType::Int64, false),
    ]));
    let rows = |ids: std::ops::Range<i64>, divisor: i64| {
        let ids: Vec<i64> = ids.collect();
        let divisors = vec![divisor; ids.len()];
        RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int64Array::from(ids)),
                Arc::new(Int64Array::from(divisors)),
            ],
        )
        .expect("batch")
    };
    let table = Arc::new(
        fixture
            .data_store
            .create_with(
                Arc::clone(&catalog),
                ctx.runtime_env(),
                CreateTableOptions {
                    table_name: SMALL.to_string(),
                    schema: Arc::clone(&schema),
                    primary_key: vec![],
                    on_conflict: None,
                    base_path: fixture.data_store.base_path(SMALL),
                    partition_column: None,
                    vortex_config: config(),
                },
                |builder| {
                    builder.with_partition_key(vec![PartitionKeyField {
                        name: "share".to_string(),
                        expression: "1000 / divisor".to_string(),
                        expr: lit(1000_i64) / col("divisor"),
                    }])
                },
            )
            .await?,
    );
    ctx.register_table(SMALL, Arc::clone(&table) as Arc<dyn TableProvider>)?;
    let share_tag =
        |share: i64| vec![encode_key(&ScalarValue::Int64(Some(share))).expect("share tag")];
    let sorted = |mut tags: Vec<Option<Vec<String>>>| {
        tags.sort();
        tags
    };
    let refused = |written: &Result<u64, String>| {
        written
            .as_ref()
            .map_err(|error| error.contains("Divide by zero"))
            .copied()
    };

    // Appends under the inline threshold: the table keeps them without a file.
    common::insert_batch(&table, rows(0..10, 1)).await?;
    common::insert_batch(&table, rows(10..20, 2)).await?;
    assert_eq!(
        file_tags_of(&fixture, SMALL).await?,
        Vec::<Option<Vec<String>>>::new(),
        "premise: the small appends are inline, in no file"
    );

    // An append of rows whose key divides by zero, then the flush of the inline
    // rows, which holds them when the append was kept inline.
    let appended = common::insert_batch(&table, rows(20..30, 0))
        .await
        .map_err(|error| error.to_string());
    let flushed = table
        .checkpoint_inlined_data()
        .await
        .map_err(|error| error.to_string());
    assert_eq!(
        (refused(&appended), flushed.clone()),
        (Err(true), Ok(20)),
        "the append is refused for its key, and the flush writes the 20 rows inline before it: \
         append {appended:?}, flush {flushed:?}"
    );
    assert_eq!(
        sorted(file_tags_of(&fixture, SMALL).await?),
        sorted(vec![Some(share_tag(500)), Some(share_tag(1000))]),
        "the flush wrote one file for each key of the rows it held"
    );
    assert_eq!(ids_of(&ctx, SMALL).await?, (0..20).collect::<Vec<_>>());

    // A replace of the whole table by such rows, small enough to be kept inline
    // too, and the flush after it.
    let replaced = common::write_batches(&table, vec![rows(30..40, 0)], InsertOp::Overwrite)
        .await
        .map_err(|error| error.to_string());
    let flushed = table
        .checkpoint_inlined_data()
        .await
        .map_err(|error| error.to_string());
    assert_eq!(
        (refused(&replaced), flushed.clone()),
        (Err(true), Ok(0)),
        "the replace is refused for its key, and leaves no row inline: \
         replace {replaced:?}, flush {flushed:?}"
    );
    assert_eq!(
        ids_of(&ctx, SMALL).await?,
        (0..20).collect::<Vec<_>>(),
        "the refused replace left the table as it was"
    );

    // The table still takes small writes, inline, and flushes them.
    common::insert_batch(&table, rows(40..50, 4)).await?;
    assert_eq!(table.checkpoint_inlined_data().await?, 10);
    assert_eq!(
        sorted(file_tags_of(&fixture, SMALL).await?),
        sorted(vec![
            Some(share_tag(250)),
            Some(share_tag(500)),
            Some(share_tag(1000))
        ])
    );
    assert_eq!(
        ids_of(&ctx, SMALL).await?,
        (0..20).chain(40..50).collect::<Vec<_>>()
    );
    Ok(())
}
