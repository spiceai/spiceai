// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2024-2026 The Spice.ai OSS Authors

//! Compare the Vortex scan with DataFusion evaluating the same expressions over Arrow.

use std::sync::Arc;

use anyhow::Context;
use datafusion::arrow::array::{Array, Int64Array, RecordBatch, StringArray, StructArray};
use datafusion::arrow::compute::{cast, concat_batches};
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::datasource::listing::{
    ListingOptions, ListingTable, ListingTableConfig, ListingTableUrl,
};
use datafusion::prelude::SessionContext;
use rstest::rstest;
use vortex::VortexSessionDefault;
use vortex::session::VortexSession;

use super::opener::tests::last_scan_was_filtered;
use super::tests::physical_plan_display;
use crate::common_tests::TestSessionContext;
use crate::{ProjectionPushdown, VortexFormat, VortexTableOptions};

// Use a different column order, plain UTF-8 and a narrower key in the file.
const WRITE_TEXT: &str = r#"COPY (
    SELECT arrow_cast("Needle", 'Utf8') AS "Needle", 42 AS extra,
           arrow_cast("Body", 'Utf8') AS "Body", CAST("RowId" AS INT) AS "RowId"
    FROM memory_rows) TO '/text/' STORED AS vortex"#;

async fn tables(batch: RecordBatch, write: &str) -> anyhow::Result<SessionContext> {
    let session = TestSessionContext::default().session;
    // As in Spice, unquoted names keep their case.
    session
        .state_ref()
        .write()
        .config_mut()
        .options_mut()
        .sql_parser
        .enable_ident_normalization = false;
    let schema = batch.schema();
    session.register_batch("memory_rows", batch)?;
    session.sql(write).await?.collect().await?;
    let format = Arc::new(VortexFormat::new_with_options(
        VortexSession::default(),
        VortexTableOptions {
            projection_pushdown: ProjectionPushdown::On,
            ..Default::default()
        },
    ));
    let config = ListingTableConfig::new(ListingTableUrl::parse("file:///text/")?)
        .with_listing_options(ListingOptions::new(format))
        .with_schema(schema);
    session.register_table("file_rows", Arc::new(ListingTable::try_new(config)?))?;
    Ok(session)
}

async fn rows(session: &SessionContext, sql: &str) -> anyhow::Result<RecordBatch> {
    let df = session.sql(sql).await?;
    let schema = Arc::clone(df.schema().inner());
    let batches = df.collect().await.with_context(|| sql.to_owned())?;
    Ok(concat_batches(&schema, &batches)?)
}

#[derive(PartialEq)]
enum Placement {
    /// Vortex evaluates it.
    Scan,
    /// The scan accepts it, and DataFusion evaluates it on a file whose stored type Vortex rejects.
    PerFile,
    Above,
    Both,
}

async fn compare(
    session: &SessionContext,
    filter: &str,
    placement: Placement,
) -> anyhow::Result<()> {
    let sql = format!(r#"SELECT "RowId" FROM file_rows WHERE {filter} ORDER BY "RowId""#);
    let plan = physical_plan_display(session, &sql).await?;
    assert_eq!(
        plan.contains("predicate:"),
        placement != Placement::Above,
        "{sql}\n{plan}"
    );
    assert_eq!(
        plan.contains("FilterExec"),
        matches!(placement, Placement::Above | Placement::Both),
        "{sql}\n{plan}"
    );
    let expected = rows(session, &sql.replace("file_rows", "memory_rows")).await?;
    if placement == Placement::Both {
        assert!(plan.contains("predicate: contains("), "{plan}");
        assert!(plan.contains("FilterExec: ends_with("), "{plan}");
    }
    assert!(expected.num_rows() > 0, "empty oracle: {sql}");
    last_scan_was_filtered();
    assert_eq!(rows(session, &sql).await?, expected, "{sql}\n{plan}");
    assert_eq!(
        last_scan_was_filtered(),
        matches!(placement, Placement::Scan | Placement::Both),
        "{sql}"
    );
    Ok(())
}

#[rstest]
#[case::utf8(DataType::Utf8)]
#[case::large(DataType::LargeUtf8)]
#[case::view(DataType::Utf8View)]
#[case::dictionary(DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8)))]
#[tokio::test]
async fn filters_and_projections_match_datafusion(#[case] dtype: DataType) -> anyhow::Result<()> {
    let body = StringArray::from(vec![
        None,
        Some(""),
        Some("X"),
        Some("ΟΣ"),
        Some("ΟΣΑ"),
        Some("İ"),
        Some("\u{212A}"),
        Some("é📊x"),
        Some("a%_\\"),
        Some("abc"),
        Some("x\n%b"),
        Some("non-inline string x"),
    ]);
    let needle = StringArray::from(vec![
        Some("a"),
        Some(""),
        Some("longer"),
        Some("Σ"),
        None,
        Some("İ"),
        Some("K"),
        Some("x"),
        Some("%_\\"),
        Some("b"),
        Some("z"),
        Some("string"),
    ]);
    let session = tables(
        RecordBatch::try_from_iter([
            (
                "RowId",
                Arc::new(Int64Array::from_iter_values(0..i64::try_from(body.len())?)) as _,
            ),
            ("Body", cast(&body, &dtype)?),
            ("Needle", cast(&needle, &dtype)?),
        ])?,
        WRITE_TEXT,
    )
    .await?;

    for filter in [
        r#"coalesce("Body", '') LIKE '%x%' ESCAPE '\'"#,
        r#"coalesce("Body", 'X') = 'X'"#,
        r#"contains("Body", 'x')"#,
        r#"contains("Body", 'Σ')"#,
        r#"ends_with("Body", 'Σ')"#,
        r#"contains("Body", '\')"#,
        r#"ends_with("Body", '\')"#,
        r#"contains("Body", '%b')"#,
        r#"strpos(coalesce("Body", ''), 'x') = 0"#,
        r#"strpos(coalesce("Body", ''), 'x') > 0"#,
        r#"CAST(strpos("Body", 'x') AS BIGINT) + 1 = 4"#,
        r#"ends_with("Body", 'x')"#,
        r#"contains("Body", '%_\')"#,
        r#"ends_with("Body", '%_\')"#,
        r#"contains("Body", '')"#,
        r#"ends_with("Body", '')"#,
        r#"NOT contains("Body", 'longer than everything')"#,
        r#"NOT ends_with("Body", 'longer than everything')"#,
        r#"NOT contains("Body", 'x') AND "RowId" > 0"#,
        r#"NOT ends_with("Body", 'x') OR "Body" IS NULL"#,
        r#"strpos("Body", 'x') = 3"#,
        r#"strpos("Body", 'x') <> 1"#,
        r#"strpos("Body", 'x') > 1"#,
        r#"strpos("Body", 'x') >= 3"#,
        r#"strpos("Body", 'x') < 3"#,
        r#"strpos("Body", 'x') <= 0"#,
        r#"0 < strpos("Body", 'x')"#,
        r#"strpos("Body", 'x') > -1"#,
        r#"strpos("Body", 'x') < 2147483648"#,
        r#"strpos("Body", '') = 1"#,
        r#"strpos("Body", 'longer than everything') = 0"#,
        r#"strpos("Body", "Needle") = 3"#,
        r#"strpos("Body", "Needle") IS NULL"#,
        r#"strpos("Body", NULL) IS NULL"#,
    ] {
        compare(&session, filter, Placement::Scan).await?;
    }
    for filter in [
        r#"lower("Body") LIKE '%x%'"#,
        r#"lower(coalesce("Body", '')) LIKE '%x%' ESCAPE '\'"#,
        r#"lower(coalesce("Body", 'X')) = 'x'"#,
        r#"lower("Body") IN ('ος', 'οσα', 'i̇', 'k')"#,
        r#"contains(lower("Body"), 'σ')"#,
        r#"ends_with(lower("Body"), 'ς')"#,
        r#"strpos(lower("Body"), '̇') = 2"#,
        r#"contains("Body", "Needle")"#,
        r#"CAST(contains("Body", "Needle") AS INT) = 1"#,
        r#"strpos("Body", 'x') IS DISTINCT FROM 1"#,
        r#"ends_with("Body", "Needle")"#,
        r#"contains("Body", NULL) IS NULL"#,
        r#"ends_with("Body", NULL) IS NULL"#,
        r#"contains("Body", 'x') OR ends_with("Body", "Needle")"#,
    ] {
        compare(&session, filter, Placement::Above).await?;
    }
    compare(
        &session,
        r#"contains("Body", 'x') AND ends_with("Body", "Needle")"#,
        Placement::Both,
    )
    .await?;

    // `lower` leaves the whole projection to DataFusion, so the scan computes only the second one.
    for first in [r#"lower("Body")"#, r#""Body""#] {
        let sql = format!(
            r#"SELECT "RowId", {first} AS f, strpos("Body", "Needle") AS p,
            contains("Body", 'x') AS c, ends_with("Body", 'x') AS e,
            strpos(coalesce("Body", ''), 'x') AS cp FROM file_rows ORDER BY "RowId""#
        );
        let plan = physical_plan_display(&session, &sql).await?;
        // Several casts of one dictionary column are computed once, above the scan.
        assert_eq!(
            plan.contains("ProjectionExec"),
            matches!(dtype, DataType::Dictionary(..)),
            "{plan}"
        );
        assert_eq!(
            rows(&session, &sql).await?,
            rows(&session, &sql.replace("file_rows", "memory_rows")).await?,
            "{sql}"
        );
    }
    Ok(())
}

#[tokio::test]
async fn rare_matches_in_large_files_are_found() -> anyhow::Result<()> {
    // One row in 65,536 matches, and its text is not the minimum or maximum of its column.
    let ids = 0..196_608;
    let body = StringArray::from_iter_values(ids.clone().map(|id| match id % 65_536 {
        0 => "A",
        1 => "X",
        _ => "a",
    }));
    let paths = StringArray::from_iter_values(ids.clone().map(|id| {
        if id % 65_536 == 1 {
            format!(r"path\segment-{id}\")
        } else {
            format!("path/segment-{id}/")
        }
    }));
    let session = tables(
        RecordBatch::try_from_iter([
            ("RowId", Arc::new(Int64Array::from_iter_values(ids)) as _),
            ("Body", Arc::new(body) as _),
            ("Needle", Arc::new(paths) as _),
        ])?,
        WRITE_TEXT,
    )
    .await?;
    for filter in [
        r#"contains("Body", 'X')"#,
        r#"contains("Needle", 'h\s')"#,
        r#"ends_with("Needle", '\')"#,
        r#"NOT contains("Needle", 'h\s') AND "RowId" < 10"#,
    ] {
        compare(&session, filter, Placement::Scan).await?;
    }
    Ok(())
}

#[tokio::test]
async fn text_adapted_from_integer() -> anyhow::Result<()> {
    let batch = RecordBatch::try_from_iter([
        ("RowId", Arc::new(Int64Array::from_iter_values(0..6)) as _),
        (
            "Body",
            cast(
                &StringArray::from(vec![
                    Some("12"),
                    None,
                    Some("31"),
                    Some("1"),
                    Some("X1"),
                    Some("abc"),
                ]),
                &DataType::Utf8View,
            )?,
        ),
    ])?;
    let session = tables(
        batch,
        r#"COPY (
            SELECT "RowId", CAST("Body" AS INT) AS "Body" FROM memory_rows WHERE "RowId" < 4
        ) TO '/text/' STORED AS vortex"#,
    )
    .await?;
    // Only the integer file needs a DataFusion filter after decoding.
    session
        .sql(
            r#"COPY (SELECT * FROM memory_rows WHERE "RowId" >= 4)
        TO '/text/more.vortex' STORED AS vortex"#,
        )
        .await?
        .collect()
        .await?;
    for filter in [
        r#"ends_with("Body", '1')"#,
        r#"contains("Body", '31') AND "RowId" > 1"#,
        r#"strpos("Body", '1') = 2"#,
        r#"contains("Body", '2') OR "RowId" = 3"#,
    ] {
        compare(&session, filter, Placement::Scan).await?;
    }
    for sql in [
        r#"SELECT "RowId" + 1 AS "Body" FROM file_rows WHERE ends_with("Body", '1') ORDER BY "RowId""#,
        r#"SELECT count(*) FROM file_rows WHERE ends_with("Body", '1')"#,
        r#"SELECT lower("Body") AS l FROM file_rows WHERE ends_with("Body", '1') ORDER BY "RowId""#,
        r#"SELECT count(*) FROM (SELECT "RowId" FROM file_rows
            WHERE "RowId" < 4 AND ends_with("Body", '1') LIMIT 1)"#,
    ] {
        assert_eq!(
            rows(&session, sql).await?,
            rows(&session, &sql.replace("file_rows", "memory_rows")).await?
        );
    }
    Ok(())
}

#[tokio::test]
async fn stored_types_vortex_rejects_are_filtered_after_decoding() -> anyhow::Result<()> {
    let json = |name: &str| {
        Field::new(name, DataType::Utf8View, true)
            .with_metadata([("ARROW:extension:name".to_owned(), "arrow.json".to_owned())])
    };
    let docs = cast(
        &StringArray::from(vec![Some(r#"{"a":"X"}"#), None, Some(r#"{"a":"y"}"#)]),
        &DataType::Utf8View,
    )?;
    let nested = StructArray::try_new(vec![json("doc")].into(), vec![Arc::clone(&docs)], None)?;
    let batch = RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("RowId", DataType::Int64, false),
            json("Body"),
            Field::new("Nested", nested.data_type().clone(), false),
            Field::new("Raw", DataType::Utf8, true),
            Field::new("Plain", DataType::Utf8View, true),
        ])),
        vec![
            Arc::new(Int64Array::from_iter_values(0..3)),
            docs,
            Arc::new(nested),
            Arc::new(StringArray::from(vec![Some("X"), None, Some("abc")])),
            cast(
                &StringArray::from(vec![Some("P"), Some("Q"), None]),
                &DataType::Utf8View,
            )?,
        ],
    )?;
    let session = tables(
        batch,
        r#"COPY (SELECT "RowId", "Body", "Nested", arrow_cast("Raw", 'Binary') AS "Raw", "Plain"
            FROM memory_rows) TO '/text/' STORED AS vortex"#,
    )
    .await?;
    for filter in [
        r#""Body" LIKE '%X%'"#,
        r#"coalesce("Body", '') LIKE '%X%'"#,
        r#"contains("Body", 'X')"#,
        r#"ends_with("Body", 'X"}')"#,
        r#"strpos("Body", 'X') = 7"#,
        r#"CAST(strpos("Nested"['doc'], 'X') AS BIGINT) + 1 = 8"#,
        r#"(CASE WHEN "RowId" = 0 THEN "Body" ELSE "Plain" END) LIKE '%X%'"#,
        r#"ends_with("Raw", 'X')"#,
        r#"contains("Raw", 'b')"#,
    ] {
        compare(&session, filter, Placement::PerFile).await?;
    }
    // The rest of the filter still runs in Vortex.
    compare(
        &session,
        r#"contains("Body", 'X') AND "RowId" < 2"#,
        Placement::Scan,
    )
    .await?;
    for sql in [
        r#"SELECT "RowId", lower("Body") AS l, contains("Raw", 'b') AS c,
            CAST(strpos("Nested"['doc'], 'X') AS BIGINT) + 1 AS p FROM file_rows ORDER BY "RowId""#,
        r#"SELECT count(*) FROM file_rows WHERE lower("Body") LIKE '%x%'"#,
    ] {
        assert_eq!(
            rows(&session, sql).await?,
            rows(&session, &sql.replace("file_rows", "memory_rows")).await?
        );
    }
    Ok(())
}
