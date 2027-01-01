// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

//! Persistent implementation of a Vortex table provider.
mod access_plan;
mod cache;
mod conjunct_evaluator;
#[cfg(test)]
mod decimal_round_trip;
mod write_observer;
pub use cache::CachedVortexMetadata;
pub use cache::synthetic_object_meta;
pub use conjunct_evaluator::{CachedTerm, KnownRows, RecordRows};
mod deferred_projection;
mod encode_lease;
mod format;
mod key_blocks;
mod live_filter;
pub mod metrics;
mod opener;
mod proven_true;
#[cfg(test)]
mod pushdown_differential;
mod reader;
mod segment_cache;
mod sink;
mod sorted_file;
mod source;
mod stream;
mod upload;

pub use access_plan::{
    VortexAccessPlan, VortexAccessPlanProvider, VortexConjunctEvaluator,
    VortexRuntimeAccessPlanProvider, exclude_by_index, include_by_index,
};
pub use encode_lease::EncodeLease;
pub use format::DEFAULT_FOOTER_INITIAL_READ_SIZE_BYTES;
pub use format::ProjectionPushdown;
pub use format::ScanConcurrency;
pub use format::VortexFormat;
pub use format::VortexFormatFactory;
pub use format::VortexTableOptions;
pub use format::WriteShardConfig;
pub use format::bounds_account_for_nan;
pub use format::column_stats;
pub use format::file_with_footer_bounds_for_pruning;
pub use format::footer_statistics;
pub use format::singleton_distinct_count;
pub use proven_true::CONJUNCTS_PROVEN_TRUE_METRIC;
pub use reader::open_object_meta;
pub use segment_cache::{
    cached_segment_count, install_process_segment_cache, process_segment_cache_capacity_bytes,
    register_segment_cache_metrics, segment_cache_hit_bytes,
};
pub use sink::MAX_REPORTED_PARTITION_KEY_BYTES;
pub use sink::PartitionEncoders;
pub use sorted_file::{SortedColumn, SortedFileOrder};
pub use source::VortexSource;
pub use upload::FileUpload;
pub use write_observer::VortexWriteObserver;

#[cfg(test)]
mod tests {

    use datafusion::arrow::util::pretty::pretty_format_batches;
    use datafusion_physical_plan::display::DisplayableExecutionPlan;
    use insta::assert_snapshot;
    use rstest::rstest;
    use vortex::VortexSessionDefault;
    use vortex::array::IntoArray;
    use vortex::array::arrays::ChunkedArray;
    use vortex::array::arrays::StructArray;
    use vortex::array::arrays::VarBinArray;
    use vortex::array::validity::Validity;
    use vortex::arrow::ExecuteArrowExt;
    use vortex::buffer::buffer;
    use vortex::expr::ArrayExprExt;
    use vortex::file::WriteOptionsSessionExt;
    use vortex::io::VortexWrite;
    use vortex::io::object_store::ObjectStoreWrite;
    use vortex::session::VortexSession;

    use crate::common_tests::TestSessionContext;

    #[rstest]
    #[tokio::test]
    async fn test_query_file(#[values(Some(1), None)] limit: Option<usize>) -> anyhow::Result<()> {
        let ctx = TestSessionContext::default();

        let session = VortexSession::default();

        let strings = ChunkedArray::from_iter([
            VarBinArray::from(vec!["ab", "foo", "bar", "baz"]).into_array(),
            VarBinArray::from(vec!["ab", "foo", "bar", "baz"]).into_array(),
        ])
        .into_array();

        let numbers = ChunkedArray::from_iter([
            buffer![1u32, 2, 3, 4].into_array(),
            buffer![5u32, 6, 7, 8].into_array(),
        ])
        .into_array();

        let st = StructArray::try_new(
            ["strings", "numbers"].into(),
            vec![strings, numbers],
            8,
            Validity::NonNullable,
        )?;

        let mut writer = ObjectStoreWrite::new(ctx.store.clone(), &"test.vortex".into()).await?;

        let summary = session
            .write_options()
            .write(&mut writer, st.into_array().to_array_stream())
            .await?;

        writer.shutdown().await?;

        assert_eq!(summary.row_count(), 8);

        let read_row_count = ctx
            .session
            .sql("SELECT * from '/test.vortex'")
            .await?
            .limit(0, limit)?
            .count()
            .await?;

        assert_eq!(read_row_count, limit.unwrap_or(8));

        Ok(())
    }

    /// A `Map` column has to survive a full write/read cycle through a Vortex file.
    ///
    /// Vortex has no `Map` dtype: it aliases the type to `List<Struct<keys, values>>` on
    /// write and rebuilds the map on read from the table's declared schema. Both halves of
    /// that alias live in the `spiceai/vortex` fork, and half of it has been lost across a
    /// fork re-cut once already (spiceai/spiceai#13524), which is only observable at
    /// runtime: the dtype conversion still accepts `Map`, so a table is created happily and
    /// then every write fails with "Array encoding not implemented for Arrow data type
    /// Map(...)". This test fails in Spice if either half goes missing again.
    #[tokio::test]
    async fn map_column_roundtrips_through_a_vortex_file() -> anyhow::Result<()> {
        use std::sync::Arc;

        use datafusion::arrow::array::Int32Array;
        use datafusion::arrow::array::RecordBatch;
        use datafusion::arrow::array::builder::MapBuilder;
        use datafusion::arrow::array::builder::MapFieldNames;
        use datafusion::arrow::array::builder::StringBuilder;
        use datafusion::arrow::datatypes::DataType;
        use datafusion::arrow::datatypes::Field;
        use datafusion::arrow::datatypes::Fields;
        use datafusion::arrow::datatypes::Schema;
        use datafusion::dataframe::DataFrameWriteOptions;
        use datafusion::datasource::listing::ListingOptions;
        use datafusion::datasource::listing::ListingTable;
        use datafusion::datasource::listing::ListingTableConfig;
        use datafusion::datasource::listing::ListingTableUrl;

        use crate::VortexFormat;

        let ctx = TestSessionContext::default();

        // The shape the HTTP connector produces for `response_headers`.
        let entries = Field::new(
            "entries",
            DataType::Struct(Fields::from(vec![
                Field::new("keys", DataType::Utf8, false),
                Field::new("values", DataType::Utf8, true),
            ])),
            false,
        );
        let map_type = DataType::Map(Arc::new(entries), false);
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("headers", map_type.clone(), true),
        ]));

        let names = MapFieldNames {
            entry: "entries".to_string(),
            key: "keys".to_string(),
            value: "values".to_string(),
        };
        let mut builder = MapBuilder::new(Some(names), StringBuilder::new(), StringBuilder::new());
        builder.keys().append_value("content-type");
        builder.values().append_value("application/json");
        builder.keys().append_value("etag");
        builder.values().append_value("\"abc\"");
        builder.append(true)?;
        builder.append(false)?;
        builder.keys().append_value("content-type");
        builder.values().append_value("text/plain");
        builder.append(true)?;
        let maps = builder.finish();

        // `RecordBatch::try_new` rejects a column whose type differs from the schema, which
        // is what checks that `MapBuilder` still names the entries and its fields
        // `entries`/`keys`/`values` the way the schema above declares.
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(Int32Array::from(vec![1, 2, 3])), Arc::new(maps)],
        )?;

        let format = Arc::new(VortexFormat::new(VortexSession::default()));
        let config = ListingTableConfig::new(ListingTableUrl::parse("file:///maps/")?)
            .with_listing_options(ListingOptions::new(format))
            .with_schema(Arc::clone(&schema));
        ctx.session
            .register_table("maps", Arc::new(ListingTable::try_new(config)?))?;

        ctx.session
            .read_batch(batch)?
            .write_table("maps", DataFrameWriteOptions::new())
            .await?;

        let read_back = ctx
            .session
            .sql("SELECT id, headers FROM maps ORDER BY id")
            .await?;
        assert_eq!(
            read_back.schema().field(1).data_type(),
            &map_type,
            "a map column must not read back as its List<Struct> storage"
        );

        // The snapshot pins every row, the null map included.
        let batches = read_back.collect().await?;
        assert_snapshot!(
            "map_column_roundtrip_result",
            pretty_format_batches(&batches)?
        );

        Ok(())
    }

    /// Timestamps at the edges of the `i64` range Arrow stores, the `9999-12-31` "no end
    /// date" sentinel included, have to write to and read back from a Vortex file.
    ///
    /// The fork's `vortex.timestamp` once bounded its scalars by Jiff's calendar range, which
    /// ends at 9999-12-30T22:00Z. Building a file's min/max statistics as scalars then failed
    /// the whole write with "Invalid timestamp scalar … is outside the instants a timestamp
    /// can represent", and a Cayenne dataset holding the sentinel never loaded. The filter
    /// checks that pruning on an out-of-calendar statistic still keeps the matching rows.
    #[rstest]
    #[case::seconds(datafusion::arrow::datatypes::TimeUnit::Second, &[-377_705_116_800, -62_135_596_800, 253_402_214_400, 253_402_300_799])]
    #[case::milliseconds(datafusion::arrow::datatypes::TimeUnit::Millisecond, &[-377_705_116_800_000, -62_135_596_800_000, 253_402_214_400_000, 253_402_300_799_999])]
    #[case::microseconds(datafusion::arrow::datatypes::TimeUnit::Microsecond, &[-377_705_116_800_000_000, -62_135_596_800_000_000, 253_402_214_400_000_000, 253_402_300_799_999_999])]
    #[case::nanoseconds(datafusion::arrow::datatypes::TimeUnit::Nanosecond, &[i64::MIN, -1, 0, i64::MAX])]
    // Day counts past `i32` (2^32 days is the first that datetime parts would truncate to 0),
    // so the write's compression has to keep these out of datetime parts.
    #[case::seconds_past_i32_days(datafusion::arrow::datatypes::TimeUnit::Second, &[i64::MIN, -371_085_174_374_400, 371_085_174_374_400, i64::MAX])]
    #[case::milliseconds_past_i32_days(datafusion::arrow::datatypes::TimeUnit::Millisecond, &[i64::MIN, -371_085_174_374_400_000, 371_085_174_374_400_000, i64::MAX])]
    #[tokio::test]
    async fn timestamps_at_the_type_limits_roundtrip_through_a_vortex_file(
        #[case] unit: datafusion::arrow::datatypes::TimeUnit,
        #[case] extremes: &[i64],
    ) -> anyhow::Result<()> {
        use std::sync::Arc;

        use datafusion::arrow::array::Int64Array;
        use datafusion::arrow::array::PrimitiveArray;
        use datafusion::arrow::array::RecordBatch;
        use datafusion::arrow::array::cast::AsArray;
        use datafusion::arrow::datatypes::DataType;
        use datafusion::arrow::datatypes::Field;
        use datafusion::arrow::datatypes::Int64Type;
        use datafusion::arrow::datatypes::Schema;
        use datafusion::dataframe::DataFrameWriteOptions;
        use datafusion::datasource::listing::ListingOptions;
        use datafusion::datasource::listing::ListingTable;
        use datafusion::datasource::listing::ListingTableConfig;
        use datafusion::datasource::listing::ListingTableUrl;

        use crate::VortexFormat;

        let ctx = TestSessionContext::default();
        let ts_type = DataType::Timestamp(unit, None);
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("ts", ts_type.clone(), false),
        ]));

        // Enough ordinary rows around the extremes that the column is a real chunk with
        // statistics, not a constant.
        let mut values: Vec<i64> = (0..2000_i64).collect();
        values.extend_from_slice(extremes);
        let ids: Vec<i64> = (0..i64::try_from(values.len())?).collect();
        let ts = datafusion::arrow::compute::cast(
            &PrimitiveArray::<Int64Type>::from(values.clone()),
            &ts_type,
        )?;
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(Int64Array::from(ids)), ts],
        )?;

        let format = Arc::new(VortexFormat::new(VortexSession::default()));
        let config = ListingTableConfig::new(ListingTableUrl::parse("file:///ts_limits/")?)
            .with_listing_options(ListingOptions::new(format))
            .with_schema(Arc::clone(&schema));
        ctx.session
            .register_table("ts_limits", Arc::new(ListingTable::try_new(config)?))?;
        ctx.session
            .read_batch(batch)?
            .write_table("ts_limits", DataFrameWriteOptions::new())
            .await?;

        let read_back = ctx
            .session
            .sql("SELECT arrow_cast(ts, 'Int64') FROM ts_limits ORDER BY id")
            .await?
            .collect()
            .await?;
        let read: Vec<i64> = read_back
            .iter()
            .flat_map(|b| b.column(0).as_primitive::<Int64Type>().values().to_vec())
            .collect();
        assert_eq!(read, values, "every stored instant reads back unchanged");

        // A filter above the largest ordinary value keeps exactly the rows past it, so the
        // file is not pruned on its out-of-calendar `max`.
        let max = *extremes.iter().max().expect("extremes");
        let above_ordinary = ctx
            .session
            .sql(&format!(
                "SELECT count(*) FROM ts_limits \
                 WHERE ts >= arrow_cast(arrow_cast({max}, 'Int64'), '{ts_type:?}')"
            ))
            .await?
            .collect()
            .await?;
        assert_eq!(
            above_ordinary[0]
                .column(0)
                .as_primitive::<Int64Type>()
                .value(0),
            1,
            "the largest instant matches its own filter"
        );

        Ok(())
    }

    #[tokio::test]
    async fn test_addition_pushdown() -> anyhow::Result<()> {
        let ctx = TestSessionContext::default();

        ctx.session
            .sql(
                "CREATE EXTERNAL TABLE written_data \
                    (a TINYINT NOT NULL) \
                STORED AS vortex \
                LOCATION '/test/'",
            )
            .await?;

        ctx.session
            .sql("INSERT INTO written_data VALUES (0), (1), (2), (3), (4)")
            .await?
            .collect()
            .await?;

        let result = ctx
            .session
            .sql("SELECT a, a + 5 as five, a + 6 as six FROM written_data WHERE a + 5 > 7")
            .await?
            .collect()
            .await?;

        assert_snapshot!("addition_pushdown_result", pretty_format_batches(&result)?);

        Ok(())
    }

    #[tokio::test]
    async fn create_table_ordered_by() -> anyhow::Result<()> {
        let ctx = TestSessionContext::default();

        // Vortex
        ctx.session
            .sql(
                "CREATE EXTERNAL TABLE my_tbl_vx \
                (c1 VARCHAR NOT NULL, c2 INT NOT NULL) \
                STORED AS vortex  \
                WITH ORDER (c1 ASC)
                LOCATION '/test/'",
            )
            .await?;

        ctx.session
            .sql("INSERT INTO my_tbl_vx VALUES ('air', 5), ('balloon', 42)")
            .await?
            .collect()
            .await?;

        ctx.session
            .sql("INSERT INTO my_tbl_vx VALUES ('zebra', 5)")
            .await?
            .collect()
            .await?;

        ctx.session
            .sql("INSERT INTO my_tbl_vx VALUES ('texas', 2000), ('alabama', 2000)")
            .await?
            .collect()
            .await?;

        let df = ctx
            .session
            .sql("SELECT * FROM my_tbl_vx ORDER BY c1 ASC limit 3")
            .await?;

        let physical_plan = ctx
            .session
            .state()
            .create_physical_plan(df.logical_plan())
            .await?;

        assert_snapshot!(
            "create_table_ordered_by_plan",
            DisplayableExecutionPlan::new(physical_plan.as_ref())
                .tree_render()
                .to_string()
        );

        let r = df.collect().await?;

        assert_snapshot!("create_table_ordered_by_result", pretty_format_batches(&r)?);

        Ok(())
    }

    /// Returns the indented physical plan for `sql`, used to assert whether a
    /// predicate pushed into the Vortex scan (shown as `predicate:` on the
    /// `DataSourceExec`) or was left in a `FilterExec` above it.
    pub(super) async fn physical_plan_display(
        session: &datafusion::prelude::SessionContext,
        sql: &str,
    ) -> anyhow::Result<String> {
        let df = session.sql(sql).await?;
        let plan = session
            .state()
            .create_physical_plan(df.logical_plan())
            .await?;
        Ok(DisplayableExecutionPlan::new(plan.as_ref())
            .indent(true)
            .to_string())
    }

    /// End-to-end coverage for `CAST(CASE ...)` pushdown and the `ELSE` guard.
    ///
    /// A non-elided type-changing cast over a `CASE` (`CAST(CASE ... AS DOUBLE)`)
    /// must push into the Vortex scan when the `CASE` has an `ELSE` branch, and
    /// must stay in a `FilterExec` above the scan when it does not (Vortex cannot
    /// represent a `CASE` without `ELSE`). Both must return identical, correct
    /// results across `NULL`s. Also guards that `coalesce(col, literal)` — which
    /// `DataFusion` lowers to a `CASE` — keeps pushing.
    #[tokio::test]
    async fn test_cast_case_and_coalesce_pushdown() -> anyhow::Result<()> {
        let ctx = TestSessionContext::default();

        ctx.session
            .sql(
                "CREATE EXTERNAL TABLE nums (id INT NOT NULL, v BIGINT) \
                STORED AS vortex LOCATION '/nums/'",
            )
            .await?;
        ctx.session
            .sql("INSERT INTO nums VALUES (1, 10), (2, NULL), (3, 5), (4, NULL), (5, 20)")
            .await?
            .collect()
            .await?;

        // 1. CAST(CASE ... ELSE ... AS DOUBLE) pushes into the scan.
        //    Per row: v>5 ? v : 0, cast to f64, keep when > 8.0.
        //    v=10→10 keep(1); NULL→0 drop; 5→0 drop; NULL→0 drop; 20→20 keep(5).
        let else_query = "SELECT id FROM nums \
             WHERE CAST(CASE WHEN v > 5 THEN v ELSE 0 END AS DOUBLE) > 8.0 ORDER BY id";
        let else_plan = physical_plan_display(&ctx.session, else_query).await?;
        assert!(
            else_plan.contains("predicate:") && !else_plan.contains("FilterExec"),
            "CAST(CASE ... ELSE) should push into the scan, got plan:\n{else_plan}"
        );
        let else_result = ctx.session.sql(else_query).await?.collect().await?;
        let else_fmt = pretty_format_batches(&else_result)?.to_string();
        assert_snapshot!("cast_case_else_result", else_fmt);

        // 2. CAST(CASE ... END AS DOUBLE) *without* ELSE must NOT push (the guard),
        //    but must return the same rows: v>5 ? v : NULL, cast, keep when > 8.0.
        //    NULL comparisons drop, so the matching rows are identical to case 1.
        let no_else_query = "SELECT id FROM nums \
             WHERE CAST(CASE WHEN v > 5 THEN v END AS DOUBLE) > 8.0 ORDER BY id";
        let no_else_plan = physical_plan_display(&ctx.session, no_else_query).await?;
        assert!(
            no_else_plan.contains("FilterExec") && !no_else_plan.contains("predicate:"),
            "CAST(CASE) without ELSE must stay in a FilterExec above the scan and must \
             NOT be pushed into the scan, got plan:\n{no_else_plan}"
        );
        let no_else_result = ctx.session.sql(no_else_query).await?.collect().await?;
        assert_eq!(
            else_fmt,
            pretty_format_batches(&no_else_result)?.to_string(),
            "ELSE and no-ELSE forms must return identical rows here"
        );

        // 3. coalesce(v, 0) is lowered by DataFusion to a CASE and still pushes.
        //    v ?? 0 > 8: 10 keep(1); NULL→0 drop; 5 drop; NULL→0 drop; 20 keep(5).
        let coalesce_query = "SELECT id FROM nums WHERE coalesce(v, 0) > 8 ORDER BY id";
        let coalesce_plan = physical_plan_display(&ctx.session, coalesce_query).await?;
        assert!(
            coalesce_plan.contains("predicate:") && !coalesce_plan.contains("FilterExec"),
            "coalesce(col, literal) should push into the scan, got plan:\n{coalesce_plan}"
        );
        let coalesce_result = ctx.session.sql(coalesce_query).await?.collect().await?;
        assert_eq!(
            else_fmt,
            pretty_format_batches(&coalesce_result)?.to_string(),
            "coalesce(v, 0) > 8 must match the CASE-based result"
        );

        Ok(())
    }

    /// Boolean `NOT` filters (including `col = false`, which `DataFusion`
    /// normalizes to `NOT col`) must push into the Vortex scan and must honor SQL
    /// three-valued logic — a `NULL` operand yields `NULL`, which `WHERE` treats
    /// as "not kept".
    #[tokio::test]
    async fn test_not_boolean_filter_pushes_down_and_handles_nulls() -> anyhow::Result<()> {
        let ctx = TestSessionContext::default();

        ctx.session
            .sql(
                "CREATE EXTERNAL TABLE flags (id INT NOT NULL, active BOOLEAN) \
                STORED AS vortex LOCATION '/flags/'",
            )
            .await?;

        ctx.session
            .sql(
                "INSERT INTO flags VALUES \
                    (1, true), (2, false), (3, NULL), (4, false), (5, true)",
            )
            .await?
            .collect()
            .await?;

        // The predicate must be pushed into the Vortex `DataSourceExec` (shown as
        // `predicate:` on the scan) and there must be no `FilterExec` re-applying it
        // above the scan — that is the whole point of the pushdown.
        let df = ctx
            .session
            .sql("SELECT id FROM flags WHERE NOT active")
            .await?;
        let plan = ctx
            .session
            .state()
            .create_physical_plan(df.logical_plan())
            .await?;
        let plan_display = DisplayableExecutionPlan::new(plan.as_ref())
            .indent(true)
            .to_string();
        assert!(
            plan_display.contains("predicate:") && plan_display.contains("vortex"),
            "NOT filter should push into the Vortex scan, got plan:\n{plan_display}"
        );
        assert!(
            !plan_display.contains("FilterExec"),
            "NOT filter should not leave a FilterExec above the scan, got plan:\n{plan_display}"
        );

        // Correctness across three-valued logic: true → dropped, false → kept,
        // NULL → dropped. Rows 2 and 4 (active = false) are the only matches.
        let result = ctx
            .session
            .sql("SELECT id FROM flags WHERE NOT active ORDER BY id")
            .await?
            .collect()
            .await?;
        let result_fmt = pretty_format_batches(&result)?.to_string();
        assert_snapshot!("not_boolean_filter_result", result_fmt);

        // `active = false` is simplified by DataFusion to `NOT active`; it must
        // return the identical set, proving the pushdown covers the common
        // boolean-equals-false shape too.
        let eq_false = ctx
            .session
            .sql("SELECT id FROM flags WHERE active = false ORDER BY id")
            .await?
            .collect()
            .await?;
        assert_eq!(
            result_fmt,
            pretty_format_batches(&eq_false)?.to_string(),
            "`active = false` must match `NOT active`"
        );

        Ok(())
    }

    /// `array_length` / `array_length(_, 1)` / `list_length` over a list column is rewritten
    /// to Vortex `list_length` and pushed into the scan. Port of spiraldb/vortex#8600.
    ///
    /// Semantics that must hold: `UInt64` length, `0` for a non-null empty list, `NULL` for
    /// a null list. The two-argument form with `dim > 1` must stay above the scan.
    #[tokio::test]
    async fn test_array_length_pushes_down_and_handles_empty_and_null() -> anyhow::Result<()> {
        let ctx = TestSessionContext::with_nested_functions(true);

        ctx.session
            .sql(
                "CREATE EXTERNAL TABLE list_test (id INT NOT NULL, a INT[], b INT[]) \
                STORED AS vortex LOCATION '/list_test/'",
            )
            .await?;
        ctx.session
            .sql(
                "INSERT INTO list_test VALUES \
                    (1, [10, 20, 30], [1]), \
                    (2, [40, 50, 60, 70], [2, 3]), \
                    (3, [80], [4, 5, 6]), \
                    (4, [90, 100, 110, 120, 130], [7, 8, 9, 10]), \
                    (5, [140, 150], []), \
                    (6, NULL, [1, 2])",
            )
            .await?
            .collect()
            .await?;

        // Projection: `array_length` on both list columns must be handed to the Vortex
        // scan (on the DataSourceExec line, not a ProjectionExec above it) and return
        // exact lengths — including 0 for the empty `b` on row 5 and NULL for the
        // null `a` on row 6.
        let proj_query = "SELECT id, array_length(a) AS len_a, array_length(b) AS len_b FROM list_test ORDER BY id";
        let proj_plan = physical_plan_display(&ctx.session, proj_query).await?;
        let scan_line = proj_plan
            .lines()
            .find(|line| line.contains("DataSourceExec") && line.contains("file_type=vortex"));
        assert!(
            scan_line.is_some_and(|line| line.contains("array_length("))
                && !proj_plan.contains("ProjectionExec"),
            "array_length must appear on the Vortex scan itself, with no ProjectionExec above it, got plan:\n{proj_plan}"
        );
        let proj_result = ctx.session.sql(proj_query).await?.collect().await?;
        assert_snapshot!(
            "array_length_pushdown_result",
            pretty_format_batches(&proj_result)?
        );

        // `array_length(a, 1)` is equivalent and must return the same `a` lengths.
        let dim1_result = ctx
            .session
            .sql("SELECT id, array_length(a, 1) AS len_a, array_length(b) AS len_b FROM list_test ORDER BY id")
            .await?
            .collect()
            .await?;
        assert_eq!(
            pretty_format_batches(&proj_result)?.to_string(),
            pretty_format_batches(&dim1_result)?.to_string(),
            "array_length(a, 1) must match array_length(a)"
        );

        // `list_length` is the registered SQL alias of `array_length`. Executing it
        // (not only `array_length`) is what fails if `register_all` drops the alias.
        let alias_result = ctx
            .session
            .sql("SELECT id, list_length(a) AS len_a, list_length(b) AS len_b FROM list_test ORDER BY id")
            .await?
            .collect()
            .await?;
        assert_eq!(
            pretty_format_batches(&proj_result)?.to_string(),
            pretty_format_batches(&alias_result)?.to_string(),
            "list_length must match array_length"
        );

        // Filter: `array_length(a) >= 4` must push into the scan and drop the empty
        // and null lists (NULL comparisons are not kept).
        let filter_query = "SELECT id FROM list_test WHERE array_length(a) >= 4 ORDER BY id";
        let filter_plan = physical_plan_display(&ctx.session, filter_query).await?;
        assert!(
            filter_plan.contains("predicate:") && !filter_plan.contains("FilterExec"),
            "array_length filter should push into the Vortex scan, got plan:\n{filter_plan}"
        );
        let filter_result = ctx.session.sql(filter_query).await?.collect().await?;
        assert_snapshot!(
            "array_length_filter_pushdown_result",
            pretty_format_batches(&filter_result)?
        );

        // A CASE whose branches are list literals is list-typed, but those literals
        // cannot convert to Vortex scalars. The query must still plan and run by
        // keeping `array_length` above the scan rather than failing at convert time.
        let case_query = "SELECT id FROM list_test \
            WHERE array_length(CASE WHEN id = 1 THEN [10, 20] ELSE a END) >= 2 \
            ORDER BY id";
        let case_plan = physical_plan_display(&ctx.session, case_query).await?;
        assert!(
            case_plan.contains("FilterExec"),
            "array_length(CASE of list literals) must stay above the scan, got plan:\n{case_plan}"
        );
        let case_result = ctx.session.sql(case_query).await?.collect().await?;
        assert_snapshot!(
            "array_length_case_list_literals_result",
            pretty_format_batches(&case_result)?
        );

        // A CASE whose WHEN uses `~` (RegexMatch) is list-typed when both branches
        // are lists, but convert() rejects RegexMatch. Use a pattern DataFusion
        // does not fold to `id = …`, so the physical plan still carries RegexMatch.
        // The query must still plan and run by keeping `array_length` above the scan.
        let regex_query = "SELECT id FROM list_test \
            WHERE array_length(CASE WHEN CAST(id AS VARCHAR) ~ '^[0-9]+$' THEN a ELSE b END) >= 2 \
            ORDER BY id";
        let regex_plan = physical_plan_display(&ctx.session, regex_query).await?;
        assert!(
            regex_plan.contains("FilterExec"),
            "array_length(CASE with RegexMatch WHEN) must stay above the scan, got plan:\n{regex_plan}"
        );
        let regex_result = ctx.session.sql(regex_query).await?.collect().await?;
        assert_snapshot!(
            "array_length_case_regex_when_result",
            pretty_format_batches(&regex_result)?
        );

        // `array_length(a, 2)` has multidimensional semantics that `list_length` does
        // not model, so it must stay in a FilterExec above the scan.
        let dim2_query = "SELECT id FROM list_test WHERE array_length(a, 2) >= 4 ORDER BY id";
        let dim2_plan = physical_plan_display(&ctx.session, dim2_query).await?;
        assert!(
            dim2_plan.contains("FilterExec") && !dim2_plan.contains("predicate:"),
            "array_length(arr, 2) must stay in a FilterExec above the scan, got plan:\n{dim2_plan}"
        );

        Ok(())
    }

    /// Doc example: demonstrates creating, writing, reading, and filtering a Vortex table.
    #[tokio::test]
    async fn doc_example() -> anyhow::Result<()> {
        // [setup]
        use std::sync::Arc;

        use datafusion::datasource::provider::DefaultTableFactory;
        use datafusion::execution::SessionStateBuilder;
        use datafusion::prelude::SessionContext;
        use datafusion_common::GetExt;
        use object_store::memory::InMemory;

        use crate::VortexFormatFactory;

        let factory = Arc::new(VortexFormatFactory::new());
        let state = SessionStateBuilder::new()
            .with_default_features()
            .with_table_factory(
                factory.get_ext().to_uppercase(),
                Arc::new(DefaultTableFactory::new()),
            )
            .with_file_formats(vec![factory])
            .build();
        let ctx = SessionContext::new_with_state(state).enable_url_table();
        // [setup]

        // Register an in-memory object store for the test.
        let store = Arc::new(InMemory::new());
        ctx.register_object_store(
            &url::Url::try_from("file://").expect("file:// should parse as a URL"),
            store,
        );

        // [create]
        ctx.sql(
            "CREATE EXTERNAL TABLE my_table \
                (name VARCHAR NOT NULL, age INT NOT NULL) \
            STORED AS vortex \
            LOCATION '/demo/'",
        )
        .await?;
        // [create]

        // [write]
        ctx.sql(
            "INSERT INTO my_table VALUES \
                ('Alice', 30), ('Bob', 25), ('Charlie', 35), ('Diana', 28)",
        )
        .await?
        .collect()
        .await?;
        // [write]

        // [query]
        let result = ctx
            .sql("SELECT name, age FROM my_table WHERE age > 28 ORDER BY age")
            .await?
            .collect()
            .await?;
        // [query]

        assert_snapshot!("doc_example_result", pretty_format_batches(&result)?);

        Ok(())
    }

    /// Regression test for spiceai/vortex#51: casts of `DECIMAL` columns to
    /// primitive floating-point arrays must apply the decimal scale and
    /// preserve validity through our vendored DataFusion adapter.
    #[tokio::test]
    async fn test_decimal_to_float_cast_applies_scale() -> anyhow::Result<()> {
        let ctx = TestSessionContext::default();

        ctx.session
            .sql(
                "CREATE EXTERNAL TABLE amounts \
                    (amount DECIMAL(15, 2)) \
                STORED AS vortex \
                LOCATION '/decimal_cast/'",
            )
            .await?;

        ctx.session
            .sql(
                "INSERT INTO amounts VALUES \
                    (CAST(1.23 AS DECIMAL(15, 2))), \
                    (CAST(-4.56 AS DECIMAL(15, 2))), \
                    (NULL), \
                    (CAST(100.00 AS DECIMAL(15, 2)))",
            )
            .await?
            .collect()
            .await?;

        let result = ctx
            .session
            .sql(
                "SELECT CAST(amount AS DOUBLE) AS amount_f64 \
                 FROM amounts ORDER BY amount NULLS LAST",
            )
            .await?
            .collect()
            .await?;

        assert_snapshot!(
            "decimal_to_float_cast_result",
            pretty_format_batches(&result)?
        );

        Ok(())
    }

    /// Run `sql` and read the single `Int64` it returns.
    ///
    /// The fork guards below assert counts rather than rendered batches on purpose: a
    /// snapshot can be regenerated, and a guard that a lost patch can be made to pass
    /// by re-recording it guards nothing.
    async fn scalar_count(ctx: &TestSessionContext, sql: &str) -> anyhow::Result<i64> {
        use datafusion::arrow::array::AsArray as _;
        use datafusion::arrow::datatypes::Int64Type;

        let batches = ctx.session.sql(sql).await?.collect().await?;
        let total = batches
            .iter()
            .flat_map(|batch| {
                batch
                    .column(0)
                    .as_primitive::<Int64Type>()
                    .iter()
                    .flatten()
                    .collect::<Vec<_>>()
            })
            .sum();
        Ok(total)
    }

    /// Check the date conversion on rows separately from the scan filter and its statistics.
    #[test]
    fn test_date_to_timestamp_extension_cast() -> anyhow::Result<()> {
        use std::sync::Arc;

        use datafusion::arrow::array::{Array as _, ArrayRef, AsArray as _, Date32Array};
        use datafusion::arrow::datatypes::{DataType, Field, TimeUnit, TimestampMillisecondType};
        use vortex::array::VortexSessionExecute;
        use vortex::arrow::ArrowSessionExt;
        use vortex::dtype::Nullability;
        use vortex::expr::root;

        let session = VortexSession::default();

        // 1970-01-01, 2024-01-15, and a NULL, so the cast has to carry validity as
        // well as values.
        let dates: ArrayRef = Arc::new(Date32Array::from(vec![Some(0), Some(19_737), None]));
        let source = session.arrow().from_arrow_array(dates, true)?;

        let millis = DataType::Timestamp(TimeUnit::Millisecond, None);
        let target = session
            .arrow()
            .from_arrow_datatype(&millis, Nullability::Nullable)?;
        let cast = source.apply(&crate::convert::exprs::date_at_midnight(
            root(),
            vortex::extension::datetime::TimeUnit::Milliseconds,
        ))?;
        assert_eq!(
            cast.dtype(),
            &target,
            "the cast has to land on the target type"
        );

        // Read the values back rather than stopping at the type: a cast that lands
        // on `vortex.timestamp` and puts the wrong instants in it is the failure
        // this guard is for, and it would pass a type-and-length assertion.
        let arrow = cast.execute_arrow(
            Some(&Field::new("event_ts", millis, true)),
            &mut session.create_execution_ctx(),
        )?;
        let timestamps = arrow.as_primitive::<TimestampMillisecondType>();

        assert_eq!(timestamps.len(), 3, "the cast has to preserve every row");
        assert_eq!(timestamps.value(0), 0, "1970-01-01 is the epoch");
        assert_eq!(
            timestamps.value(1),
            1_705_276_800_000,
            "2024-01-15 is 19_737 days after the epoch, at midnight"
        );
        assert!(
            timestamps.is_null(2),
            "a NULL date has to stay NULL through the cast, not become the epoch"
        );

        Ok(())
    }

    /// Row counts alone cannot distinguish a pushed cast from one evaluated above the scan.
    async fn assert_date_cast_plan(
        ctx: &TestSessionContext,
        sql: &str,
        expected: &str,
    ) -> anyhow::Result<()> {
        let plan = ctx
            .session
            .state()
            .create_physical_plan(ctx.session.sql(sql).await?.logical_plan())
            .await?;
        let plan_display = DisplayableExecutionPlan::new(plan.as_ref())
            .indent(true)
            .to_string();
        assert!(
            plan_display.contains(expected),
            "expected {expected}, got plan:\n{plan_display}"
        );
        Ok(())
    }

    /// A midday bound prevents the optimizer from stripping the cast from the comparison.
    #[tokio::test]
    async fn a_pushed_down_date_to_timestamp_cast_returns_the_matching_rows() -> anyhow::Result<()>
    {
        let ctx = TestSessionContext::default();

        ctx.session
            .sql(
                "CREATE EXTERNAL TABLE events (event_date DATE) \
                STORED AS vortex LOCATION '/date_cast/'",
            )
            .await?;

        // One row before the bound, one on the same day as it but before the time of day,
        // a NULL, and one after: a filter that was dropped rather than evaluated would
        // return more than the one match.
        ctx.session
            .sql(
                "INSERT INTO events VALUES \
                    (DATE '1999-12-31'), (DATE '2024-01-15'), (NULL), (DATE '2024-03-01')",
            )
            .await?
            .collect()
            .await?;

        let sql = "SELECT count(*) FROM events \
                   WHERE CAST(event_date AS TIMESTAMP) > TIMESTAMP '2024-01-15 12:00:00'";

        assert_date_cast_plan(&ctx, sql, "predicate: CAST(event_date").await?;
        assert_eq!(
            scalar_count(&ctx, sql).await?,
            1,
            "only 2024-03-01 is after the bound"
        );

        Ok(())
    }

    /// Date64 has no SQL spelling. Write milliseconds directly and check DataFusion evaluates
    /// the row filter even when both file bounds are whole days.
    #[tokio::test]
    async fn a_date64_to_timestamp_cast_does_not_prune_the_matching_file() -> anyhow::Result<()> {
        use std::sync::Arc;

        use datafusion::arrow::array::{ArrayRef, Date64Array};
        use vortex::arrow::ArrowSessionExt;

        let ctx = TestSessionContext::default();
        let session = VortexSession::default();

        // 1999-12-31, 2024-01-15, NULL, 2024-03-01 as milliseconds since the epoch.
        let dates: ArrayRef = Arc::new(Date64Array::from(vec![
            Some(946_598_400_000i64),
            Some(1_705_276_800_000),
            None,
            Some(1_709_251_200_000),
        ]));
        let events = StructArray::try_new(
            ["event_date"].into(),
            vec![session.arrow().from_arrow_array(dates, true)?],
            4,
            Validity::NonNullable,
        )?;

        let mut writer = ObjectStoreWrite::new(ctx.store.clone(), &"date64.vortex".into()).await?;
        session
            .write_options()
            .write(&mut writer, events.into_array().to_array_stream())
            .await?;
        writer.shutdown().await?;

        let sql = "SELECT count(*) FROM '/date64.vortex' \
                   WHERE CAST(event_date AS TIMESTAMP) > TIMESTAMP '2024-01-15 12:00:00'";

        assert_date_cast_plan(&ctx, sql, "FilterExec: CAST(event_date").await?;
        assert_eq!(
            scalar_count(&ctx, sql).await?,
            1,
            "2024-03-01 matches, so the file cannot be pruned"
        );

        Ok(())
    }

    #[tokio::test]
    async fn date64_keeps_subday_milliseconds_between_whole_day_extrema() -> anyhow::Result<()> {
        use datafusion::arrow::array::{ArrayRef, Date64Array};
        use datafusion::arrow::compute::{cast, concat};
        use datafusion::arrow::datatypes::{DataType, TimeUnit};
        use std::sync::Arc;
        use vortex::arrow::ArrowSessionExt;

        let ctx = TestSessionContext::new(true);
        let session = VortexSession::default();
        let dates = Arc::new(Date64Array::from(vec![
            Some(0),
            Some(43_200_001),
            Some(86_400_000),
            None,
        ])) as ArrayRef;
        let expected = cast(&dates, &DataType::Timestamp(TimeUnit::Nanosecond, None))?;
        let events = StructArray::try_new(
            ["EventDate"].into(),
            vec![session.arrow().from_arrow_array(dates, true)?],
            4,
            Validity::NonNullable,
        )?;
        let mut writer = ObjectStoreWrite::new(ctx.store.clone(), &"subday.vortex".into()).await?;
        session
            .write_options()
            .write(&mut writer, events.into_array().to_array_stream())
            .await?;
        writer.shutdown().await?;
        let rows = ctx
            .session
            .sql(r#"SELECT CAST("EventDate" AS TIMESTAMP) FROM '/subday.vortex'"#)
            .await?
            .collect()
            .await?;
        let actual = concat(
            &rows
                .iter()
                .map(|rb| rb.column(0).as_ref())
                .collect::<Vec<_>>(),
        )?;
        assert_eq!(&actual, &expected);
        assert_eq!(scalar_count(&ctx, r#"SELECT count(*) FROM '/subday.vortex' WHERE CAST("EventDate" AS TIMESTAMP) > TIMESTAMP '1970-01-01 12:00:00'"#).await?, 2);
        Ok(())
    }

    #[tokio::test]
    async fn date_cast_checks_overflow_only_on_selected_rows() -> anyhow::Result<()> {
        let ctx = TestSessionContext::new(true);
        ctx.session
            .sql("CREATE EXTERNAL TABLE events (d DATE) STORED AS vortex LOCATION '/dates/'")
            .await?;
        ctx.session
            .sql("INSERT INTO events VALUES (DATE '2300-01-01'), (DATE '1970-01-02')")
            .await?
            .collect()
            .await?;
        let sql = "SELECT count(*) FROM events WHERE CASE WHEN d < DATE '2100-01-01' THEN CAST(d AS TIMESTAMP) ELSE TIMESTAMP '1970-01-01' END > TIMESTAMP '1970-01-01 12:00:00'";
        assert_eq!(scalar_count(&ctx, sql).await?, 1);
        let err = scalar_count(
            &ctx,
            "SELECT count(*) FROM events WHERE CAST(d AS TIMESTAMP) > TIMESTAMP '1970-01-01 12:00:00'",
        )
        .await
        .expect_err("the date exceeds the nanosecond range");
        // The file pruner can encounter the overflow before the row kernel does.
        let message = err.to_string();
        assert!(
            message.contains("Arithmetic overflow: Overflow happened on: 120530 * 86400000000000")
                || message.contains("The timestamp in ns is out of the i64 range."),
            "{message}"
        );
        Ok(())
    }

    /// A filter that casts an integer column to a string returns the matching rows.
    ///
    /// Vortex casts an integer to a string neither on a column's rows nor on the min/max
    /// statistics that prune zones, so the filter has to stay in `DataFusion`. The
    /// literals do not round-trip through an integer, so the optimizer cannot unwrap the
    /// cast into `k = <integer>`, and the table spans many zones.
    #[rstest]
    #[case::equality("CAST(k AS VARCHAR) = '03'", 0)]
    #[case::prefix("CAST(k AS VARCHAR) LIKE '19999%'", 11)]
    #[tokio::test]
    async fn an_integer_to_string_cast_filter_returns_the_matching_rows(
        #[case] filter: &str,
        #[case] expected: i64,
    ) -> anyhow::Result<()> {
        let ctx = TestSessionContext::default();

        ctx.session
            .sql(
                "CREATE EXTERNAL TABLE numbers (k BIGINT NOT NULL) \
                 STORED AS vortex LOCATION '/numbers/'",
            )
            .await?;
        ctx.session
            .sql("INSERT INTO numbers SELECT value FROM generate_series(1, 200000)")
            .await?
            .collect()
            .await?;

        let sql = format!("SELECT count(*) FROM numbers WHERE {filter}");
        assert_eq!(scalar_count(&ctx, &sql).await?, expected);

        Ok(())
    }

    /// A cast that `DataFusion` refuses for a value fails the query the same way when the
    /// filter reaches a Vortex table, and one that cannot fail is answered in the scan.
    ///
    /// Vortex answers `CAST(d AS BIGINT) > 0` without casting a `DECIMAL(19, 0)` of
    /// `10^19 - 1`, which is past `BIGINT`, and so returned that row where `DataFusion`'s
    /// cast fails the query. A cast that can fail for some value of its source type has to
    /// stay above the scan; a `BOOLEAN` to `INT` cast cannot, and is pushed down.
    #[tokio::test]
    async fn a_cast_that_can_fail_fails_the_query_instead_of_returning_rows() -> anyhow::Result<()>
    {
        let ctx = TestSessionContext::new(true);
        ctx.session
            .sql(
                "CREATE EXTERNAL TABLE casts (id INT NOT NULL, d DECIMAL(19, 0), b BOOLEAN) \
                 STORED AS vortex LOCATION '/casts/'",
            )
            .await?;
        insert_rows(
            &ctx,
            "casts",
            &[
                "1, 5, true",
                "2, -7, false",
                "3, NULL, NULL",
                "4, 9999999999999999999, true",
            ],
        )
        .await?;

        let overflow = "SELECT id FROM casts WHERE CAST(d AS BIGINT) > 0";
        let plan = physical_plan_display(&ctx.session, overflow).await?;
        assert!(
            !plan.contains("predicate:"),
            "a decimal to integer cast can fail, so it stays above the scan:\n{plan}"
        );
        let error = ctx
            .session
            .sql(overflow)
            .await?
            .collect()
            .await
            .expect_err("10^19 - 1 is past BIGINT, so the cast fails the query");
        assert!(
            error.to_string().contains("out of range"),
            "the cast's own error: {error}"
        );

        let boolean = "SELECT count(*) FROM casts WHERE CAST(b AS INT) = 1";
        let plan = physical_plan_display(&ctx.session, boolean).await?;
        assert!(
            plan.contains("predicate:"),
            "a boolean to integer cast cannot fail, so it is answered in the scan:\n{plan}"
        );
        assert_eq!(scalar_count(&ctx, boolean).await?, 2, "rows 1 and 4");
        Ok(())
    }

    /// A join of a Vortex table to a decimal key returns every match.
    ///
    /// `DataFusion` casts the Vortex table's key to a decimal, so the dynamic filter
    /// bounds `CAST(farm_id AS DECIMAL)`. Vortex evaluates that cast from an integer; it
    /// has none from a string, so that filter has to stay out of the scan.
    #[rstest]
    #[case::integer_key("BIGINT", "value % 360 + 1", true)]
    #[case::string_key("VARCHAR", "CAST(value % 360 + 1 AS VARCHAR)", false)]
    #[tokio::test]
    async fn a_join_on_a_decimal_key_returns_every_match(
        #[case] key_type: &str,
        #[case] key_value: &str,
        #[case] pushed: bool,
    ) -> anyhow::Result<()> {
        let ctx = TestSessionContext::default();

        ctx.session
            .sql(&format!(
                "CREATE EXTERNAL TABLE leads (farm_id {key_type} NOT NULL) \
                 STORED AS vortex LOCATION '/leads/'"
            ))
            .await?;
        ctx.session
            .sql(&format!(
                "INSERT INTO leads SELECT {key_value} FROM generate_series(1, 900)"
            ))
            .await?
            .collect()
            .await?;
        ctx.session
            .sql(
                "CREATE TABLE farms AS \
                 SELECT CAST(value AS DECIMAL(19, 0)) AS id FROM generate_series(1, 360)",
            )
            .await?
            .collect()
            .await?;

        let sql = "SELECT count(*) FROM leads l JOIN farms f ON f.id = l.farm_id";
        let plan = physical_plan_display(&ctx.session, sql).await?;
        assert_eq!(
            plan.contains("file_type=vortex, predicate: DynamicFilter"),
            pushed,
            "unexpected dynamic filter pushdown in plan:\n{plan}"
        );
        assert_eq!(scalar_count(&ctx, sql).await?, 900);

        Ok(())
    }

    /// Every `i64` is a nanosecond instant a timestamp scalar can carry, its floor included.
    ///
    /// The two guards above cover the fork's date-to-timestamp conversion; this one covers the
    /// range the converted value has to land inside. The fork validates a timestamp scalar
    /// against the timestamp's own range. Validating it by building a Jiff span instead — the
    /// span's nanosecond floor is one above `i64::MIN` — refuses 1677-09-21, an instant a
    /// `timestamp[ns]` column holds, so a file whose `min` statistic is that value fails to
    /// bind and the scan errors on data it can read. Losing only that half of the fork patch
    /// would leave both guards above passing.
    #[test]
    fn a_nanosecond_timestamp_scalar_spans_the_whole_i64_range() {
        use vortex::dtype::{DType, Nullability};
        use vortex::extension::datetime::{TimeUnit, Timestamp};
        use vortex::scalar::Scalar;

        let dtype =
            DType::Extension(Timestamp::new(TimeUnit::Nanoseconds, Nullability::Nullable).erased());

        for value in [i64::MIN, i64::MIN + 1, 0, i64::MAX] {
            let scalar = Scalar::try_new(dtype.clone(), Some(value.into())).unwrap_or_else(|err| {
                panic!("{value} nanoseconds is an instant a timestamp can represent: {err}")
            });
            // Rendering reaches the same value through a second path, which the fork also
            // keeps off Jiff spans. A `Display` impl cannot report a failure, so building one
            // on them turns this value into an abort rather than an error.
            assert!(
                !scalar.to_string().is_empty(),
                "{value} nanoseconds has to render"
            );
        }
    }

    /// A timestamp count that denotes no instant renders instead of taking the process down.
    ///
    /// The guard above covers nanoseconds, where the fix is that the whole `i64` is admitted.
    /// The other three units keep a Jiff span, so what the fork patch changes for them is that
    /// the span is built with the *checked* constructors and added with `checked_add`. Both of
    /// the unchecked forms abort, and a `Display` impl has no way to report a failure, so a
    /// re-cut that restored either one would panic on these — while the nanosecond guard above
    /// stayed green. `TimestampValue` is public, so these are reachable without a scalar.
    #[test]
    fn a_timestamp_count_that_is_not_an_instant_renders_instead_of_aborting() {
        use vortex::extension::datetime::TimestampValue;

        // Past the span range: the unchecked `Span` constructors abort here.
        assert_eq!(
            TimestampValue::Seconds(i64::MAX, None).to_string(),
            "9223372036854775807s"
        );
        assert_eq!(
            TimestampValue::Seconds(i64::MIN, None).to_string(),
            "-9223372036854775808s"
        );
        assert_eq!(
            TimestampValue::Milliseconds(i64::MAX, None).to_string(),
            "9223372036854775807ms"
        );
        assert_eq!(
            TimestampValue::Microseconds(i64::MAX, None).to_string(),
            "9223372036854775807\u{b5}s"
        );
        // Inside the span range but past the last instant: `Timestamp + Span` aborts here, so
        // this pins the second of the two abort paths.
        assert_eq!(
            TimestampValue::Seconds(253_402_300_800, None).to_string(),
            "253402300800s"
        );
        // An instant still renders as one rather than falling back.
        assert_eq!(
            TimestampValue::Seconds(1_709_251_200, None).to_string(),
            "2024-03-01T00:00:00Z"
        );
    }

    /// A large `IN` list has to stay evaluable.
    ///
    /// An `IN (…)` filter is pushed into the Vortex scan as one `list_contains`
    /// call, and Vortex evaluates it by OR-ing one equality array per list element.
    /// Upstream accumulates those into a left-deep chain, so a list of N elements
    /// builds a tree N deep and evaluating it recurses N frames — a large enough
    /// `IN` list overflows the stack and takes the process down. The fork balances
    /// the OR tree to depth `log2(N)` instead (fork PR #37).
    ///
    /// Losing the balance is invisible to the compiler: the same call, the same
    /// results for the small lists every other test uses. This one is sized past the
    /// point where a left-deep chain is a problem, so if the patch goes missing it
    /// stops passing — by failing, or by crashing the test binary, which `nextest`
    /// reports either way.
    #[tokio::test]
    async fn test_large_in_list_filter_pushdown_stays_evaluable() -> anyhow::Result<()> {
        // Deep enough that a left-deep OR chain is thousands of levels, small enough
        // that the balanced form is a handful of milliseconds.
        const IN_LIST_LEN: i32 = 8_192;
        // Rows are 0..ROWS. The IN list starts at ROWS / 2, so half of it matches a
        // row and half of it matches nothing — a list that matched everything would
        // pass on a filter that was dropped rather than evaluated.
        const ROWS: i32 = 2_048;

        let ctx = TestSessionContext::default();

        ctx.session
            .sql(
                "CREATE EXTERNAL TABLE ids \
                    (id INT NOT NULL) \
                STORED AS vortex \
                LOCATION '/large_in_list/'",
            )
            .await?;

        let values = (0..ROWS)
            .map(|id| format!("({id})"))
            .collect::<Vec<_>>()
            .join(", ");
        ctx.session
            .sql(&format!("INSERT INTO ids VALUES {values}"))
            .await?
            .collect()
            .await?;

        let in_list = (0..IN_LIST_LEN)
            .map(|offset| (ROWS / 2 + offset).to_string())
            .collect::<Vec<_>>()
            .join(", ");
        let matched = scalar_count(
            &ctx,
            &format!("SELECT count(*) FROM ids WHERE id IN ({in_list})"),
        )
        .await?;

        assert_eq!(
            matched,
            i64::from(ROWS / 2),
            "the IN list covers the upper half of the rows and nothing else"
        );

        // The same depth against a DECIMAL column, which is what still reaches
        // the OR tree this test exists for. A primitive list this long is
        // answered by a set probe, and the probe does not cover decimals, so the
        // whole list goes back to OR-ing one equality per element — the form
        // whose right-leaning shape blew the stack. Without this arm the
        // assertion above passes on a build that never constructs the tree.
        ctx.session
            .sql(
                "CREATE EXTERNAL TABLE amounts \
                    (amount DECIMAL(12, 2) NOT NULL) \
                STORED AS vortex \
                LOCATION '/large_in_list_decimal/'",
            )
            .await?;

        let decimal_values = (0..ROWS)
            .map(|id| format!("({id}.00)"))
            .collect::<Vec<_>>()
            .join(", ");
        ctx.session
            .sql(&format!("INSERT INTO amounts VALUES {decimal_values}"))
            .await?
            .collect()
            .await?;

        let decimal_in_list = (0..IN_LIST_LEN)
            .map(|offset| format!("{}.00", ROWS / 2 + offset))
            .collect::<Vec<_>>()
            .join(", ");
        let matched_decimal = scalar_count(
            &ctx,
            &format!("SELECT count(*) FROM amounts WHERE amount IN ({decimal_in_list})"),
        )
        .await?;

        assert_eq!(
            matched_decimal,
            i64::from(ROWS / 2),
            "the decimal IN list covers the upper half of the rows and nothing else"
        );

        Ok(())
    }

    /// Create a one-column Vortex table at its own location and fill it, one row
    /// per value, in the order given.
    async fn one_column_table(
        ctx: &TestSessionContext,
        table: &str,
        sql_type: &str,
        rows: &[&str],
    ) -> anyhow::Result<()> {
        ctx.session
            .sql(&format!(
                "CREATE EXTERNAL TABLE {table} (v {sql_type} NOT NULL) \
                 STORED AS vortex \
                 LOCATION '/{table}/'"
            ))
            .await?;
        insert_rows(ctx, table, rows).await
    }

    /// Append `rows` to `table` in one statement, which the sink writes as one file.
    pub(super) async fn insert_rows(
        ctx: &TestSessionContext,
        table: &str,
        rows: &[&str],
    ) -> anyhow::Result<()> {
        let values = rows
            .iter()
            .map(|value| format!("({value})"))
            .collect::<Vec<_>>()
            .join(", ");
        ctx.session
            .sql(&format!("INSERT INTO {table} VALUES {values}"))
            .await?
            .collect()
            .await?;
        Ok(())
    }

    /// Count the rows of `table` whose only column is in `elements`, and assert on
    /// the way that the filter reached the Vortex scan rather than a `FilterExec`
    /// above it.
    ///
    /// The assertion is what keeps the guards below honest: an `IN` list DataFusion
    /// answers for itself exercises none of the fork's code, and would leave them
    /// passing on a pin that had lost the patch entirely.
    async fn pushed_down_in_list_count(
        ctx: &TestSessionContext,
        table: &str,
        elements: &[&str],
    ) -> anyhow::Result<i64> {
        let sql = format!(
            "SELECT count(*) FROM {table} WHERE v IN ({})",
            elements.join(", ")
        );
        let plan = physical_plan_display(&ctx.session, &sql).await?;
        assert!(
            plan.contains("predicate:"),
            "the IN list has to be pushed into the Vortex scan for this to guard \
             anything, but the plan left it above the scan:\n{plan}"
        );
        scalar_count(ctx, &sql).await
    }

    /// A null in an `IN` list must not cost the list its other elements.
    ///
    /// This is a regression test first and a fork guard second, because writing the
    /// fork guard is what found the regression. `WHERE v IN (NULL, 10, 30, 50)`
    /// against a Vortex-backed column panicked the scan on the pin this was written
    /// against:
    ///
    /// ```text
    /// vortex-array/src/scalar/constructor.rs:151:
    ///   Other error: tried to create list of i64? with values of type i64
    /// ```
    ///
    /// `Scalar::list` compares each element's dtype against the list's element
    /// dtype including nullability and panics on a mismatch, and the converter
    /// declared that dtype from the *first* element. DataFusion types a NULL in an
    /// `IN` list as a nullable value of the list's type and the elements that carry
    /// a value as non-nullable, so any list holding both disagreed with its own
    /// declared type — whichever came first — and the panic surfaced as a panicked
    /// task, not an error the query could report. Each placement below is its own
    /// case for that reason.
    ///
    /// The fork's half is what the list falls back to once it is built. A null is
    /// not a key on any probe path, so fork PR #95 sends a list holding one back to
    /// the OR-of-equalities form before anything is decoded or keyed; a probe that
    /// keyed such a list anyway would be a key short and would answer `false` for
    /// rows matching a later element, which is rows silently dropped.
    ///
    /// SQL's own answer is the assertion: a null element makes a non-match UNKNOWN
    /// rather than false, which `WHERE` discards either way, so the count is of the
    /// rows matching the list's other elements — the same count the list gives
    /// without the null at all, which is the comparison each case makes.
    #[tokio::test]
    async fn an_in_list_holding_a_null_still_answers_its_other_elements() -> anyhow::Result<()> {
        let ctx = TestSessionContext::default();

        one_column_table(
            &ctx,
            "null_element_i64",
            "BIGINT",
            &["10", "20", "30", "40", "50"],
        )
        .await?;
        one_column_table(
            &ctx,
            "null_element_timestamp",
            "TIMESTAMP",
            &[
                "TIMESTAMP '2024-01-01 00:00:00'",
                "TIMESTAMP '2024-01-02 00:00:00'",
                "TIMESTAMP '2024-01-03 00:00:00'",
                "TIMESTAMP '2024-01-04 00:00:00'",
                "TIMESTAMP '2024-01-05 00:00:00'",
            ],
        )
        .await?;

        let without_null =
            pushed_down_in_list_count(&ctx, "null_element_i64", &["10", "30", "50"]).await?;
        assert_eq!(
            without_null, 3,
            "the list selects the first, third and fifth row"
        );

        // Where the null sits decides which element disagrees with the dtype the
        // list is built with, so each placement is its own case. Four elements
        // once the null is counted, which also puts the list past the probe's
        // threshold and so exercises the null fallback rather than missing it.
        for elements in [
            ["NULL", "10", "30", "50"],
            ["10", "NULL", "30", "50"],
            ["10", "30", "50", "NULL"],
        ] {
            let with_null = pushed_down_in_list_count(&ctx, "null_element_i64", &elements).await?;
            assert_eq!(
                with_null, without_null,
                "a null element selects no row of its own and takes none away, \
                 wherever it sits in the list: {elements:?}"
            );
        }

        // A `TIMESTAMP` column is the `vortex.timestamp` extension type, whose
        // elements are unwrapped to their storage values before the list is keyed,
        // so it reaches the null through one more layer than the arms above.
        let timestamps_with_null = pushed_down_in_list_count(
            &ctx,
            "null_element_timestamp",
            &[
                "NULL",
                "TIMESTAMP '2024-01-01 00:00:00'",
                "TIMESTAMP '2024-01-03 00:00:00'",
                "TIMESTAMP '2024-01-05 00:00:00'",
            ],
        )
        .await?;
        assert_eq!(
            timestamps_with_null, 3,
            "a null element leaves a timestamp list selecting its other three"
        );

        // And a `Utf8` column, which is keyed as bytes rather than as a primitive.
        one_column_table(
            &ctx,
            "null_element_utf8",
            "VARCHAR",
            &["'alpha'", "'bravo'", "'charlie'", "'delta'", "'echo'"],
        )
        .await?;
        let text_with_null = pushed_down_in_list_count(
            &ctx,
            "null_element_utf8",
            &["'alpha'", "'charlie'", "NULL", "'echo'"],
        )
        .await?;
        assert_eq!(
            text_with_null, 3,
            "a null element leaves a text list selecting its other three"
        );

        Ok(())
    }

    /// A write in a sorted order records the order in its files' footers only for rows in that
    /// order. Rows out of order, within a batch or across two, fail the write, and none of its
    /// files is left behind to be read as sorted.
    #[tokio::test]
    async fn a_sorted_write_attests_only_rows_in_order() -> anyhow::Result<()> {
        use std::sync::Arc;

        use datafusion::arrow::array::{Int64Array, RecordBatch};
        use datafusion::arrow::compute::SortOptions;
        use datafusion::arrow::datatypes::{DataType, Field, Schema};
        use datafusion::dataframe::DataFrameWriteOptions;
        use datafusion::datasource::listing::{
            ListingOptions, ListingTable, ListingTableConfig, ListingTableUrl,
        };
        use futures::TryStreamExt;
        use object_store::path::Path;

        use crate::{SortedColumn, SortedFileOrder, VortexFormat};

        let ctx = TestSessionContext::default();
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
        let order = SortedFileOrder::new(vec![SortedColumn {
            name: "id".to_string(),
            options: SortOptions {
                descending: false,
                nulls_first: false,
            },
        }])
        .expect("an order over one column");
        let format =
            Arc::new(VortexFormat::new(VortexSession::default()).with_sorted_files(order.clone()));

        let cases: [(&str, Vec<Vec<i64>>, bool); 3] = [
            ("in_order", vec![vec![1, 2, 2], vec![3, 5]], true),
            ("within_a_batch", vec![vec![1, 3, 2, 5]], false),
            ("across_batches", vec![vec![1, 2], vec![0, 3]], false),
        ];
        for (name, batches, in_order) in cases {
            let config =
                ListingTableConfig::new(ListingTableUrl::parse(format!("file:///{name}/"))?)
                    .with_listing_options(ListingOptions::new(Arc::clone(&format)
                        as Arc<dyn datafusion::datasource::file_format::FileFormat>))
                    .with_schema(Arc::clone(&schema));
            ctx.session
                .register_table(name, Arc::new(ListingTable::try_new(config)?))?;
            let batches = batches
                .into_iter()
                .map(|ids| {
                    RecordBatch::try_new(Arc::clone(&schema), vec![Arc::new(Int64Array::from(ids))])
                })
                .collect::<Result<Vec<_>, _>>()?;
            let written = ctx
                .session
                .read_batches(batches)?
                .write_table(name, DataFrameWriteOptions::new())
                .await;
            let files: Vec<_> = ctx
                .store
                .list(Some(&Path::from(name)))
                .try_collect()
                .await?;
            if in_order {
                written?;
                assert!(!files.is_empty(), "{name}: the write left no file");
                assert!(
                    format
                        .files_attest_sorted(&ctx.session.state(), &ctx.store, files, &order)
                        .await?,
                    "{name}: rows in order are attested"
                );
            } else {
                let error = written.expect_err("rows out of order fail the write");
                assert!(
                    error.to_string().contains("Failed to write a sorted file"),
                    "{name}: {error}"
                );
                assert!(files.is_empty(), "{name}: the failed write left {files:?}");
            }
        }
        Ok(())
    }

    /// Guard for spiceai/vortex#111 (`WeakArraySlot` in `FlatReader` and `DictReader`):
    /// a long-lived `LayoutReader` must release segment buffers once active chunk reads drop.
    #[tokio::test]
    async fn layout_reader_releases_flat_and_dict_segments_after_reads_drop() -> anyhow::Result<()>
    {
        use std::sync::Arc;
        use std::sync::atomic::{AtomicUsize, Ordering};

        use bytes::Bytes;
        use futures::FutureExt;
        use vortex::array::MaskFuture;
        use vortex::array::arrays::PrimitiveArray;
        use vortex::array::buffer::BufferHandle;
        use vortex::buffer::{ByteBuffer, ByteBufferMut};
        use vortex::dtype::{DType, Nullability};
        use vortex::expr::{eq, get_item, lit, root};
        use vortex::file::OpenOptionsSessionExt;
        use vortex::layout::segments::{SegmentFuture, SegmentId, SegmentSource};

        struct TrackedOwner {
            buf: ByteBuffer,
            live: Arc<AtomicUsize>,
        }

        impl AsRef<[u8]> for TrackedOwner {
            fn as_ref(&self) -> &[u8] {
                self.buf.as_slice()
            }
        }

        impl Drop for TrackedOwner {
            fn drop(&mut self) {
                self.live.fetch_sub(1, Ordering::SeqCst);
            }
        }

        struct TrackedSegmentSource {
            inner: Arc<dyn SegmentSource>,
            requests: Arc<AtomicUsize>,
            live: Arc<AtomicUsize>,
        }

        impl SegmentSource for TrackedSegmentSource {
            fn request(&self, id: SegmentId) -> SegmentFuture {
                self.requests.fetch_add(1, Ordering::SeqCst);
                let live = Arc::clone(&self.live);
                let fut = self.inner.request(id);
                async move {
                    let handle = fut.await?;
                    let host = handle.to_host().await;
                    let alignment = host.alignment();
                    let owned = ByteBuffer::copy_from_aligned(host.as_slice(), alignment);
                    live.fetch_add(1, Ordering::SeqCst);
                    let tracked = ByteBuffer::from_bytes_aligned(
                        Bytes::from_owner(TrackedOwner { buf: owned, live }),
                        alignment,
                    );
                    Ok(BufferHandle::new_host(tracked))
                }
                .boxed()
            }
        }

        let session = VortexSession::default();
        let row_count = 16_384usize;
        let templates = [
            "service=api level=info msg=request_completed",
            "service=api level=warn msg=slow_upstream",
            "service=api level=error msg=timeout",
            "service=ingest level=info msg=batch_flushed",
        ];
        let ids = PrimitiveArray::from_iter(
            (0..row_count as u64).map(|i| i.wrapping_mul(2_654_435_761) ^ 0x55aa),
        )
        .into_array();
        let bodies = VarBinArray::from_iter(
            (0..row_count).map(|i| Some(templates[i % templates.len()])),
            DType::Utf8(Nullability::NonNullable),
        )
        .into_array();
        let table = StructArray::try_new(
            ["id", "body"].into(),
            vec![ids, bodies],
            row_count,
            Validity::NonNullable,
        )?;

        let mut bytes = ByteBufferMut::empty();
        session
            .write_options()
            .write(&mut bytes, table.into_array().to_array_stream())
            .await?;

        let requests = Arc::new(AtomicUsize::new(0));
        let live = Arc::new(AtomicUsize::new(0));
        let base_file = session.open_options().open_buffer(bytes.freeze())?;
        assert!(
            base_file
                .footer()
                .layout()
                .depth_first_traversal()
                .any(|node| node.is_ok_and(|l| l.encoding_id().as_ref() == "vortex.dict")),
            "expected writer to produce a DictLayout for repetitive body strings"
        );
        let tracked_source: Arc<dyn SegmentSource> = Arc::new(TrackedSegmentSource {
            inner: base_file.segment_source(),
            requests: Arc::clone(&requests),
            live: Arc::clone(&live),
        });
        let file = base_file.with_segment_source(tracked_source);
        let layout_reader = file.layout_reader()?;

        let proj = root().bind(layout_reader.dtype())?;
        let pred = eq(
            get_item("body", root()),
            lit("service=api level=error msg=timeout"),
        )
        .bind(layout_reader.dtype())?;

        // Read both Flat (`id`) and Dict (`body`) columns via projection and filter, then drop
        // all returned outputs while `layout_reader` stays alive.
        let mask = layout_reader
            .filter_evaluation(
                &(0..row_count as u64),
                &pred,
                MaskFuture::new_true(row_count),
            )?
            .await?;
        assert_eq!(mask.true_count(), row_count / templates.len());
        let projected = layout_reader
            .projection_evaluation(&(0..row_count as u64), &proj, MaskFuture::ready(mask))?
            .await?;
        assert_eq!(projected.len(), row_count / templates.len());
        assert!(
            live.load(Ordering::SeqCst) > 0,
            "active projected arrays must hold tracked segment buffers before drop"
        );
        drop(projected);

        assert!(
            requests.load(Ordering::SeqCst) > 0,
            "tracked segment source must have served segment reads"
        );
        assert_eq!(
            live.load(Ordering::SeqCst),
            0,
            "LayoutReader retained segment buffers after active chunk reads dropped"
        );
        drop(layout_reader);
        Ok(())
    }

    /// Guard for the fork's static file-statistics proof (`FileStatsLayoutReader`): a polled
    /// pruning request caches its proof for later requests with the same filter.
    #[tokio::test]
    async fn a_cached_file_statistics_proof_prunes_without_polling() -> anyhow::Result<()> {
        use vortex::array::arrays::PrimitiveArray;
        use vortex::buffer::ByteBufferMut;
        use vortex::expr::{get_item, gt, lit, root};
        use vortex::file::OpenOptionsSessionExt;
        use vortex::file::v2::FileStatsLayoutReader;
        use vortex::mask::Mask;

        let session = VortexSession::default();
        let row_count = 1_000usize;
        let table = StructArray::try_new(
            ["id"].into(),
            vec![PrimitiveArray::from_iter(0..row_count as i64).into_array()],
            row_count,
            Validity::NonNullable,
        )?;
        let mut bytes = ByteBufferMut::empty();
        session
            .write_options()
            .write(&mut bytes, table.into_array().to_array_stream())
            .await?;
        let file = session.open_options().open_buffer(bytes.freeze())?;
        let reader = file.layout_reader()?;
        assert!(
            reader.as_any().is::<FileStatsLayoutReader>(),
            "the file is read through its statistics"
        );

        let rows = 0..row_count as u64;
        let beyond_max = gt(get_item("id", root()), lit(row_count as i64)).bind(reader.dtype())?;
        let cold = reader.pruning_evaluation(&rows, &beyond_max, Mask::new_true(row_count))?;
        assert_eq!(cold.await?, Mask::new_false(row_count));
        let warm = reader.pruning_evaluation(&rows, &beyond_max, Mask::new_true(row_count))?;
        assert_eq!(warm.peek(), Some(&Mask::new_false(row_count)));

        let within = gt(get_item("id", root()), lit(10i64)).bind(reader.dtype())?;
        for _ in 0..2 {
            let mask = reader
                .pruning_evaluation(&rows, &within, Mask::new_true(row_count))?
                .await?;
            assert_eq!(
                mask,
                Mask::new_true(row_count),
                "pruning keeps rows the filter may match"
            );
        }
        Ok(())
    }

    /// Guard for spiceai/vortex#110 (exact default footer min/max for a string column whose bounds
    /// fit the default byte bound): a short string column reads back `Exact`, a longer max `Inexact`.
    #[tokio::test]
    async fn a_short_string_columns_footer_min_max_are_exact() -> anyhow::Result<()> {
        use crate::footer_statistics;
        use datafusion::arrow::datatypes::{DataType, Field, Schema};
        use datafusion::common::ScalarValue;
        use datafusion::common::stats::Precision;
        use object_store::path::Path;
        use vortex::buffer::ByteBufferMut;
        use vortex::dtype::{DType, Nullability};
        use vortex::file::OpenOptionsSessionExt;

        // Far past Vortex's default byte bound for string statistics (64 bytes, crate-private).
        let long_max = "z".repeat(4096);

        let session = VortexSession::default();
        let table = StructArray::try_new(
            ["short", "long"].into(),
            vec![
                VarBinArray::from_iter(
                    [Some("apple"), Some("bb")],
                    DType::Utf8(Nullability::NonNullable),
                )
                .into_array(),
                VarBinArray::from_iter(
                    [Some("a"), Some(long_max.as_str())],
                    DType::Utf8(Nullability::NonNullable),
                )
                .into_array(),
            ],
            2,
            Validity::NonNullable,
        )?;
        let mut bytes = ByteBufferMut::empty();
        session
            .write_options()
            .write(&mut bytes, table.into_array().to_array_stream())
            .await?;
        let file = session.open_options().open_buffer(bytes.freeze())?;

        let schema = Schema::new(vec![
            Field::new("short", DataType::Utf8, false),
            Field::new("long", DataType::Utf8, false),
        ]);
        let stats = footer_statistics(&session, &Path::from("a.vortex"), file.footer(), &schema)?;

        let utf8 = |s: &str| ScalarValue::Utf8(Some(s.to_string()));
        let short = &stats.column_statistics[0];
        assert_eq!(short.min_value, Precision::Exact(utf8("apple")));
        assert_eq!(short.max_value, Precision::Exact(utf8("bb")));
        let long = &stats.column_statistics[1];
        assert_eq!(long.min_value, Precision::Exact(utf8("a")));
        assert!(
            matches!(long.max_value, Precision::Inexact(_)),
            "a max past the default byte bound is truncated, so it is Inexact: {:?}",
            long.max_value
        );
        Ok(())
    }

    /// Guard for spiceai/vortex#111 (`SharedDictTakeKernel` registered in `VortexSession::default`):
    /// sparse `Utf8` `Dict` execution over `Shared`-wrapped compressed dictionary values must
    /// delegate to the source encoding's take kernel without populating `Shared`'s cache.
    #[test]
    fn sparse_dict_over_shared_values_avoids_full_dictionary_materialization() -> anyhow::Result<()>
    {
        use datafusion::arrow::array::{Array as _, StringArray, StringViewArray};
        use datafusion::arrow::datatypes::{DataType, Field};
        use vortex::array::arrays::{DictArray, PrimitiveArray};
        use vortex::array::{AnyCanonical, ArrayRef, Canonical, VortexSessionExecute};
        use vortex::compressor::BtrBlocksCompressor;
        use vortex::dtype::{DType, Nullability};
        use vortex::layout::arrays::shared::{Shared, SharedArrayExt, SharedArraySlotsExt};

        let session = VortexSession::default();
        let mut ctx = session.create_execution_ctx();
        let raw = VarBinArray::from_iter(
            (0..2048).map(|i| {
                Some(format!(
                    "service=api level=info request_id=req-{i:06} msg=ok"
                ))
            }),
            DType::Utf8(Nullability::NonNullable),
        )
        .into_array();
        let compressed = BtrBlocksCompressor::from_session(&session).compress(&raw, &mut ctx)?;
        assert!(
            !compressed.is::<AnyCanonical>(),
            "expected compressed non-canonical string array (OnPair/FSST), got {}",
            compressed.encoding_id()
        );

        let shared = Shared::new(compressed);
        let sparse_codes =
            PrimitiveArray::from_option_iter([Some(3u32), None, Some(1024), Some(2047)])
                .into_array();
        let sparse_dict =
            DictArray::try_new(sparse_codes, shared.clone().into_array())?.into_array();

        // Direct canonical execution must leave `Shared` unmaterialized.
        let canonical = sparse_dict.clone().execute::<Canonical>(&mut ctx)?;
        assert_eq!(canonical.len(), 4);
        assert!(
            ArrayRef::ptr_eq(shared.current_array_ref(), shared.source()),
            "sparse Dict::execute materialized Shared dictionary values"
        );

        // Arrow conversion to `Utf8View` must leave `Shared` unmaterialized.
        let arrow = sparse_dict.clone().execute_arrow(None, &mut ctx)?;
        let arrow_strings = arrow
            .as_any()
            .downcast_ref::<StringViewArray>()
            .ok_or_else(|| anyhow::anyhow!("Utf8 executes to StringViewArray"))?;
        assert_eq!(arrow_strings.len(), 4);
        assert_eq!(
            arrow_strings.value(0),
            "service=api level=info request_id=req-000003 msg=ok"
        );
        assert!(arrow_strings.is_null(1));
        assert_eq!(
            arrow_strings.value(2),
            "service=api level=info request_id=req-001024 msg=ok"
        );
        assert_eq!(
            arrow_strings.value(3),
            "service=api level=info request_id=req-002047 msg=ok"
        );
        assert!(
            ArrayRef::ptr_eq(shared.current_array_ref(), shared.source()),
            "sparse Arrow Utf8View execution materialized Shared dictionary values"
        );

        // Arrow conversion to `Utf8` (via `Dict::append_to_builder`, matching `VortexOpener`)
        // must also leave `Shared` unmaterialized.
        let utf8_field = Field::new("body", DataType::Utf8, true);
        let arrow_utf8 = sparse_dict.execute_arrow(Some(&utf8_field), &mut ctx)?;
        let utf8_strings = arrow_utf8
            .as_any()
            .downcast_ref::<StringArray>()
            .ok_or_else(|| anyhow::anyhow!("Utf8 field executes to StringArray"))?;
        assert_eq!(utf8_strings.len(), 4);
        assert_eq!(
            utf8_strings.value(0),
            "service=api level=info request_id=req-000003 msg=ok"
        );
        assert!(utf8_strings.is_null(1));
        assert_eq!(
            utf8_strings.value(2),
            "service=api level=info request_id=req-001024 msg=ok"
        );
        assert_eq!(
            utf8_strings.value(3),
            "service=api level=info request_id=req-002047 msg=ok"
        );
        assert!(
            ArrayRef::ptr_eq(shared.current_array_ref(), shared.source()),
            "sparse Arrow Utf8 execution (Dict::append_to_builder) materialized Shared dictionary values"
        );

        // A dense selection must materialize `Shared` once, confirming the check above detects it.
        let dense_codes = PrimitiveArray::from_iter(0u32..2048).into_array();
        let dense_dict = DictArray::try_new(dense_codes, shared.clone().into_array())?.into_array();
        let _ = dense_dict.execute::<Canonical>(&mut ctx)?;
        assert!(
            !ArrayRef::ptr_eq(shared.current_array_ref(), shared.source()),
            "dense Dict execution must populate Shared cache"
        );
        Ok(())
    }

    /// `LIKE` over an `OnPair` string column runs on the compressed codes. Without the kernel the
    /// answers stay right and every value is decompressed first, so the registration is checked.
    #[test]
    fn like_on_onpair_strings_has_a_kernel_and_exact_results() -> anyhow::Result<()> {
        use datafusion::arrow::array::{Array as _, BooleanArray};
        use vortex::array::VortexSessionExecute;
        use vortex::array::optimizer::kernels::ArrayKernelsExt;
        use vortex::compressor::{BtrBlocksCompressorBuilder, CompressionSessionExt};
        use vortex::dtype::{DType, Nullability};
        use vortex::expr::{like, lit, not_like, root};
        use vortex::functions::like::Like;
        use vortex::scalar_fn::ScalarFnVTable;

        const YES: Option<bool> = Some(true);
        const NO: Option<bool> = Some(false);
        const REPEATS: usize = 40;

        // Each row with its answers to: the exact literal, 'level=error%', '%timeout%' and
        // NOT LIKE '%timeout%'.
        const EXACT: &str = "level=error service=api msg=upstream timeout";
        let rows: [(Option<&str>, [Option<bool>; 4]); 9] = [
            (Some(EXACT), [YES, YES, YES, NO]),
            (
                Some("level=error service=api msg=upstream timeout after 30s"),
                [NO, YES, YES, NO],
            ),
            (
                Some("level=error service=db msg=connection refused"),
                [NO, YES, NO, YES],
            ),
            (None, [None, None, None, None]),
            (
                Some("level=info service=api msg=request done"),
                [NO, NO, NO, YES],
            ),
            (Some(""), [NO, NO, NO, YES]),
            (
                Some("timeout service=api level=error msg=retry"),
                [NO, NO, YES, NO],
            ),
            (
                Some("level=warn service=api msg=Timeout or time out"),
                [NO, NO, NO, YES],
            ),
            (Some("level=erro"), [NO, NO, NO, YES]),
        ];

        // The default session is the one the scans use.
        let session = VortexSession::default();
        let mut ctx = session.create_execution_ctx();
        let raw = VarBinArray::from_iter(
            std::iter::repeat_n(rows.iter().map(|(value, _)| *value), REPEATS).flatten(),
            DType::Utf8(Nullability::Nullable),
        )
        .into_array();

        // Only the `OnPair` scheme, so the choice does not depend on how others compress the rows.
        let onpair_scheme = session
            .compression()
            .schemes()
            .iter()
            .copied()
            .find(|scheme| scheme.scheme_name() == "vortex.string.onpair")
            .ok_or_else(|| anyhow::anyhow!("the session registers no OnPair scheme"))?;
        let compressed = BtrBlocksCompressorBuilder::empty()
            .with_new_scheme(onpair_scheme)
            .build()
            .compress(&raw, &mut ctx)?;
        assert_eq!(compressed.encoding_id().as_ref(), "vortex.onpair");

        assert!(
            session
                .kernels()
                .has_execute_parent(Like.id(), compressed.encoding_id()),
            "no LIKE kernel is registered for OnPair, so LIKE decompresses every value"
        );

        let predicates = [
            like(root(), lit(EXACT)),
            like(root(), lit("level=error%")),
            like(root(), lit("%timeout%")),
            not_like(root(), lit("%timeout%")),
        ];
        for (column, predicate) in predicates.iter().enumerate() {
            let filtered = compressed.clone().apply(predicate)?;
            // The value is child 0 of `LIKE`, the pattern child 1.
            assert!(
                ctx.execute_parent(&filtered, &compressed, 0)?.is_some(),
                "the OnPair kernel declines {predicate}, so it decompresses every value"
            );
            let result = filtered.execute_arrow(None, &mut ctx)?;
            let result = result
                .as_any()
                .downcast_ref::<BooleanArray>()
                .ok_or_else(|| anyhow::anyhow!("LIKE executes to BooleanArray"))?;
            let expected: Vec<Option<bool>> =
                std::iter::repeat_n(rows.iter().map(|(_, answers)| answers[column]), REPEATS)
                    .flatten()
                    .collect();
            assert_eq!(
                result.iter().collect::<Vec<_>>(),
                expected,
                "wrong rows for {predicate}"
            );
        }

        Ok(())
    }

    /// `IN` over an `FSST` string column runs on the compressed codes. Without the kernel the
    /// answers stay right and every value is decompressed first, so the kernel must answer.
    #[test]
    fn in_list_on_fsst_strings_is_answered_by_the_kernel() -> anyhow::Result<()> {
        use datafusion::arrow::array::{Array as _, BooleanArray};
        use vortex::array::VortexSessionExecute;
        use vortex::compressor::{BtrBlocksCompressorBuilder, CompressionSessionExt};
        use vortex::dtype::{DType, Nullability};
        use vortex::expr::{list_contains, lit, root};
        use vortex::scalar::Scalar;

        const REPEATS: usize = 40;
        // Each row with its answer to `IN ('https://spice.ai/docs/a', '', 'absent')`.
        let rows = [
            (Some("https://spice.ai/docs/a"), Some(true)),
            (Some("https://spice.ai/docs/ab"), Some(false)),
            (None, None),
            (Some(""), Some(true)),
            (Some("https://spice.ai/docs/"), Some(false)),
        ];
        let list = ["https://spice.ai/docs/a", "", "absent"];

        let session = VortexSession::default();
        let mut ctx = session.create_execution_ctx();
        let raw = VarBinArray::from_iter(
            std::iter::repeat_n(rows.iter().map(|(value, _)| *value), REPEATS).flatten(),
            DType::Utf8(Nullability::Nullable),
        )
        .into_array();
        let fsst_scheme = session
            .compression()
            .schemes()
            .iter()
            .copied()
            .find(|scheme| scheme.scheme_name() == "vortex.string.fsst")
            .ok_or_else(|| anyhow::anyhow!("the session registers no FSST scheme"))?;
        let compressed = BtrBlocksCompressorBuilder::empty()
            .with_new_scheme(fsst_scheme)
            .build()
            .compress(&raw, &mut ctx)?;
        assert_eq!(compressed.encoding_id().as_ref(), "vortex.fsst");

        let list = Scalar::list(
            std::sync::Arc::new(DType::Utf8(Nullability::NonNullable)),
            list.map(|value| Scalar::utf8(value, Nullability::NonNullable))
                .to_vec(),
            Nullability::NonNullable,
        );
        let filtered = compressed
            .clone()
            .apply(&list_contains(lit(list), root()))?;
        // The list is child 0 of `IN`, the value child 1.
        assert!(
            ctx.execute_parent(&filtered, &compressed, 1)?.is_some(),
            "no FSST kernel answers IN, so it decompresses every value"
        );
        let result = filtered.execute_arrow(None, &mut ctx)?;
        let result = result
            .as_any()
            .downcast_ref::<BooleanArray>()
            .ok_or_else(|| anyhow::anyhow!("IN executes to BooleanArray"))?;
        let expected: Vec<Option<bool>> =
            std::iter::repeat_n(rows.iter().map(|(_, answer)| *answer), REPEATS)
                .flatten()
                .collect();
        assert_eq!(result.iter().collect::<Vec<_>>(), expected);
        Ok(())
    }

    /// Zones that lie between the values of an `IN` list of dates are pruned, not only those
    /// outside its range. Without that they are read, and the rows are the same. A list of up to
    /// 16 values is tested value by value and a longer one by the gaps between its values.
    #[rstest]
    #[case::gaps_of_a_long_list((0..10).chain(40_950..40_960).map(Some).collect())]
    #[case::short_list_holding_a_null(vec![Some(0), None, Some(40_959)])]
    #[tokio::test]
    async fn an_in_list_prunes_the_zones_between_its_values(
        #[case] days: Vec<Option<i32>>,
    ) -> anyhow::Result<()> {
        use vortex::array::arrays::PrimitiveArray;
        use vortex::buffer::ByteBufferMut;
        use vortex::dtype::{DType, Nullability};
        use vortex::expr::{get_item, list_contains, lit, root};
        use vortex::extension::datetime::{Date, TimeUnit};
        use vortex::file::OpenOptionsSessionExt;
        use vortex::mask::Mask;
        use vortex::scalar::Scalar;
        use vortex::temporal::arrays::TemporalArray;

        // The rows a zone covers in the default write strategy.
        const ZONE: usize = 8192;
        // One row per day, so the last of the five zones ends at day 40,959.
        let row_count = ZONE * 5;

        let session = VortexSession::default();
        let column = PrimitiveArray::from_iter(0..i32::try_from(row_count)?).into_array();
        let table = StructArray::try_new(
            ["day"].into(),
            vec![TemporalArray::new_date(column, TimeUnit::Days).into_array()],
            row_count,
            Validity::NonNullable,
        )?;
        let mut bytes = ByteBufferMut::empty();
        session
            .write_options()
            .write(&mut bytes, table.into_array().to_array_stream())
            .await?;
        let reader = session
            .open_options()
            .open_buffer(bytes.freeze())?
            .layout_reader()?;

        let date = DType::Extension(Date::new(TimeUnit::Days, Nullability::Nullable).erased());
        let values = days
            .into_iter()
            .map(|day| Scalar::try_new(date.clone(), day.map(Into::into)))
            .collect::<Result<Vec<_>, _>>()?;
        let list = Scalar::list(std::sync::Arc::new(date), values, Nullability::NonNullable);
        let filter = list_contains(lit(list), get_item("day", root())).bind(reader.dtype())?;
        let kept = reader
            .pruning_evaluation(&(0..row_count as u64), &filter, Mask::new_true(row_count))?
            .await?;
        let expected = Mask::from_iter((0..row_count).map(|row| matches!(row / ZONE, 0 | 4)));
        assert_eq!(kept.true_count(), expected.true_count(), "zones kept");
        assert_eq!(kept, expected);
        Ok(())
    }

    /// A scan registers the reads of a split only once its concurrency admits the split, so a
    /// memory reservation sized per split in flight covers the reads.
    #[tokio::test]
    async fn a_scan_registers_reads_only_for_the_splits_it_admits() -> anyhow::Result<()> {
        use std::sync::Arc;
        use std::sync::atomic::{AtomicUsize, Ordering};

        use futures::StreamExt;
        use vortex::array::VortexSessionExecute;
        use vortex::array::arrays::{ChunkedArray, PrimitiveArray};
        use vortex::buffer::ByteBufferMut;
        use vortex::file::OpenOptionsSessionExt;
        use vortex::layout::layouts::chunked::writer::ChunkedLayoutStrategy;
        use vortex::layout::layouts::flat::writer::FlatLayoutStrategy;
        use vortex::layout::scan::scan_builder::ScanBuilder;
        use vortex::layout::segments::{SegmentFuture, SegmentId, SegmentSource};

        const SPLITS: usize = 16;
        const CONCURRENCY: usize = 2;

        struct CountingSource(Arc<dyn SegmentSource>, Arc<AtomicUsize>);
        impl SegmentSource for CountingSource {
            fn request(&self, id: SegmentId) -> SegmentFuture {
                self.1.fetch_add(1, Ordering::SeqCst);
                self.0.request(id)
            }
        }

        // One segment per chunk, and one split per chunk.
        let session = VortexSession::default();
        let chunks = ChunkedArray::from_iter(
            (0..SPLITS as i64).map(|i| PrimitiveArray::from_iter([i, i + 100]).into_array()),
        );
        let mut bytes = ByteBufferMut::empty();
        session
            .write_options()
            .with_strategy(Arc::new(ChunkedLayoutStrategy::new(
                FlatLayoutStrategy::default(),
            )))
            .write(&mut bytes, chunks.into_array().to_array_stream())
            .await?;
        let file = session.open_options().open_buffer(bytes.freeze())?;
        let reads = Arc::new(AtomicUsize::new(0));
        let source = CountingSource(file.segment_source(), Arc::clone(&reads));
        let reader = file.with_segment_source(Arc::new(source)).layout_reader()?;

        let mut ctx = session.create_execution_ctx();
        let mut scan = ScanBuilder::new(session, reader)
            .with_absolute_concurrency(CONCURRENCY)
            .into_stream()?;
        let mut splits = Vec::new();
        while let Some(split) = scan.next().await {
            let split = split?.execute::<PrimitiveArray>(&mut ctx)?;
            splits.push(split.as_slice::<i64>().to_vec());
            let yielded = splits.len();
            let registered = reads.load(Ordering::SeqCst);
            assert!(
                registered <= yielded + CONCURRENCY,
                "{registered} splits' reads are registered after {yielded} splits of a scan \
                 limited to {CONCURRENCY}"
            );
        }
        let written: Vec<_> = (0..SPLITS as i64).map(|i| vec![i, i + 100]).collect();
        assert_eq!(splits, written);
        assert_eq!(reads.load(Ordering::SeqCst), SPLITS);
        Ok(())
    }
}
