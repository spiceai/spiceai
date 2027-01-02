/*
Copyright 2024-2026 The Spice.ai OSS Authors

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

//! Queries over Vortex files whose text column another writer labelled `arrow.json`.

use std::sync::Arc;

use arrow_schema::{DataType, Field, Fields, Schema, SchemaRef};
use datafusion::arrow::array::{
    Array, ArrayRef, FixedSizeListArray, Int64Array, LargeListArray, ListArray, MapArray,
    RecordBatch, StringArray, StructArray,
};
use datafusion::arrow::buffer::OffsetBuffer;
use datafusion::arrow::compute::{cast, concat_batches};
use datafusion::datasource::listing::{
    ListingOptions, ListingTable, ListingTableConfig, ListingTableUrl,
};
use datafusion::prelude::SessionContext;
use object_store::ObjectStore;
use object_store::memory::InMemory;
use object_store::path::Path;
use url::Url;
use vortex::VortexSessionDefault;
use vortex::array::stream::ArrayStreamAdapter;
use vortex::arrow::ArrowSessionExt;
use vortex::file::WriteOptionsSessionExt;
use vortex::io::VortexWrite;
use vortex::io::object_store::ObjectStoreWrite;
use vortex::session::VortexSession;
use vortex_datafusion::{ProjectionPushdown, VortexFormat, VortexTableOptions};

async fn write(store: &Arc<dyn ObjectStore>, path: &str, batch: RecordBatch) -> anyhow::Result<()> {
    let session = VortexSession::default();
    let schema = batch.schema();
    let array = session.arrow().from_arrow_record_batch(batch, &schema)?;
    let dtype = array.dtype().clone();
    let stream = ArrayStreamAdapter::new(dtype, futures::stream::iter([Ok(array)]));
    let mut writer = ObjectStoreWrite::new(Arc::clone(store), &Path::from(path)).await?;
    session.write_options().write(&mut writer, stream).await?;
    writer.shutdown().await?;
    Ok(())
}

/// `Id`, `Doc` and `Outer { Doc }`, where both `Doc` columns hold `docs` as `data_type`.
fn rows(
    first_id: i64,
    docs: &[Option<&str>],
    data_type: &DataType,
    labelled: bool,
) -> anyhow::Result<RecordBatch> {
    let mut doc = Field::new("Doc", data_type.clone(), true);
    if labelled {
        doc = doc.with_metadata([("ARROW:extension:name".to_string(), "arrow.json".to_string())]);
    }
    let text = cast(&StringArray::from(docs.to_vec()), data_type)?;
    let children = Fields::from(vec![doc.clone()]);
    let outer = StructArray::new(children.clone(), vec![Arc::clone(&text)], None);
    let schema = Schema::new(vec![
        Field::new("Id", DataType::Int64, true),
        doc,
        Field::new("Outer", DataType::Struct(children), true),
    ]);
    let ids = (first_id..).take(docs.len());
    let columns: Vec<ArrayRef> = vec![
        Arc::new(Int64Array::from_iter_values(ids)),
        text,
        Arc::new(outer),
    ];
    Ok(RecordBatch::try_new(Arc::new(schema), columns)?)
}

/// Registers table `t` over the files in `mem://files/data/`.
fn register(
    ctx: &SessionContext,
    schema: SchemaRef,
    pushdown: ProjectionPushdown,
) -> anyhow::Result<()> {
    let format = VortexFormat::new_with_options(
        VortexSession::default(),
        VortexTableOptions {
            projection_pushdown: pushdown,
            ..Default::default()
        },
    );
    let config = ListingTableConfig::new(ListingTableUrl::parse("mem://files/data/")?)
        .with_listing_options(ListingOptions::new(Arc::new(format)).with_file_extension(".vortex"))
        .with_schema(schema);
    ctx.register_table("t", Arc::new(ListingTable::try_new(config)?))?;
    Ok(())
}

/// The rows of `sql` and the schema the query was planned with, which every batch must have.
async fn query(ctx: &SessionContext, sql: &str) -> anyhow::Result<(SchemaRef, RecordBatch)> {
    let df = ctx.sql(sql).await?;
    let planned = Arc::new(df.schema().as_arrow().clone());
    let batches = df.collect().await?;
    for batch in &batches {
        assert_eq!(batch.schema(), planned, "{sql}");
    }
    let rows = concat_batches(&planned, &batches)?;
    Ok((planned, rows))
}

/// Every query returns the rows and the schema the same query returns over the same data in
/// memory: the text that was written, in the table's string layout, with the table's label.
///
/// The second file stores plain text. Its rows read the same alone and alongside a file of the
/// JSON type.
#[rstest::rstest]
#[tokio::test]
async fn a_json_labelled_text_column_reads_as_its_text(
    #[values(DataType::Utf8, DataType::LargeUtf8, DataType::Utf8View)] data_type: DataType,
    #[values(ProjectionPushdown::Off, ProjectionPushdown::On)] pushdown: ProjectionPushdown,
    #[values(true, false)] has_json_file: bool,
) -> anyhow::Result<()> {
    let json: &[_] = if has_json_file {
        &[Some(r#"{"a":1}"#), None, Some(r#"{"b":2}"#)]
    } else {
        &[]
    };
    let plain = [Some("not-json"), None, Some(r#"{"a":[3],"b":2}"#)];
    let store = Arc::new(InMemory::new()) as Arc<dyn ObjectStore>;
    if has_json_file {
        write(&store, "data/1.vortex", rows(1, json, &data_type, true)?).await?;
    }
    write(&store, "data/2.vortex", rows(4, &plain, &data_type, false)?).await?;

    let all = [json, &plain].concat();
    let first_id = if has_json_file { 1 } else { 4 };
    let expected = rows(first_id, &all, &data_type, true)?;
    let in_memory = SessionContext::new();
    let ctx = SessionContext::new();
    ctx.register_object_store(&Url::parse("mem://files")?, store);
    register(&ctx, expected.schema(), pushdown)?;
    in_memory.register_batch("t", expected)?;

    let mut queries = vec![
        r#"SELECT "Id", "Outer" FROM t ORDER BY "Id""#.to_string(),
        r#"SELECT * FROM t ORDER BY "Id""#.to_string(),
    ];
    for doc in [r#""Doc""#, r#""Outer"['Doc']"#] {
        queries.push(format!(r#"SELECT {doc} FROM t ORDER BY "Id""#));
        for filter in [
            "true",
            r#"{doc} = '{"a":[3],"b":2}'"#,
            r#"{doc} <> '{"b":2}'"#,
            "{doc} > 'not'",
            r#"{doc} LIKE '%"a"%'"#,
            r#"{doc} IN ('not-json', '{"a":1}', 'x', 'y', 'z')"#,
            "{doc} IS NULL",
        ] {
            let filter = filter.replace("{doc}", doc);
            queries.push(format!(
                r#"SELECT "Id", {doc}, {doc} AS alias, upper({doc}) AS up
                   FROM t WHERE {filter} ORDER BY "Id""#
            ));
        }
    }
    for sql in queries {
        let (expected_schema, expected) = query(&in_memory, &sql).await?;
        assert_ne!(expected.num_rows(), 0, "{sql}");
        let (schema, actual) = query(&ctx, &sql).await?;
        assert_eq!(schema, expected_schema, "{sql}");
        assert_eq!(actual, expected, "{sql}");
    }
    Ok(())
}

/// A table that does not label the column cannot tell its text is JSON, and the scan fails.
#[tokio::test]
async fn a_json_file_in_an_unlabelled_table_fails() -> anyhow::Result<()> {
    let store = Arc::new(InMemory::new()) as Arc<dyn ObjectStore>;
    let docs = [Some(r#"{"a":1}"#)];
    write(
        &store,
        "data/1.vortex",
        rows(1, &docs, &DataType::Utf8, true)?,
    )
    .await?;
    let ctx = SessionContext::new();
    ctx.register_object_store(&Url::parse("mem://files")?, store);
    register(
        &ctx,
        rows(1, &docs, &DataType::Utf8, false)?.schema(),
        ProjectionPushdown::Off,
    )?;
    let error = query(&ctx, r#"SELECT "Doc" FROM t"#)
        .await
        .expect_err("the table declares plain text");
    assert!(
        error.to_string().contains("is not compatible with Utf8"),
        "{error}"
    );
    Ok(())
}

/// A file can store a struct's children in another order than the table, with the same types.
/// Each child keeps its own values.
#[rstest::rstest]
#[tokio::test]
async fn reordered_struct_children_keep_their_values(
    #[values(ProjectionPushdown::Off, ProjectionPushdown::On)] pushdown: ProjectionPushdown,
) -> anyhow::Result<()> {
    let batch = |names: [&str; 2]| -> anyhow::Result<RecordBatch> {
        let children = names
            .map(|name| Field::new(name, DataType::Utf8, true))
            .to_vec();
        let values = names
            .map(|name| Arc::new(StringArray::from(vec![format!("value of {name}")])) as ArrayRef)
            .to_vec();
        let outer = StructArray::new(children.clone().into(), values, None);
        let field = Field::new("Outer", DataType::Struct(children.into()), true);
        let schema = Arc::new(Schema::new(vec![field]));
        Ok(RecordBatch::try_new(schema, vec![Arc::new(outer)])?)
    };
    let store = Arc::new(InMemory::new()) as Arc<dyn ObjectStore>;
    write(&store, "data/1.vortex", batch(["B", "A"])?).await?;
    let ctx = SessionContext::new();
    ctx.register_object_store(&Url::parse("mem://files")?, store);
    let expected = batch(["A", "B"])?;
    register(&ctx, expected.schema(), pushdown)?;
    let (_, actual) = query(&ctx, r#"SELECT "Outer" FROM t"#).await?;
    assert_eq!(actual, expected);
    Ok(())
}

/// The same, where the file stores one child as the JSON type and the other as plain text.
#[rstest::rstest]
#[tokio::test]
async fn reordered_struct_children_of_two_types_keep_their_values(
    #[values(ProjectionPushdown::Off, ProjectionPushdown::On)] pushdown: ProjectionPushdown,
) -> anyhow::Result<()> {
    let batch = |names: [&str; 2]| -> anyhow::Result<RecordBatch> {
        let children = names.map(|name| {
            let child = Field::new(name, DataType::Utf8, true);
            if name == "Doc" { label(child) } else { child }
        });
        let values = names
            .map(|name| Arc::new(StringArray::from(vec![format!("value of {name}")])) as ArrayRef);
        let outer = StructArray::new(children.to_vec().into(), values.to_vec(), None);
        let field = Field::new("Outer", outer.data_type().clone(), true);
        let schema = Arc::new(Schema::new(vec![field]));
        Ok(RecordBatch::try_new(schema, vec![Arc::new(outer)])?)
    };
    reads_as(
        batch(["Text", "Doc"])?,
        batch(["Doc", "Text"])?,
        pushdown,
        &[
            r#"SELECT "Outer"['Doc'] AS doc, "Outer"['Text'] AS text FROM t"#,
            r#"SELECT "Outer"['Text'] AS text FROM t WHERE "Outer"['Doc'] = 'value of Doc'"#,
            r#"SELECT "Outer"['Doc'] AS doc FROM t WHERE "Outer"['Text'] LIKE '%Text'"#,
            r#"SELECT "Outer" FROM t"#,
        ],
    )
    .await
}

fn label(field: Field) -> Field {
    field.with_metadata([("ARROW:extension:name".to_string(), "arrow.json".to_string())])
}

/// Stores `stored`, and checks that each query over a table of `table`'s schema returns what it
/// returns over `table` in memory.
async fn reads_as(
    stored: RecordBatch,
    table: RecordBatch,
    pushdown: ProjectionPushdown,
    queries: &[&str],
) -> anyhow::Result<()> {
    let store = Arc::new(InMemory::new()) as Arc<dyn ObjectStore>;
    write(&store, "data/1.vortex", stored).await?;
    let ctx = SessionContext::new();
    ctx.register_object_store(&Url::parse("mem://files")?, store);
    register(&ctx, table.schema(), pushdown)?;
    let in_memory = SessionContext::new();
    in_memory.register_batch("t", table)?;
    for sql in queries {
        let expected = query(&in_memory, sql).await?;
        assert_ne!(expected.1.num_rows(), 0, "{sql}");
        assert_eq!(query(&ctx, sql).await?, expected, "{sql}");
    }
    Ok(())
}

/// A file can declare a column, or a struct's child, non-nullable where the table does not. The
/// batches have the table's nullability.
///
/// Vortex cannot cast plain text inside a struct to the JSON type, so a labelled child is stored
/// with the table's nullability, unless the file stores the JSON type. For the same reason a
/// pushed-down read of the whole struct is an error when only the struct's nullability differs.
#[rstest::rstest]
#[tokio::test]
async fn a_non_nullable_file_column_reads_as_the_nullable_table_column(
    #[values(ProjectionPushdown::Off, ProjectionPushdown::On)] pushdown: ProjectionPushdown,
    #[values((false, false), (true, false), (true, true))] (labelled, stored_as_json): (bool, bool),
) -> anyhow::Result<()> {
    let child_nullable = labelled && !stored_as_json;
    let batch = |nullable: bool, labelled: bool| -> anyhow::Result<RecordBatch> {
        let mut doc = Field::new("Doc", DataType::Utf8, nullable);
        if labelled {
            doc = label(doc);
        }
        let text: ArrayRef = Arc::new(StringArray::from(vec!["a", "b"]));
        let child = doc.clone().with_nullable(nullable || child_nullable);
        let children = Fields::from(vec![child]);
        let outer = StructArray::new(children.clone(), vec![Arc::clone(&text)], None);
        let outer_field = Field::new("Outer", DataType::Struct(children), nullable);
        let id = Field::new("Id", DataType::Int64, nullable);
        let schema = Arc::new(Schema::new(vec![id, doc, outer_field]));
        let ids = Arc::new(Int64Array::from(vec![1, 2]));
        Ok(RecordBatch::try_new(
            schema,
            vec![ids, text, Arc::new(outer)],
        )?)
    };
    let whole_struct = [r#"SELECT "Outer" FROM t"#, "SELECT * FROM t"];
    let mut queries = vec![
        r#"SELECT "Doc" FROM t"#,
        r#"SELECT "Doc" AS alias, "Id" FROM t WHERE "Doc" = 'b'"#,
        r#"SELECT "Doc" FROM t WHERE "Doc" LIKE 'a%'"#,
        r#"SELECT "Outer"['Doc'] AS child FROM t"#,
    ];
    if child_nullable && matches!(pushdown, ProjectionPushdown::On) {
        for sql in whole_struct {
            let stored = batch(false, stored_as_json)?;
            let read = reads_as(stored, batch(true, labelled)?, pushdown, &[sql]).await;
            let error = read.expect_err(sql).to_string();
            assert!(
                error.contains("Cannot cast utf8? to vortex.json(utf8?)"),
                "{sql}: {error}"
            );
        }
    } else {
        queries.extend(whole_struct);
    }
    reads_as(
        batch(false, stored_as_json)?,
        batch(true, labelled)?,
        pushdown,
        &queries,
    )
    .await
}

/// A file can store the text as plain binary. It reads as text, with the table's label. Vortex
/// compares binary with no text, so a filter on the text fails.
#[rstest::rstest]
#[tokio::test]
async fn a_binary_file_column_reads_as_labelled_text(
    #[values(DataType::Utf8, DataType::LargeUtf8, DataType::Utf8View)] data_type: DataType,
    #[values(ProjectionPushdown::Off, ProjectionPushdown::On)] pushdown: ProjectionPushdown,
) -> anyhow::Result<()> {
    let batch = |field: Field| -> anyhow::Result<RecordBatch> {
        let text = StringArray::from(vec![Some(r#"{"a":1}"#), None]);
        let values = cast(&text, field.data_type())?;
        let schema = Arc::new(Schema::new(vec![field]));
        Ok(RecordBatch::try_new(schema, vec![values])?)
    };
    let mut queries = vec![
        r#"SELECT "Doc" FROM t"#,
        r#"SELECT "Doc" AS alias FROM t"#,
        r#"SELECT upper("Doc") AS up FROM t"#,
    ];
    // A `Utf8View` table casts the column, and that filter cannot be pushed down.
    if data_type != DataType::Utf8View {
        queries.push(r#"SELECT "Doc" FROM t WHERE "Doc" IS NULL"#);
    }
    reads_as(
        batch(Field::new("Doc", DataType::Binary, true))?,
        batch(label(Field::new("Doc", data_type, true)))?,
        pushdown,
        &queries,
    )
    .await
}

/// A file stores plain text, or the JSON type, inside a list or a map whose text the table
/// labels. Every row reads as its text, with the table's label.
#[rstest::rstest]
#[tokio::test]
async fn labelled_text_inside_lists_and_maps_reads_as_its_text(
    #[values(ProjectionPushdown::Off, ProjectionPushdown::On)] pushdown: ProjectionPushdown,
    #[values("list", "large list", "fixed-size list", "map")] container: &str,
    #[values(false, true)] stored_as_json: bool,
) -> anyhow::Result<()> {
    let batch = |labelled: bool| -> anyhow::Result<RecordBatch> {
        let mut doc = Field::new("value", DataType::Utf8, true);
        if labelled {
            doc = label(doc);
        }
        let fields = Fields::from(vec![Field::new("key", DataType::Utf8, false), doc]);
        let keys = Arc::new(StringArray::from(vec!["a", "b", "c", "d"]));
        let docs = Arc::new(StringArray::from(vec![
            Some(r#"{"a":1}"#),
            None,
            Some("not-json"),
            Some(""),
        ]));
        let entries = StructArray::new(fields.clone(), vec![keys, docs], None);
        let item = |name: &str| Arc::new(Field::new(name, DataType::Struct(fields.clone()), false));
        let values = Arc::new(entries.clone()) as ArrayRef;
        let docs: ArrayRef = match container {
            "list" => Arc::new(ListArray::new(
                item("item"),
                OffsetBuffer::from_lengths([2, 2]),
                values,
                None,
            )),
            "large list" => Arc::new(LargeListArray::new(
                item("item"),
                OffsetBuffer::from_lengths([2, 2]),
                values,
                None,
            )),
            "fixed-size list" => Arc::new(FixedSizeListArray::new(item("item"), 2, values, None)),
            _ => Arc::new(MapArray::new(
                item("entries"),
                OffsetBuffer::from_lengths([2, 2]),
                entries,
                None,
                false,
            )),
        };
        let field = Field::new("Docs", docs.data_type().clone(), true);
        Ok(RecordBatch::try_new(
            Arc::new(Schema::new(vec![field])),
            vec![docs],
        )?)
    };
    let mut queries = vec![
        r#"SELECT "Docs" FROM t"#,
        r#"SELECT count(*) AS n FROM t WHERE "Docs" IS NOT NULL"#,
    ];
    if container == "map" {
        queries.push(r#"SELECT get_field("Docs", 'a') AS a FROM t"#);
    }
    reads_as(batch(stored_as_json)?, batch(true)?, pushdown, &queries).await
}
