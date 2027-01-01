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

//! Queries over Vortex files another writer produced, registered the way a file dataset
//! registers them: the table's schema comes from one file, with view strings expanded, and
//! the other files are only checked when a scan opens them.

use std::sync::Arc;

use arrow_schema::{DataType, Field, Fields, Schema};
use datafusion::arrow::array::{ArrayRef, Int64Array, RecordBatch, StringArray, StructArray};
use datafusion::arrow::compute::concat_batches;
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

async fn write(
    store: &Arc<dyn ObjectStore>,
    path: &str,
    columns: Vec<(Field, ArrayRef)>,
) -> anyhow::Result<()> {
    let session = VortexSession::default();
    let (fields, arrays): (Vec<_>, Vec<_>) = columns.into_iter().unzip();
    let schema = Arc::new(Schema::new(fields));
    let batch = RecordBatch::try_new(Arc::clone(&schema), arrays)?;
    let array = session.arrow().from_arrow_record_batch(batch, &schema)?;
    let dtype = array.dtype().clone();
    let stream = ArrayStreamAdapter::new(dtype, futures::stream::iter([Ok(array)]));
    let mut writer = ObjectStoreWrite::new(Arc::clone(store), &Path::from(path)).await?;
    session.write_options().write(&mut writer, stream).await?;
    writer.shutdown().await?;
    Ok(())
}

fn register(
    ctx: &SessionContext,
    url: &str,
    schema: Schema,
    pushdown: ProjectionPushdown,
) -> anyhow::Result<()> {
    let format = VortexFormat::new_with_options(
        VortexSession::default(),
        VortexTableOptions {
            projection_pushdown: pushdown,
            ..Default::default()
        },
    );
    let config = ListingTableConfig::new(ListingTableUrl::parse(url)?)
        .with_listing_options(ListingOptions::new(Arc::new(format)).with_file_extension(".vortex"))
        .with_schema(Arc::new(schema));
    ctx.register_table("t", Arc::new(ListingTable::try_new(config)?))?;
    Ok(())
}

async fn query(ctx: &SessionContext, sql: &str) -> anyhow::Result<RecordBatch> {
    let df = ctx.sql(sql).await?;
    let schema = Arc::new(df.schema().as_arrow().clone());
    Ok(concat_batches(&schema, &df.collect().await?)?)
}

fn int64(name: &str, values: &[i64]) -> (Field, ArrayRef) {
    (
        Field::new(name, DataType::Int64, true),
        Arc::new(Int64Array::from(values.to_vec())),
    )
}

fn utf8(name: &str, values: &[&str]) -> (Field, ArrayRef) {
    (
        Field::new(name, DataType::Utf8, true),
        Arc::new(StringArray::from(values.to_vec())),
    )
}

/// `Attrs` holds one child, `Code`, stored as `code`.
fn attrs(code: (Field, ArrayRef)) -> (Field, ArrayRef) {
    let children = Fields::from(vec![code.0]);
    (
        Field::new("Attrs", DataType::Struct(children.clone()), true),
        Arc::new(StructArray::new(children, vec![code.1], None)),
    )
}

/// Two files agree on `Id` and disagree on `Note` and `Attrs`. Queries that read only `Id`
/// return both files' rows; a query that reads a column the files disagree on still fails.
#[rstest::rstest]
#[tokio::test]
async fn a_column_the_query_does_not_read_can_differ_between_files(
    #[values(ProjectionPushdown::Off, ProjectionPushdown::On)] pushdown: ProjectionPushdown,
) -> anyhow::Result<()> {
    let store = Arc::new(InMemory::new()) as Arc<dyn ObjectStore>;
    let first = vec![
        int64("Id", &[1, 2]),
        utf8("Note", &["a", "b"]),
        attrs(int64("Code", &[10, 20])),
    ];
    let table_schema = Schema::new(
        first
            .iter()
            .map(|(field, _)| field.clone())
            .collect::<Vec<_>>(),
    );
    write(&store, "data/1.vortex", first).await?;
    write(
        &store,
        "data/2.vortex",
        vec![
            int64("Id", &[3, 4]),
            int64("Note", &[30, 40]),
            utf8("Attrs", &["x", "y"]),
        ],
    )
    .await?;

    let ctx = SessionContext::new();
    ctx.register_object_store(&Url::parse("mem://files")?, store);
    register(&ctx, "mem://files/data/", table_schema, pushdown)?;

    let (id, ids) = int64("Id", &[2, 3, 4]);
    assert_eq!(
        query(&ctx, r#"SELECT "Id" FROM t WHERE "Id" > 1 ORDER BY "Id""#).await?,
        RecordBatch::try_new(Arc::new(Schema::new(vec![id])), vec![ids])?
    );

    for sql in [
        r#"SELECT "Note" FROM t"#,
        r#"SELECT "Attrs" FROM t"#,
        r#"SELECT "Id" FROM t WHERE "Note" = 'a'"#,
        r#"SELECT "Id" FROM t WHERE "Attrs"['Code'] = 10"#,
    ] {
        let error = query(&ctx, sql)
            .await
            .expect_err("the files store different types");
        assert!(
            error.to_string().contains("is not compatible with"),
            "{sql}: {error}"
        );
    }
    Ok(())
}
