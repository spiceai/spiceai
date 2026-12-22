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

//! A table takes a schema that does not widen its stored one only through an
//! overwrite that commits the new rows and the new schema in one record
//! (`CayenneTableProvider::overwrite_with_schema`; the design's *Schema changes
//! by overwrite*). These tests drive it on the SQLite and the object-native
//! metastore, with the replaced rows in files and inlined:
//!
//! - the rows and the schema change together, in the live table, in the stored
//!   table and in a table opened again from a fresh catalog handle;
//! - a retyping the rule does not allow is refused and changes nothing, among
//!   them one of a copy in the shared state location, which a replica keeps
//!   serving;
//! - a commit that fails leaves the old rows and the old schema, and one whose
//!   outcome is lost leaves one side or the other, rows and schema together;
//! - no write stores rows in the replaced types or applies a filter typed in
//!   them: an `INSERT`, `DELETE` or `UPDATE` planned before the retyping, a
//!   `MERGE` whose join read the table before it, a CDC append that read the
//!   old schema or whose source rows are in the old types, a staged or deferred
//!   append in the old types, and an upsert staged before the retyping and
//!   committed after it are refused once admitted, naming the column, and a
//!   write sent while the retyping runs is refused;
//!   A MERGE also races retypings (`a_merge_racing_a_retyping_*`, at least 200
//!   per backend and layout, the join let go at a seeded random time in a
//!   window scaled to how long the last retypings took on the machine);
//! - a widening the retyping waited for keeps its column: the retyping,
//!   checked against the schema before it, is refused and changes nothing;
//! - a scan never reads one schema's rows as the other's types: a scan built
//!   before the commit reads the snapshot it captured, and one built once the
//!   new snapshot is visible reads the new rows at the new types
//!   (`a_concurrent_reader_*`, a stress run of at least 200 retypings per
//!   backend and layout). A scan bound to the old schema that captures the new
//!   snapshot fails with `ScanSchemaChanged` (the table's unit test
//!   `a_scan_bound_before_a_retyping_is_refused`); a logical plan made before
//!   is the runtime's to check against the table's schema.
//!
//! A table here is opened as private to its instance
//! (`CayenneTableProviderBuilder::private_to_this_instance`), as the runtime
//! opens one no other instance serves. The expected rows are the batches each
//! test builds; the expected types are the two schemas it defines.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use arrow::array::{Array, Int64Array, ListArray, TimestampMicrosecondArray};
use arrow::datatypes::{DataType, Field, Int64Type, Schema, SchemaRef, TimeUnit};
use arrow::record_batch::RecordBatch;
use cayenne::metadata::{CreateTableOptions, ObjectStoreConfig, VortexConfig};
use cayenne::metastore::object_native::{Access, NativeCatalogConfig, ObjectNativeCatalog};
use cayenne::{CayenneTableProvider, MetadataCatalog};
use datafusion::datasource::TableProvider;
use datafusion::datasource::memory::MemorySourceConfig;
use datafusion::error::DataFusionError;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{ExecutionPlan, collect};
use datafusion::prelude::SessionContext;
use datafusion_expr::dml::InsertOp;
use datafusion_table_providers::util::{
    column_reference::ColumnReference, on_conflict::OnConflict,
};
use object_store::ObjectStore;
use object_store::memory::InMemory;
use object_store::path::Path;
use object_store_sim::Op;
use object_store_sim::fault::{Fault, FaultStore};
use runtime_datafusion::error::ScanSchemaChanged;

use crate::common::{self, BackendType, TestFixture};

const TABLE: &str = "retyped";

/// Retypings each concurrent-reader run makes, alternating between the naive
/// and the zoned schema.
const STRESS_RETYPES: usize = 200;

/// Readers racing each retyping.
const STRESS_READERS: usize = 4;

/// Retypings whose median sets how long after a retyping starts a racing
/// MERGE's join may be let go (`a_merge_racing_a_retyping_*`).
const RACE_WINDOW_SAMPLES: usize = 8;

fn schema_at(zone: Option<&str>) -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new(
            "at",
            DataType::Timestamp(TimeUnit::Microsecond, zone.map(Into::into)),
            true,
        ),
    ]))
}

/// `at` as a timestamp without a zone: how Spice read a `PostgreSQL`
/// `timestamptz` over ODBC before it read it as an instant.
fn naive() -> SchemaRef {
    schema_at(None)
}

/// `at` as an instant in UTC.
fn zoned() -> SchemaRef {
    schema_at(Some("UTC"))
}

type Rows = Vec<(i64, Option<i64>)>;

/// The rows of generation `k`: ids no other generation has, a count that
/// changes from one generation to the next, and a NULL `at` every fifth row.
fn generation(k: u64) -> Rows {
    let first = i64::try_from(k).expect("generation fits i64") * 10_000;
    let count = 40 + i64::try_from(k % 13).expect("small");
    (first..first + count)
        .map(|id| (id, (id % 5 != 0).then_some(id * 1_000_003)))
        .collect()
}

fn batch(schema: &SchemaRef, rows: &Rows) -> RecordBatch {
    let DataType::Timestamp(_, zone) = schema.field(1).data_type() else {
        panic!("`at` is a timestamp");
    };
    RecordBatch::try_new(
        Arc::clone(schema),
        vec![
            Arc::new(Int64Array::from(
                rows.iter().map(|(id, _)| *id).collect::<Vec<_>>(),
            )),
            Arc::new(
                TimestampMicrosecondArray::from(rows.iter().map(|(_, at)| *at).collect::<Vec<_>>())
                    .with_timezone_opt(zone.clone()),
            ),
        ],
    )
    .expect("batch in its schema")
}

/// The type of `at` and the sorted rows of an answer.
fn answer(batches: &[RecordBatch]) -> Result<(Option<DataType>, Rows), String> {
    let mut rows = Vec::new();
    let mut at_type = None;
    for batch in batches {
        let schema = batch.schema();
        let field = schema
            .field_with_name("at")
            .map_err(|e| format!("the answer has no `at`: {e}"))?;
        at_type = Some(field.data_type().clone());
        let ids = batch
            .column_by_name("id")
            .and_then(|c| c.as_any().downcast_ref::<Int64Array>())
            .ok_or("`id` is not Int64")?;
        let at = batch
            .column_by_name("at")
            .and_then(|c| c.as_any().downcast_ref::<TimestampMicrosecondArray>())
            .ok_or("`at` is not a microsecond timestamp")?;
        for row in 0..batch.num_rows() {
            rows.push((ids.value(row), (!at.is_null(row)).then(|| at.value(row))));
        }
    }
    rows.sort_unstable();
    Ok((at_type, rows))
}

/// The structured refusal of a scan whose snapshot's schema is not the one its
/// query was planned at, wherever it sits in `error`'s chain.
fn schema_changed(error: &DataFusionError) -> Option<&ScanSchemaChanged> {
    let root: &(dyn std::error::Error + 'static) = error.find_root();
    let mut next = Some(root);
    while let Some(current) = next {
        if let Some(found) = current.downcast_ref::<ScanSchemaChanged>() {
            return Some(found);
        }
        if let Some(DataFusionError::External(inner)) = current.downcast_ref::<DataFusionError>()
            && let Some(found) = inner.downcast_ref::<ScanSchemaChanged>()
        {
            return Some(found);
        }
        next = current.source();
    }
    None
}

/// The Cayenne error at the root of `error`'s chain.
fn cayenne_error(error: &DataFusionError) -> Option<&cayenne::provider::Error> {
    let root: &(dyn std::error::Error + 'static) = error.find_root();
    let mut next = Some(root);
    while let Some(current) = next {
        if let Some(found) = current.downcast_ref::<cayenne::provider::Error>() {
            return Some(found);
        }
        if let Some(DataFusionError::External(inner)) = current.downcast_ref::<DataFusionError>()
            && let Some(found) = inner.downcast_ref::<cayenne::provider::Error>()
        {
            return Some(found);
        }
        next = current.source();
    }
    None
}

fn files_only() -> VortexConfig {
    VortexConfig {
        inline_max_rows: 0,
        inline_max_bytes: 0,
        inline_max_buffer_bytes: 0,
        ..VortexConfig::default()
    }
}

/// The two layouts of the replaced rows: in data files, and inlined in the
/// metastore (the default admission caps).
fn layouts() -> [(&'static str, VortexConfig); 2] {
    [("files", files_only()), ("inline", VortexConfig::default())]
}

async fn create(
    fixture: &TestFixture,
    ctx: &SessionContext,
    name: &str,
    schema: SchemaRef,
    primary_key: Vec<String>,
    config: VortexConfig,
) -> Result<Arc<CayenneTableProvider>, Box<dyn std::error::Error>> {
    create_resolving(fixture, ctx, name, schema, primary_key, None, config).await
}

/// [`create`], with a write of an existing key resolved by `on_conflict`.
async fn create_resolving(
    fixture: &TestFixture,
    ctx: &SessionContext,
    name: &str,
    schema: SchemaRef,
    primary_key: Vec<String>,
    on_conflict: Option<OnConflict>,
    config: VortexConfig,
) -> Result<Arc<CayenneTableProvider>, Box<dyn std::error::Error>> {
    let table = Arc::new(
        fixture
            .data_store
            .create_with(
                Arc::clone(&fixture.catalog) as Arc<dyn MetadataCatalog>,
                ctx.runtime_env(),
                CreateTableOptions {
                    table_name: name.to_string(),
                    schema,
                    primary_key,
                    on_conflict,
                    base_path: fixture.data_store.base_path(name),
                    partition_column: None,
                    vortex_config: config,
                },
                cayenne::CayenneTableProviderBuilder::private_to_this_instance,
            )
            .await?,
    );
    ctx.register_table(name, Arc::clone(&table) as Arc<dyn TableProvider>)?;
    Ok(table)
}

async fn select_all(
    ctx: &SessionContext,
    name: &str,
) -> Result<(Option<DataType>, Rows), Box<dyn std::error::Error>> {
    let batches = ctx
        .sql(&format!("SELECT * FROM {name}"))
        .await?
        .collect()
        .await?;
    Ok(answer(&batches)?)
}

/// Every check of a table that must hold `rows` at `schema`: its live schema, a
/// fresh query's types and rows, and the stored schema a catalog handle reads.
async fn assert_holds(
    fixture: &TestFixture,
    ctx: &SessionContext,
    table: &CayenneTableProvider,
    name: &str,
    schema: &SchemaRef,
    rows: &Rows,
    context: &str,
) -> Result<(), Box<dyn std::error::Error>> {
    assert_eq!(table.table_schema(), *schema, "{context}: the live schema");
    let (at_type, got) = select_all(ctx, name).await?;
    assert_eq!(
        at_type.as_ref(),
        Some(schema.field(1).data_type()),
        "{context}: the type a fresh query answers in"
    );
    assert_eq!(&got, rows, "{context}: the rows a fresh query returns");
    let stored = fixture.catalog.get_table(name).await?.schema;
    assert_eq!(stored, *schema, "{context}: the stored schema");
    Ok(())
}

/// What a table must hold once opened again: its name, schema and rows.
type Expected = (String, SchemaRef, Rows);

/// Open each table of `expected` again from one fresh catalog handle, as a
/// restarted instance does, and check it holds its rows at its schema. Called
/// once the test is done with the fixture's own handle: on the object-native
/// backend the fresh handle takes the location's registry over.
async fn assert_reopen_holding(
    fixture: &TestFixture,
    expected: &[Expected],
) -> Result<(), Box<dyn std::error::Error>> {
    let catalog = common::fixture_catalog(fixture.connection_string()).await?;
    catalog.init().await?;
    for (name, schema, rows) in expected {
        let ctx = SessionContext::new();
        let reopened = Arc::new(
            fixture
                .data_store
                .open_with(
                    Arc::clone(&catalog) as Arc<dyn MetadataCatalog>,
                    ctx.runtime_env(),
                    name,
                    cayenne::CayenneTableProviderBuilder::private_to_this_instance,
                )
                .await?,
        );
        ctx.register_table(name, Arc::clone(&reopened) as Arc<dyn TableProvider>)?;
        assert_eq!(
            reopened.table_schema(),
            *schema,
            "{name}: the reopened schema"
        );
        let (at_type, got) = select_all(&ctx, name).await?;
        assert_eq!(
            at_type.as_ref(),
            Some(schema.field(1).data_type()),
            "{name}: reopened type"
        );
        assert_eq!(&got, rows, "{name}: reopened rows");
    }
    Ok(())
}

#[test]
fn a_retyping_overwrite_replaces_rows_and_schema_together_sqlite() -> Result<(), String> {
    common::run_with_backend_blocking(BackendType::Sqlite, replaces_rows_and_schema_together)
}

#[test]
fn a_retyping_overwrite_replaces_rows_and_schema_together_object_native() -> Result<(), String> {
    common::run_with_backend_blocking(BackendType::ObjectNative, replaces_rows_and_schema_together)
}

async fn replaces_rows_and_schema_together(
    fixture: TestFixture,
) -> Result<(), Box<dyn std::error::Error>> {
    let mut expected: Vec<Expected> = Vec::new();
    for (layout, config) in layouts() {
        let name = format!("{TABLE}_{layout}");
        let ctx = SessionContext::new();
        let table = create(&fixture, &ctx, &name, naive(), Vec::new(), config).await?;
        let first = generation(0);
        common::insert_batch(&table, batch(&naive(), &first)).await?;
        assert_holds(&fixture, &ctx, &table, &name, &naive(), &first, layout).await?;

        // Naive to zoned, then back: neither widens the other.
        for (k, schema) in [(1_u64, zoned()), (2, naive())] {
            let rows = generation(k);
            let written = table
                .overwrite_with_schema(
                    common::single_batch_stream(batch(&schema, &rows)),
                    4,
                    &schema,
                )
                .await?;
            assert_eq!(
                written,
                u64::try_from(rows.len())?,
                "{layout} #{k}: rows written"
            );
            assert_holds(
                &fixture,
                &ctx,
                &table,
                &name,
                &schema,
                &rows,
                &format!("{layout} #{k}"),
            )
            .await?;
            // An ordinary write after the retyping writes at the new schema.
            let extra: Rows = vec![(1_000_000 + i64::try_from(k)?, Some(7))];
            common::insert_batch(&table, batch(&schema, &extra)).await?;
            let mut all = rows.clone();
            all.extend(extra);
            all.sort_unstable();
            assert_holds(
                &fixture,
                &ctx,
                &table,
                &name,
                &schema,
                &all,
                &format!("{layout} #{k} + insert"),
            )
            .await?;
        }
        table.drain_in_flight_maintenance().await?;
        let mut last = generation(2);
        last.push((1_000_002, Some(7)));
        last.sort_unstable();
        expected.push((name, naive(), last));
    }
    assert_reopen_holding(&fixture, &expected).await
}

#[test]
fn a_retyping_the_rule_does_not_allow_changes_nothing_sqlite() -> Result<(), String> {
    common::run_with_backend_blocking(BackendType::Sqlite, refusals_change_nothing)
}

#[test]
fn a_retyping_the_rule_does_not_allow_changes_nothing_object_native() -> Result<(), String> {
    common::run_with_backend_blocking(BackendType::ObjectNative, refusals_change_nothing)
}

/// The refusal `result` must be, and the reason it must name.
fn assert_refused(result: cayenne::provider::Result<u64>, reason: &str, context: &str) {
    match result {
        Err(cayenne::provider::Error::InvalidConfiguration { message, .. }) => assert!(
            message.contains(reason),
            "{context}: refused for another reason: {message}"
        ),
        other => panic!("{context}: expected a refusal naming '{reason}', got {other:?}"),
    }
}

async fn refusals_change_nothing(fixture: TestFixture) -> Result<(), Box<dyn std::error::Error>> {
    let ctx = SessionContext::new();
    let rows = generation(0);

    // A key column's type.
    let keyed = create(
        &fixture,
        &ctx,
        "keyed",
        naive(),
        vec!["id".into()],
        files_only(),
    )
    .await?;
    common::insert_batch(&keyed, batch(&naive(), &rows)).await?;
    let id_as_text = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Utf8, false),
        naive().field(1).clone(),
    ]));
    let text_rows = RecordBatch::try_new(
        Arc::clone(&id_as_text),
        vec![
            Arc::new(arrow::array::StringArray::from(vec!["1"])),
            Arc::new(TimestampMicrosecondArray::from(vec![Some(1)])),
        ],
    )?;
    assert_refused(
        keyed
            .overwrite_with_schema(common::single_batch_stream(text_rows), 4, &id_as_text)
            .await,
        "key",
        "a key column",
    );
    assert_holds(
        &fixture,
        &ctx,
        &keyed,
        "keyed",
        &naive(),
        &rows,
        "after a key refusal",
    )
    .await?;

    // A renamed column.
    let plain = create(&fixture, &ctx, "plain", naive(), Vec::new(), files_only()).await?;
    common::insert_batch(&plain, batch(&naive(), &rows)).await?;
    let renamed = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("at_utc", zoned().field(1).data_type().clone(), true),
    ]));
    let renamed_rows = RecordBatch::try_new(
        Arc::clone(&renamed),
        batch(&zoned(), &rows).columns().to_vec(),
    )?;
    assert_refused(
        plain
            .overwrite_with_schema(common::single_batch_stream(renamed_rows), 4, &renamed)
            .await,
        "name",
        "a renamed column",
    );
    assert_holds(
        &fixture,
        &ctx,
        &plain,
        "plain",
        &naive(),
        &rows,
        "after a rename refusal",
    )
    .await?;

    // Rows that are not in the schema the overwrite would commit.
    assert_refused(
        plain
            .overwrite_with_schema(
                common::single_batch_stream(batch(&naive(), &rows)),
                4,
                &zoned(),
            )
            .await,
        "not in the schema it commits",
        "rows in another schema",
    );
    assert_holds(
        &fixture,
        &ctx,
        &plain,
        "plain",
        &naive(),
        &rows,
        "after a mismatched-rows refusal",
    )
    .await?;

    // A nested column.
    let list_of = |zone: Option<&str>| {
        Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new(
                "ats",
                DataType::List(Arc::new(Field::new(
                    "item",
                    DataType::Timestamp(TimeUnit::Microsecond, zone.map(Into::into)),
                    true,
                ))),
                true,
            ),
        ]))
    };
    let lists = create(
        &fixture,
        &ctx,
        "lists",
        list_of(None),
        Vec::new(),
        files_only(),
    )
    .await?;
    let list_rows = |zone: Option<&str>| -> Result<RecordBatch, Box<dyn std::error::Error>> {
        let schema = list_of(zone);
        let DataType::List(item) = schema.field(1).data_type().clone() else {
            unreachable!("the column is a list");
        };
        let values = TimestampMicrosecondArray::from(vec![1_i64, 2, 3])
            .with_timezone_opt(zone.map(Arc::<str>::from));
        let list = ListArray::try_new(
            item,
            arrow::buffer::OffsetBuffer::from_lengths([2, 1]),
            Arc::new(values),
            None,
        )?;
        Ok(RecordBatch::try_new(
            schema,
            vec![Arc::new(Int64Array::from(vec![1, 2])), Arc::new(list)],
        )?)
    };
    common::insert_batch(&lists, list_rows(None)?).await?;
    assert_refused(
        lists
            .overwrite_with_schema(
                common::single_batch_stream(list_rows(Some("UTC"))?),
                4,
                &list_of(Some("UTC")),
            )
            .await,
        "nested",
        "a nested column",
    );
    assert_eq!(
        lists.table_schema(),
        list_of(None),
        "after a nested refusal"
    );
    assert_eq!(
        fixture.catalog.get_table("lists").await?.schema,
        list_of(None),
        "after a nested refusal, stored"
    );
    let counted = ctx
        .sql("SELECT count(*) FROM lists")
        .await?
        .collect()
        .await?;
    assert_eq!(
        counted[0]
            .column(0)
            .as_any()
            .downcast_ref::<arrow::array::PrimitiveArray<Int64Type>>()
            .map(|c| c.value(0)),
        Some(2),
        "after a nested refusal, rows"
    );

    // A table that keeps its rows in memory reloads instead.
    let in_memory = create(
        &fixture,
        &ctx,
        "in_memory",
        naive(),
        Vec::new(),
        common::lookup_index::memory_mode_config(),
    )
    .await?;
    common::insert_batch(&in_memory, batch(&naive(), &rows)).await?;
    assert_refused(
        in_memory
            .overwrite_with_schema(
                common::single_batch_stream(batch(&zoned(), &rows)),
                4,
                &zoned(),
            )
            .await,
        "in memory",
        "a memory-mode table",
    );
    assert_eq!(
        in_memory.table_schema(),
        naive(),
        "after a memory-mode refusal"
    );
    let (at_type, got) = select_all(&ctx, "in_memory").await?;
    assert_eq!(at_type.as_ref(), Some(naive().field(1).data_type()));
    assert_eq!(got, rows, "after a memory-mode refusal, rows");
    Ok(())
}

/// A copy in the shared state location may be open on other instances, so it
/// is not retyped: the writer is refused and changes nothing, and a replica
/// serving the copy serves it on at its schema.
#[tokio::test]
async fn a_copy_in_the_shared_location_is_not_retyped_and_a_replica_serves_on()
-> Result<(), Box<dyn std::error::Error>> {
    const LOCATION: &str = "s3://bucket/state/cayenne/v1";
    let objects: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let open = async |access: Access| -> Result<ObjectNativeCatalog, Box<dyn std::error::Error>> {
        let catalog = ObjectNativeCatalog::open_or_create_at_with_config(
            Arc::clone(&objects),
            Path::from(common::LOCATION_CATALOG),
            LOCATION,
            NativeCatalogConfig {
                access,
                ..NativeCatalogConfig::default()
            },
        )
        .await?;
        catalog.init().await?;
        Ok(catalog)
    };
    let writer_catalog = open(Access::Writer).await?;
    let data_url = common::location_data_url(&writer_catalog, TABLE);
    let builder = |catalog: Arc<dyn MetadataCatalog>, ctx: &SessionContext| {
        Ok::<_, url::ParseError>(common::table_builder_on_store(
            catalog,
            ctx.runtime_env(),
            ObjectStoreConfig {
                url: url::Url::parse(&data_url)?,
                store: Arc::clone(&objects),
            },
        ))
    };
    let writer_ctx = SessionContext::new();
    let writer = Arc::new(
        builder(Arc::new(writer_catalog), &writer_ctx)?
            .create(CreateTableOptions {
                table_name: TABLE.to_string(),
                schema: naive(),
                primary_key: Vec::new(),
                on_conflict: None,
                base_path: data_url.clone(),
                partition_column: None,
                vortex_config: files_only(),
            })
            .await?,
    );
    writer_ctx.register_table(TABLE, Arc::clone(&writer) as Arc<dyn TableProvider>)?;
    let rows = generation(0);
    common::insert_batch(&writer, batch(&naive(), &rows)).await?;
    writer.drain_in_flight_maintenance().await?;

    let replica_ctx = SessionContext::new();
    let replica = Arc::new(
        builder(Arc::new(open(Access::Replica).await?), &replica_ctx)?
            .open(TABLE)
            .await?,
    );
    replica_ctx.register_table(TABLE, Arc::clone(&replica) as Arc<dyn TableProvider>)?;
    let serves =
        async |ctx: &SessionContext, who: &str| -> Result<(), Box<dyn std::error::Error>> {
            let (at_type, got) = select_all(ctx, TABLE).await?;
            assert_eq!(
                at_type.as_ref(),
                Some(naive().field(1).data_type()),
                "{who}: type"
            );
            assert_eq!(got, rows, "{who}: rows");
            Ok(())
        };
    serves(&replica_ctx, "the replica before").await?;

    assert_refused(
        writer
            .overwrite_with_schema(
                common::single_batch_stream(batch(&zoned(), &generation(1))),
                4,
                &zoned(),
            )
            .await,
        "shared state location",
        "a copy in the shared location",
    );
    assert_eq!(writer.table_schema(), naive(), "the writer's schema");
    serves(&writer_ctx, "the writer after the refusal").await?;
    serves(&replica_ctx, "the replica after the refusal").await?;
    Ok(())
}

/// Whether `path` is a log head: the catalog's or a dataset's.
fn is_head(path: &Path) -> bool {
    path.filename() == Some("head")
}

/// How a retyping's commit fails.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Failure {
    /// No object can be written but a log head, so the overwrite fails before
    /// it publishes anything.
    BeforePublication,
    /// Every head write fails: the publication does not land, and the writer
    /// cannot tell that it did not.
    PublicationRefused,
    /// The first head write lands and its answer is lost.
    PublicationAnswerLost,
}

#[test]
fn a_failed_retyping_commit_leaves_one_side_whole() -> Result<(), String> {
    std::thread::Builder::new()
        .stack_size(common::TEST_STACK_SIZE)
        .spawn(|| {
            tokio::runtime::Builder::new_current_thread()
                .thread_stack_size(common::TEST_STACK_SIZE)
                .enable_all()
                .build()
                .map_err(|e| e.to_string())?
                .block_on(async {
                    for failure in [
                        Failure::BeforePublication,
                        Failure::PublicationRefused,
                        Failure::PublicationAnswerLost,
                    ] {
                        for (layout, config) in layouts() {
                            failed_commit(failure, layout, config)
                                .await
                                .map_err(|e| format!("{failure:?}, {layout}: {e}"))?;
                        }
                    }
                    Ok(())
                })
        })
        .map_err(|e| e.to_string())?
        .join()
        .unwrap_or_else(|payload| std::panic::resume_unwind(payload))
}

/// A writer whose retyping commit failed serves exactly one side, rows and
/// schema together, or refuses every query until the dataset loads again; and
/// an instance that loads it again serves the side the location holds.
async fn failed_commit(
    failure: Failure,
    layout: &str,
    config: VortexConfig,
) -> Result<(), Box<dyn std::error::Error>> {
    let faults: Arc<parking_lot::Mutex<Option<Arc<FaultStore>>>> = Arc::default();
    let (fixture, _store) = TestFixture::object_native_through({
        let faults = Arc::clone(&faults);
        move |store| {
            let wrapped = Arc::new(FaultStore::new(store));
            *faults.lock() = Some(Arc::clone(&wrapped));
            wrapped as Arc<dyn ObjectStore>
        }
    })
    .await?;
    let faults = faults.lock().clone().ok_or("the fault store")?;
    let name = format!("{TABLE}_{layout}");
    let ctx = SessionContext::new();
    let table = create(&fixture, &ctx, &name, naive(), Vec::new(), config).await?;
    let old = generation(0);
    common::insert_batch(&table, batch(&naive(), &old)).await?;
    table.drain_in_flight_maintenance().await?;

    let new = generation(1);
    match failure {
        Failure::BeforePublication => {
            for op in [Op::Put, Op::Create, Op::MultipartBegin] {
                faults.fail_while(op, |path| !is_head(path));
            }
        }
        Failure::PublicationRefused => faults.fail_while(Op::Cas, is_head),
        Failure::PublicationAnswerLost => faults.arm(Op::Cas, is_head, Fault::DropResponse),
    }
    let result = table
        .overwrite_with_schema(
            common::single_batch_stream(batch(&zoned(), &new)),
            4,
            &zoned(),
        )
        .await;
    faults.clear_rules();
    let landed = match failure {
        Failure::BeforePublication | Failure::PublicationRefused => {
            assert!(
                result.is_err(),
                "the commit reports its failure, got {result:?}"
            );
            false
        }
        // The head write landed: a writer that learns so reports success.
        Failure::PublicationAnswerLost => true,
    };
    let (schema, rows) = if landed {
        (zoned(), new)
    } else {
        (naive(), old)
    };
    match select_all(&ctx, &name).await {
        Ok(served) => {
            assert_eq!(
                served,
                (Some(schema.field(1).data_type().clone()), rows.clone()),
                "the writer serves one side whole ({result:?})"
            );
            assert_eq!(table.table_schema(), schema, "the writer's live schema");
        }
        Err(refusal) => {
            assert!(
                failure != Failure::BeforePublication,
                "nothing was published, so the writer serves on: {refusal}"
            );
            assert!(
                refusal
                    .to_string()
                    .contains("could not confirm whether it committed"),
                "the writer refuses with the lost-outcome error: {refusal}"
            );
        }
    }
    let (schema, rows) = if failure == Failure::BeforePublication {
        // The same retyping commits once the store accepts writes again.
        let next = generation(2);
        table
            .overwrite_with_schema(
                common::single_batch_stream(batch(&zoned(), &next)),
                4,
                &zoned(),
            )
            .await?;
        assert_holds(
            &fixture,
            &ctx,
            &table,
            &name,
            &zoned(),
            &next,
            "after the retry",
        )
        .await?;
        table.drain_in_flight_maintenance().await?;
        (zoned(), next)
    } else {
        (schema, rows)
    };
    drop(ctx);
    drop(table);
    assert_reopen_holding(&fixture, &[(name, schema, rows)]).await
}

#[test]
fn a_write_planned_before_a_retyping_stores_nothing_sqlite() -> Result<(), String> {
    common::run_with_backend_blocking(BackendType::Sqlite, writes_planned_before)
}

#[test]
fn a_write_planned_before_a_retyping_stores_nothing_object_native() -> Result<(), String> {
    common::run_with_backend_blocking(BackendType::ObjectNative, writes_planned_before)
}

/// A write planned at the naive schema, an append or an overwrite, run after
/// the table took the zoned one, is refused naming the column, and the table
/// holds exactly the retyping's rows.
async fn writes_planned_before(fixture: TestFixture) -> Result<(), Box<dyn std::error::Error>> {
    for op in [InsertOp::Append, InsertOp::Overwrite] {
        for (layout, config) in layouts() {
            let name = format!("{TABLE}_{layout}_{op}")
                .to_lowercase()
                .replace(' ', "_");
            let ctx = SessionContext::new();
            let table = create(&fixture, &ctx, &name, naive(), Vec::new(), config).await?;
            common::insert_batch(&table, batch(&naive(), &generation(0))).await?;
            let stale: Rows = vec![(424_242, Some(7))];
            let input =
                MemorySourceConfig::try_new_exec(&[vec![batch(&naive(), &stale)]], naive(), None)?;
            let write: Arc<dyn ExecutionPlan> = table.insert_into(&ctx.state(), input, op).await?;
            let next = generation(1);
            table
                .overwrite_with_schema(
                    common::single_batch_stream(batch(&zoned(), &next)),
                    4,
                    &zoned(),
                )
                .await?;
            let refusal = collect(write, ctx.task_ctx())
                .await
                .err()
                .ok_or_else(|| format!("{name}: the write planned at the replaced schema ran"))?;
            match cayenne_error(&refusal) {
                Some(cayenne::provider::Error::PlannedAtReplacedSchema {
                    table: refused,
                    column,
                    planned,
                    current,
                }) => assert_eq!(
                    (refused.as_str(), column.as_str(), planned, current),
                    (
                        name.as_str(),
                        "at",
                        naive().field(1).data_type(),
                        zoned().field(1).data_type()
                    ),
                    "{name}: the refusal"
                ),
                other => panic!(
                    "{name}: expected the planned-at-replaced-schema refusal, got {other:?}: {refusal}"
                ),
            }
            assert_holds(&fixture, &ctx, &table, &name, &zoned(), &next, &name).await?;
        }
    }
    Ok(())
}

/// The planned-at-replaced-schema refusal of `name`'s column `at`, from the
/// naive type to the zoned one; panics naming `context` on anything else.
fn assert_planned_at_replaced(refusal: &cayenne::provider::Error, name: &str, context: &str) {
    match refusal {
        cayenne::provider::Error::PlannedAtReplacedSchema {
            table: refused,
            column,
            planned,
            current,
        } => assert_eq!(
            (refused.as_str(), column.as_str(), planned, current),
            (
                name,
                "at",
                naive().field(1).data_type(),
                zoned().field(1).data_type()
            ),
            "{context}: the refusal"
        ),
        other => panic!("{context}: expected the planned-at-replaced-schema refusal, got {other}"),
    }
}

/// Start retyping `table` to the zoned schema with `next`'s rows, and return
/// once the retyping is reading them, with the handle that lets it go on and
/// its task.
async fn park_retyping(
    table: &Arc<CayenneTableProvider>,
    next: &Rows,
) -> Result<
    (
        tokio::sync::oneshot::Sender<()>,
        tokio::task::JoinHandle<cayenne::provider::Result<u64>>,
    ),
    Box<dyn std::error::Error>,
> {
    let (reached, at_rows) = tokio::sync::oneshot::channel::<()>();
    let (release, released) = tokio::sync::oneshot::channel::<()>();
    let rows = batch(&zoned(), next);
    let parked = futures::stream::once(async move {
        let _ = reached.send(());
        released
            .await
            .map_err(|e| DataFusionError::External(Box::new(e)))?;
        Ok::<RecordBatch, DataFusionError>(rows)
    });
    let data = Box::pin(RecordBatchStreamAdapter::new(zoned(), parked));
    let retyping = tokio::spawn({
        let table = Arc::clone(table);
        async move { table.overwrite_with_schema(data, 4, &zoned()).await }
    });
    tokio::time::timeout(std::time::Duration::from_secs(30), at_rows).await??;
    Ok((release, retyping))
}

#[test]
fn a_cdc_append_begun_before_a_retyping_stores_nothing_sqlite() -> Result<(), String> {
    common::run_with_backend_blocking(BackendType::Sqlite, cdc_append_begun_before)
}

#[test]
fn a_cdc_append_begun_before_a_retyping_stores_nothing_object_native() -> Result<(), String> {
    common::run_with_backend_blocking(BackendType::ObjectNative, cdc_append_begun_before)
}

/// A CDC append in the replaced types is refused naming the column, and the
/// table holds exactly the retyping's rows: one that read the table's naive
/// schema and then waited for the write lock the retyping holds, with rows in
/// the zoned types its source now reads, and one begun once the retyping has
/// published, with rows its source read in the naive types.
async fn cdc_append_begun_before(fixture: TestFixture) -> Result<(), Box<dyn std::error::Error>> {
    for waited in [true, false] {
        for (layout, config) in layouts() {
            let name = format!(
                "{TABLE}_cdc_{}_{layout}",
                if waited { "waited" } else { "after" }
            );
            let ctx = SessionContext::new();
            let table = create(
                &fixture,
                &ctx,
                &name,
                naive(),
                vec!["id".to_string()],
                config,
            )
            .await?;
            common::insert_batch(&table, batch(&naive(), &generation(0))).await?;
            let next = generation(1);
            let task_ctx = ctx.task_ctx();
            let stale: Rows = vec![(424_242, Some(7))];
            let outcome = if waited {
                let (release, retyping) = park_retyping(&table, &next).await?;
                let mut append = Box::pin(table.write_cdc_append_stream(
                    common::single_batch_stream(batch(&zoned(), &stale)),
                    &task_ctx,
                ));
                assert!(
                    futures::poll!(&mut append).is_pending(),
                    "{name}: the CDC append waits for the retyping"
                );
                release
                    .send(())
                    .map_err(|()| "the retyping stopped reading its rows")?;
                retyping.await??;
                tokio::time::timeout(std::time::Duration::from_secs(30), append).await?
            } else {
                table
                    .overwrite_with_schema(
                        common::single_batch_stream(batch(&zoned(), &next)),
                        4,
                        &zoned(),
                    )
                    .await?;
                table
                    .write_cdc_append_stream(
                        common::single_batch_stream(batch(&naive(), &stale)),
                        &task_ctx,
                    )
                    .await
            };
            match outcome {
                Ok(write) => {
                    if write.has_pending_finalize() {
                        write.finish().await?;
                    }
                    let held = select_all(&ctx, &name).await;
                    panic!(
                        "{name}: the CDC append in the replaced types was written; the table now answers {held:?}"
                    );
                }
                Err(refusal) => {
                    if waited {
                        // Its rows arrive in the new types; it is the schema it
                        // cast them to that was replaced.
                        match &refusal {
                            cayenne::provider::Error::PlannedAtReplacedSchema {
                                column,
                                planned,
                                ..
                            } => assert_eq!(
                                (column.as_str(), planned),
                                ("at", naive().field(1).data_type()),
                                "{name}: the refusal"
                            ),
                            other => panic!(
                                "{name}: expected the planned-at-replaced-schema refusal, got {other}"
                            ),
                        }
                    }
                    assert_planned_at_replaced(&refusal, &name, &name);
                }
            }
            assert_holds(&fixture, &ctx, &table, &name, &zoned(), &next, &name).await?;
        }
    }
    Ok(())
}

#[test]
fn a_delete_or_update_planned_before_a_retyping_changes_nothing_sqlite() -> Result<(), String> {
    common::run_with_backend_blocking(BackendType::Sqlite, dml_planned_before)
}

#[test]
fn a_delete_or_update_planned_before_a_retyping_changes_nothing_object_native() -> Result<(), String>
{
    common::run_with_backend_blocking(BackendType::ObjectNative, dml_planned_before)
}

/// A DELETE or UPDATE planned at the naive schema, with and without a primary
/// key, run after the table took the zoned one, is refused naming the column,
/// and the table holds exactly the retyping's rows. Each statement matches
/// rows of the retyping too, so one that ran would change them.
async fn dml_planned_before(fixture: TestFixture) -> Result<(), Box<dyn std::error::Error>> {
    let next = generation(1);
    let (kept_id, _) = next[1];
    let statements = [
        (
            "delete",
            "DELETE FROM {name} WHERE at > TIMESTAMP '1970-01-01 00:00:00'".to_string(),
        ),
        (
            "update",
            format!(
                "UPDATE {{name}} SET at = TIMESTAMP '2000-01-01 00:00:00' WHERE id = {kept_id}"
            ),
        ),
    ];
    for keyed in [false, true] {
        for (kind, statement) in &statements {
            for (layout, config) in layouts() {
                let name = format!(
                    "{TABLE}_{kind}_{}_{layout}",
                    if keyed { "keyed" } else { "unkeyed" }
                );
                let context = name.clone();
                let ctx = SessionContext::new();
                let key = if keyed {
                    vec!["id".to_string()]
                } else {
                    Vec::new()
                };
                let table = create(&fixture, &ctx, &name, naive(), key, config).await?;
                common::insert_batch(&table, batch(&naive(), &generation(0))).await?;
                let sql = statement.replace("{name}", &name);
                let plan = ctx.sql(&sql).await?.create_physical_plan().await?;
                table
                    .overwrite_with_schema(
                        common::single_batch_stream(batch(&zoned(), &next)),
                        4,
                        &zoned(),
                    )
                    .await?;
                match collect(plan, ctx.task_ctx()).await {
                    Ok(answer) => {
                        let held = select_all(&ctx, &name).await;
                        panic!(
                            "{context}: `{sql}` planned at the replaced schema ran, answering {answer:?}; the table now answers {held:?}"
                        );
                    }
                    Err(refusal) => match cayenne_error(&refusal) {
                        Some(found) => assert_planned_at_replaced(found, &name, &context),
                        None => panic!(
                            "{context}: expected the planned-at-replaced-schema refusal, got {refusal}"
                        ),
                    },
                }
                assert_holds(&fixture, &ctx, &table, &name, &zoned(), &next, &context).await?;
            }
        }
    }
    Ok(())
}

#[test]
fn a_staged_append_in_the_replaced_types_stores_nothing_sqlite() -> Result<(), String> {
    common::run_with_backend_blocking(BackendType::Sqlite, staged_append_after)
}

#[test]
fn a_staged_append_in_the_replaced_types_stores_nothing_object_native() -> Result<(), String> {
    common::run_with_backend_blocking(BackendType::ObjectNative, staged_append_after)
}

/// The ways a keyless append is staged before its commit.
#[derive(Debug, Clone, Copy)]
enum Staging {
    /// [`CayenneTableProvider::begin_staged_append`], committed on its own.
    Alone,
    /// [`CayenneTableProvider::begin_deferred_snapshot_append`], deferred to a
    /// partitioned table's commit.
    Deferred,
    /// [`CayenneTableProvider::stage_append_files`], whose batch
    /// [`CayenneTableProvider::commit_staged_files`] commits: written at its
    /// final keys by any instance, and committed by the one that writes the
    /// dataset.
    Batch,
}

/// The staging each backend's tables take: a table outside the object-native
/// location stages through a staging snapshot, and one in it writes its
/// staged batches at their final keys.
fn stagings(backend: BackendType) -> &'static [Staging] {
    match backend {
        BackendType::Sqlite => &[Staging::Alone, Staging::Deferred],
        BackendType::ObjectNative => &[Staging::Batch],
    }
}

fn staged_batch_id(slice: &str, number: u64) -> cayenne::provider::StagedBatchId {
    cayenne::provider::StagedBatchId {
        slice: slice.to_string(),
        number,
    }
}

/// A staged append whose rows are in the naive types, begun after the table
/// took the zoned schema, is refused naming the column, before it writes
/// anything, and the table holds exactly the retyping's rows, each way the
/// backend stages an append. A batch in the zoned types then stages and
/// commits, so the refusal is the replaced type's and not the path's.
async fn staged_append_after(fixture: TestFixture) -> Result<(), Box<dyn std::error::Error>> {
    for &staging in stagings(fixture.backend_type) {
        for (layout, config) in layouts() {
            let name = format!("{TABLE}_staged_{staging:?}_{layout}").to_lowercase();
            let ctx = SessionContext::new();
            let table = create(&fixture, &ctx, &name, naive(), Vec::new(), config).await?;
            common::insert_batch(&table, batch(&naive(), &generation(0))).await?;
            let next = generation(1);
            table
                .overwrite_with_schema(
                    common::single_batch_stream(batch(&zoned(), &next)),
                    4,
                    &zoned(),
                )
                .await?;
            let stale = common::single_batch_stream(batch(&naive(), &vec![(424_242, Some(7))]));
            match staging {
                Staging::Deferred => match table.begin_deferred_snapshot_append(stale, 1).await {
                    Ok(prepared) => {
                        drop(prepared);
                        panic!("{name}: an append in the replaced types was staged");
                    }
                    Err(refusal) => assert_planned_at_replaced(&refusal, &name, &name),
                },
                Staging::Alone => match table.begin_staged_append(stale, 1).await {
                    Ok(staged) => {
                        let committed = staged.commit().await;
                        let held = select_all(&ctx, &name).await;
                        panic!(
                            "{name}: an append in the replaced types was staged; its commit gave {committed:?} and the table now answers {held:?}"
                        );
                    }
                    Err(refusal) => assert_planned_at_replaced(&refusal, &name, &name),
                },
                Staging::Batch => {
                    match table
                        .stage_append_files(stale, staged_batch_id("stale", 1))
                        .await
                    {
                        Ok(staged) => {
                            let committed = table.commit_staged_files(staged).await;
                            let held = select_all(&ctx, &name).await;
                            panic!(
                                "{name}: a batch in the replaced types was staged; its commit gave {committed:?} and the table now answers {held:?}"
                            );
                        }
                        Err(refusal) => assert_planned_at_replaced(&refusal, &name, &name),
                    }
                    assert_holds(&fixture, &ctx, &table, &name, &zoned(), &next, &name).await?;
                    let fresh = vec![(424_243, Some(8))];
                    let staged = table
                        .stage_append_files(
                            common::single_batch_stream(batch(&zoned(), &fresh)),
                            staged_batch_id("fresh", 1),
                        )
                        .await?;
                    assert_eq!(
                        table.commit_staged_files(staged).await?,
                        cayenne::provider::StagedCommit::Committed { rows: 1 },
                        "{name}: a batch in the zoned types commits"
                    );
                    let mut held = next.clone();
                    held.extend(fresh);
                    held.sort_unstable();
                    assert_holds(&fixture, &ctx, &table, &name, &zoned(), &held, &name).await?;
                    continue;
                }
            }
            assert_holds(&fixture, &ctx, &table, &name, &zoned(), &next, &name).await?;
        }
    }
    Ok(())
}

#[test]
fn an_overwrite_in_the_replaced_types_stores_nothing_sqlite() -> Result<(), String> {
    common::run_with_backend_blocking(BackendType::Sqlite, overwrite_after)
}

#[test]
fn an_overwrite_in_the_replaced_types_stores_nothing_object_native() -> Result<(), String> {
    common::run_with_backend_blocking(BackendType::ObjectNative, overwrite_after)
}

/// An overwrite whose rows are in the naive types, begun after the table took
/// the zoned schema without being a retyping itself, is refused naming the
/// column, and the table holds exactly the retyping's rows. An overwrite in
/// the zoned types then replaces them, so the refusal is the replaced type's.
async fn overwrite_after(fixture: TestFixture) -> Result<(), Box<dyn std::error::Error>> {
    for (layout, config) in layouts() {
        let name = format!("{TABLE}_overwritten_{layout}");
        let ctx = SessionContext::new();
        let table = create(&fixture, &ctx, &name, naive(), Vec::new(), config).await?;
        common::insert_batch(&table, batch(&naive(), &generation(0))).await?;
        let next = generation(1);
        table
            .overwrite_with_schema(
                common::single_batch_stream(batch(&zoned(), &next)),
                4,
                &zoned(),
            )
            .await?;
        let stale = common::single_batch_stream(batch(&naive(), &generation(2)));
        match table.begin_overwrite(stale, 4).await {
            Ok(prepared) => {
                let committed = prepared.apply_owned_txn().await;
                let finished = prepared.finish().await;
                let held = select_all(&ctx, &name).await;
                panic!(
                    "{name}: an overwrite in the replaced types began; its commit gave {committed:?}, its publish {finished:?}, and the table now answers {held:?}"
                );
            }
            Err(refusal) => assert_planned_at_replaced(&refusal, &name, &name),
        }
        assert_holds(&fixture, &ctx, &table, &name, &zoned(), &next, &name).await?;
        let fresh = generation(3);
        let prepared = table
            .begin_overwrite(common::single_batch_stream(batch(&zoned(), &fresh)), 4)
            .await?;
        prepared.apply_owned_txn().await?;
        prepared.finish().await?;
        assert_holds(&fixture, &ctx, &table, &name, &zoned(), &fresh, &name).await?;
    }
    Ok(())
}

#[test]
fn an_encoded_write_follows_the_types_it_encodes_sqlite() -> Result<(), String> {
    common::run_with_backend_blocking(BackendType::Sqlite, encoded_writes)
}

#[test]
fn an_encoded_write_follows_the_types_it_encodes_object_native() -> Result<(), String> {
    common::run_with_backend_blocking(BackendType::ObjectNative, encoded_writes)
}

/// How a test encodes a column's values.
#[derive(Clone, Copy, Debug)]
enum Encoding {
    Dictionary,
    /// A dictionary whose values are a dictionary.
    NestedDictionary,
    RunEnd,
}

const ENCODINGS: [Encoding; 3] = [
    Encoding::Dictionary,
    Encoding::NestedDictionary,
    Encoding::RunEnd,
];

/// Whether a table in `layout` stores rows encoded as `encoding`: the inline
/// tier writes Arrow IPC, which refuses a dictionary of dictionaries.
fn stores(layout: &str, encoding: Encoding) -> bool {
    !(layout == "inline" && matches!(encoding, Encoding::NestedDictionary))
}

/// Panics, naming `context`, unless `written` is the inline tier's refusal of
/// a dictionary of dictionaries ([`stores`]).
fn assert_not_stored(
    written: Result<cayenne::provider::PreparedOverwrite, cayenne::provider::Error>,
    context: &str,
) {
    match written {
        Ok(_) => panic!("{context}: the inline tier began a write of a dictionary of dictionaries"),
        Err(refusal) => assert!(
            refusal
                .to_string()
                .contains("cannot encode direct dictionary-of-dictionary values"),
            "{context}: expected the inline tier's refusal of a dictionary of dictionaries, got {refusal}"
        ),
    }
}

/// `values` encoded as `encoding`, one key or run per value.
fn encode(values: &arrow::array::ArrayRef, encoding: Encoding) -> arrow::array::ArrayRef {
    let len = i32::try_from(values.len()).expect("rows fit i32");
    let dictionary = |values: arrow::array::ArrayRef| -> arrow::array::ArrayRef {
        Arc::new(
            arrow::array::DictionaryArray::<arrow::datatypes::Int32Type>::try_new(
                arrow::array::Int32Array::from((0..len).collect::<Vec<_>>()),
                values,
            )
            .expect("a dictionary over the values"),
        )
    };
    match encoding {
        Encoding::Dictionary => dictionary(Arc::clone(values)),
        Encoding::NestedDictionary => dictionary(dictionary(Arc::clone(values))),
        Encoding::RunEnd => Arc::new(
            arrow::array::RunArray::<arrow::datatypes::Int32Type>::try_new(
                &arrow::array::Int32Array::from((1..=len).collect::<Vec<_>>()),
                values.as_ref(),
            )
            .expect("runs over the values"),
        ),
    }
}

/// `plain` with its second column encoded as `encoding`.
fn encoded_batch(plain: &RecordBatch, encoding: Encoding) -> RecordBatch {
    let encoded = encode(plain.column(1), encoding);
    let schema = plain.schema();
    let fields = vec![
        schema.field(0).clone(),
        Field::new(schema.field(1).name(), encoded.data_type().clone(), true),
    ];
    RecordBatch::try_new(
        Arc::new(Schema::new(fields)),
        vec![Arc::clone(plain.column(0)), encoded],
    )
    .expect("rows in the encoded schema")
}

/// The planned-at-replaced-schema refusal of `name`'s column `at`, naming
/// `encoded`, the type the rows hold it in, and the zoned type the column has
/// now; panics naming `context` on anything else.
fn assert_encoded_refused(
    refusal: &cayenne::provider::Error,
    name: &str,
    encoded: &DataType,
    context: &str,
) {
    match refusal {
        cayenne::provider::Error::PlannedAtReplacedSchema {
            table,
            column,
            planned,
            current,
        } => assert_eq!(
            (table.as_str(), column.as_str(), planned, current),
            (name, "at", encoded, zoned().field(1).data_type()),
            "{context}: the refusal"
        ),
        other => panic!("{context}: expected the planned-at-replaced-schema refusal, got {other}"),
    }
}

/// The type rows hold an encoded column in is the type of the values it
/// encodes, through a dictionary, a dictionary of a dictionary, or runs. Rows
/// in the naive types, encoded, are refused after the table took the zoned
/// schema, by an overwrite and by a staged batch, naming the column, and the
/// table holds exactly the rows it held. Rows in the zoned types, encoded the
/// same way, then replace them; the inline tier refuses a dictionary of
/// dictionaries ([`stores`]) and keeps the rows it held.
async fn encoded_writes(fixture: TestFixture) -> Result<(), Box<dyn std::error::Error>> {
    for (layout, config) in layouts() {
        let name = format!("{TABLE}_encoded_{layout}");
        let ctx = SessionContext::new();
        let table = create(&fixture, &ctx, &name, naive(), Vec::new(), config).await?;
        common::insert_batch(&table, batch(&naive(), &generation(0))).await?;
        let mut held = generation(1);
        table
            .overwrite_with_schema(
                common::single_batch_stream(batch(&zoned(), &held)),
                4,
                &zoned(),
            )
            .await?;
        for (round, encoding) in (0_u64..).zip(ENCODINGS) {
            let context = format!("{name}, {encoding:?}");
            let stale = encoded_batch(&batch(&naive(), &generation(2)), encoding);
            let encoded = stale.schema().field(1).data_type().clone();
            match table
                .begin_overwrite(common::single_batch_stream(stale), 4)
                .await
            {
                Ok(prepared) => {
                    let committed = prepared.apply_owned_txn().await;
                    let finished = prepared.finish().await;
                    let now = select_all(&ctx, &name).await;
                    panic!(
                        "{context}: an overwrite of encoded naive timestamps began after the retyping; its commit gave {committed:?}, its publish {finished:?}, and the table now answers {now:?}"
                    );
                }
                Err(refusal) => assert_encoded_refused(&refusal, &name, &encoded, &context),
            }
            if table.stages_files() {
                let rows: Rows = vec![(424_242, Some(7))];
                match table
                    .stage_append_files(
                        common::single_batch_stream(encoded_batch(
                            &batch(&naive(), &rows),
                            encoding,
                        )),
                        staged_batch_id("encoded", round + 1),
                    )
                    .await
                {
                    Ok(staged) => {
                        let committed = table.commit_staged_files(staged).await;
                        let now = select_all(&ctx, &name).await;
                        panic!(
                            "{context}: a batch of encoded naive timestamps was staged after the retyping; its commit gave {committed:?}, and the table now answers {now:?}"
                        );
                    }
                    Err(refusal) => assert_encoded_refused(&refusal, &name, &encoded, &context),
                }
            }
            assert_holds(&fixture, &ctx, &table, &name, &zoned(), &held, &context).await?;
            let fresh = generation(3 + round);
            let written = table
                .begin_overwrite(
                    common::single_batch_stream(encoded_batch(&batch(&zoned(), &fresh), encoding)),
                    4,
                )
                .await;
            if !stores(layout, encoding) {
                assert_not_stored(written, &context);
                assert_holds(&fixture, &ctx, &table, &name, &zoned(), &held, &context).await?;
                continue;
            }
            let prepared = written.map_err(|refusal| {
                format!(
                    "{context}: an overwrite of encoded zoned timestamps was refused: {refusal}"
                )
            })?;
            prepared.apply_owned_txn().await?;
            prepared.finish().await?;
            assert_holds(&fixture, &ctx, &table, &name, &zoned(), &fresh, &context).await?;
            held = fresh;
        }
    }
    Ok(())
}

#[test]
fn an_encoded_column_in_a_narrowed_type_is_taken_sqlite() -> Result<(), String> {
    common::run_with_backend_blocking(BackendType::Sqlite, encoded_in_the_narrowed_type)
}

#[test]
fn an_encoded_column_in_a_narrowed_type_is_taken_object_native() -> Result<(), String> {
    common::run_with_backend_blocking(BackendType::ObjectNative, encoded_in_the_narrowed_type)
}

/// `id`, and `n` in `n_type`.
fn numbers_schema(n_type: DataType) -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("n", n_type, true),
    ]))
}

/// The rows `ids` in `schema` ([`numbers_schema`]): `n` is three times the
/// id, and NULL every seventh row.
fn numbers(schema: &SchemaRef, ids: std::ops::Range<i64>) -> RecordBatch {
    let n = |id: i64| (id % 7 != 0).then_some(id * 3);
    let column: arrow::array::ArrayRef = match schema.field(1).data_type() {
        DataType::Int64 => Arc::new(Int64Array::from(ids.clone().map(n).collect::<Vec<_>>())),
        DataType::Int32 => Arc::new(arrow::array::Int32Array::from(
            ids.clone()
                .map(|id| n(id).map(|n| i32::try_from(n).expect("small")))
                .collect::<Vec<_>>(),
        )),
        other => panic!("`n` is an integer, not {other}"),
    };
    RecordBatch::try_new(
        Arc::clone(schema),
        vec![Arc::new(Int64Array::from(ids.collect::<Vec<_>>())), column],
    )
    .expect("rows in their schema")
}

/// A table whose `n` a retyping took from `Int64` to `Int32` takes an
/// overwrite whose `n` is `Int32` encoded, as a dictionary, a dictionary of a
/// dictionary, or runs: its rows are in the column's type, not in the one it
/// replaced, which `Int32` widens to. The table then holds exactly those rows,
/// NULLs included, at its schema. The inline tier refuses a dictionary of
/// dictionaries ([`stores`]) and keeps the rows it held.
async fn encoded_in_the_narrowed_type(
    fixture: TestFixture,
) -> Result<(), Box<dyn std::error::Error>> {
    let wide = numbers_schema(DataType::Int64);
    let narrow = numbers_schema(DataType::Int32);
    for (layout, config) in layouts() {
        let ctx = SessionContext::new();
        let narrowed = format!("{TABLE}_narrowed_{layout}");
        let table = create(
            &fixture,
            &ctx,
            &narrowed,
            Arc::clone(&wide),
            Vec::new(),
            config,
        )
        .await?;
        common::insert_batch(&table, numbers(&wide, 0..10)).await?;
        table
            .overwrite_with_schema(
                common::single_batch_stream(numbers(&narrow, 10..20)),
                4,
                &narrow,
            )
            .await?;
        let mut held = 10..20;
        for (round, encoding) in (0_i64..).zip(ENCODINGS) {
            let context = format!("{narrowed}, {encoding:?}");
            let ids = 20 + round * 10..30 + round * 10;
            let rows = encoded_batch(&numbers(&narrow, ids.clone()), encoding);
            let written = table
                .begin_overwrite(common::single_batch_stream(rows), 4)
                .await;
            if stores(layout, encoding) {
                let prepared = written.map_err(|refusal| {
                    format!(
                        "{context}: an overwrite of encoded Int32 into an Int32 column was refused: {refusal}"
                    )
                })?;
                prepared.apply_owned_txn().await?;
                prepared.finish().await?;
                held = ids;
            } else {
                assert_not_stored(written, &context);
            }
            assert_eq!(table.table_schema(), narrow, "{context}: the live schema");
            let answered = ctx
                .sql(&format!("SELECT id, n FROM {narrowed} ORDER BY id"))
                .await?
                .collect()
                .await?;
            let mut got = Vec::new();
            for batch in &answered {
                assert_eq!(
                    batch.schema().field(1).data_type(),
                    &DataType::Int32,
                    "{context}: the type a fresh query answers `n` in"
                );
                let ids = batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .expect("id is Int64");
                let n = batch
                    .column(1)
                    .as_any()
                    .downcast_ref::<arrow::array::Int32Array>()
                    .expect("n is Int32");
                got.extend(
                    (0..batch.num_rows())
                        .map(|row| (ids.value(row), n.is_valid(row).then(|| n.value(row)))),
                );
            }
            let expected: Vec<(i64, Option<i32>)> = held
                .clone()
                .map(|id| {
                    (
                        id,
                        (id % 7 != 0).then(|| i32::try_from(id * 3).expect("small")),
                    )
                })
                .collect();
            assert_eq!(got, expected, "{context}: the rows a fresh query returns");
            assert_eq!(
                fixture.catalog.get_table(&narrowed).await?.schema,
                narrow,
                "{context}: the stored schema"
            );
        }
    }
    Ok(())
}

#[test]
fn a_string_view_follows_the_type_it_views_sqlite() -> Result<(), String> {
    common::run_with_backend_blocking(BackendType::Sqlite, string_views)
}

#[test]
fn a_string_view_follows_the_type_it_views_object_native() -> Result<(), String> {
    common::run_with_backend_blocking(BackendType::ObjectNative, string_views)
}

/// `id`, and `s` in `s_type`.
fn strings_schema(s_type: DataType) -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("s", s_type, true),
    ]))
}

/// `rows` with `s` in `s_type`: `Utf8`, a `Utf8View`, a dictionary of a
/// `Utf8View`, or `Int64`, which takes the string's number.
fn strings(s_type: &DataType, rows: &[(i64, &str)]) -> RecordBatch {
    let ids: arrow::array::ArrayRef = Arc::new(Int64Array::from(
        rows.iter().map(|(id, _)| *id).collect::<Vec<_>>(),
    ));
    let values = rows.iter().map(|(_, s)| *s);
    let column: arrow::array::ArrayRef = match s_type {
        DataType::Utf8 => Arc::new(arrow::array::StringArray::from_iter_values(values)),
        DataType::Utf8View => Arc::new(arrow::array::StringViewArray::from_iter_values(values)),
        DataType::Int64 => Arc::new(Int64Array::from(
            values
                .map(|s| s.parse::<i64>().expect("a number"))
                .collect::<Vec<_>>(),
        )),
        DataType::Dictionary(_, _) => encode(
            &(Arc::new(arrow::array::StringViewArray::from_iter_values(values))
                as arrow::array::ArrayRef),
            Encoding::Dictionary,
        ),
        other => panic!("no strings in {other}"),
    };
    let schema = strings_schema(column.data_type().clone());
    RecordBatch::try_new(schema, vec![ids, column]).expect("rows in their schema")
}

/// The rows a fresh query of `name` returns, `(id, s)` by id, `s` cast to
/// `Utf8`, after checking the query answers `s` in a string type or, when
/// `integers`, in `Int64`.
async fn strings_held(
    ctx: &SessionContext,
    name: &str,
    integers: bool,
) -> Result<Vec<(i64, Option<String>)>, Box<dyn std::error::Error>> {
    let answered = ctx
        .sql(&format!("SELECT id, s FROM {name} ORDER BY id"))
        .await?
        .collect()
        .await?;
    let mut rows = Vec::new();
    for batch in &answered {
        let answered_in = batch.schema().field(1).data_type().clone();
        assert_eq!(
            answered_in == DataType::Int64,
            integers,
            "{name}: the type a fresh query answers `s` in, {answered_in}"
        );
        let ids = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .ok_or("id is Int64")?;
        let s = arrow::compute::cast(batch.column(1), &DataType::Utf8)?;
        let s = s
            .as_any()
            .downcast_ref::<arrow::array::StringArray>()
            .ok_or("`s` cast to Utf8")?;
        rows.extend((0..batch.num_rows()).map(|row| {
            (
                ids.value(row),
                s.is_valid(row).then(|| s.value(row).to_string()),
            )
        }));
    }
    Ok(rows)
}

/// The type rows hold a string view column in is the string type it views.
/// After a retyping took `s` from `Utf8` to `Int64`, an overwrite whose `s`
/// is a `Utf8View`, plain or dictionary-encoded, is refused naming the column,
/// and the table holds exactly the retyping's rows. After a retyping back to
/// `Utf8`, an overwrite whose `s` is a `Utf8View` is taken, exactly.
async fn string_views(fixture: TestFixture) -> Result<(), Box<dyn std::error::Error>> {
    let views = [
        DataType::Utf8View,
        DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8View)),
    ];
    for (layout, config) in layouts() {
        let name = format!("{TABLE}_strings_{layout}");
        let ctx = SessionContext::new();
        let table = create(
            &fixture,
            &ctx,
            &name,
            strings_schema(DataType::Utf8),
            Vec::new(),
            config,
        )
        .await?;
        common::insert_batch(&table, strings(&DataType::Utf8, &[(1, "1"), (2, "2")])).await?;
        let integers = strings_schema(DataType::Int64);
        let retyped = [(3, "3"), (4, "4")];
        table
            .overwrite_with_schema(
                common::single_batch_stream(strings(&DataType::Int64, &retyped)),
                4,
                &integers,
            )
            .await?;
        let as_held = |rows: &[(i64, &str)]| -> Vec<(i64, Option<String>)> {
            rows.iter()
                .map(|(id, s)| (*id, Some((*s).to_string())))
                .collect()
        };
        for view in &views {
            let context = format!("{name}, {view}");
            let stale = strings(view, &[(10, "42")]);
            let planned = stale.schema().field(1).data_type().clone();
            match table
                .begin_overwrite(common::single_batch_stream(stale), 4)
                .await
            {
                Ok(prepared) => {
                    let committed = prepared.apply_owned_txn().await;
                    let finished = prepared.finish().await;
                    let now = strings_held(&ctx, &name, true).await;
                    panic!(
                        "{context}: an overwrite of string views began after the retyping to Int64; its commit gave {committed:?}, its publish {finished:?}, and the table now answers {now:?}"
                    );
                }
                Err(cayenne::provider::Error::PlannedAtReplacedSchema {
                    table: refused,
                    column,
                    planned: refused_planned,
                    current,
                }) => assert_eq!(
                    (
                        refused.as_str(),
                        column.as_str(),
                        &refused_planned,
                        &current
                    ),
                    (name.as_str(), "s", &planned, &DataType::Int64),
                    "{context}: the refusal"
                ),
                Err(other) => panic!(
                    "{context}: expected the planned-at-replaced-schema refusal, got {other}"
                ),
            }
            assert_eq!(table.table_schema(), integers, "{context}: the live schema");
            assert_eq!(
                strings_held(&ctx, &name, true).await?,
                as_held(&retyped),
                "{context}: the rows a fresh query returns"
            );
        }
        let back = strings_schema(DataType::Utf8);
        table
            .overwrite_with_schema(
                common::single_batch_stream(strings(&DataType::Utf8, &[(5, "5")])),
                4,
                &back,
            )
            .await?;
        let fresh = [(6, "six"), (7, "seven")];
        let prepared = table
            .begin_overwrite(
                common::single_batch_stream(strings(&DataType::Utf8View, &fresh)),
                4,
            )
            .await
            .map_err(|refusal| {
                format!(
                    "{name}: an overwrite of string views into a Utf8 column was refused: {refusal}"
                )
            })?;
        prepared.apply_owned_txn().await?;
        prepared.finish().await?;
        assert_eq!(table.table_schema(), back, "{name}: the live schema");
        assert_eq!(
            strings_held(&ctx, &name, false).await?,
            as_held(&fresh),
            "{name}: the rows a fresh query returns"
        );
        assert_eq!(
            fixture.catalog.get_table(&name).await?.schema,
            back,
            "{name}: the stored schema"
        );
    }
    Ok(())
}

#[test]
fn an_upsert_staged_before_a_retyping_commits_nothing_sqlite() -> Result<(), String> {
    common::run_with_backend_blocking(BackendType::Sqlite, upsert_staged_before)
}

#[test]
fn an_upsert_staged_before_a_retyping_commits_nothing_object_native() -> Result<(), String> {
    common::run_with_backend_blocking(BackendType::ObjectNative, upsert_staged_before)
}

/// An upsert staged in the naive types before the table took the zoned
/// schema, committed after it through a transaction or on its own, or
/// prepared for a transaction's commit directly
/// (`CayenneStagedUpsert::prepare_commit`), is refused naming the column, and
/// the table holds exactly the rows written at the zoned schema. A write at the new schema rebuilds the table's keys first,
/// which, with a complete read footprint, leaves the commit's conflict check
/// to the keys it writes: a key no later commit touched.
async fn upsert_staged_before(fixture: TestFixture) -> Result<(), Box<dyn std::error::Error>> {
    for commit in ["transaction", "alone", "prepared"] {
        for (layout, config) in layouts() {
            let name = format!("{TABLE}_upsert_{commit}_{layout}");
            let ctx = SessionContext::new();
            let table = create(
                &fixture,
                &ctx,
                &name,
                naive(),
                vec!["id".to_string()],
                config,
            )
            .await?;
            common::insert_batch(&table, batch(&naive(), &generation(0))).await?;
            let next = generation(1);
            // A key the retyping's rows do not have, which no commit after the
            // staging touched.
            let stale: Rows = vec![(424_242, Some(7))];
            let token = table.transaction_write_token().await;
            let staged = table
                .begin_staged_upsert_occ(
                    token,
                    common::single_batch_stream(batch(&naive(), &stale)),
                    1,
                )
                .await?;
            table
                .overwrite_with_schema(
                    common::single_batch_stream(batch(&zoned(), &next)),
                    4,
                    &zoned(),
                )
                .await?;
            let extra: Rows = vec![(1_000_001, Some(7))];
            common::insert_batch(&table, batch(&zoned(), &extra)).await?;
            let mut held = next.clone();
            held.extend(extra);
            held.sort_unstable();
            let committed = match commit {
                "transaction" => {
                    let transaction = cayenne::CayenneTransaction::new();
                    transaction.register(
                        table.table_id().to_string(),
                        token,
                        table.clone_for_write_operations(),
                    );
                    transaction.set_staged(table.table_id(), staged);
                    transaction.commit().await.map(|_| ())
                }
                "alone" => staged
                    .commit(std::collections::HashSet::new(), true)
                    .await
                    .map(|_| ()),
                _ => match staged.prepare_commit().await {
                    Ok(prepared) => panic!(
                        "{name}: the upsert staged at the replaced schema was prepared for a transaction's commit, with {} row(s)",
                        prepared.row_count()
                    ),
                    Err(refusal) => Err(refusal),
                },
            };
            match committed {
                Ok(()) => {
                    let held = select_all(&ctx, &name).await;
                    panic!(
                        "{name}: the upsert staged at the replaced schema committed; the table now answers {held:?}"
                    );
                }
                Err(refusal) => assert_planned_at_replaced(&refusal, &name, &name),
            }
            assert_holds(&fixture, &ctx, &table, &name, &zoned(), &held, &name).await?;
        }
    }
    Ok(())
}

#[test]
fn an_upsert_staged_in_a_replaced_type_stores_nothing_sqlite() -> Result<(), String> {
    common::run_with_backend_blocking(BackendType::Sqlite, upsert_staged_in_a_replaced_type)
}

#[test]
fn an_upsert_staged_in_a_replaced_type_stores_nothing_object_native() -> Result<(), String> {
    common::run_with_backend_blocking(BackendType::ObjectNative, upsert_staged_in_a_replaced_type)
}

/// `id`, the key, and `x` in `x_type`, a float.
fn reals_schema(x_type: DataType) -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("x", x_type, true),
    ]))
}

/// `rows` in `schema` ([`reals_schema`]), `x` cast to its float type.
fn reals(schema: &SchemaRef, rows: &[(i64, f64)]) -> RecordBatch {
    let x: arrow::array::ArrayRef = match schema.field(1).data_type() {
        DataType::Float64 => Arc::new(arrow::array::Float64Array::from(
            rows.iter().map(|(_, x)| *x).collect::<Vec<_>>(),
        )),
        DataType::Float32 => Arc::new(arrow::array::Float32Array::from(
            rows.iter()
                .map(|(_, x)| {
                    #[expect(
                        clippy::cast_possible_truncation,
                        reason = "the test writes values a Float32 holds exactly"
                    )]
                    let x = *x as f32;
                    x
                })
                .collect::<Vec<_>>(),
        )),
        other => panic!("`x` is a float, not {other}"),
    };
    RecordBatch::try_new(
        Arc::clone(schema),
        vec![
            Arc::new(Int64Array::from(
                rows.iter().map(|(id, _)| *id).collect::<Vec<_>>(),
            )),
            x,
        ],
    )
    .expect("rows in their schema")
}

/// The rows a fresh query of `name` returns, `(id, x)` by id, after checking
/// it answers `x` as a `Float64`.
async fn reals_held(
    ctx: &SessionContext,
    name: &str,
) -> Result<Vec<(i64, Option<f64>)>, Box<dyn std::error::Error>> {
    let answered = ctx
        .sql(&format!("SELECT id, x FROM {name} ORDER BY id"))
        .await?
        .collect()
        .await?;
    let mut rows = Vec::new();
    for batch in &answered {
        let ids = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .ok_or("id is Int64")?;
        let x = batch
            .column(1)
            .as_any()
            .downcast_ref::<arrow::array::Float64Array>()
            .ok_or("a fresh query answers `x` as a Float64")?;
        rows.extend(
            (0..batch.num_rows())
                .map(|row| (ids.value(row), x.is_valid(row).then(|| x.value(row)))),
        );
    }
    Ok(rows)
}

/// An upsert staged in `Float64` after a retyping took `x` to `Float32` is
/// refused before anything is written, naming the column. Staged, its rows
/// would be written cast to `Float32`, which holds `1 + 2^-52` as `1`, and a
/// retyping back to `Float64` before its commit would leave nothing in its
/// rows' schema to refuse. The table holds exactly the rows written at its
/// schema after that retyping.
async fn upsert_staged_in_a_replaced_type(
    fixture: TestFixture,
) -> Result<(), Box<dyn std::error::Error>> {
    let doubles = reals_schema(DataType::Float64);
    let singles = reals_schema(DataType::Float32);
    for (layout, config) in layouts() {
        let name = format!("{TABLE}_upsert_replaced_{layout}");
        let ctx = SessionContext::new();
        let table = create(
            &fixture,
            &ctx,
            &name,
            Arc::clone(&doubles),
            vec!["id".to_string()],
            config,
        )
        .await?;
        common::insert_batch(&table, reals(&doubles, &[(1, 1.5), (2, 2.5)])).await?;
        table
            .overwrite_with_schema(
                common::single_batch_stream(reals(&singles, &[(3, 3.25), (4, 4.25)])),
                4,
                &singles,
            )
            .await?;
        let token = table.transaction_write_token().await;
        let staged = table
            .begin_staged_upsert_occ(
                token,
                common::single_batch_stream(reals(&doubles, &[(424_242, 1.0 + f64::EPSILON)])),
                1,
            )
            .await;
        table
            .overwrite_with_schema(
                common::single_batch_stream(reals(&doubles, &[(5, 5.125), (6, 6.125)])),
                4,
                &doubles,
            )
            .await?;
        // A write at the new schema rebuilds the table's keys, which leaves
        // the commit's conflict check to the key it writes.
        common::insert_batch(&table, reals(&doubles, &[(1_000_001, 7.5)])).await?;
        let held = vec![(5, Some(5.125)), (6, Some(6.125)), (1_000_001, Some(7.5))];
        match staged {
            Ok(staged) => {
                let committed = staged.commit(std::collections::HashSet::new(), true).await;
                let now = reals_held(&ctx, &name).await?;
                panic!(
                    "{name}: an upsert in `Float64` was staged after the table took `Float32`; once the table was `Float64` again its commit gave {committed:?}, and the table answers {now:?}"
                );
            }
            Err(cayenne::provider::Error::PlannedAtReplacedSchema {
                table: refused,
                column,
                planned,
                current,
            }) => assert_eq!(
                (refused.as_str(), column.as_str(), &planned, &current),
                (name.as_str(), "x", &DataType::Float64, &DataType::Float32),
                "{name}: the refusal"
            ),
            Err(other) => {
                panic!("{name}: expected the planned-at-replaced-schema refusal, got {other}")
            }
        }
        assert_eq!(table.table_schema(), doubles, "{name}: the live schema");
        assert_eq!(
            reals_held(&ctx, &name).await?,
            held,
            "{name}: the rows a fresh query returns"
        );
        assert_eq!(
            fixture.catalog.get_table(&name).await?.schema,
            doubles,
            "{name}: the stored schema"
        );
    }
    Ok(())
}

#[test]
fn a_widening_while_a_retyping_waits_is_kept_sqlite() -> Result<(), String> {
    common::run_with_backend_blocking(BackendType::Sqlite, widening_while_retyping_waits)
}

#[test]
fn a_widening_while_a_retyping_waits_is_kept_object_native() -> Result<(), String> {
    common::run_with_backend_blocking(BackendType::ObjectNative, widening_while_retyping_waits)
}

/// The naive schema with a nullable column added: a widening of it.
fn widened() -> SchemaRef {
    let mut fields: Vec<Field> = naive()
        .fields()
        .iter()
        .map(|f| f.as_ref().clone())
        .collect();
    fields.push(Field::new("extra", DataType::Utf8, true));
    Arc::new(Schema::new(fields))
}

/// Return once `table` refuses a new write because a retyping waits to run
/// alone.
async fn until_a_retyping_waits(
    table: &CayenneTableProvider,
) -> Result<(), Box<dyn std::error::Error>> {
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
    loop {
        match table.admit_write() {
            Err(cayenne::provider::Error::TableSchemaChanging { .. }) => return Ok(()),
            Err(other) => return Err(other.into()),
            Ok(permit) => drop(permit),
        }
        if std::time::Instant::now() > deadline {
            return Err("the retyping never asked to run alone".into());
        }
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    }
}

/// A retyping checks the table's schema, then waits for the writes admitted
/// before it. One of them that widens the table, adding a column, keeps it:
/// the retyping, checked against the schema the table had before, is refused,
/// naming the change, and the table holds its rows at the widened schema.
async fn widening_while_retyping_waits(
    fixture: TestFixture,
) -> Result<(), Box<dyn std::error::Error>> {
    let context = arrow_tools::schema_evolution::EvolutionContext {
        constraint_columns: &[],
    };
    let plan = match arrow_tools::schema_evolution::classify(&naive(), &widened(), &context) {
        arrow_tools::schema_evolution::SchemaEvolution::Widening(plan) => plan,
        other => return Err(format!("adding a nullable column is a widening: {other:?}").into()),
    };
    let held = generation(0);
    for (layout, config) in layouts() {
        let name = format!("{TABLE}_widened_{layout}");
        let ctx = SessionContext::new();
        let table = create(
            &fixture,
            &ctx,
            &name,
            naive(),
            vec!["id".to_string()],
            config,
        )
        .await?;
        common::insert_batch(&table, batch(&naive(), &held)).await?;
        let earlier = table.admit_write()?;
        let retyping = tokio::spawn({
            let table = Arc::clone(&table);
            async move {
                table
                    .overwrite_with_schema(
                        common::single_batch_stream(batch(&zoned(), &generation(1))),
                        4,
                        &zoned(),
                    )
                    .await
            }
        });
        until_a_retyping_waits(&table).await?;
        earlier.within(table.evolve_schema_live(&plan)).await?;
        drop(earlier);
        let outcome = tokio::time::timeout(std::time::Duration::from_secs(30), retyping).await??;
        match outcome {
            Err(cayenne::provider::Error::SchemaChangedBeforeRetyping { table: refused }) => {
                assert_eq!(refused, name, "{name}: the refusal names the table");
            }
            other => {
                let now = select_all(&ctx, &name).await;
                panic!(
                    "{name}: a retyping checked against the schema before a widening it waited for answered {other:?}; the table's schema is now {:?} and it answers {now:?}",
                    table.table_schema()
                );
            }
        }
        assert_holds(&fixture, &ctx, &table, &name, &widened(), &held, &name).await?;
    }
    Ok(())
}

#[test]
fn a_merge_joined_before_a_retyping_stores_nothing_sqlite() -> Result<(), String> {
    common::run_with_backend_blocking(BackendType::Sqlite, merge_joined_before)
}

#[test]
fn a_merge_joined_before_a_retyping_stores_nothing_object_native() -> Result<(), String> {
    common::run_with_backend_blocking(BackendType::ObjectNative, merge_joined_before)
}

/// A write of an existing `id` replaces its row.
fn upsert_on_id() -> OnConflict {
    OnConflict::Upsert(ColumnReference::new(vec!["id".to_string()]))
}

/// The rows a parked join answers, the signal it sends when asked for them, and
/// the one it waits for before it answers.
type Parked = (
    RecordBatch,
    tokio::sync::oneshot::Sender<()>,
    tokio::sync::oneshot::Receiver<()>,
);

/// A join that answers `rows` once let go, and says when it is asked for them.
#[derive(Debug)]
struct ParkedJoin {
    schema: SchemaRef,
    parked: parking_lot::Mutex<Option<Parked>>,
}

impl datafusion::physical_plan::streaming::PartitionStream for ParkedJoin {
    fn schema(&self) -> &SchemaRef {
        &self.schema
    }

    fn execute(
        &self,
        _ctx: Arc<datafusion::execution::TaskContext>,
    ) -> datafusion::execution::SendableRecordBatchStream {
        let parked = self.parked.lock().take();
        let rows = futures::stream::once(async move {
            let (rows, reached, released) =
                parked.ok_or_else(|| DataFusionError::Internal("the join ran twice".into()))?;
            let _ = reached.send(());
            released
                .await
                .map_err(|e| DataFusionError::External(Box::new(e)))?;
            Ok(rows)
        });
        Box::pin(RecordBatchStreamAdapter::new(
            Arc::clone(&self.schema),
            rows,
        ))
    }
}

/// A MERGE whose join read a row in the naive types, and that reaches its
/// delete and insert once a retyping replaced the table's rows with the same
/// rows in the zoned types, is refused naming the column, and the table holds
/// exactly the retyping's rows: one that ran would store the joined row's
/// naive time as an instant. The same MERGE with no retyping between stores
/// its row. The table upserts on its key, as a table `CREATE TABLE` makes in a
/// Cayenne catalog does.
async fn merge_joined_before(fixture: TestFixture) -> Result<(), Box<dyn std::error::Error>> {
    let held = generation(0);
    let (matched, _) = held[1];
    let merged: Rows = held
        .iter()
        .map(|&(id, at)| (id, if id == matched { Some(7) } else { at }))
        .collect();
    for (retyped, (layout, config)) in [false, true]
        .into_iter()
        .flat_map(|retyped| layouts().into_iter().map(move |layout| (retyped, layout)))
    {
        let name = format!(
            "{TABLE}_merge_{}_{layout}",
            if retyped { "retyped" } else { "kept" }
        );
        let ctx = SessionContext::new();
        let table = create_resolving(
            &fixture,
            &ctx,
            &name,
            naive(),
            vec!["id".to_string()],
            Some(upsert_on_id()),
            config,
        )
        .await?;
        common::insert_batch(&table, batch(&naive(), &held)).await?;
        let (reached, at_join) = tokio::sync::oneshot::channel::<()>();
        let (release, released) = tokio::sync::oneshot::channel::<()>();
        let join = Arc::new(
            datafusion::physical_plan::streaming::StreamingTableExec::try_new(
                naive(),
                vec![Arc::new(ParkedJoin {
                    schema: naive(),
                    parked: parking_lot::Mutex::new(Some((
                        batch(&naive(), &vec![(matched, Some(7))]),
                        reached,
                        released,
                    ))),
                })],
                None,
                Vec::new(),
                false,
                None,
            )?,
        );
        let merge = Arc::new(cayenne::ddl::CayenneMergeExec::new(
            join,
            Arc::clone(&table) as Arc<dyn TableProvider>,
            ctx.state(),
            vec!["id".to_string()],
        ));
        let merging = tokio::spawn(collect(merge, ctx.task_ctx()));
        tokio::time::timeout(std::time::Duration::from_secs(30), at_join).await??;
        if !retyped {
            release
                .send(())
                .map_err(|()| "the merge stopped reading its join")?;
            let answer =
                tokio::time::timeout(std::time::Duration::from_secs(30), merging).await???;
            let counted = answer
                .first()
                .and_then(|b| b.column_by_name("count"))
                .and_then(|c| c.as_any().downcast_ref::<arrow::array::UInt64Array>())
                .map(|c| c.value(0));
            assert_eq!(counted, Some(1), "{name}: the merge counts its row");
            assert_holds(&fixture, &ctx, &table, &name, &naive(), &merged, &name).await?;
            continue;
        }
        table
            .overwrite_with_schema(
                common::single_batch_stream(batch(&zoned(), &held)),
                4,
                &zoned(),
            )
            .await?;
        release
            .send(())
            .map_err(|()| "the merge stopped reading its join")?;
        match tokio::time::timeout(std::time::Duration::from_secs(30), merging).await?? {
            Ok(answer) => {
                let now = select_all(&ctx, &name).await;
                panic!(
                    "{name}: a MERGE joined at the replaced schema ran, answering {answer:?}; the table now answers {now:?}"
                );
            }
            Err(refusal) => match cayenne_error(&refusal) {
                Some(found) => assert_planned_at_replaced(found, &name, &name),
                None => {
                    panic!("{name}: expected the planned-at-replaced-schema refusal, got {refusal}")
                }
            },
        }
        assert_holds(&fixture, &ctx, &table, &name, &zoned(), &held, &name).await?;
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_merge_racing_a_retyping_stores_nothing_cast_sqlite()
-> Result<(), Box<dyn std::error::Error>> {
    merge_racing_retypings(BackendType::Sqlite).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_merge_racing_a_retyping_stores_nothing_cast_object_native()
-> Result<(), Box<dyn std::error::Error>> {
    merge_racing_retypings(BackendType::ObjectNative).await
}

/// The rows of `generation(0)`, their times moved by `k` microseconds: the same
/// keys loaded again.
fn reloaded(k: u64) -> Rows {
    let shift = i64::try_from(k).expect("small");
    generation(0)
        .into_iter()
        .map(|(id, at)| (id, at.map(|at| at + shift)))
        .collect()
}

/// How one MERGE ended against the retyping it raced.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum MergeEnd {
    /// It ran before the retyping, which replaced its row.
    Ran,
    /// Refused once admitted: planned at the schema the retyping replaced.
    RefusedPlannedBefore,
    /// Refused at admission: the retyping was running alone.
    RefusedRetyping,
}

/// A MERGE whose join read a key in one schema races a retyping to the other
/// schema `STRESS_RETYPES` times per layout, the join let go at a seeded
/// random time from shortly before the retyping starts to well after it.
/// Each time the MERGE runs before the retyping or is refused, and the table
/// holds exactly the retyping's rows at its schema: a MERGE that ran after it
/// would leave its row, cast. Failures are counted per iteration; each backend
/// must see a MERGE run and one refused once the retyping installed its
/// schema, the window the check after admission guards, and one refused at
/// admission while the retyping ran.
///
/// "Well after" is measured on the machine running the test: the window after
/// the retyping starts is three times the median of the last
/// `RACE_WINDOW_SAMPLES` retypings of that layout, at first two unraced ones of
/// a table of its own. A fixed window shorter than a retyping lets every MERGE
/// go while the retyping still runs, so each is refused at admission and none
/// reaches the check after it; one far longer lets none go while it runs. The
/// median follows a machine that slows for good and not one stalled
/// retyping.
async fn merge_racing_retypings(backend: BackendType) -> Result<(), Box<dyn std::error::Error>> {
    let seed: u64 = std::env::var("MERGE_RACE_SEED")
        .ok()
        .and_then(|seed| seed.parse().ok())
        .unwrap_or(0x5EED_17422);
    eprintln!("merge race seed {seed:#x} ({backend:?})");
    let mut random = seed;
    // From 5 ms before the retyping starts to 40 ms after, before a draw after
    // the start is scaled to the measured window.
    let mut next_offset_us = move || {
        random = random
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        i64::try_from((random >> 33) % 45_000).expect("small") - 5_000
    };
    let fixture = TestFixture::new(backend).await?;
    let mut report = Vec::new();
    for (layout, config) in layouts() {
        let name = format!("{TABLE}_merge_race_{layout}");
        let ctx = SessionContext::new();
        let table = create_resolving(
            &fixture,
            &ctx,
            &name,
            naive(),
            vec!["id".to_string()],
            Some(upsert_on_id()),
            config.clone(),
        )
        .await?;
        let mut schema = naive();
        common::insert_batch(&table, batch(&schema, &reloaded(0))).await?;
        // Time two retypings of a table of its own with the same layout and
        // rows, to the zoned schema and back, so the raced table starts as
        // the insert left it.
        let timed = create_resolving(
            &fixture,
            &ctx,
            &format!("{name}_timing"),
            naive(),
            vec!["id".to_string()],
            Some(upsert_on_id()),
            config,
        )
        .await?;
        common::insert_batch(&timed, batch(&naive(), &reloaded(0))).await?;
        let mut recent = std::collections::VecDeque::with_capacity(RACE_WINDOW_SAMPLES + 1);
        for to in [zoned(), naive()] {
            let started = std::time::Instant::now();
            timed
                .overwrite_with_schema(
                    common::single_batch_stream(batch(&to, &reloaded(0))),
                    4,
                    &to,
                )
                .await?;
            recent.push_back(started.elapsed());
        }
        eprintln!("{name}: two unraced retypings took {recent:?}");
        let (mut narrowest_us, mut widest_us) = (i64::MAX, 0);
        let (matched, _) = reloaded(0)[1];
        let mut failures_per_iteration = Vec::with_capacity(STRESS_RETYPES);
        let mut ends = std::collections::BTreeMap::<MergeEnd, usize>::new();
        for k in 1..=u64::try_from(STRESS_RETYPES)? {
            let next_schema = if k % 2 == 1 { zoned() } else { naive() };
            let next_rows = reloaded(k);
            let (reached, at_join) = tokio::sync::oneshot::channel::<()>();
            let (release, released) = tokio::sync::oneshot::channel::<()>();
            let join = Arc::new(
                datafusion::physical_plan::streaming::StreamingTableExec::try_new(
                    Arc::clone(&schema),
                    vec![Arc::new(ParkedJoin {
                        schema: Arc::clone(&schema),
                        parked: parking_lot::Mutex::new(Some((
                            batch(&schema, &vec![(matched, Some(7))]),
                            reached,
                            released,
                        ))),
                    })],
                    None,
                    Vec::new(),
                    false,
                    None,
                )?,
            );
            let merge = Arc::new(cayenne::ddl::CayenneMergeExec::new(
                join,
                Arc::clone(&table) as Arc<dyn TableProvider>,
                ctx.state(),
                vec!["id".to_string()],
            ));
            let merging = tokio::spawn(collect(merge, ctx.task_ctx()));
            tokio::time::timeout(std::time::Duration::from_secs(30), at_join).await??;
            let mut sorted: Vec<_> = recent.iter().copied().collect();
            sorted.sort_unstable();
            let median = sorted.get(sorted.len() / 2).copied().unwrap_or_default();
            let window_us = i64::try_from(median.as_micros().saturating_mul(3))?;
            (narrowest_us, widest_us) = (narrowest_us.min(window_us), widest_us.max(window_us));
            let drawn = next_offset_us();
            let offset = if drawn < 0 {
                drawn
            } else {
                drawn * window_us / 40_000
            };
            let delay = std::time::Duration::from_micros(offset.unsigned_abs());
            let retype = {
                let (table, next_schema) = (Arc::clone(&table), Arc::clone(&next_schema));
                let rows = batch(&next_schema, &next_rows);
                async move {
                    let started = std::time::Instant::now();
                    let retyped = table
                        .overwrite_with_schema(common::single_batch_stream(rows), 4, &next_schema)
                        .await;
                    (retyped, started.elapsed())
                }
            };
            let retyping = if offset < 0 {
                release
                    .send(())
                    .map_err(|()| "the merge stopped reading its join")?;
                tokio::time::sleep(delay).await;
                tokio::spawn(retype)
            } else {
                let retyping = tokio::spawn(retype);
                tokio::time::sleep(delay).await;
                release
                    .send(())
                    .map_err(|()| "the merge stopped reading its join")?;
                retyping
            };
            let merged =
                tokio::time::timeout(std::time::Duration::from_secs(30), merging).await??;
            let (retyped, took) =
                tokio::time::timeout(std::time::Duration::from_secs(30), retyping).await??;
            retyped?;
            recent.push_back(took);
            if recent.len() > RACE_WINDOW_SAMPLES {
                recent.pop_front();
            }

            let mut failures = Vec::new();
            let end = match &merged {
                Ok(_) => Some(MergeEnd::Ran),
                Err(refusal) => match cayenne_error(refusal) {
                    Some(cayenne::provider::Error::PlannedAtReplacedSchema { .. }) => {
                        Some(MergeEnd::RefusedPlannedBefore)
                    }
                    Some(cayenne::provider::Error::TableSchemaChanging { .. }) => {
                        Some(MergeEnd::RefusedRetyping)
                    }
                    _ => {
                        failures.push(format!("the merge failed otherwise: {refusal}"));
                        None
                    }
                },
            };
            if let Some(end) = end {
                *ends.entry(end).or_default() += 1;
            }
            if table.table_schema() != next_schema {
                failures.push(format!("the live schema is {:?}", table.table_schema()));
            }
            match select_all(&ctx, &name).await {
                Ok((at_type, rows)) => {
                    if at_type.as_ref() != Some(next_schema.field(1).data_type()) {
                        failures.push(format!("a fresh query answers `at` as {at_type:?}"));
                    }
                    if rows != next_rows {
                        let differing: Vec<_> = rows
                            .iter()
                            .filter(|row| !next_rows.contains(row))
                            .take(3)
                            .collect();
                        failures.push(format!(
                            "the table holds {} rows, not the retyping's {}; rows it should not: {differing:?}",
                            rows.len(),
                            next_rows.len()
                        ));
                    }
                }
                Err(e) => failures.push(format!("a fresh query failed: {e}")),
            }
            failures_per_iteration.push((k, offset, end, failures));
            schema = next_schema;
        }
        let failed: Vec<_> = failures_per_iteration
            .iter()
            .filter(|(_, _, _, failures)| !failures.is_empty())
            .collect();
        eprintln!(
            "{name}: {} iterations, {} with failures; ends {ends:?}; the join let go up to {narrowest_us} to {widest_us} us after a retyping started",
            failures_per_iteration.len(),
            failed.len()
        );
        for (k, offset, end, failures) in failed.iter().take(5) {
            eprintln!(
                "  iteration {k} (join let go {offset} us after the retyping began, {end:?}): {failures:?}"
            );
        }
        report.push((name, failures_per_iteration.len(), failed.len(), ends));
    }
    let failed: usize = report.iter().map(|(_, _, failed, _)| failed).sum();
    assert_eq!(failed, 0, "iterations with failures: {report:#?}");
    let ended = |end: MergeEnd| -> usize {
        report
            .iter()
            .map(|(_, _, _, ends)| ends.get(&end).copied().unwrap_or(0))
            .sum()
    };
    assert!(
        ended(MergeEnd::Ran) > 0 && ended(MergeEnd::RefusedPlannedBefore) > 0,
        "the merges ran before a retyping and were refused after one installed its schema, so they raced it: {report:#?}"
    );
    assert!(
        ended(MergeEnd::RefusedRetyping) > 0,
        "a merge was let go while a retyping ran and refused at admission: {report:#?}"
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_staged_batch_racing_a_retyping_stores_nothing_cast_sqlite()
-> Result<(), Box<dyn std::error::Error>> {
    staged_batches_racing_retypings(BackendType::Sqlite).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_staged_batch_racing_a_retyping_stores_nothing_cast_object_native()
-> Result<(), Box<dyn std::error::Error>> {
    staged_batches_racing_retypings(BackendType::ObjectNative).await
}

/// The rows of race iteration `k`'s staged batch: ids no generation has, and a
/// NULL `at` every third row.
fn staged_rows(k: u64) -> Rows {
    let first = 9_000_000 + i64::try_from(k).expect("small") * 100;
    (first..first + 7)
        .map(|id| (id, (id % 3 != 0).then_some(id * 11)))
        .collect()
}

/// How a staged writer ended against the retyping it raced.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum StagedEnd {
    /// Its rows committed, before the retyping replaced every row.
    Committed,
    /// Refused at its commit: its files' statistics are for the schema the
    /// retyping replaced.
    Conflict,
    /// Refused before it wrote anything: its rows are in a type the retyping
    /// replaced.
    RefusedPlannedBefore,
    /// Refused when it began: the retyping was running alone.
    RefusedRetyping,
}

/// When the staged writer began, against the retyping.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum WriterBegan {
    BeforeTheRetyping,
    WhileItRan,
    AfterItReturned,
}

fn staged_end(error: &cayenne::provider::Error) -> Option<StagedEnd> {
    match error {
        cayenne::provider::Error::StagedBatchConflict { .. } => Some(StagedEnd::Conflict),
        cayenne::provider::Error::PlannedAtReplacedSchema { .. } => {
            Some(StagedEnd::RefusedPlannedBefore)
        }
        cayenne::provider::Error::TableSchemaChanging { .. } => Some(StagedEnd::RefusedRetyping),
        _ => None,
    }
}

type WriterOutcome = (Result<StagedEnd, String>, std::time::Instant);

/// Commit a batch [`CayenneTableProvider::stage_append_files`] staged.
async fn commit_staged_batch(
    table: Arc<CayenneTableProvider>,
    staged: cayenne::provider::StagedBatch,
    rows: u64,
) -> WriterOutcome {
    let began = std::time::Instant::now();
    let end = match table.commit_staged_files(staged).await {
        Ok(cayenne::provider::StagedCommit::Committed { rows: committed }) if committed == rows => {
            Ok(StagedEnd::Committed)
        }
        Ok(other) => Err(format!("the commit answered {other:?}")),
        Err(error) => staged_end(&error).ok_or_else(|| format!("the commit failed: {error}")),
    };
    (end, began)
}

/// Stage `rows` in `schema` with [`CayenneTableProvider::stage_append_files`],
/// then commit them.
async fn stage_and_commit_batch(
    table: Arc<CayenneTableProvider>,
    schema: SchemaRef,
    rows: Rows,
    slice: String,
) -> WriterOutcome {
    let began = std::time::Instant::now();
    let staged = table
        .stage_append_files(
            common::single_batch_stream(batch(&schema, &rows)),
            staged_batch_id(&slice, 1),
        )
        .await;
    match staged {
        Ok(staged) => {
            let (end, _) =
                commit_staged_batch(table, staged, u64::try_from(rows.len()).expect("small")).await;
            (end, began)
        }
        Err(error) => (
            staged_end(&error).ok_or_else(|| format!("staging failed: {error}")),
            began,
        ),
    }
}

/// Begin `rows` in `schema` with [`CayenneTableProvider::begin_staged_append`],
/// then commit them.
async fn begin_and_commit_staged(
    table: Arc<CayenneTableProvider>,
    schema: SchemaRef,
    rows: Rows,
) -> WriterOutcome {
    let began = std::time::Instant::now();
    let end = match table
        .begin_staged_append(common::single_batch_stream(batch(&schema, &rows)), 1)
        .await
    {
        Ok(staged) => match staged.commit().await {
            Ok(n) if usize::try_from(n).ok() == Some(rows.len()) => Ok(StagedEnd::Committed),
            Ok(n) => Err(format!("the commit answered {n} rows, not {}", rows.len())),
            Err(error) => staged_end(&error).ok_or_else(|| format!("the commit failed: {error}")),
        },
        Err(error) => staged_end(&error).ok_or_else(|| format!("staging failed: {error}")),
    };
    (end, began)
}

/// Two fixed orders of a staged writer and a retyping, for each layout.
///
/// While the retyping waits to run alone (a write admitted before it still
/// runs) it does not hold the write lock yet: a batch staged before it may
/// commit then, and the retyping, running after, replaces its rows; a staged
/// append begun then is refused. While the retyping holds the write lock,
/// reading its rows, a writer waits for it, and is then refused: the batch
/// staged before it is in the replaced schema. Either way the table ends
/// holding exactly the retyping's rows.
async fn staged_writers_in_fixed_orders(
    fixture: &TestFixture,
    backend: BackendType,
) -> Result<Vec<Expected>, Box<dyn std::error::Error>> {
    let mut expected = Vec::new();
    for (layout, config) in layouts() {
        let name = format!("{TABLE}_staged_waiting_{layout}");
        let ctx = SessionContext::new();
        let table = create(fixture, &ctx, &name, naive(), Vec::new(), config.clone()).await?;
        common::insert_batch(&table, batch(&naive(), &generation(0))).await?;
        let staged = match backend {
            BackendType::ObjectNative => Some(
                table
                    .stage_append_files(
                        common::single_batch_stream(batch(&naive(), &staged_rows(0))),
                        staged_batch_id("waiting", 1),
                    )
                    .await?,
            ),
            BackendType::Sqlite => None,
        };
        let earlier = table.admit_write()?;
        let retyping = tokio::spawn({
            let table = Arc::clone(&table);
            async move {
                table
                    .overwrite_with_schema(
                        common::single_batch_stream(batch(&zoned(), &generation(1))),
                        4,
                        &zoned(),
                    )
                    .await
            }
        });
        until_a_retyping_waits(&table).await?;
        let writer = match staged {
            Some(staged) => tokio::spawn(commit_staged_batch(Arc::clone(&table), staged, 7)),
            None => tokio::spawn(begin_and_commit_staged(
                Arc::clone(&table),
                naive(),
                staged_rows(0),
            )),
        };
        let (end, _) = tokio::time::timeout(std::time::Duration::from_secs(30), writer).await??;
        drop(earlier);
        tokio::time::timeout(std::time::Duration::from_secs(30), retyping).await???;
        let allowed = match backend {
            BackendType::ObjectNative => StagedEnd::Committed,
            BackendType::Sqlite => StagedEnd::RefusedRetyping,
        };
        assert_eq!(
            end,
            Ok(allowed),
            "{name}: the staged writer while the retyping waited to run alone"
        );
        assert_holds(
            fixture,
            &ctx,
            &table,
            &name,
            &zoned(),
            &generation(1),
            &name,
        )
        .await?;
        expected.push((name, zoned(), generation(1)));

        let name = format!("{TABLE}_staged_locked_{layout}");
        let ctx = SessionContext::new();
        let table = create(fixture, &ctx, &name, naive(), Vec::new(), config.clone()).await?;
        common::insert_batch(&table, batch(&naive(), &generation(0))).await?;
        let staged = match backend {
            BackendType::ObjectNative => Some(
                table
                    .stage_append_files(
                        common::single_batch_stream(batch(&naive(), &staged_rows(0))),
                        staged_batch_id("locked", 1),
                    )
                    .await?,
            ),
            BackendType::Sqlite => None,
        };
        let (release, retyping) = park_retyping(&table, &generation(1)).await?;
        let writer = match staged {
            Some(staged) => tokio::spawn(commit_staged_batch(Arc::clone(&table), staged, 7)),
            None => tokio::spawn(begin_and_commit_staged(
                Arc::clone(&table),
                naive(),
                staged_rows(0),
            )),
        };
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        assert!(
            !writer.is_finished(),
            "{name}: the staged writer waits for the retyping's write lock"
        );
        release
            .send(())
            .map_err(|()| "the retyping stopped reading its rows")?;
        tokio::time::timeout(std::time::Duration::from_secs(30), retyping).await???;
        let (end, _) = tokio::time::timeout(std::time::Duration::from_secs(30), writer).await??;
        let refused = match backend {
            BackendType::ObjectNative => StagedEnd::Conflict,
            BackendType::Sqlite => StagedEnd::RefusedPlannedBefore,
        };
        assert_eq!(
            end,
            Ok(refused),
            "{name}: the staged writer that waited for the retyping"
        );
        assert_holds(
            fixture,
            &ctx,
            &table,
            &name,
            &zoned(),
            &generation(1),
            &name,
        )
        .await?;
        expected.push((name, zoned(), generation(1)));
    }
    Ok(expected)
}

/// A keyless staged writer in one schema races a retyping to the other
/// schema `STRESS_RETYPES` times per layout, after the fixed orders of
/// [`staged_writers_in_fixed_orders`]. The writer begins at a seeded random
/// time from 5 ms before the retyping starts to three times the median of the
/// recent retypings after (as `a_merge_racing_a_retyping_*` measures it).
///
/// On the object-native backend every other batch is staged before the
/// retyping and only its commit races; the rest are staged and committed at
/// the drawn time, so some are staged after the retyping installed its schema.
/// On SQLite the writer is the staged append that metastore takes, begun and
/// committed at the drawn time.
///
/// Each time the writer commits before the retyping or is refused naming why,
/// none that began after the retyping returned commits, and the table holds
/// exactly the retyping's rows at its schema: live, in a fresh query, and as
/// stored. A batch staged in the replaced types after the retyping would
/// leave its rows, cast. Failures are counted per iteration, and every table
/// is opened again at the end.
async fn staged_batches_racing_retypings(
    backend: BackendType,
) -> Result<(), Box<dyn std::error::Error>> {
    let seed: u64 = std::env::var("STAGED_RACE_SEED")
        .ok()
        .and_then(|seed| seed.parse().ok())
        .unwrap_or(0x5EED_17422);
    eprintln!("staged race seed {seed:#x} ({backend:?})");
    let mut random = seed;
    let mut next_offset_us = move || {
        random = random
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        i64::try_from((random >> 33) % 45_000).expect("small") - 5_000
    };
    let fixture = TestFixture::new(backend).await?;
    let mut expected = staged_writers_in_fixed_orders(&fixture, backend).await?;
    let mut report = Vec::new();
    for (layout, config) in layouts() {
        let name = format!("{TABLE}_staged_race_{layout}");
        let ctx = SessionContext::new();
        let table = create(&fixture, &ctx, &name, naive(), Vec::new(), config.clone()).await?;
        assert_eq!(
            table.stages_files(),
            backend == BackendType::ObjectNative,
            "{name}: which backend's tables take staged batches"
        );
        let mut schema = naive();
        common::insert_batch(&table, batch(&schema, &generation(0))).await?;
        let timed = create(
            &fixture,
            &ctx,
            &format!("{name}_timing"),
            naive(),
            Vec::new(),
            config,
        )
        .await?;
        common::insert_batch(&timed, batch(&naive(), &generation(0))).await?;
        let mut recent = std::collections::VecDeque::with_capacity(RACE_WINDOW_SAMPLES + 1);
        for to in [zoned(), naive()] {
            let started = std::time::Instant::now();
            timed
                .overwrite_with_schema(
                    common::single_batch_stream(batch(&to, &generation(0))),
                    4,
                    &to,
                )
                .await?;
            recent.push_back(started.elapsed());
        }
        let mut failures_per_iteration = Vec::with_capacity(STRESS_RETYPES);
        let mut ends = std::collections::BTreeMap::<(StagedEnd, WriterBegan), usize>::new();
        for k in 1..=u64::try_from(STRESS_RETYPES)? {
            let next_schema = if k % 2 == 1 { zoned() } else { naive() };
            let next_rows = generation(k);
            let rows = staged_rows(k);
            let slice = format!("race-{k}");
            let staged = if backend == BackendType::ObjectNative && k % 2 == 0 {
                Some(
                    table
                        .stage_append_files(
                            common::single_batch_stream(batch(&schema, &rows)),
                            staged_batch_id(&slice, 1),
                        )
                        .await?,
                )
            } else {
                None
            };
            let mut sorted: Vec<_> = recent.iter().copied().collect();
            sorted.sort_unstable();
            let median = sorted.get(sorted.len() / 2).copied().unwrap_or_default();
            let window_us = i64::try_from(median.as_micros().saturating_mul(3))?;
            let drawn = next_offset_us();
            let offset = if drawn < 0 {
                drawn
            } else {
                drawn * window_us / 40_000
            };
            let delay = std::time::Duration::from_micros(offset.unsigned_abs());
            let writer = {
                let (table, schema, rows) = (Arc::clone(&table), Arc::clone(&schema), rows.clone());
                async move {
                    match (staged, backend) {
                        (Some(staged), _) => commit_staged_batch(table, staged, 7).await,
                        (None, BackendType::ObjectNative) => {
                            stage_and_commit_batch(table, schema, rows, slice).await
                        }
                        (None, BackendType::Sqlite) => {
                            begin_and_commit_staged(table, schema, rows).await
                        }
                    }
                }
            };
            let retype = {
                let (table, next_schema) = (Arc::clone(&table), Arc::clone(&next_schema));
                let rows = batch(&next_schema, &next_rows);
                async move {
                    let started = std::time::Instant::now();
                    let retyped = table
                        .overwrite_with_schema(common::single_batch_stream(rows), 4, &next_schema)
                        .await;
                    (retyped, started, std::time::Instant::now())
                }
            };
            let (writing, retyping) = if offset < 0 {
                let writing = tokio::spawn(writer);
                tokio::time::sleep(delay).await;
                (writing, tokio::spawn(retype))
            } else {
                let retyping = tokio::spawn(retype);
                tokio::time::sleep(delay).await;
                (tokio::spawn(writer), retyping)
            };
            let (end, writer_began) =
                tokio::time::timeout(std::time::Duration::from_secs(30), writing).await??;
            let (retyped, retyping_began, retyping_returned) =
                tokio::time::timeout(std::time::Duration::from_secs(30), retyping).await??;
            retyped?;
            recent.push_back(retyping_returned - retyping_began);
            if recent.len() > RACE_WINDOW_SAMPLES {
                recent.pop_front();
            }
            let began = if writer_began < retyping_began {
                WriterBegan::BeforeTheRetyping
            } else if writer_began < retyping_returned {
                WriterBegan::WhileItRan
            } else {
                WriterBegan::AfterItReturned
            };
            let mut failures = Vec::new();
            match &end {
                Ok(end) => {
                    *ends.entry((*end, began)).or_default() += 1;
                    if *end == StagedEnd::Committed && began == WriterBegan::AfterItReturned {
                        failures.push(
                            "a writer that began after the retyping returned committed".to_string(),
                        );
                    }
                }
                Err(e) => failures.push(e.clone()),
            }
            if table.table_schema() != next_schema {
                failures.push(format!("the live schema is {:?}", table.table_schema()));
            }
            match select_all(&ctx, &name).await {
                Ok((at_type, got)) => {
                    if at_type.as_ref() != Some(next_schema.field(1).data_type()) {
                        failures.push(format!("a fresh query answers `at` as {at_type:?}"));
                    }
                    if got != next_rows {
                        let foreign: Vec<_> = got
                            .iter()
                            .filter(|row| !next_rows.contains(row))
                            .take(3)
                            .collect();
                        failures.push(format!(
                            "the table holds {} rows, not the retyping's {}; rows it should not: {foreign:?}",
                            got.len(),
                            next_rows.len()
                        ));
                    }
                }
                Err(e) => failures.push(format!("a fresh query failed: {e}")),
            }
            let stored = fixture.catalog.get_table(&name).await?.schema;
            if stored != next_schema {
                failures.push(format!("the stored schema is {stored:?}"));
            }
            failures_per_iteration.push((k, offset, began, end, failures));
            schema = next_schema;
        }
        let failed: Vec<_> = failures_per_iteration
            .iter()
            .filter(|(_, _, _, _, failures)| !failures.is_empty())
            .collect();
        eprintln!(
            "{name}: {} iterations, {} with failures; ends {ends:?}",
            failures_per_iteration.len(),
            failed.len()
        );
        for (k, offset, began, end, failures) in failed.iter().take(5) {
            eprintln!(
                "  iteration {k} (writer began {offset} us after the retyping, {began:?}, {end:?}): {failures:?}"
            );
        }
        report.push((
            name.clone(),
            failures_per_iteration.len(),
            failed.len(),
            ends,
        ));
        expected.push((name, schema, generation(u64::try_from(STRESS_RETYPES)?)));
    }
    let failed: usize = report.iter().map(|(_, _, failed, _)| failed).sum();
    assert_eq!(failed, 0, "iterations with failures: {report:#?}");
    let ended = |end: StagedEnd| -> usize {
        report
            .iter()
            .flat_map(|(_, _, _, ends)| ends.iter())
            .filter(|((ended, _), _)| *ended == end)
            .map(|(_, count)| count)
            .sum()
    };
    assert!(
        ended(StagedEnd::Committed) > 0 && ended(StagedEnd::RefusedPlannedBefore) > 0,
        "writers committed before a retyping and were refused in the replaced types after one, so they raced it: {report:#?}"
    );
    if backend == BackendType::ObjectNative {
        assert!(
            ended(StagedEnd::Conflict) > 0,
            "a batch staged before a retyping was refused at its commit after it: {report:#?}"
        );
    }
    assert_reopen_holding(&fixture, &expected).await?;
    Ok(())
}

#[test]
fn a_write_sent_while_a_retyping_runs_is_refused_sqlite() -> Result<(), String> {
    common::run_with_backend_blocking(BackendType::Sqlite, write_during_retyping)
}

#[test]
fn a_write_sent_while_a_retyping_runs_is_refused_object_native() -> Result<(), String> {
    common::run_with_backend_blocking(BackendType::ObjectNative, write_during_retyping)
}

/// While a retyping reads its rows, an append and an overwrite are refused
/// with `TableSchemaChanging` and a scan reads the replaced rows; once it has
/// published, writes at the new schema are admitted.
async fn write_during_retyping(fixture: TestFixture) -> Result<(), Box<dyn std::error::Error>> {
    for (layout, config) in layouts() {
        let name = format!("{TABLE}_{layout}");
        let ctx = SessionContext::new();
        let table = create(&fixture, &ctx, &name, naive(), Vec::new(), config).await?;
        let old = generation(0);
        common::insert_batch(&table, batch(&naive(), &old)).await?;

        let next = generation(1);
        let (release, retyping) = park_retyping(&table, &next).await?;

        for op in [InsertOp::Append, InsertOp::Overwrite] {
            // A refusal is immediate; an admitted write would wait for the
            // retyping, which waits for this test to release its rows.
            let sent = tokio::time::timeout(
                std::time::Duration::from_secs(10),
                common::write_batches(&table, vec![batch(&naive(), &vec![(424_242, Some(7))])], op),
            )
            .await
            .map_err(|_| {
                format!(
                    "{layout}: an {op} sent while the retyping runs was admitted, and waits for it"
                )
            })?;
            let refusal = sent.err().ok_or_else(|| {
                format!("{layout}: an {op} sent while the retyping runs was admitted")
            })?;
            match cayenne_error(&refusal) {
                Some(cayenne::provider::Error::TableSchemaChanging { table: refused }) => {
                    assert_eq!(refused, &name, "{layout} {op}: the refused table");
                }
                other => {
                    panic!("{layout} {op}: expected TableSchemaChanging, got {other:?}: {refusal}")
                }
            }
        }
        assert_eq!(
            select_all(&ctx, &name).await?,
            (Some(naive().field(1).data_type().clone()), old.clone()),
            "{layout}: a scan while the retyping runs"
        );

        release
            .send(())
            .map_err(|()| "the retyping stopped reading its rows")?;
        let written = retyping.await??;
        assert_eq!(
            written,
            u64::try_from(next.len())?,
            "{layout}: rows written"
        );
        let extra: Rows = vec![(1_000_001, Some(7))];
        common::insert_batch(&table, batch(&zoned(), &extra)).await?;
        let mut all = next.clone();
        all.extend(extra);
        all.sort_unstable();
        assert_holds(&fixture, &ctx, &table, &name, &zoned(), &all, layout).await?;
    }
    Ok(())
}

/// What a reader saw.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum Seen {
    /// Exactly the replaced rows, at the replaced schema.
    Old,
    /// Exactly the new rows, at the new schema.
    New,
    /// `ScanSchemaChanged`: bound to the replaced schema, captured the new.
    Refused,
}

/// How a reader runs its scan.
#[derive(Clone, Copy, Debug)]
enum Shape {
    /// Built and run at once.
    Fresh,
    /// Built, so it captured a snapshot, then run after a yield.
    Captured,
}

const SHAPES: [Shape; 2] = [Shape::Fresh, Shape::Captured];

struct Side<'a> {
    schema: &'a SchemaRef,
    rows: &'a Rows,
}

fn judge(
    result: Result<Vec<RecordBatch>, DataFusionError>,
    old: &Side<'_>,
    new: &Side<'_>,
) -> Result<Seen, String> {
    match result {
        Ok(batches) => {
            let (at_type, rows) = answer(&batches)?;
            let at_type = at_type.ok_or("an empty answer")?;
            if at_type == *old.schema.field(1).data_type() && rows == *old.rows {
                Ok(Seen::Old)
            } else if at_type == *new.schema.field(1).data_type() && rows == *new.rows {
                Ok(Seen::New)
            } else {
                let which = if rows == *old.rows {
                    "the replaced rows"
                } else if rows == *new.rows {
                    "the new rows"
                } else {
                    "rows of neither side"
                };
                Err(format!("{which} ({} rows) at {at_type}", rows.len()))
            }
        }
        Err(error) => match schema_changed(&error) {
            Some(changed)
                if changed.column == "at"
                    && changed.old_type == *old.schema.field(1).data_type()
                    && changed.new_type == *new.schema.field(1).data_type() =>
            {
                Ok(Seen::Refused)
            }
            _ => Err(format!("an error other than the schema change: {error}")),
        },
    }
}

/// One scan: the snapshot visible before it was built, and its outcome.
async fn read_once(
    ctx: &SessionContext,
    table: &CayenneTableProvider,
    shape: Shape,
) -> (String, Result<Vec<RecordBatch>, DataFusionError>) {
    let before = table.current_snapshot_id();
    let state = ctx.state();
    let result = async {
        let plan = table.scan(&state, None, &[], None).await?;
        if matches!(shape, Shape::Captured) {
            tokio::task::yield_now().await;
        }
        collect(plan, ctx.task_ctx()).await
    }
    .await;
    (before, result)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_concurrent_reader_sees_one_side_or_is_refused_sqlite()
-> Result<(), Box<dyn std::error::Error>> {
    concurrent_readers(BackendType::Sqlite).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_concurrent_reader_sees_one_side_or_is_refused_object_native()
-> Result<(), Box<dyn std::error::Error>> {
    concurrent_readers(BackendType::ObjectNative).await
}

/// One reader's scans during one retyping: whether each started while the
/// retyping ran, whether the new snapshot was visible before it was built, its
/// shape and what it saw.
type Observation = (bool, bool, Shape, Result<Seen, String>);

/// Retype a table `STRESS_RETYPES` times, between the naive and the zoned
/// schema, with `STRESS_READERS` readers scanning across each retyping and two
/// scans held across it:
///
/// - every scan returns exactly the replaced rows at the replaced schema,
///   exactly the new rows at the new schema, or `ScanSchemaChanged`;
/// - a scan built once the new snapshot was visible returns the new rows;
/// - a scan built before the retyping and run after it returns the replaced
///   rows; one built after it returns the new rows;
/// - scans started while the retyping ran saw both sides, so the run raced it.
async fn concurrent_readers(backend: BackendType) -> Result<(), Box<dyn std::error::Error>> {
    let fixture = TestFixture::new(backend).await?;
    let mut report = Vec::new();
    let mut expected: Vec<Expected> = Vec::new();
    for (layout, config) in layouts() {
        let name = format!("{TABLE}_{layout}");
        let ctx = Arc::new(SessionContext::new());
        let table = create(&fixture, &ctx, &name, naive(), Vec::new(), config).await?;
        let mut rows = generation(0);
        let mut schema = naive();
        common::insert_batch(&table, batch(&schema, &rows)).await?;
        let mut failures_per_retype = Vec::with_capacity(STRESS_RETYPES);
        let mut tally = std::collections::BTreeMap::<(bool, bool, Seen), usize>::new();
        for k in 1..=u64::try_from(STRESS_RETYPES)? {
            let next_schema = if k % 2 == 1 { zoned() } else { naive() };
            let next_rows = generation(k);
            let held_scan = table.scan(&ctx.state(), None, &[], None).await?;
            let old_snapshot = table.current_snapshot_id();

            let began = Arc::new(AtomicBool::new(false));
            let stop = Arc::new(AtomicBool::new(false));
            let mut readers = Vec::with_capacity(STRESS_READERS);
            for reader in 0..STRESS_READERS {
                let (ctx, table, began, stop) = (
                    Arc::clone(&ctx),
                    Arc::clone(&table),
                    Arc::clone(&began),
                    Arc::clone(&stop),
                );
                readers.push(tokio::spawn(async move {
                    let mut seen = Vec::new();
                    let mut turn = reader;
                    // Keep reading until the retyping returned, then twice more.
                    let mut after = 0;
                    while after < 2 {
                        let in_flight =
                            began.load(Ordering::Acquire) && !stop.load(Ordering::Acquire);
                        if stop.load(Ordering::Acquire) {
                            after += 1;
                        }
                        let shape = SHAPES[turn % SHAPES.len()];
                        turn += 1;
                        seen.push((in_flight, shape, read_once(&ctx, &table, shape).await));
                    }
                    seen
                }));
            }
            tokio::task::yield_now().await;
            began.store(true, Ordering::Release);
            table
                .overwrite_with_schema(
                    common::single_batch_stream(batch(&next_schema, &next_rows)),
                    4,
                    &next_schema,
                )
                .await?;
            stop.store(true, Ordering::Release);
            let new_snapshot = table.current_snapshot_id();
            let old = Side {
                schema: &schema,
                rows: &rows,
            };
            let new = Side {
                schema: &next_schema,
                rows: &next_rows,
            };

            let mut failures = Vec::new();
            let mut observations: Vec<Observation> = Vec::new();
            for reader in readers {
                for (in_flight, shape, (before, result)) in reader.await? {
                    observations.push((
                        in_flight,
                        before == new_snapshot,
                        shape,
                        judge(result, &old, &new),
                    ));
                }
            }
            for (in_flight, visible, shape, seen) in &observations {
                match seen {
                    Ok(seen) => {
                        *tally.entry((*in_flight, *visible, *seen)).or_default() += 1;
                        if *visible && *seen != Seen::New {
                            failures.push(format!(
                                "a {shape:?} scan built once the new snapshot was visible saw {seen:?}"
                            ));
                        }
                    }
                    Err(problem) => failures.push(format!("a {shape:?} scan saw {problem}")),
                }
            }
            let held = [
                (
                    "the scan built before",
                    judge(collect(held_scan, ctx.task_ctx()).await, &old, &new),
                    Seen::Old,
                ),
                (
                    "a scan built after",
                    judge(read_once(&ctx, &table, Shape::Fresh).await.1, &old, &new),
                    Seen::New,
                ),
            ];
            for (what, seen, expected) in held {
                if seen.as_ref() != Ok(&expected) {
                    failures.push(format!("{what} saw {seen:?}, expected {expected:?}"));
                }
            }
            if new_snapshot == old_snapshot {
                failures.push("the retyping published no new snapshot".to_string());
            }
            if table.table_schema() != next_schema {
                failures.push(format!("the live schema is {:?}", table.table_schema()));
            }
            failures_per_retype.push(failures);
            rows = next_rows;
            schema = next_schema;
        }
        let mut failed: Vec<(usize, Vec<String>)> = failures_per_retype
            .into_iter()
            .enumerate()
            .filter(|(_, failures)| !failures.is_empty())
            .collect();
        // Scans started while a retyping ran saw both sides: the run raced
        // the retypings, not only read before and after them.
        for seen in [Seen::Old, Seen::New] {
            if !tally
                .keys()
                .any(|(in_flight, _, s)| *in_flight && *s == seen)
            {
                failed.push((
                    STRESS_RETYPES,
                    vec![format!("no scan started while a retyping ran saw {seen:?}")],
                ));
            }
        }
        let line = format!(
            "{} {layout}: {STRESS_RETYPES} retypings, {} failures; outcomes (started while it ran, new snapshot visible before the scan, seen) {tally:?}",
            backend.name(),
            failed.len()
        );
        eprintln!("{line}");
        for (k, failures) in failed.iter().take(10) {
            eprintln!("  retyping {}: {failures:?}", k + 1);
        }
        report.push((line, failed.len()));
        table.drain_in_flight_maintenance().await?;
        expected.push((name, schema, rows));
    }
    let failed: usize = report.iter().map(|(_, n)| n).sum();
    assert_eq!(failed, 0, "retypings with failures: {report:#?}");
    assert_reopen_holding(&fixture, &expected).await
}
