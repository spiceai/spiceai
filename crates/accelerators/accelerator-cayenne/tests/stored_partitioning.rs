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

//! A file-mode Cayenne acceleration refuses to open data stored under a
//! different partitioning than its `partition_by`. Cayenne does not
//! re-partition stored data, so opening it would serve none of its rows.

use std::{path::Path, sync::Arc};

use accelerator_cayenne::CayenneAccelerator;
use arrow::{
    array::Int64Array,
    datatypes::{DataType, Field, Schema, SchemaRef},
};
use data_accelerator_api::{AccelerationSource, AcceleratorEngineRegistry};
use datafusion::{
    common::TableReference, datasource::TableProvider, execution::context::SessionContext,
};
use runtime_acceleration::{
    Engine,
    acceleration::{Acceleration, Mode, RefreshMode, SettingsRebuild},
    testing::TestAccelerationSource,
};

fn schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("w", DataType::Int64, false),
        Field::new("v", DataType::Int64, false),
    ]))
}

/// A file-mode Cayenne acceleration of `t (id, w, v)` stored under `dir` and
/// partitioned by the columns `partition_by`, as the runtime creates it.
/// A partitioning change is refused under `refresh_mode: append`, whose acceleration
/// can hold rows the source no longer has, and rebuilds the acceleration under
/// `refresh_mode: full`.
async fn table(
    ctx: &SessionContext,
    dir: &Path,
    partition_by: &[&str],
    refresh_mode: RefreshMode,
) -> Result<Arc<dyn TableProvider>, String> {
    table_with(
        ctx,
        dir,
        partition_by,
        refresh_mode,
        SettingsRebuild::Allowed,
    )
    .await
}

/// [`table`], registered with the runtime's decision on rebuilding it for changed
/// settings.
async fn table_with(
    ctx: &SessionContext,
    dir: &Path,
    partition_by: &[&str],
    refresh_mode: RefreshMode,
    settings_rebuild: SettingsRebuild,
) -> Result<Arc<dyn TableProvider>, String> {
    table_configured(
        ctx,
        dir,
        partition_by,
        refresh_mode,
        settings_rebuild,
        Setup::default(),
    )
    .await
}

/// How [`table_configured`] sets `t` up, beyond its partitioning and refresh mode.
struct Setup<'a> {
    primary_key: Option<&'a str>,
    /// Where `t`'s data is configured, under the test's directory. Its metastore stays
    /// under `metadata` whatever this is.
    data: &'a str,
    schema: SchemaRef,
    /// Acceleration params besides the data and metastore locations.
    params: &'a [(&'a str, &'a str)],
    maintained_aggregates: Vec<spicepod::acceleration::MaintainedAggregate>,
}

impl Default for Setup<'_> {
    fn default() -> Self {
        Self {
            primary_key: None,
            data: "data",
            schema: schema(),
            params: &[],
            maintained_aggregates: Vec::new(),
        }
    }
}

/// [`table_with`], set up as `setup` says.
async fn table_configured(
    ctx: &SessionContext,
    dir: &Path,
    partition_by: &[&str],
    refresh_mode: RefreshMode,
    settings_rebuild: SettingsRebuild,
    setup: Setup<'_>,
) -> Result<Arc<dyn TableProvider>, String> {
    let source = TestAccelerationSource::new("t").with_acceleration(Acceleration {
        enabled: true,
        engine: Engine::Cayenne,
        mode: Mode::File,
        refresh_mode: Some(refresh_mode),
        settings_rebuild,
        maintained_aggregates: setup.maintained_aggregates.into(),
        primary_key: setup.primary_key.map(|key| {
            datafusion_table_providers::util::column_reference::ColumnReference::try_from(key)
                .expect("valid column reference")
        }),
        // Named as a Spicepod names them: `{name: expression}` by its name, a column by
        // itself, any other expression `expr{i}`.
        partition_by: partition_by
            .iter()
            .enumerate()
            .map(|(i, entry)| {
                if let Some((name, expression)) = entry
                    .strip_prefix('{')
                    .and_then(|entry| entry.strip_suffix('}'))
                    .and_then(|entry| entry.split_once(": "))
                {
                    return spicepod::partitioning::PartitionedBy {
                        name: name.to_string(),
                        expression: expression.to_string(),
                    };
                }
                spicepod::partitioning::PartitionedBy {
                    name: if entry.chars().all(|c| c.is_alphanumeric() || c == '_') {
                        (*entry).to_string()
                    } else {
                        format!("expr{i}")
                    },
                    expression: (*entry).to_string(),
                }
            })
            .collect(),
        params: [
            (
                "cayenne_file_path".to_string(),
                dir.join(setup.data).to_string_lossy().into_owned(),
            ),
            (
                "cayenne_metadata_dir".to_string(),
                dir.join("metadata").to_string_lossy().into_owned(),
            ),
        ]
        .into_iter()
        .chain(
            setup
                .params
                .iter()
                .map(|(key, value)| ((*key).to_string(), (*value).to_string())),
        )
        .collect(),
        ..Default::default()
    });
    let registry = AcceleratorEngineRegistry::new();
    registry
        .register_accelerator_engine(Engine::Cayenne, Arc::new(CayenneAccelerator::new()))
        .await;
    let acceleration = source.acceleration().expect("acceleration").clone();
    registry
        .create_accelerator_table(
            TableReference::bare("t"),
            setup.schema,
            None,
            &acceleration,
            source.secrets(),
            Some(&source),
            Arc::new(ctx.clone()),
        )
        .await
        .map_err(|error| error.to_string())
}

/// Stores two rows in `t` partitioned by `partition_by`, then closes it.
async fn store(dir: &Path, partition_by: &[&str]) {
    let ctx = SessionContext::new();
    let table = table(&ctx, dir, partition_by, RefreshMode::Append)
        .await
        .expect("table");
    ctx.register_table("t", table).expect("register");
    ctx.sql("INSERT INTO t VALUES (1, 0, 0), (2, 1, 0)")
        .await
        .expect("plan")
        .collect()
        .await
        .expect("insert");
}

/// The `id` of every row of `t`, ordered.
async fn ids(ctx: &SessionContext) -> Vec<i64> {
    let batches = ctx
        .sql("SELECT id FROM t ORDER BY id")
        .await
        .expect("plan")
        .collect()
        .await
        .expect("rows");
    batches
        .iter()
        .flat_map(|batch| {
            batch
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("Int64 column")
                .values()
                .to_vec()
        })
        .collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stored_data_reopens_under_its_own_partitioning() {
    for partition_by in [&[][..], &["w"][..]] {
        let dir = tempfile::tempdir().expect("dir");
        store(dir.path(), partition_by).await;

        let ctx = SessionContext::new();
        let table = table(&ctx, dir.path(), partition_by, RefreshMode::Append)
            .await
            .expect("reopen");
        ctx.register_table("t", table).expect("register");
        assert_eq!(ids(&ctx).await, [1, 2], "partition_by: {partition_by:?}");
    }
}

/// A stored partitioned table that keeps its settings through a change (here a new
/// primary key and data location under `refresh_mode: append`, which can hold rows a
/// reload would not bring back) keeps them for every partition, including one created
/// after the change. A partition created with the requested settings instead would
/// leave one table keyed and placed two ways.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_partition_created_after_a_kept_change_takes_the_stored_settings() {
    use cayenne::{CayenneCatalog, MetadataCatalog};

    let dir = tempfile::tempdir().expect("dir");
    // Unkeyed, under `dir/data`, with partitions `w = 0` and `w = 1`.
    store(dir.path(), &["w"]).await;

    let ctx = SessionContext::new();
    let table = table_configured(
        &ctx,
        dir.path(),
        &["w"],
        RefreshMode::Append,
        SettingsRebuild::Allowed,
        Setup {
            primary_key: Some("id"),
            data: "moved",
            ..Setup::default()
        },
    )
    .await
    .expect("a kept change opens the stored table");
    ctx.register_table("t", table).expect("register");
    // A row for a partition the table has not seen, `w = 2`.
    ctx.sql("INSERT INTO t VALUES (3, 2, 0)")
        .await
        .expect("plan")
        .collect()
        .await
        .expect("insert");
    assert_eq!(ids(&ctx).await, [1, 2, 3]);

    let catalog = CayenneCatalog::new(format!(
        "sqlite://{}",
        dir.path().join("metadata").join("cayenne.db").display()
    ))
    .expect("catalog");
    catalog.init().await.expect("init catalog");
    let parent = catalog.get_table("t").await.expect("the stored table");
    assert_eq!(parent.primary_key, [] as [String; 0]);
    let stored_root = parent.path.trim_end_matches('/').to_string();
    let partitions = catalog
        .get_partitions(&parent.table_id)
        .await
        .expect("partitions");
    assert_eq!(partitions.len(), 3, "partitions: {partitions:?}");
    for partition in partitions {
        let key = partition.composite_key();
        let child = catalog
            .get_table(&cayenne::partition_naming::partition_child_table_name(
                "t", &key,
            ))
            .await
            .expect("the partition's table");
        assert_eq!(
            (child.primary_key.clone(), child.on_conflict.clone()),
            (parent.primary_key.clone(), parent.on_conflict.clone()),
            "partition {key} must have the stored table's key"
        );
        assert!(
            child.path.starts_with(&stored_root),
            "partition {key} must be stored under '{stored_root}', got '{}'",
            child.path
        );
    }
}

/// A table whose maintained MIN/MAX need its primary key keeps serving them through a
/// change it keeps, even one that drops the requested key: under `append`, a table keyed
/// on `id` keeps `id`, so MIN/MAX still have the key they retract prior extrema by.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn maintained_min_max_hold_for_the_stored_key_after_a_kept_change() {
    use cayenne::{CayenneCatalog, MetadataCatalog};
    use spicepod::acceleration::{
        MaintainedAggregate, MaintainedAggregateExpr, MaintainedAggregateFunction,
    };

    let min_max = || {
        vec![MaintainedAggregate {
            group_by: vec!["w".to_string()],
            aggregates: vec![
                MaintainedAggregateExpr {
                    function: MaintainedAggregateFunction::Min,
                    column: Some("v".to_string()),
                },
                MaintainedAggregateExpr {
                    function: MaintainedAggregateFunction::Max,
                    column: Some("v".to_string()),
                },
            ],
            filter_sql: None,
        }]
    };
    let dir = tempfile::tempdir().expect("dir");
    // Keyed on `id`, then reopened with no key requested, which keeps `id`.
    for primary_key in [Some("id"), None] {
        let ctx = SessionContext::new();
        if let Err(error) = table_configured(
            &ctx,
            dir.path(),
            &[],
            RefreshMode::Append,
            SettingsRebuild::Allowed,
            Setup {
                primary_key,
                maintained_aggregates: min_max(),
                ..Setup::default()
            },
        )
        .await
        {
            panic!("requested key {primary_key:?}: the table must open, got: {error}");
        }
    }
    let catalog = CayenneCatalog::new(format!(
        "sqlite://{}",
        dir.path().join("metadata").join("cayenne.db").display()
    ))
    .expect("catalog");
    catalog.init().await.expect("init catalog");
    assert_eq!(
        catalog
            .get_table("t")
            .await
            .expect("the stored table")
            .primary_key,
        vec!["id".to_string()]
    );
}

/// `t (id, w, k, e)`, where `e` is a two-dimensional embedding, so the table is served
/// with a native vector index.
fn vector_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("w", DataType::Int64, false),
        Field::new("k", DataType::Int64, false),
        Field::new(
            "e",
            DataType::FixedSizeList(Arc::new(Field::new("item", DataType::Float32, true)), 2),
            true,
        ),
    ]))
}

/// The key each native vector index of `table` identifies its search results by.
fn vector_index_keys(table: &Arc<dyn TableProvider>) -> Vec<Vec<String>> {
    let table = table
        .downcast_ref::<spice_table::SpiceTable>()
        .expect("a table with a vector column is served with its vector index");
    table
        .indexes()
        .iter()
        .map(|index| {
            let index = index
                .as_any()
                .downcast_ref::<search::index::NativeVectorIndex>()
                .expect("a native vector index");
            search::index::SearchIndex::primary_fields(index)
                .iter()
                .map(|field| field.name().clone())
                .collect()
        })
        .collect()
}

/// A table that keeps its settings through a change keeps the conflict detection they
/// include. Here it is reopened under `append` with a new primary key and
/// `cayenne_pk_conflict_detection: none`, which keeps the stored key `id` and detection
/// `auto`, so writing a stored `id` again still replaces its row. Admitting a second row
/// for `id` would break the table the metastore still describes as keyed on it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_kept_change_keeps_the_stored_conflict_detection() {
    async fn run(ctx: &SessionContext, sql: &str) {
        ctx.sql(sql)
            .await
            .expect("plan")
            .collect()
            .await
            .expect("insert");
    }

    for partition_by in [&[][..], &["w"][..]] {
        let dir = tempfile::tempdir().expect("dir");
        let ctx = SessionContext::new();
        let table = table_configured(
            &ctx,
            dir.path(),
            partition_by,
            RefreshMode::Append,
            SettingsRebuild::Allowed,
            Setup {
                primary_key: Some("id"),
                ..Setup::default()
            },
        )
        .await
        .expect("table");
        ctx.register_table("t", table).expect("register");
        run(&ctx, "INSERT INTO t VALUES (1, 0, 0)").await;

        let ctx = SessionContext::new();
        let table = table_configured(
            &ctx,
            dir.path(),
            partition_by,
            RefreshMode::Append,
            SettingsRebuild::Allowed,
            Setup {
                primary_key: Some("v"),
                params: &[("cayenne_pk_conflict_detection", "none")],
                ..Setup::default()
            },
        )
        .await
        .expect("a kept change opens the stored table");
        ctx.register_table("t", table).expect("register");
        run(&ctx, "INSERT INTO t VALUES (1, 0, 5)").await;
        // Twice into a partition the table has not seen, `w = 1`, which the change creates.
        run(&ctx, "INSERT INTO t VALUES (2, 1, 0)").await;
        run(&ctx, "INSERT INTO t VALUES (2, 1, 7)").await;
        assert_eq!(
            ids(&ctx).await,
            [1, 2],
            "partition_by: {partition_by:?}: the stored key `id` must still be enforced"
        );
    }
}

/// Turning `cayenne_pk_conflict_detection` off is applied in place: the reopened table
/// persists `none` to its metastore row, and its writes follow that row, so writing a
/// stored `id` again adds a second row instead of replacing the first.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn turning_conflict_detection_off_in_place_admits_a_repeated_key() {
    async fn run(ctx: &SessionContext, sql: &str) {
        ctx.sql(sql)
            .await
            .expect("plan")
            .collect()
            .await
            .expect("insert");
    }

    for partition_by in [&[][..], &["w"][..]] {
        let dir = tempfile::tempdir().expect("dir");
        let ctx = SessionContext::new();
        let table = table_configured(
            &ctx,
            dir.path(),
            partition_by,
            RefreshMode::Append,
            SettingsRebuild::Allowed,
            Setup {
                primary_key: Some("id"),
                ..Setup::default()
            },
        )
        .await
        .expect("table");
        ctx.register_table("t", table).expect("register");
        run(&ctx, "INSERT INTO t VALUES (1, 0, 0)").await;
        run(&ctx, "INSERT INTO t VALUES (1, 0, 3)").await;
        assert_eq!(
            ids(&ctx).await,
            [1],
            "partition_by: {partition_by:?}: conflict detection starts on"
        );

        let ctx = SessionContext::new();
        let table = table_configured(
            &ctx,
            dir.path(),
            partition_by,
            RefreshMode::Append,
            SettingsRebuild::Allowed,
            Setup {
                primary_key: Some("id"),
                params: &[("cayenne_pk_conflict_detection", "none")],
                ..Setup::default()
            },
        )
        .await
        .expect("turning conflict detection off opens the stored table");
        ctx.register_table("t", table).expect("register");
        run(&ctx, "INSERT INTO t VALUES (1, 0, 5)").await;
        // One write repeating a key keeps both rows too, into the partition `w = 0` that
        // existed before the change.
        run(&ctx, "INSERT INTO t VALUES (2, 0, 1), (2, 0, 2)").await;
        assert_eq!(
            ids(&ctx).await,
            [1, 1, 2, 2],
            "partition_by: {partition_by:?}: writes must follow the check turned off in place"
        );
    }
}

/// Vector search identifies rows by the key the stored table holds them by, the key its
/// writes and partitions use, including after a key change the table keeps. Identifying
/// them by the requested key would give search results a key the table never adopted.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn vector_search_identifies_rows_by_the_stored_key_after_a_kept_change() {
    for partition_by in [&[][..], &["w"][..]] {
        let dir = tempfile::tempdir().expect("dir");
        // Keyed on `id`, then reopened keyed on `k` under `append`, which keeps `id`.
        for requested in ["id", "k"] {
            let ctx = SessionContext::new();
            let table = table_configured(
                &ctx,
                dir.path(),
                partition_by,
                RefreshMode::Append,
                SettingsRebuild::Allowed,
                Setup {
                    primary_key: Some(requested),
                    schema: vector_schema(),
                    ..Setup::default()
                },
            )
            .await
            .expect("table");
            assert_eq!(
                vector_index_keys(&table),
                [vec!["id".to_string()]],
                "partition_by: {partition_by:?}, requested key: {requested}"
            );
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn partitioning_unpartitioned_data_is_refused() {
    let dir = tempfile::tempdir().expect("dir");
    store(dir.path(), &[]).await;

    let error = table(
        &SessionContext::new(),
        dir.path(),
        &["w"],
        RefreshMode::Append,
    )
    .await
    .expect_err("unpartitioned data must not open as a partitioned table");
    assert!(
        error.contains(
            "dataset t (cayenne): its acceleration data was written without 'partition_by', but the dataset now sets 'partition_by: [\"w\"]'"
        ),
        "{error}"
    );
    assert!(
        error.contains("To keep using the existing data, remove 'partition_by'"),
        "{error}"
    );
    assert!(
        error.contains(&format!(
            "the Cayenne metastore directory '{}', then start Spice to reload the dataset from the source",
            dir.path().join("metadata").display()
        )),
        "{error}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn unpartitioning_partitioned_data_is_refused() {
    let dir = tempfile::tempdir().expect("dir");
    store(dir.path(), &["w"]).await;

    let error = table(&SessionContext::new(), dir.path(), &[], RefreshMode::Append)
        .await
        .expect_err("partitioned data must not open as an unpartitioned table");
    assert!(
        error.contains(
            "dataset t (cayenne): its acceleration data was written with 'partition_by: [\"w\"]', but the dataset now sets no 'partition_by'"
        ),
        "{error}"
    );
    assert!(
        error.contains("To keep using the existing data, set 'partition_by: [\"w\"]'"),
        "{error}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn repartitioning_partitioned_data_is_refused() {
    let dir = tempfile::tempdir().expect("dir");
    store(dir.path(), &["w"]).await;

    let error = table(
        &SessionContext::new(),
        dir.path(),
        &["v"],
        RefreshMode::Append,
    )
    .await
    .expect_err("data partitioned by w must not open partitioned by v");
    assert!(
        error.contains(
            "dataset t (cayenne): its acceleration data was written with 'partition_by: [\"w\"]', but the dataset now sets 'partition_by: [\"v\"]'"
        ),
        "{error}"
    );
}

/// Under `refresh_mode: full` every refresh rewrites every row, so a partitioning change
/// is reported for the runtime to rebuild the acceleration rather than refused.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn repartitioning_a_full_refresh_acceleration_rebuilds_it() {
    for (stored, configured, change) in [
        (&[][..], &["w"][..], r#"none -> ["w"]"#),
        (&["w"][..], &[][..], r#"["w"] -> none"#),
        (&["w"][..], &["v"][..], r#"["w"] -> ["v"]"#),
    ] {
        let dir = tempfile::tempdir().expect("dir");
        store(dir.path(), stored).await;

        let error = table(
            &SessionContext::new(),
            dir.path(),
            configured,
            RefreshMode::Full,
        )
        .await
        .expect_err("a changed partitioning must not open the stored table");
        assert_eq!(
            error,
            format!(
                "the existing acceleration of dataset 't' was built with settings it cannot adopt in place (`partition_by`: {change})"
            )
        );
    }
}

/// A full-refresh acceleration whose rebuild the runtime holds until its source can be
/// read cannot serve its rows under the new partitioning meanwhile, so the change is
/// refused, with the fixes that apply then, and the stored data is kept.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_held_repartitioning_is_refused_until_the_source_can_be_read() {
    let dir = tempfile::tempdir().expect("dir");
    store(dir.path(), &[]).await;

    let error = table_with(
        &SessionContext::new(),
        dir.path(),
        &["w"],
        RefreshMode::Full,
        SettingsRebuild::HeldUntilSourceReadable,
    )
    .await
    .expect_err("a held rebuild must not open unpartitioned data as partitioned");
    assert_eq!(
        error,
        "Acceleration creation failed: Failed to load dataset t (cayenne): its acceleration data was written without 'partition_by', but the dataset now sets 'partition_by: [\"w\"]'. Applying it rebuilds the acceleration from the source, which cannot be read on the acceleration's schema yet. To keep using the existing data, remove 'partition_by'. To apply the new 'partition_by', restart once the source is reachable and any change to its schema is resolved (revert it, or set 'on_schema_change' to adopt it). See: https://spiceai.org/docs/features/data-acceleration/partitioning"
    );

    let ctx = SessionContext::new();
    let table = table(&ctx, dir.path(), &[], RefreshMode::Full)
        .await
        .expect("the stored data reopens under its own partitioning");
    ctx.register_table("t", table).expect("register");
    assert_eq!(ids(&ctx).await, [1, 2]);
}

/// The `partition_by` expressions `t`'s stored table records, read from its metastore
/// row.
async fn recorded_partition_by(dir: &Path) -> Option<Vec<String>> {
    let db = dir.join("metadata").join("cayenne.db");
    tokio::task::spawn_blocking(move || {
        let connection = rusqlite::Connection::open(db).expect("open the metastore");
        let json: String = connection
            .query_row(
                "SELECT vortex_config_json FROM cayenne_table WHERE table_name = 't'",
                [],
                |row| row.get(0),
            )
            .expect("t's stored configuration");
        let config: serde_json::Value = serde_json::from_str(&json).expect("JSON");
        config.get("partition_by").map(|expressions| {
            serde_json::from_value(expressions.clone()).expect("a list of expressions")
        })
    })
    .await
    .expect("read the metastore")
}

/// Removes the recorded `partition_by` expressions from `t`'s stored table, as a table
/// written before they were recorded has none.
async fn forget_partition_by(dir: &Path) {
    let db = dir.join("metadata").join("cayenne.db");
    tokio::task::spawn_blocking(move || {
        let connection = rusqlite::Connection::open(db).expect("open the metastore");
        let json: String = connection
            .query_row(
                "SELECT vortex_config_json FROM cayenne_table WHERE table_name = 't'",
                [],
                |row| row.get(0),
            )
            .expect("t's stored configuration");
        let mut config: serde_json::Value = serde_json::from_str(&json).expect("JSON");
        config
            .as_object_mut()
            .expect("a JSON object")
            .remove("partition_by")
            .expect("the expressions are recorded on create");
        connection
            .execute(
                "UPDATE cayenne_table SET vortex_config_json = ?1 WHERE table_name = 't'",
                [config.to_string()],
            )
            .expect("update t's stored configuration");
    })
    .await
    .expect("write the metastore");
}

/// A partition records only its label, so `id % 2` and `id % 3` are both
/// `expr0` there. A table written before its expressions were recorded takes the
/// dataset's on its first open that its partitions match, and from then on a different
/// expression under the same label is refused, or rebuilt under `refresh_mode: full`,
/// rather than pruning its partitions by an expression they were not written with.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_table_without_recorded_expressions_records_them_on_open() {
    let dir = tempfile::tempdir().expect("dir");
    store(dir.path(), &["id % 2"]).await;
    forget_partition_by(dir.path()).await;
    assert_eq!(recorded_partition_by(dir.path()).await, None);

    let ctx = SessionContext::new();
    let reopened = table(&ctx, dir.path(), &["id % 2"], RefreshMode::Append)
        .await
        .expect("a table with nothing recorded opens");
    ctx.register_table("t", reopened).expect("register");
    assert_eq!(ids(&ctx).await, [1, 2]);
    assert_eq!(
        recorded_partition_by(dir.path()).await,
        Some(vec!["id % 2".to_string()]),
        "the open records the dataset's expressions"
    );

    let error = table(
        &SessionContext::new(),
        dir.path(),
        &["id % 3"],
        RefreshMode::Append,
    )
    .await
    .expect_err("a changed expression under the same label must not open");
    assert!(
        error.contains(
            "dataset t (cayenne): its acceleration data was written with 'partition_by: [\"id % 2\"]', but the dataset now sets 'partition_by: [\"id % 3\"]'"
        ),
        "{error}"
    );

    let error = table(
        &SessionContext::new(),
        dir.path(),
        &["id % 3"],
        RefreshMode::Full,
    )
    .await
    .expect_err("a changed expression under the same label must not open");
    assert_eq!(
        error,
        "the existing acceleration of dataset 't' was built with settings it cannot adopt in place (`partition_by`: [\"id % 2\"] -> [\"id % 3\"])"
    );
}

/// An open refused because the stored partitions carry other labels records nothing:
/// recording the partitioning it was refused for would refuse the one the data was
/// written with too, which the refusal tells the operator to restore.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_open_refused_for_its_partitioning_records_nothing() {
    let dir = tempfile::tempdir().expect("dir");
    store(dir.path(), &["w"]).await;
    forget_partition_by(dir.path()).await;

    let error = table(
        &SessionContext::new(),
        dir.path(),
        &["v"],
        RefreshMode::Append,
    )
    .await
    .expect_err("data partitioned by w must not open partitioned by v");
    assert!(
        error.contains("its acceleration data was written partitioned by [w]"),
        "{error}"
    );
    assert_eq!(recorded_partition_by(dir.path()).await, None);

    let ctx = SessionContext::new();
    let restored = table(&ctx, dir.path(), &["w"], RefreshMode::Append)
        .await
        .expect("restoring the stored partitioning opens the table");
    ctx.register_table("t", restored).expect("register");
    assert_eq!(ids(&ctx).await, [1, 2]);
    assert_eq!(
        recorded_partition_by(dir.path()).await,
        Some(vec!["w".to_string()])
    );
}

/// A table with nothing recorded records the dataset's expressions only once its
/// partitions have opened under them. Here the stored partitions hold string values
/// (`x1`, `x2`) and the dataset now partitions by an integer expression under the same
/// label, which cannot read those values, so the open fails after the label check
/// passed. Recording the expressions it failed for would refuse the ones
/// the data was written with when they are restored.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_open_that_fails_after_the_label_check_records_nothing() {
    let dir = tempfile::tempdir().expect("dir");
    store(dir.path(), &["concat('x', cast(id as varchar))"]).await;
    forget_partition_by(dir.path()).await;

    let error = table(
        &SessionContext::new(),
        dir.path(),
        &["id % 2"],
        RefreshMode::Append,
    )
    .await
    .expect_err("string partition values must not open under an integer expression");
    // The label check passed: the open failed reading the stored partition values.
    assert!(
        error.ends_with(
            "Failed to infer accelerated partitions: Failed to parse partition key: partition value type tag 'utf8_view' does not match expected type 'i64'"
        ),
        "{error}"
    );
    assert_eq!(recorded_partition_by(dir.path()).await, None, "{error}");

    let ctx = SessionContext::new();
    let restored = table(
        &ctx,
        dir.path(),
        &["concat('x', cast(id as varchar))"],
        RefreshMode::Append,
    )
    .await
    .expect("restoring the stored partitioning opens the table");
    ctx.register_table("t", restored).expect("register");
    assert_eq!(ids(&ctx).await, [1, 2]);
    assert_eq!(
        recorded_partition_by(dir.path()).await,
        Some(vec!["concat('x', cast(id as varchar))".to_string()])
    );
}

/// Opening a table without `partition_by` clears the expressions it recorded, so the
/// record names the expressions the table last opened under. Here `t` is created
/// partitioned by `id % 2` but never written, then opened unpartitioned: adding a
/// different expression under the same label afterwards must open, as no row was
/// written under `id % 2`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn removing_and_readding_partition_by_on_an_empty_table_opens() {
    let dir = tempfile::tempdir().expect("dir");
    table(
        &SessionContext::new(),
        dir.path(),
        &["id % 2"],
        RefreshMode::Append,
    )
    .await
    .expect("an empty partitioned table opens");
    assert_eq!(
        recorded_partition_by(dir.path()).await,
        Some(vec!["id % 2".to_string()])
    );

    table(&SessionContext::new(), dir.path(), &[], RefreshMode::Append)
        .await
        .expect("an empty table opens without partition_by");
    assert_eq!(
        recorded_partition_by(dir.path()).await,
        None,
        "an unpartitioned open clears the recorded expressions"
    );

    let ctx = SessionContext::new();
    let readded = table(&ctx, dir.path(), &["id % 3"], RefreshMode::Append)
        .await
        .expect("a table with no rows written under `id % 2` opens under `id % 3`");
    ctx.register_table("t", readded).expect("register");
    ctx.sql("INSERT INTO t VALUES (1, 0, 0), (2, 1, 0)")
        .await
        .expect("plan")
        .collect()
        .await
        .expect("insert");
    assert_eq!(ids(&ctx).await, [1, 2]);
    assert_eq!(
        recorded_partition_by(dir.path()).await,
        Some(vec!["id % 3".to_string()])
    );
}

/// As above, but rows are written while `t` is unpartitioned. Adding `partition_by`
/// then is refused for the unpartitioned rows, with advice to remove it, never with
/// advice to restore the expression `t` was created with, which would be refused too.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn readding_partition_by_over_unpartitioned_rows_is_refused_as_unpartitioned() {
    let dir = tempfile::tempdir().expect("dir");
    table(
        &SessionContext::new(),
        dir.path(),
        &["id % 2"],
        RefreshMode::Append,
    )
    .await
    .expect("an empty partitioned table opens");
    store(dir.path(), &[]).await;
    assert_eq!(recorded_partition_by(dir.path()).await, None);

    for configured in ["id % 3", "id % 2"] {
        let error = table(
            &SessionContext::new(),
            dir.path(),
            &[configured],
            RefreshMode::Append,
        )
        .await
        .expect_err("unpartitioned rows must not open as a partitioned table");
        assert!(
            error.contains(&format!(
                "dataset t (cayenne): its acceleration data was written without 'partition_by', but the dataset now sets 'partition_by: [\"{configured}\"]'"
            )),
            "{error}"
        );
        assert!(
            error.contains("To keep using the existing data, remove 'partition_by'"),
            "{error}"
        );
    }
}

/// A refusal names each stored `partition_by` entry with its name and expression, as
/// the dataset writes them, whether the expression, the name or both changed: setting
/// that `partition_by` is the one step that reopens the stored data.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_refusal_names_the_stored_partition_by_entries() {
    let dir = tempfile::tempdir().expect("dir");
    store(dir.path(), &["{old_key: id % 2}"]).await;
    let data_dir = format!("{}/data/t/", dir.path().display());
    let metadata_dir = dir.path().join("metadata");

    for (configured, entry) in [
        ("{new_key: id % 3}", r#"{"new_key": "id % 3"}"#),
        ("{new_key: id % 2}", r#"{"new_key": "id % 2"}"#),
        ("id % 2", r#""id % 2""#),
    ] {
        let error = table(
            &SessionContext::new(),
            dir.path(),
            &[configured],
            RefreshMode::Append,
        )
        .await
        .expect_err("a changed partition_by entry must not open the stored data");
        assert_eq!(
            error,
            format!(
                "Acceleration creation failed: Failed to load dataset t (cayenne): its acceleration data was written with 'partition_by: [{{\"old_key\": \"id % 2\"}}]', but the dataset now sets 'partition_by: [{entry}]'. Cayenne does not re-partition existing acceleration data. To keep using the existing data, set 'partition_by: [{{\"old_key\": \"id % 2\"}}]'. To apply the new 'partition_by' instead, stop Spice, delete the acceleration data directory '{}' and the Cayenne metastore directory '{}', then start Spice to reload the dataset from the source. Other Cayenne datasets that use this metastore also reload from their sources. See: https://spiceai.org/docs/features/data-acceleration/partitioning",
                data_dir,
                metadata_dir.display()
            )
        );

        let error = table_with(
            &SessionContext::new(),
            dir.path(),
            &[configured],
            RefreshMode::Full,
            SettingsRebuild::HeldUntilSourceReadable,
        )
        .await
        .expect_err("a held change must not open the stored data");
        assert_eq!(
            error,
            format!(
                "Acceleration creation failed: Failed to load dataset t (cayenne): its acceleration data was written with 'partition_by: [{{\"old_key\": \"id % 2\"}}]', but the dataset now sets 'partition_by: [{entry}]'. Applying it rebuilds the acceleration from the source, which cannot be read on the acceleration's schema yet. To keep using the existing data, set 'partition_by: [{{\"old_key\": \"id % 2\"}}]'. To apply the new 'partition_by', restart once the source is reachable and any change to its schema is resolved (revert it, or set 'on_schema_change' to adopt it). See: https://spiceai.org/docs/features/data-acceleration/partitioning"
            )
        );
    }

    let ctx = SessionContext::new();
    let restored = table(
        &ctx,
        dir.path(),
        &["{old_key: id % 2}"],
        RefreshMode::Append,
    )
    .await
    .expect("setting the partition_by the refusal names reopens the stored data");
    ctx.register_table("t", restored).expect("register");
    assert_eq!(ids(&ctx).await, [1, 2]);
}
