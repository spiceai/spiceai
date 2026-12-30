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

//! What `BEGIN; …; COMMIT;` writes to a Cayenne acceleration is there after a
//! restart, with and without a primary key and wherever the table is stored. Each
//! test compares every row with a list it keeps itself.

use std::{path::Path, sync::Arc};

use accelerator_cayenne::CayenneAccelerator;
use arrow::array::{ArrayRef, Int64Array, RecordBatch};
use cayenne::{CayenneTableProvider, CayenneTransaction, MetadataCatalog};
use data_accelerator_api::{AccelerationSource, CayenneRuntimeConfig};
use datafusion::{
    datasource::{TableProvider, memory::MemorySourceConfig},
    execution::{SessionStateBuilder, context::SessionContext},
    logical_expr::dml::InsertOp,
    physical_plan::collect,
};
use runtime_component::ClusterRole;
use runtime_request_context::{Protocol, RequestContext};
use spice_table::{LayerWalk, find_concrete};

use crate::partitioned_deletes::{
    Shape, Storage, catalog, difference, insert, open, open_in, restart, source,
};
use crate::partitioned_keyed_writes::{Row, schema, sql};
use crate::snapshot_restore_over_leftovers::process_of;

const WITHOUT_KEY: Shape = Shape {
    partitioned: false,
    keyed: false,
    storage: Storage::Sqlite,
};

/// Every shape a transaction may write to: it writes to no partitioned table.
fn shapes() -> [Shape; 4] {
    [
        (false, Storage::Sqlite),
        (true, Storage::Sqlite),
        (false, Storage::StateLocation),
        (true, Storage::StateLocation),
    ]
    .map(|(keyed, storage)| Shape {
        partitioned: false,
        keyed,
        storage,
    })
}

fn provider(table: &Arc<dyn TableProvider>) -> &CayenneTableProvider {
    find_concrete::<CayenneTableProvider>(table.as_ref(), LayerWalk::Write)
        .expect("a Cayenne table")
}

/// Run `statement` on `t` in a transaction of its own, as `BEGIN; …; COMMIT;` does.
async fn transact(
    ctx: &SessionContext,
    table: &Arc<dyn TableProvider>,
    statement: &str,
) -> Result<(), String> {
    let provider = provider(table);
    let txn = CayenneTransaction::new();
    txn.register(
        provider.table_id().to_string(),
        provider.transaction_write_token().await,
        provider.clone_for_write_operations(),
    );
    let request = Arc::new(RequestContext::builder(Protocol::Internal).build());
    request.insert_extension(txn.clone());
    let session = SessionContext::new_with_state(
        SessionStateBuilder::new_from_existing(ctx.state())
            .with_config(
                ctx.copied_config()
                    .with_create_default_catalog_and_schema(false)
                    .with_extension(request),
            )
            .build(),
    );
    let ran = async { session.sql(statement).await?.collect().await }.await;
    if let Err(error) = ran {
        txn.abort().await;
        return Err(error.to_string());
    }
    txn.commit()
        .await
        .map(|_| ())
        .map_err(|error| error.to_string())
}

/// `count(*)` of `t`, which the table's statistics may answer.
async fn count(ctx: &SessionContext) -> usize {
    let mut config = ctx.copied_config();
    // As in the runtime's sessions.
    config
        .options_mut()
        .execution
        .skip_physical_aggregate_schema_check = true;
    let session = SessionContext::new_with_config(config);
    session
        .register_table("t", ctx.table_provider("t").await.expect("t"))
        .expect("register");
    let batches = session
        .sql("SELECT count(*) FROM t")
        .await
        .expect("plan")
        .collect()
        .await
        .expect("count");
    let count = batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .expect("count column")
        .value(0);
    usize::try_from(count).expect("a count of rows")
}

/// The rows `(id, 0, 0)` of `ids`, inserted in one transaction.
async fn transact_insert(
    ctx: &SessionContext,
    table: &Arc<dyn TableProvider>,
    expected: &mut Vec<Row>,
    ids: std::ops::RangeInclusive<i64>,
) {
    let rows: Vec<Row> = ids.map(|id| (id, 0, 0)).collect();
    let values: Vec<_> = rows
        .iter()
        .map(|(id, w, v)| format!("({id}, {w}, {v})"))
        .collect();
    transact(
        ctx,
        table,
        &format!("INSERT INTO t VALUES {}", values.join(", ")),
    )
    .await
    .expect("the transaction commits");
    expected.extend(rows);
}

/// The rows of a transaction are there after a restart, and what is written and
/// deleted afterwards treats them as any other rows.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rows_a_transaction_inserted_are_there_after_restarts() {
    let mut wrong = Vec::new();
    for shape in shapes() {
        let dir = tempfile::tempdir().expect("dir");
        let ctx = SessionContext::new();
        let mut expected = Vec::new();
        let mut check = async |step: &str, ctx: &SessionContext, expected: &[Row]| {
            if let Some(difference) = difference(ctx, expected).await {
                wrong.push(format!("{shape:?} after {step}: {difference}"));
            }
            let counted = count(ctx).await;
            if counted != expected.len() {
                wrong.push(format!("{shape:?} after {step}: count(*) is {counted}"));
            }
        };
        let table = open(&ctx, dir.path(), shape).await.expect("create");
        insert(&ctx, &mut expected, 1..=20).await;
        transact_insert(&ctx, &table, &mut expected, 21..=24).await;
        transact_insert(&ctx, &table, &mut expected, 25..=26).await;
        check("two transactions", &ctx, &expected).await;
        let table = restart(&ctx, dir.path(), shape, table)
            .await
            .expect("restart");
        check("a restart", &ctx, &expected).await;
        insert(&ctx, &mut expected, 27..=30).await;
        sql(&ctx, "DELETE FROM t WHERE id IN (3, 22, 28)").await;
        expected.retain(|(id, _, _)| ![3, 22, 28].contains(id));
        sql(&ctx, "UPDATE t SET v = 7 WHERE id IN (4, 25)").await;
        for (id, _, v) in &mut expected {
            if [4, 25].contains(id) {
                *v = 7;
            }
        }
        transact_insert(&ctx, &table, &mut expected, 31..=32).await;
        check("an append, a delete and an update", &ctx, &expected).await;
        let table = restart(&ctx, dir.path(), shape, table)
            .await
            .expect("second restart");
        check("a second restart", &ctx, &expected).await;
        restart(&ctx, dir.path(), shape, table)
            .await
            .expect("third restart");
        check("a third restart", &ctx, &expected).await;
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// An UPDATE in a transaction replaces rows by their primary key. A table without
/// one refuses it and keeps its rows; the same UPDATE by itself works.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_update_in_a_transaction_needs_a_primary_key() {
    const UPDATE: &str = "UPDATE t SET v = 7 WHERE id <= 5";
    for shape in shapes() {
        let dir = tempfile::tempdir().expect("dir");
        let ctx = SessionContext::new();
        let mut expected = Vec::new();
        let mut table = open(&ctx, dir.path(), shape).await.expect("create");
        insert(&ctx, &mut expected, 1..=20).await;
        let ran = transact(&ctx, &table, UPDATE).await;
        if shape.keyed {
            ran.expect("an UPDATE by primary key");
        } else {
            let refused = ran.expect_err("an UPDATE without a primary key");
            assert!(
                refused.contains("dataset 't' (cayenne)")
                    && refused.contains("Set `acceleration.primary_key`"),
                "{shape:?}: {refused}"
            );
            assert_eq!(
                difference(&ctx, &expected).await,
                None,
                "{shape:?}: refused"
            );
            sql(&ctx, UPDATE).await;
        }
        for (id, _, v) in &mut expected {
            if *id <= 5 {
                *v = 7;
            }
        }
        assert_eq!(difference(&ctx, &expected).await, None, "{shape:?}");
        table = restart(&ctx, dir.path(), shape, table)
            .await
            .expect("restart");
        assert_eq!(
            difference(&ctx, &expected).await,
            None,
            "{shape:?} after a restart"
        );
        drop(table);
    }
}

/// `t`, created or reopened under `dir` on a cluster executor with
/// `runtime.params.cayenne_vnext` on. It stays in the `SQLite` metastore, and its files
/// go through an object store.
async fn open_on_an_executor(
    ctx: &SessionContext,
    dir: &Path,
    keyed: bool,
) -> Arc<dyn TableProvider> {
    let source = source(
        dir,
        Shape {
            partitioned: false,
            keyed,
            storage: Storage::StateLocation,
        },
    );
    let mut acceleration = source.acceleration().expect("acceleration").clone();
    acceleration.params.insert(
        "cayenne_file_path".to_string(),
        dir.join("data").to_string_lossy().into_owned(),
    );
    let executor = CayenneAccelerator::from_runtime_config(&CayenneRuntimeConfig {
        cluster_role: Some(ClusterRole::Executor),
        ..CayenneRuntimeConfig::default()
    });
    open_in(
        process_of(executor).await,
        ctx,
        &source.with_acceleration(acceleration),
        schema(),
    )
    .await
    .expect("open the dataset")
}

/// A dataset created on a cluster executor with `runtime.params.cayenne_vnext` on
/// takes a transaction only if it has a primary key. One without refuses it and keeps
/// its rows; the same INSERT by itself works.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_insert_in_a_transaction_on_a_cluster_executor_needs_a_primary_key() {
    const INSERT: &str = "INSERT INTO t VALUES (21, 0, 0)";
    const REFUSAL: &str = "Failed to run the transaction on dataset 't' (cayenne): with `runtime.params.cayenne_vnext` enabled, this dataset stays in the SQLite metastore, and there a transaction can write to it only if it has a primary key. Set `acceleration.primary_key`, or run the INSERT without a transaction. See: https://spiceai.org/docs/components/data-accelerators/cayenne";
    for keyed in [false, true] {
        let dir = tempfile::tempdir().expect("dir");
        let ctx = SessionContext::new();
        let mut expected = Vec::new();
        let table = open_on_an_executor(&ctx, dir.path(), keyed).await;
        insert(&ctx, &mut expected, 1..=20).await;
        let ran = transact(&ctx, &table, INSERT).await;
        if keyed {
            ran.expect("an INSERT into a dataset with a primary key");
        } else {
            let refused = ran.expect_err("an INSERT without a primary key");
            assert!(refused.ends_with(REFUSAL), "{refused}");
            assert_eq!(difference(&ctx, &expected).await, None, "refused");
            sql(&ctx, INSERT).await;
        }
        expected.push((21, 0, 0));
        assert_eq!(difference(&ctx, &expected).await, None, "keyed: {keyed}");
        drop(table);
        ctx.deregister_table("t").expect("deregister");
        open_on_an_executor(&ctx, dir.path(), keyed).await;
        assert_eq!(
            difference(&ctx, &expected).await,
            None,
            "keyed: {keyed}, after a restart"
        );
    }
}

/// Replace the rows of `t` with `(id, 1, 1)` of `ids`, in data files, as a full
/// refresh does.
async fn replace(
    ctx: &SessionContext,
    table: &Arc<dyn TableProvider>,
    expected: &mut Vec<Row>,
    ids: std::ops::RangeInclusive<i64>,
) {
    *expected = ids.map(|id| (id, 1, 1)).collect();
    let column = |value: fn(&Row) -> i64| -> ArrayRef {
        Arc::new(Int64Array::from_iter_values(expected.iter().map(value)))
    };
    let batch = RecordBatch::try_new(
        schema(),
        vec![
            column(|row| row.0),
            column(|row| row.1),
            column(|row| row.2),
        ],
    )
    .expect("batch");
    let input = MemorySourceConfig::try_new_exec(&[vec![batch]], schema(), None).expect("input");
    let plan = table
        .insert_into(&ctx.state(), input, InsertOp::Overwrite)
        .await
        .expect("plan the refresh");
    collect(plan, ctx.task_ctx()).await.expect("refresh");
}

/// What a change does to the rows an earlier version's transaction wrote.
#[derive(Clone, Copy, Debug)]
enum Since {
    Nothing,
    Delete,
    Update,
    FullRefresh,
}

/// Leave in `dir` what a transaction of version 2.4.5 left for `t`: a folder of its
/// own with the rows it wrote, here every row of the current snapshot, and a
/// sequence recorded for it. Returns the folder.
async fn earlier_transaction(dir: &Path) -> std::path::PathBuf {
    let stored = catalog(dir).get_table("t").await.expect("the stored table");
    let table_id = stored.table_id.as_str();
    let current = Path::new(&stored.path)
        .join(table_id)
        .join(&stored.current_snapshot_id);
    // Newer than the current snapshot, as a transaction's is: the cleanup after a
    // write removes the older ones.
    let recorded = uuid::Uuid::now_v7().to_string();
    let folder = current.with_file_name(&recorded);
    std::fs::create_dir_all(&folder).expect("create the transaction's folder");
    let mut copied = 0;
    for entry in std::fs::read_dir(&current).expect("the current snapshot's folder") {
        let entry = entry.expect("entry");
        if entry.path().extension().is_some_and(|ext| ext == "vortex") {
            std::fs::copy(entry.path(), folder.join(entry.file_name())).expect("copy");
            copied += 1;
        }
    }
    assert_ne!(copied, 0, "fixture: the table has data files");
    catalog(dir)
        .set_snapshot_sequence(table_id, &recorded, 1, None)
        .await
        .expect("record the transaction's snapshot");
    folder
}

/// The rows a transaction of an earlier version left in a folder of their own
/// stay out of the table: nothing tells whether they were deleted, updated or
/// replaced since. The table opens with the folder and after its cleanup.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rows_an_earlier_versions_transaction_lost_do_not_come_back() {
    let shape = WITHOUT_KEY;
    for since in [
        Since::Nothing,
        Since::Delete,
        Since::Update,
        Since::FullRefresh,
    ] {
        let dir = tempfile::tempdir().expect("dir");
        let ctx = SessionContext::new();
        let mut expected = Vec::new();
        let mut table = open(&ctx, dir.path(), shape).await.expect("create");
        replace(&ctx, &table, &mut expected, 1..=20).await;
        let folder = earlier_transaction(dir.path()).await;
        for step in ["the start of this version", "a second start"] {
            table = restart(&ctx, dir.path(), shape, table)
                .await
                .unwrap_or_else(|error| panic!("{since:?}, {step}: {error}"));
            assert_eq!(
                difference(&ctx, &expected).await,
                None,
                "{since:?} after {step}"
            );
            match since {
                Since::Nothing => {}
                Since::Delete => {
                    sql(&ctx, "DELETE FROM t WHERE id <= 5").await;
                    expected.retain(|(id, _, _)| *id > 5);
                }
                Since::Update => {
                    sql(&ctx, "UPDATE t SET v = 7 WHERE id <= 5").await;
                    for (id, _, v) in &mut expected {
                        if *id <= 5 {
                            *v = 7;
                        }
                    }
                }
                Since::FullRefresh => replace(&ctx, &table, &mut expected, 1..=2).await,
            }
            assert_eq!(difference(&ctx, &expected).await, None, "{since:?}: change");
        }
        if folder.exists() {
            std::fs::remove_dir_all(&folder).expect("the cleanup of the folder");
        }
        restart(&ctx, dir.path(), shape, table)
            .await
            .unwrap_or_else(|error| panic!("{since:?} without the folder: {error}"));
        assert_eq!(
            difference(&ctx, &expected).await,
            None,
            "{since:?} without the folder"
        );
    }
}
