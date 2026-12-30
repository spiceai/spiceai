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

//! Every scan of one query reads the same state of a table. The query scans the
//! table twice with [`WriteBetween`] in the middle, whose scan writes the table
//! while the query is planned, so the write lands between the two scans. The
//! joins are outer ones, which the optimizer does not reorder.

use std::collections::HashMap;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use app::AppBuilder;
use arrow::array::{AsArray, Int64Array, RecordBatch};
use arrow::datatypes::{DataType, Field, Int64Type, Schema, SchemaRef};
use async_trait::async_trait;
use datafusion::catalog::{Session, TableProvider};
use datafusion::common::TableReference;
use datafusion::datasource::{MemTable, TableType};
use datafusion::error::DataFusionError;
use datafusion::logical_expr::Expr;
use datafusion::physical_plan::ExecutionPlan;
use runtime::Runtime;
use runtime::dataupdate::{DataUpdate, UpdateType};
use spicepod::acceleration::{Acceleration, Mode};
use spicepod::component::access::AccessMode;
use spicepod::component::dataset::Dataset;
use spicepod::component::runtime::{Runtime as RuntimeSettings, RuntimeState};

use crate::{
    configure_test_datafusion, init_tracing,
    utils::{register_test_connectors, run_query, runtime_ready_check},
};

const ROWS: i64 = 100;

fn schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("version", DataType::Int64, false),
    ]))
}

/// `ROWS` rows with ids from `first`, all of `version`.
fn rows(first: i64, version: i64) -> RecordBatch {
    let ids = Int64Array::from_iter_values(first..first + ROWS);
    let versions = Int64Array::from(vec![version; usize::try_from(ROWS).expect("rows")]);
    RecordBatch::try_new(schema(), vec![Arc::new(ids), Arc::new(versions)]).expect("batch")
}

async fn write(rt: &Runtime, update_type: UpdateType, data: RecordBatch) {
    rt.datafusion()
        .write_data(
            &TableReference::bare("events"),
            DataUpdate {
                schema: schema(),
                data: vec![data],
                update_type,
            },
        )
        .await
        .expect("write the table");
}

/// A table of the ids `0..ROWS` whose scan first writes `events`.
#[derive(Debug)]
struct WriteBetween {
    rt: std::sync::Weak<Runtime>,
    update_type: UpdateType,
    data: RecordBatch,
    ids: MemTable,
}

#[async_trait]
impl TableProvider for WriteBetween {
    fn schema(&self) -> SchemaRef {
        self.ids.schema()
    }

    fn table_type(&self) -> TableType {
        TableType::Base
    }

    async fn scan(
        &self,
        state: &dyn Session,
        projection: Option<&Vec<usize>>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> Result<Arc<dyn ExecutionPlan>, DataFusionError> {
        let rt = self.rt.upgrade().expect("the runtime runs the query");
        write(&rt, self.update_type.clone(), self.data.clone()).await;
        self.ids.scan(state, projection, filters, limit).await
    }
}

/// A runtime with the `cayenne_vnext` table `events`, keyed on `id` when
/// `keyed`, which plans the scans of a query one after another.
async fn start(dir: &Path, keyed: bool) -> Arc<Runtime> {
    let mut events = Dataset::new("sink:events", "events");
    events.access = AccessMode::ReadWrite;
    events.acceleration = Some(Acceleration {
        enabled: true,
        engine: Some("cayenne".to_string()),
        mode: Some(Mode::File),
        primary_key: keyed.then(|| "id".to_string()),
        on_conflict: if keyed {
            HashMap::from([(
                "id".to_string(),
                spicepod::acceleration::OnConflictBehavior::Upsert,
            )])
        } else {
            HashMap::new()
        },
        ..Acceleration::default()
    });
    let app = AppBuilder::new("statement_view")
        .with_dataset(events)
        .with_runtime(RuntimeSettings {
            params: HashMap::from([("cayenne_vnext".to_string(), "enabled".to_string())]),
            state: Some(RuntimeState {
                location: format!("file://{}", dir.join("state").display()),
                params: None,
            }),
            ..RuntimeSettings::default()
        });
    configure_test_datafusion();
    let rt = Arc::new(Runtime::builder().with_app(app.build()).build().await);
    tokio::time::timeout(Duration::from_mins(1), Arc::clone(&rt).load_components())
        .await
        .expect("load the components");
    runtime_ready_check(&rt).await;
    rt.datafusion()
        .ctx
        .state_ref()
        .write()
        .config_mut()
        .options_mut()
        .execution
        .planning_concurrency = 1;
    rt
}

/// Write `update_type` with `data` between the two scans of `sql`, and return
/// the one row it answers.
async fn answer(
    rt: &Arc<Runtime>,
    update_type: UpdateType,
    data: RecordBatch,
    sql: &str,
) -> Vec<i64> {
    let ids = MemTable::try_new(schema(), vec![vec![rows(0, 0)]]).expect("ids");
    let between = WriteBetween {
        rt: Arc::downgrade(rt),
        update_type,
        data,
        ids,
    };
    let ctx = &rt.datafusion().ctx;
    ctx.deregister_table("between").expect("deregister");
    ctx.register_table("between", Arc::new(between))
        .expect("register");
    let batches = run_query(rt, sql).await.expect("run the query");
    let batch = batches
        .iter()
        .find(|batch| batch.num_rows() > 0)
        .expect("a row");
    batch
        .columns()
        .iter()
        .map(|column| column.as_primitive::<Int64Type>().value(0))
        .collect()
}

/// How many rows the first and the second scan of `events` returned.
const TWO_SCANS: &str = "SELECT \
    count(*) FILTER (WHERE side = 'first'), count(*) FILTER (WHERE side = 'second') \
    FROM (SELECT 'first' AS side, id FROM events \
    UNION ALL SELECT 'between', id FROM between \
    UNION ALL SELECT 'second', id FROM events)";

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_append_between_two_scans_shows_in_both_or_neither() {
    let _tracing = init_tracing(Some("integration=debug,info"));
    register_test_connectors().await;
    let dir = tempfile::tempdir().expect("temp dir");
    let rt = start(dir.path(), false).await;
    write(&rt, UpdateType::Append, rows(0, 0)).await;
    let counts = answer(&rt, UpdateType::Append, rows(ROWS, 1), TWO_SCANS).await;
    assert_eq!(counts, [ROWS, ROWS]);
    // The next query reads the write.
    let next = run_query(&rt, "SELECT count(*) FROM events")
        .await
        .expect("count");
    assert_eq!(
        next[0].column(0).as_primitive::<Int64Type>().value(0),
        2 * ROWS,
    );
    rt.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_full_refresh_between_two_scans_shows_in_both_or_neither() {
    let _tracing = init_tracing(Some("integration=debug,info"));
    register_test_connectors().await;
    let dir = tempfile::tempdir().expect("temp dir");
    let rt = start(dir.path(), false).await;
    write(&rt, UpdateType::Overwrite, rows(0, 0)).await;
    let counts = answer(
        &rt,
        UpdateType::Overwrite,
        rows(ROWS, 1),
        "SELECT count(m.id), count(b.id) FROM events a \
         LEFT JOIN between m ON a.id = m.id \
         LEFT JOIN events b ON a.id = b.id",
    )
    .await;
    // Every row of the first state joins itself; none joins the second.
    assert_eq!(counts, [ROWS, ROWS]);
    rt.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_upsert_between_the_scans_of_a_self_join_leaves_every_row_equal_to_itself() {
    let _tracing = init_tracing(Some("integration=debug,info"));
    register_test_connectors().await;
    let dir = tempfile::tempdir().expect("temp dir");
    let rt = start(dir.path(), true).await;
    write(&rt, UpdateType::Append, rows(0, 0)).await;
    let counts = answer(
        &rt,
        UpdateType::Append,
        rows(0, 1),
        "SELECT count(m.id), count(b.id), count(*) FILTER (WHERE a.version <> b.version) \
         FROM events a \
         LEFT JOIN between m ON a.id = m.id \
         LEFT JOIN events b ON a.id = b.id",
    )
    .await;
    assert_eq!(counts, [ROWS, ROWS, 0]);
    rt.shutdown().await;
}

/// A table whose scan keeps the views of the statement that plans it, and then
/// fails if it `fails`.
#[derive(Debug)]
struct KeepViews {
    views: std::sync::mpsc::SyncSender<Arc<util::session_state::StatementViews>>,
    fails: bool,
    ids: MemTable,
}

#[async_trait]
impl TableProvider for KeepViews {
    fn schema(&self) -> SchemaRef {
        self.ids.schema()
    }

    fn table_type(&self) -> TableType {
        TableType::Base
    }

    async fn scan(
        &self,
        state: &dyn Session,
        projection: Option<&Vec<usize>>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> Result<Arc<dyn ExecutionPlan>, DataFusionError> {
        let views = state
            .config()
            .get_extension::<util::session_state::StatementViews>()
            .expect("a statement's scans share its views");
        assert!(views.slot::<_, ()>(&Arc::new(())).is_some(), "still open");
        self.views.send(views).expect("the test reads the views");
        if self.fails {
            return Err(DataFusionError::Execution("the scan fails".to_string()));
        }
        self.ids.scan(state, projection, filters, limit).await
    }
}

/// A query has let go of its views once it is planned, also when nobody reads
/// its rows or its planning failed, and so has a prepared one.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_planned_query_holds_no_views() {
    let _tracing = init_tracing(Some("integration=debug,info"));
    register_test_connectors().await;
    let dir = tempfile::tempdir().expect("temp dir");
    let rt = start(dir.path(), false).await;
    let ctx = &rt.datafusion().ctx;
    let (views, kept) = std::sync::mpsc::sync_channel(8);
    for (name, fails) in [("keep_views", false), ("keep_views_and_fail", true)] {
        let table = KeepViews {
            views: views.clone(),
            fails,
            ids: MemTable::try_new(schema(), vec![vec![rows(0, 0)]]).expect("ids"),
        };
        ctx.register_table(name, Arc::new(table)).expect("register");
    }
    // Queries without a session of their own see the statements prepared here.
    ctx.sql("PREPARE ids AS SELECT id FROM keep_views")
        .await
        .expect("prepare");
    for (sql, fails) in [
        ("SELECT id FROM keep_views", false),
        ("EXECUTE ids", false),
        ("SELECT id FROM keep_views_and_fail", true),
    ] {
        let unread = rt.datafusion().query_builder(sql).build().run().await;
        assert_eq!(unread.is_err(), fails, "{sql}");
        let views = kept.try_recv().expect("the query scanned the table");
        assert!(views.slot::<_, ()>(&Arc::new(())).is_none(), "{sql}");
    }
    rt.shutdown().await;
}
