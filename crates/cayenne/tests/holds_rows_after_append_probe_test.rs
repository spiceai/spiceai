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

//! Probe: does a table report rows right after an append returns, and does a
//! keyed table keep one row per key across two back-to-back appends?

use crate::common;

use arrow::array::{AsArray, Int64Array, StringArray};
use arrow::datatypes::{DataType, Field, Int64Type, Schema};
use arrow::record_batch::RecordBatch;
use cayenne::metadata::{CreateTableOptions, VortexConfig};
use cayenne::{CayenneTableProvider, MetadataCatalog};
use datafusion::datasource::{TableProvider, memory::MemorySourceConfig};
use datafusion::physical_plan::collect;
use datafusion::prelude::SessionContext;
use datafusion_expr::dml::InsertOp;
use datafusion_table_providers::util::{
    column_reference::ColumnReference, on_conflict::OnConflict,
};
use std::sync::Arc;

const ROUNDS: usize = 200;
const ROWS: i64 = 1_000;

test_with_backends!(holds_rows_right_after_an_append_impl);

fn schema() -> Arc<Schema> {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("v", DataType::Utf8, false),
    ]))
}

fn batch(value: &str) -> RecordBatch {
    RecordBatch::try_new(
        schema(),
        vec![
            Arc::new(Int64Array::from_iter_values(0..ROWS)),
            Arc::new(StringArray::from(vec![value; usize::try_from(ROWS).expect("rows")])),
        ],
    )
    .expect("batch")
}

async fn append(ctx: &SessionContext, table: &Arc<CayenneTableProvider>, value: &str) {
    let input = MemorySourceConfig::try_new_exec(&[vec![batch(value)]], schema(), None)
        .expect("exec");
    let insert = table
        .insert_into(&ctx.state(), input, InsertOp::Append)
        .await
        .expect("insert plan");
    collect(insert, ctx.task_ctx()).await.expect("insert");
}

async fn holds_rows_right_after_an_append_impl(
    fixture: common::TestFixture,
) -> Result<(), Box<dyn std::error::Error>> {
    let ctx = SessionContext::new();
    let (mut unkeyed_empty, mut keyed_empty, mut keyed_wrong) = (0, 0, Vec::new());
    for round in 0..ROUNDS {
        for keyed in [false, true] {
            let name = format!("{}{round}", if keyed { "k" } else { "u" });
            let keys = vec!["id".to_string()];
            let table = Arc::new(
                CayenneTableProvider::create_table(
                    Arc::clone(&fixture.catalog) as Arc<dyn MetadataCatalog>,
                    CreateTableOptions {
                        table_name: name.clone(),
                        schema: schema(),
                        primary_key: if keyed { keys.clone() } else { vec![] },
                        on_conflict: keyed
                            .then(|| OnConflict::Upsert(ColumnReference::new(keys))),
                        base_path: fixture.data_path.join(&name).to_string_lossy().into_owned(),
                        partition_column: None,
                        vortex_config: VortexConfig {
                            inline_max_rows: 0,
                            inline_max_bytes: 0,
                            inline_max_buffer_bytes: 0,
                            compaction_background_interval_ms: 3_600_000,
                            ..VortexConfig::default()
                        },
                    },
                    ctx.runtime_env(),
                )
                .await?,
            );
            append(&ctx, &table, "a").await;
            let holds = table.holds_rows().await?;
            if !holds {
                if keyed {
                    keyed_empty += 1;
                } else {
                    unkeyed_empty += 1;
                }
            }
            if keyed {
                append(&ctx, &table, "b").await;
                ctx.register_table(name.as_str(), Arc::clone(&table) as Arc<dyn TableProvider>)?;
                let rows = ctx
                    .sql(&format!(
                        "SELECT count(*) AS n, count(DISTINCT id) AS ids, \
                         sum(CASE WHEN v = 'b' THEN 1 ELSE 0 END) AS b FROM {name}"
                    ))
                    .await?
                    .collect()
                    .await?;
                let row = &rows[0];
                let got = (
                    row.column(0).as_primitive::<Int64Type>().value(0),
                    row.column(1).as_primitive::<Int64Type>().value(0),
                    row.column(2).as_primitive::<Int64Type>().value(0),
                );
                if got != (ROWS, ROWS, ROWS) {
                    keyed_wrong.push((round, got));
                }
                ctx.deregister_table(name.as_str())?;
            }
        }
    }
    eprintln!(
        "probe: rounds={ROUNDS} unkeyed holds_rows=false after an append: {unkeyed_empty}; keyed holds_rows=false: {keyed_empty}; keyed tables not (rows, ids, 'b' rows) = ({ROWS}, {ROWS}, {ROWS}) after two appends: {keyed_wrong:?}"
    );
    assert_eq!(unkeyed_empty, 0, "an unkeyed table reported no rows right after an append");
    assert_eq!(keyed_empty, 0, "a keyed table reported no rows right after an append");
    assert!(keyed_wrong.is_empty(), "keyed tables lost the upsert: {keyed_wrong:?}");
    Ok(())
}
