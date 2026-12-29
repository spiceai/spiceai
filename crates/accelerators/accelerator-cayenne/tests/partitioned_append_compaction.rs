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

//! The data files that appends add to a partitioned acceleration without a
//! primary key are merged while the appends go on, and deleted rows stay deleted.

use std::time::Duration;

use arrow::{array::AsArray, datatypes::Int64Type, util::pretty::pretty_format_batches};
use datafusion::{execution::context::SessionContext, prelude::SessionConfig};

use crate::partitioned_keyed_writes::{Row, rows, sql, try_partitioned_table};

const PARTITIONS: i64 = 2;
const TRIGGER_FILES: usize = 4;

/// The data files a scan of each partition of `t` reads.
async fn files_scanned(ctx: &SessionContext) -> Vec<usize> {
    let plan = ctx
        .sql("EXPLAIN FORMAT INDENT SELECT id, w, v FROM t")
        .await
        .expect("plan")
        .collect()
        .await
        .expect("explain");
    let plan = pretty_format_batches(&plan).expect("format").to_string();
    plan.split("files_scanned=")
        .skip(1)
        .map(|rest| {
            rest.chars()
                .take_while(char::is_ascii_digit)
                .collect::<String>()
                .parse()
                .expect("a file count")
        })
        .collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn appends_to_a_partitioned_table_without_a_primary_key_have_their_files_merged() {
    const APPENDS: i64 = 40;
    let trigger = TRIGGER_FILES.to_string();
    let params = [
        ("cayenne_compaction_trigger_files", trigger.as_str()),
        // Only the passes that writes ask for run.
        ("cayenne_compaction_background_interval_ms", "0"),
        ("cayenne_inline_max_rows", "0"),
    ];
    let dir = tempfile::tempdir().expect("dir");
    // The runtime's session plans aggregates with this check off.
    let mut config = SessionConfig::new();
    config
        .options_mut()
        .execution
        .skip_physical_aggregate_schema_check = true;
    let ctx = SessionContext::new_with_config(config);
    let table = try_partitioned_table(&ctx, dir.path(), false, &params)
        .await
        .expect("partitioned table");
    ctx.register_table("t", table).expect("register");

    let mut expected: Vec<Row> = Vec::new();
    for append in 0..APPENDS {
        let added: Vec<Row> = (0..PARTITIONS)
            .map(|w| (append * PARTITIONS + w, w, append))
            .collect();
        let values: Vec<String> = added.iter().map(|row| format!("{row:?}")).collect();
        sql(&ctx, &format!("INSERT INTO t VALUES {}", values.join(", "))).await;
        expected.extend(added);
        // Rows of files that a merge has written and of files it has yet to read.
        if append == APPENDS / 2 {
            sql(&ctx, "DELETE FROM t WHERE id % 5 = 0").await;
            expected.retain(|(id, _, _)| id % 5 != 0);
        }
    }

    // The last append's request runs a pass after it, so fewer files than the
    // trigger are left beside those the passes wrote.
    let mut files = files_scanned(&ctx).await;
    for _ in 0..100 {
        if files.iter().all(|files| *files < 2 * TRIGGER_FILES) {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
        files = files_scanned(&ctx).await;
    }
    assert_eq!(files.len(), usize::try_from(PARTITIONS).expect("count"));
    assert!(
        files.iter().all(|files| *files < 2 * TRIGGER_FILES),
        "{APPENDS} appends left {files:?} data files in the partitions"
    );
    assert_eq!(rows(&ctx).await, expected);
    let count = ctx
        .sql("SELECT count(*) FROM t")
        .await
        .expect("plan")
        .collect()
        .await
        .expect("count");
    assert_eq!(
        count[0].column(0).as_primitive::<Int64Type>().value(0),
        i64::try_from(expected.len()).expect("count")
    );
}
