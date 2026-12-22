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

//! A scan of a table without a primary key that captured no position deletes
//! may plan `COUNT(*)` from its files' exact row counts. A delete can commit
//! while the scan collects those counts, and another scan can then collect a
//! file's count under the delete before the first scan reaches that file. The
//! first scan reads the rows it captured, so it must count them, not the rows
//! the delete left.
//!
//! Whether the new scan collects on its own, after a statistics clear such as a
//! schema change makes, or joins the collection the old scan is held in, each
//! scan counts its own rows.

use super::*;
use arrow::array::Int64Array;

fn schema() -> SchemaRef {
    Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]))
}

fn ids_batch(ids: std::ops::Range<i64>) -> RecordBatch {
    RecordBatch::try_new(schema(), vec![Arc::new(Int64Array::from_iter_values(ids))])
        .expect("ids batch")
}

/// `SELECT COUNT(*)` of the table registered as `t` in `ctx`.
async fn count_rows(ctx: &SessionContext) -> i64 {
    let batches = ctx
        .sql("SELECT COUNT(*) FROM t")
        .await
        .expect("count planned")
        .collect()
        .await
        .expect("count ran");
    batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .expect("COUNT(*) is Int64")
        .value(0)
}

/// A session over `provider` registered as `t`, collecting file statistics
/// `concurrency` at a time.
fn session(
    provider: &Arc<CayenneTableProvider>,
    runtime: &SessionContext,
    concurrency: usize,
) -> SessionContext {
    let config =
        SessionConfig::new().set_usize("datafusion.execution.meta_fetch_concurrency", concurrency);
    let ctx = SessionContext::new_with_config_rt(config, runtime.runtime_env());
    ctx.register_table("t", Arc::clone(provider) as Arc<dyn TableProvider>)
        .expect("register t");
    ctx
}

/// Runs the old scan until it is held publishing its first file's statistics,
/// deletes a row in each file, and runs the new scan, clearing the statistics
/// first when `clear`. Returns the old and new scans' counts.
async fn counts_across_a_delete(name: &str, clear: bool) -> (i64, i64) {
    let runtime = SessionContext::new();
    let (provider, _dir) = create_cayenne_table_with_config(
        name,
        schema(),
        VortexConfig {
            inline_max_rows: 0,
            inline_max_bytes: 0,
            compaction_background_interval_ms: 0,
            compaction_trigger_files: usize::MAX,
            ..VortexConfig::default()
        },
        vec![],
        runtime.runtime_env(),
    )
    .await;
    let provider = Arc::new(provider);
    insert_batch(&provider, ids_batch(0..10)).await;
    insert_batch(&provider, ids_batch(10..20)).await;
    provider.clear_scan_file_statistics_cache();

    // The old scan collects one file's statistics at a time and is held while
    // it publishes the first.
    let (entered_tx, entered_rx) = tokio::sync::oneshot::channel();
    let (release_tx, release_rx) = tokio::sync::oneshot::channel::<()>();
    *provider.test_file_statistics_publish_hook.lock() = Some(Box::new(move || {
        Box::pin(async move {
            let _ = entered_tx.send(());
            let _ = release_rx.await;
        })
    }));
    let old = session(&provider, &runtime, 1);
    let old_scan = tokio::spawn(async move { count_rows(&old).await });
    tokio::time::timeout(Duration::from_secs(30), entered_rx)
        .await
        .expect("the old scan collects its first file's statistics")
        .expect("hook signal");

    // A delete of a row in each file commits, and a new scan collects the
    // files' statistics under it.
    let delete = provider
        .delete_from(
            &runtime.state(),
            vec![col("id").eq(lit_i64(5)).or(col("id").eq(lit_i64(15)))],
        )
        .await
        .expect("delete plan");
    collect(delete, runtime.task_ctx())
        .await
        .expect("execute the delete");
    let new = session(&provider, &runtime, 8);
    let new_count = if clear {
        provider.clear_scan_file_statistics_cache();
        let count = tokio::time::timeout(Duration::from_secs(30), count_rows(&new))
            .await
            .expect("the new scan does not wait for the old one");
        let _ = release_tx.send(());
        count
    } else {
        let joined = provider.scan_file_statistics_counters().joined_in_flight;
        let new_scan = tokio::spawn(async move { count_rows(&new).await });
        tokio::time::timeout(Duration::from_secs(30), async {
            while provider.scan_file_statistics_counters().joined_in_flight == joined {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("the new scan joins the old scan's collection");
        let _ = release_tx.send(());
        tokio::time::timeout(Duration::from_secs(30), new_scan)
            .await
            .expect("the new scan finishes")
            .expect("the new scan does not panic")
    };
    let old_count = tokio::time::timeout(Duration::from_secs(30), old_scan)
        .await
        .expect("the old scan finishes")
        .expect("the old scan does not panic");
    (old_count, new_count)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_scan_counts_the_rows_it_captured_when_a_delete_overtakes_its_file_statistics() {
    assert_eq!(
        counts_across_a_delete("statistics_overtaken_by_delete", true).await,
        (20, 18),
        "the old scan counts the rows it captured, the new one the rows the delete left"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn scans_sharing_a_collection_across_a_delete_each_count_their_own_rows() {
    assert_eq!(
        counts_across_a_delete("statistics_shared_across_delete", false).await,
        (20, 18),
        "the old scan counts the rows it captured, the new one the rows the delete left"
    );
}
