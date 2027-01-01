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

//! The rows a keyless table counts after a held UPDATE, whether the UPDATE
//! commits or not.

use super::*;

mod publication;

/// The single `Int64` value `sql` answers over `provider`, registered as
/// `counted`.
async fn count_with(provider: &CayenneTableProvider, sql: &str) -> i64 {
    let ctx = SessionContext::new();
    ctx.register_table("counted", Arc::new(provider.clone_for_write()))
        .expect("register the table");
    let batches = ctx
        .sql(sql)
        .await
        .expect("plan the count")
        .collect()
        .await
        .expect("count");
    batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .expect("an Int64 count")
        .value(0)
}

/// What a keyless table counts once its writes' maintenance has run: `SELECT
/// count(*)`, which an exact row count answers without a scan and which must
/// agree with a count the filter makes scan, and the row count the table
/// reports.
async fn counted_rows(
    provider: &CayenneTableProvider,
) -> (i64, Option<datafusion::common::stats::Precision<usize>>) {
    provider
        .flush_pending_maintenance()
        .await
        .expect("the writes' maintenance runs");
    let reported = TableProvider::statistics(provider).map(|statistics| statistics.num_rows);
    let counted = count_with(provider, "SELECT count(*) AS n FROM counted").await;
    let scanned = count_with(provider, "SELECT count(*) AS n FROM counted WHERE id >= 0").await;
    assert_eq!(
        counted, scanned,
        "count(*) agrees with a count that scans ({reported:?})"
    );
    (counted, reported)
}

/// The row count `reported`, exact or estimated.
fn reported_value(reported: Option<datafusion::common::stats::Precision<usize>>) -> Option<i64> {
    reported
        .and_then(|rows| rows.get_value().copied())
        .map(|rows| i64::try_from(rows).expect("fits"))
}

/// `UPDATE <table> SET v = v + 1 WHERE id < 10` on `provider`, which matches
/// ten rows and keeps every row.
async fn increment_first_ten(
    provider: CayenneTableProvider,
) -> datafusion::error::Result<Vec<RecordBatch>> {
    let ctx = SessionContext::new();
    let plan = provider
        .update(
            &ctx.state(),
            vec![(
                "v".to_string(),
                datafusion::prelude::col("v") + datafusion::prelude::lit(1_i64),
            )],
            vec![datafusion::prelude::col("id").lt(datafusion::prelude::lit(10_i64))],
        )
        .await?;
    collect(plan, ctx.task_ctx()).await
}

/// After an UPDATE that keeps every row, `table` holds `committed` rows:
/// `count(*)` and the reported row count say so now, after a write of one more
/// batch, and after the table is reopened from the store.
async fn assert_counts(table: &Keyless, committed: i64) {
    let (counted, reported) = counted_rows(&table.provider).await;
    assert_eq!(counted, committed, "count(*) is the committed rows");
    assert_eq!(
        reported_value(reported),
        Some(committed),
        "the reported row count is the committed rows ({reported:?})"
    );
    insert_batch(&table.provider, rows(committed, ROWS_PER_WRITE)).await;
    let (counted, reported) = counted_rows(&table.provider).await;
    assert_eq!(
        counted,
        committed + ROWS_PER_WRITE,
        "count(*) after one more write"
    );
    assert_eq!(
        reported_value(reported),
        Some(committed + ROWS_PER_WRITE),
        "the reported row count after one more write ({reported:?})"
    );
    let reopened = table.reopen().await;
    let (counted, reported) = counted_rows(&reopened).await;
    assert_eq!(
        counted,
        committed + ROWS_PER_WRITE,
        "count(*) after a reopen"
    );
    assert_eq!(
        reported_value(reported),
        Some(counted),
        "the reported row count after a reopen agrees with count(*) ({reported:?})"
    );
}

/// After a held UPDATE of `table` that did not commit: the reported row count
/// is the `committed` rows, with no live-row delta left outstanding. It is an
/// estimate because the UPDATE's delete leg marks the count inexact before it
/// deletes, and nothing undoes that mark when the UPDATE does not commit.
async fn assert_uncommitted_update_counted_no_row(table: &Keyless, committed: i64) {
    let (_, reported) = counted_rows(&table.provider).await;
    assert_eq!(
        reported,
        Some(datafusion::common::stats::Precision::Inexact(
            usize::try_from(committed).expect("fits")
        )),
        "the UPDATE that did not commit counted no row"
    );
    assert!(
        !table
            .provider
            .post_write_maintenance
            .has_unapplied_live_rows_delta(),
        "the UPDATE that did not commit left no live-row delta outstanding"
    );
}

/// A held UPDATE of a keyless table cancelled after its legs ran and before its
/// change was handed over committed nothing, so the table counts the rows it
/// was seeded with.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_held_update_cancelled_before_its_hand_over_counts_no_row() {
    use crate::provider::update_exec::BEFORE_HELD_COMMIT;
    let table = Keyless::seeded("held_update_cancel_row_count").await;
    let seeded = SEEDED_WRITES * ROWS_PER_WRITE;
    let (counted, reported) = counted_rows(&table.provider).await;
    assert_eq!(
        (counted, reported),
        (
            seeded,
            Some(datafusion::common::stats::Precision::Exact(
                usize::try_from(seeded).expect("fits")
            ))
        ),
        "precondition: the seed, counted exactly"
    );
    let (reached_tx, reached_rx) = tokio::sync::oneshot::channel::<()>();
    let stall = Box::pin(async move {
        let _ = reached_tx.send(());
        futures::future::pending::<()>().await;
    }) as futures::future::BoxFuture<'static, ()>;
    BEFORE_HELD_COMMIT
        .lock()
        .insert(table.name.to_string(), vec![stall]);
    let update = tokio::spawn(increment_first_ten(table.provider.clone_for_write()));
    tokio::time::timeout(Duration::from_secs(30), reached_rx)
        .await
        .expect("the UPDATE's legs run")
        .expect("the stall signals before it waits");
    update.abort();
    assert!(
        update
            .await
            .expect_err("the UPDATE was cancelled")
            .is_cancelled(),
        "the UPDATE ended by its cancellation"
    );
    BEFORE_HELD_COMMIT.lock().remove(table.name);
    assert_uncommitted_update_counted_no_row(&table, seeded).await;
    assert_counts(&table, seeded).await;
}

/// A held UPDATE of a keyless table that fails after its legs ran (one of its
/// replacement rows is lost, so it wrote back fewer rows than it matched)
/// committed nothing, so the table counts the rows it was seeded with. A
/// compaction cannot refuse such an UPDATE instead: on a table without a
/// primary key it waits for the write lock the UPDATE holds.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_held_update_that_fails_after_its_legs_counts_no_row() {
    use crate::provider::update_exec::{REPLACEMENT_FAULTS, ReplacementFault};
    let table = Keyless::seeded("held_update_failed_row_count").await;
    let seeded = SEEDED_WRITES * ROWS_PER_WRITE;
    REPLACEMENT_FAULTS
        .lock()
        .insert(table.name.to_string(), ReplacementFault::DropLast);
    let update = increment_first_ten(table.provider.clone_for_write()).await;
    REPLACEMENT_FAULTS.lock().remove(table.name);
    let error = update
        .expect_err("the UPDATE that lost a replacement fails")
        .to_string();
    assert!(
        error.contains("the UPDATE matched 10 rows but wrote 9 of them back"),
        "the written check's error: {error}"
    );
    assert_uncommitted_update_counted_no_row(&table, seeded).await;
    assert_counts(&table, seeded).await;
}

/// A held UPDATE of a keyless table that commits counts its replacement rows
/// once, in place of the rows it replaced, so the table still counts the rows
/// it was seeded with. The reported row count is not checked: the delete leg
/// of an UPDATE of a keyless table does not take its rows off the count, so it
/// stays an overestimate until a full rewrite counts the table again.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_held_update_that_commits_counts_its_rows_once() {
    use crate::provider::update_exec::BEFORE_HELD_COMMIT;
    let table = Keyless::seeded("held_update_commit_row_count").await;
    let seeded = SEEDED_WRITES * ROWS_PER_WRITE;
    let sum_first_ten = "SELECT sum(v) AS n FROM counted WHERE id < 10";
    let before = count_with(&table.provider, sum_first_ten).await;
    let held = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let reached = Arc::clone(&held);
    BEFORE_HELD_COMMIT.lock().insert(
        table.name.to_string(),
        vec![Box::pin(async move {
            reached.store(true, std::sync::atomic::Ordering::SeqCst);
        })],
    );
    let update = increment_first_ten(table.provider.clone_for_write()).await;
    BEFORE_HELD_COMMIT.lock().remove(table.name);
    update.expect("the UPDATE commits");
    assert!(
        held.load(std::sync::atomic::Ordering::SeqCst),
        "the UPDATE committed as one held change"
    );
    assert_eq!(
        count_with(&table.provider, sum_first_ten).await,
        before + 10,
        "the UPDATE's ten rows are visible, each incremented once"
    );
    assert_eq!(counted_rows(&table.provider).await.0, seeded, "count(*)");
    insert_batch(&table.provider, rows(seeded, ROWS_PER_WRITE)).await;
    assert_eq!(
        counted_rows(&table.provider).await.0,
        seeded + ROWS_PER_WRITE,
        "count(*) after one more write"
    );
    let reopened = table.reopen().await;
    assert_eq!(
        counted_rows(&reopened).await.0,
        seeded + ROWS_PER_WRITE,
        "count(*) after a reopen"
    );
}
