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

//! A held UPDATE of an object-native table commits as one change: beside
//! compaction, readers and cancellation it applies whole or not at all.

use super::*;

mod publication;

/// Run `UPDATE <placed> SET v = -1 WHERE id < 10` on `placed`'s provider.
async fn update_first_ten(placed: &Placed) -> datafusion::error::Result<Vec<RecordBatch>> {
    let ctx = SessionContext::new();
    let plan = placed
        .provider
        .update(
            &ctx.state(),
            vec![("v".to_string(), datafusion::prelude::lit(-1_i64))],
            vec![datafusion::prelude::col("id").lt(datafusion::prelude::lit(10_i64))],
        )
        .await?;
    collect(plan, ctx.task_ctx()).await
}

/// An UPDATE that writes back fewer rows than it matched fails, and since its
/// change is held until then, the table keeps every row as it was and serves
/// without a reload. The replacements are forced through the table's own
/// writer, whose keep-first key check drops each one: the key is still stored
/// until the delete leg commits.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_held_update_that_writes_back_fewer_rows_than_it_matched_changes_nothing() {
    use crate::provider::update_exec::{REPLACEMENT_FAULTS, ReplacementFault};
    let placed = Placed::seeded("held_update_written_check").await;
    let seeded = rows_in(0..SEEDED_WRITES * ROWS_PER_WRITE);
    assert_eq!(
        sorted_rows(&placed.provider).await,
        seeded,
        "precondition: the seed"
    );
    REPLACEMENT_FAULTS
        .lock()
        .insert(placed.name.to_string(), ReplacementFault::OwnWriter);
    let update = update_first_ten(&placed).await;
    REPLACEMENT_FAULTS.lock().remove(placed.name);
    let error = update
        .expect_err("the UPDATE that lost its replacements fails")
        .to_string();
    assert!(
        error.contains("Failed to update dataset 'held_update_written_check': the UPDATE matched 10 rows but wrote 0 of them back."),
        "the written check's error: {error}"
    );
    placed
        .provider
        .ensure_publication_outcome_known()
        .expect("the failed UPDATE committed nothing, so the table serves without a reload");
    assert_eq!(
        sorted_rows(&placed.provider).await,
        seeded,
        "the failed UPDATE changed no row"
    );
    assert_eq!(
        sorted_rows(&placed.reopen().await).await,
        seeded,
        "nothing of it is in the store"
    );
}

/// An UPDATE that commits its rows as it writes them (the insert leg alone, on
/// an upsert table) has no written check: its insert has committed by then, so
/// an error would invite a retry. One replacement row is left out, and the
/// UPDATE reports the rows it matched.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_update_outside_a_held_change_has_no_written_check() {
    use crate::provider::update_exec::{REPLACEMENT_FAULTS, ReplacementFault};
    let placed = Placed::seeded_with(
        "unheld_update_written_check",
        Shape {
            upsert: true,
            ..Shape::default()
        },
    )
    .await;
    REPLACEMENT_FAULTS
        .lock()
        .insert(placed.name.to_string(), ReplacementFault::DropLast);
    let update = update_first_ten(&placed).await;
    REPLACEMENT_FAULTS.lock().remove(placed.name);
    let counts = update.expect("the UPDATE has no written check");
    let reported: Vec<u64> = counts
        .iter()
        .flat_map(|batch| {
            batch
                .column(0)
                .as_any()
                .downcast_ref::<arrow::array::UInt64Array>()
                .expect("a UInt64 count")
                .values()
                .to_vec()
        })
        .collect();
    assert_eq!(reported, vec![10], "the UPDATE reports the rows it matched");
    // Nine of ids 0 through 9 take the new value; the one whose replacement
    // was left out keeps its row, since the upsert never superseded it. Every
    // other row is as seeded.
    let rows = sorted_rows(&placed.provider).await;
    let ids: Vec<i64> = rows.iter().map(|(id, _)| *id).collect();
    assert_eq!(
        ids,
        (0..SEEDED_WRITES * ROWS_PER_WRITE).collect::<Vec<_>>(),
        "every id once"
    );
    let kept: Vec<(i64, i64)> = rows[..10]
        .iter()
        .copied()
        .filter(|(_, v)| *v != -1)
        .collect();
    assert!(
        matches!(kept.as_slice(), [(id, v)] if *v == id * 10),
        "exactly one matched row keeps its seeded value: {kept:?}"
    );
    assert_eq!(
        rows[10..],
        rows_in(10..SEEDED_WRITES * ROWS_PER_WRITE),
        "the unmatched rows"
    );
}

/// Work for an attempt of a held UPDATE of `placed` ([`BEFORE_HELD_COMMIT`]):
/// a subset rewrite of the first two files of the current snapshot, run as
/// its own task, as the background compaction of a key-delete table runs
/// beside a writer. It commits, so the attempt's held change is refused.
fn rewrite_two_files_beside(placed: &Placed) -> futures::future::BoxFuture<'static, ()> {
    let table = placed.provider.clone_for_write();
    Box::pin(async move {
        let rewrite = tokio::spawn(async move {
            let source = table.get_current_snapshot_id();
            let generation = table.current_dir_generation.load(Ordering::Relaxed);
            let credits = table
                .new_files_since_last_compaction
                .load(Ordering::Acquire);
            let files = table
                .list_snapshot_files_with_sizes(&source)
                .await
                .expect("list the current files");
            let candidate = CompactionCandidate {
                tier: crate::provider::compaction::Tier::Small,
                paths: files
                    .iter()
                    .take(2)
                    .map(|(path, _)| path.as_str())
                    .collect(),
                total_bytes: files.iter().take(2).map(|(_, size)| *size).sum(),
            };
            table
                .rewrite_current_snapshot_small_file_subset(
                    &candidate, &files, &source, generation, credits,
                )
                .await
        });
        let committed = tokio::time::timeout(Duration::from_secs(60), rewrite)
            .await
            .expect("the rewrite does not wait for the UPDATE")
            .expect("the rewrite task")
            .expect("the rewrite");
        assert!(committed, "the rewrite beside the UPDATE commits");
    })
}

/// Work for an attempt of a held UPDATE that only records that the attempt ran.
fn note_attempt(ran: &Arc<AtomicBool>) -> futures::future::BoxFuture<'static, ()> {
    let ran = Arc::clone(ran);
    Box::pin(async move { ran.store(true, Ordering::SeqCst) })
}

/// The counts an UPDATE returned.
fn reported_counts(batches: &[RecordBatch]) -> Vec<u64> {
    batches
        .iter()
        .flat_map(|batch| {
            batch
                .column(0)
                .as_any()
                .downcast_ref::<arrow::array::UInt64Array>()
                .expect("a UInt64 count")
                .values()
                .to_vec()
        })
        .collect()
}

/// Run `UPDATE <placed> SET v = v + 1 WHERE id < 10` on `placed`'s provider:
/// applied twice, it leaves `v + 2`.
async fn increment_first_ten(placed: &Placed) -> datafusion::error::Result<Vec<RecordBatch>> {
    let ctx = SessionContext::new();
    let plan = placed
        .provider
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

/// A held UPDATE whose first attempt is refused because a compaction committed
/// while its legs ran runs again on the table the compaction left, and
/// applies once: ids 0 through 9 gain exactly 1, every other row is as
/// seeded, now and after the table is reopened from the store.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_held_update_refused_once_applies_on_its_second_attempt() {
    use crate::provider::update_exec::BEFORE_HELD_COMMIT;
    let placed = Placed::seeded("held_update_retried").await;
    let second_attempt = Arc::new(AtomicBool::new(false));
    BEFORE_HELD_COMMIT.lock().insert(
        placed.name.to_string(),
        vec![
            rewrite_two_files_beside(&placed),
            note_attempt(&second_attempt),
        ],
    );
    let update = increment_first_ten(&placed).await;
    let left = BEFORE_HELD_COMMIT.lock().remove(placed.name);
    let counts = update.expect("the UPDATE applies on its second attempt");
    assert!(
        second_attempt.load(Ordering::SeqCst) && left.is_some_and(|left| left.is_empty()),
        "the first attempt was refused and a second one ran"
    );
    assert_eq!(reported_counts(&counts), vec![10], "the rows it matched");
    let mut expected: Vec<(i64, i64)> = (0..10).map(|id| (id, id * 10 + 1)).collect();
    expected.extend(rows_in(10..SEEDED_WRITES * ROWS_PER_WRITE));
    expected.sort_unstable();
    assert_eq!(
        sorted_rows(&placed.provider).await,
        expected,
        "the UPDATE applied once"
    );
    assert_eq!(
        sorted_rows(&placed.reopen().await).await,
        expected,
        "and so it is in the store"
    );
}

/// A held UPDATE whose publishing task panics after its change committed
/// reports that the UPDATE committed and must not run again, rather than a
/// bare task error a client would retry
/// ([`publish_failed_after_commit_says_it_committed`]).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_held_update_whose_publish_fails_after_its_commit_says_it_committed() {
    use crate::provider::update_exec::PANIC_AFTER_HELD_PUBLISH;
    publish_failed_after_commit_says_it_committed(
        "held_update_publish_failed",
        &PANIC_AFTER_HELD_PUBLISH,
        tokio::task::JoinError::is_panic,
    )
    .await;
}

/// As [`a_held_update_whose_publish_fails_after_its_commit_says_it_committed`],
/// for a publishing task dropped before it first ran, as a runtime shutting
/// down drops it.
#[tokio::test(flavor = "current_thread")]
async fn a_held_update_whose_publish_is_dropped_unrun_says_it_committed() {
    use crate::provider::update_exec::ABORT_HELD_PUBLISH_UNRUN;
    publish_failed_after_commit_says_it_committed(
        "held_update_publish_unrun",
        &ABORT_HELD_PUBLISH_UNRUN,
        tokio::task::JoinError::is_cancelled,
    )
    .await;
}

/// Run `UPDATE ... SET v = v + 1 WHERE id < 10` on a seeded table `name`
/// whose publishing task the fault in `faults` ends after the change
/// committed, its failure matching `failure`. The UPDATE reports that it
/// committed. The table refuses work from before its fences release until it
/// is reloaded, so no scan reads its view in between and running the
/// statement again applies nothing, and the reloaded table holds the UPDATE
/// applied once.
async fn publish_failed_after_commit_says_it_committed(
    name: &'static str,
    faults: &parking_lot::Mutex<std::collections::HashSet<String>>,
    failure: fn(&tokio::task::JoinError) -> bool,
) {
    use crate::provider::update_exec::ON_HELD_FENCES_RELEASE;
    let placed = Placed::seeded(name).await;
    faults.lock().insert(placed.name.to_string());
    let marked_at_release = Arc::new(parking_lot::Mutex::new(None));
    let outcome_unknown = Arc::clone(placed.provider.publication_outcome_flag());
    let seen = Arc::clone(&marked_at_release);
    ON_HELD_FENCES_RELEASE.lock().insert(
        placed.name.to_string(),
        Box::new(move || *seen.lock() = Some(outcome_unknown.load(Ordering::Acquire))),
    );
    let error = increment_first_ten(&placed)
        .await
        .expect_err("the UPDATE reports its failed publish");
    assert!(
        !faults.lock().contains(placed.name),
        "precondition: the fault ended the publishing task"
    );
    assert_eq!(
        *marked_at_release.lock(),
        Some(true),
        "the table refuses work before the fences let a scan list the snapshot"
    );
    let DataFusionError::External(source) = &error else {
        panic!("a Cayenne error: {error:?}");
    };
    let Some(crate::provider::Error::UpdateCommittedUnpublished { table, source }) =
        source.downcast_ref::<crate::provider::Error>()
    else {
        panic!("the committed-UPDATE error: {error:?}");
    };
    assert_eq!(table, placed.name, "the dataset it names");
    assert!(failure(source), "the publishing task's failure: {source}");
    assert_eq!(
        error.to_string(),
        format!(
            "External error: Failed to show the committed UPDATE of dataset '{name}' to queries: {source}. The UPDATE committed, so do not run it again. The dataset reloads before it serves queries again. Report this at https://github.com/spiceai/spiceai/issues"
        ),
        "the error text"
    );
    let retry = increment_first_ten(&placed)
        .await
        .expect_err("the table refuses the statement run again until it reloads")
        .to_string();
    assert!(
        retry.contains(&format!(
            "Table '{name}' may be in an inconsistent state: an earlier write could not confirm whether it committed"
        )),
        "the refusal: {retry}"
    );
    let mut expected: Vec<(i64, i64)> = (0..10).map(|id| (id, id * 10 + 1)).collect();
    expected.extend(rows_in(10..SEEDED_WRITES * ROWS_PER_WRITE));
    expected.sort_unstable();
    assert_eq!(
        sorted_rows(&placed.reopen().await).await,
        expected,
        "the reloaded table holds the UPDATE applied once"
    );
}

/// A held UPDATE refused on each of its three attempts reports the write
/// conflict and changes nothing: no fourth attempt runs, and the table keeps
/// every row as it was, serving without a reload and after a reopen.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_held_update_refused_three_times_reports_a_write_conflict() {
    use crate::provider::update_exec::BEFORE_HELD_COMMIT;
    let placed = Placed::seeded("held_update_exhausted").await;
    // Three rewrites of two files each need five files.
    for k in SEEDED_WRITES..SEEDED_WRITES + 2 {
        insert_batch(&placed.provider, rows(k * ROWS_PER_WRITE, ROWS_PER_WRITE)).await;
    }
    let seeded = rows_in(0..(SEEDED_WRITES + 2) * ROWS_PER_WRITE);
    assert_eq!(
        sorted_rows(&placed.provider).await,
        seeded,
        "precondition: the seed"
    );
    let protected_before = protected_snapshot_ids(&placed.provider);
    let fourth_attempt = Arc::new(AtomicBool::new(false));
    BEFORE_HELD_COMMIT.lock().insert(
        placed.name.to_string(),
        vec![
            rewrite_two_files_beside(&placed),
            rewrite_two_files_beside(&placed),
            rewrite_two_files_beside(&placed),
            note_attempt(&fourth_attempt),
        ],
    );
    let update = update_first_ten(&placed).await;
    let left = BEFORE_HELD_COMMIT.lock().remove(placed.name);
    let error = update
        .expect_err("the UPDATE refused three times fails")
        .to_string();
    assert!(
        error.contains(
            "Transaction write conflict on table 'held_update_exhausted': the table changed since the transaction started; retry"
        ),
        "the write conflict: {error}"
    );
    assert!(
        !fourth_attempt.load(Ordering::SeqCst) && left.is_some_and(|left| left.len() == 1),
        "three attempts ran, and no fourth"
    );
    placed
        .provider
        .ensure_publication_outcome_known()
        .expect("the refused attempts committed nothing, so the table serves without a reload");
    assert_eq!(
        protected_snapshot_ids(&placed.provider),
        protected_before,
        "no refused attempt left a snapshot served"
    );
    assert_eq!(
        sorted_rows(&placed.provider).await,
        seeded,
        "the UPDATE changed no row"
    );
    assert_eq!(
        sorted_rows(&placed.reopen().await).await,
        seeded,
        "nothing of it is in the store"
    );
}

/// What each reader beside a held UPDATE saw, one entry per attempt: `None`
/// when it waited on the UPDATE instead of answering.
type ReadsBeside = Arc<parking_lot::Mutex<Vec<Option<Vec<(i64, i64)>>>>>;

/// Work for an attempt of a held UPDATE of `placed`: a reader in its own task
/// scans the table while the attempt's legs are done and its held change is
/// not yet handed over, and records what it saw.
fn read_beside(placed: &Placed, seen: &ReadsBeside) -> futures::future::BoxFuture<'static, ()> {
    let table = placed.provider.clone_for_write();
    let seen = Arc::clone(seen);
    Box::pin(async move {
        // `None`: the reader waited on the UPDATE instead of answering.
        let rows = tokio::time::timeout(
            Duration::from_secs(20),
            tokio::spawn(async move { sorted_rows(&table).await }),
        )
        .await
        .ok()
        .map(|joined| joined.expect("the reader task"));
        seen.lock().push(rows);
    })
}

/// A reader beside a held UPDATE of a keyed keep-first table whose rows are in
/// files sees the table as it was before the UPDATE while the UPDATE's legs
/// are done and its held change is not yet committed, on a refused attempt
/// and on the attempt that applies, and the table after it once it returns.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_reader_beside_a_held_update_sees_the_table_before_it_until_it_commits() {
    use crate::provider::update_exec::BEFORE_HELD_COMMIT;
    let placed = Placed::seeded("held_update_read_beside").await;
    let seen = Arc::new(parking_lot::Mutex::new(Vec::new()));
    let reader_then_rewrite = {
        let read = read_beside(&placed, &seen);
        let rewrite = rewrite_two_files_beside(&placed);
        Box::pin(async move {
            read.await;
            rewrite.await;
        }) as futures::future::BoxFuture<'static, ()>
    };
    BEFORE_HELD_COMMIT.lock().insert(
        placed.name.to_string(),
        vec![reader_then_rewrite, read_beside(&placed, &seen)],
    );
    let update = increment_first_ten(&placed).await;
    let left = BEFORE_HELD_COMMIT.lock().remove(placed.name);
    let counts = update.expect("the UPDATE applies on its second attempt");
    // What the readers saw first: a leg visible before the held commit shows
    // here, whatever it does to the UPDATE's own result.
    let before = rows_in(0..SEEDED_WRITES * ROWS_PER_WRITE);
    let seen = seen.lock().clone();
    assert_eq!(seen.len(), 2, "a reader ran beside each attempt");
    for (attempt, rows) in seen.iter().enumerate() {
        let rows = rows
            .as_ref()
            .unwrap_or_else(|| panic!("attempt {}: the reader answered", attempt + 1));
        assert_eq!(
            rows.len(),
            before.len(),
            "attempt {}: the reader saw {} rows, not {}",
            attempt + 1,
            rows.len(),
            before.len()
        );
        assert_eq!(
            rows,
            &before,
            "attempt {}: the table before the UPDATE",
            attempt + 1
        );
    }
    assert!(
        left.is_some_and(|left| left.is_empty()),
        "the first attempt was refused and a second one ran"
    );
    assert_eq!(reported_counts(&counts), vec![10], "the rows it matched");
    let mut after: Vec<(i64, i64)> = (0..10).map(|id| (id, id * 10 + 1)).collect();
    after.extend(rows_in(10..SEEDED_WRITES * ROWS_PER_WRITE));
    after.sort_unstable();
    assert_eq!(
        sorted_rows(&placed.provider).await,
        after,
        "the table after it"
    );
}

/// The protected snapshots a scan of `table` is served, by id.
fn protected_snapshot_ids(table: &CayenneTableProvider) -> Vec<String> {
    let mut ids: Vec<String> = table.protected_snapshots.load().keys().cloned().collect();
    ids.sort_unstable();
    ids
}

/// Work for an attempt of a held UPDATE of `placed` that records the protected
/// snapshots a scan is served once the attempt's legs are done.
fn note_protected(
    placed: &Placed,
    seen: &Arc<parking_lot::Mutex<Vec<Vec<String>>>>,
) -> futures::future::BoxFuture<'static, ()> {
    let table = placed.provider.clone_for_write();
    let seen = Arc::clone(seen);
    Box::pin(async move { seen.lock().push(protected_snapshot_ids(&table)) })
}

/// A held UPDATE whose rows go to a snapshot of their own publishes none of it
/// before its held change commits: once its legs are done, a scan is served the
/// protected snapshots it was served before the UPDATE, on the attempt a
/// compaction refuses and on the attempt that applies, and the refused
/// attempt's snapshot is never served.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_held_update_refused_once_publishes_no_snapshot_before_its_commit() {
    use crate::provider::update_exec::BEFORE_HELD_COMMIT;
    let placed = Placed::seeded("held_update_unpublished_snapshot").await;
    let before = protected_snapshot_ids(&placed.provider);
    let seen = Arc::new(parking_lot::Mutex::new(Vec::new()));
    let noted_then_rewrite = {
        let note = note_protected(&placed, &seen);
        let rewrite = rewrite_two_files_beside(&placed);
        Box::pin(async move {
            note.await;
            rewrite.await;
        }) as futures::future::BoxFuture<'static, ()>
    };
    BEFORE_HELD_COMMIT.lock().insert(
        placed.name.to_string(),
        vec![noted_then_rewrite, note_protected(&placed, &seen)],
    );
    let update = increment_first_ten(&placed).await;
    let left = BEFORE_HELD_COMMIT.lock().remove(placed.name);
    update.expect("the UPDATE applies on its second attempt");
    assert!(
        left.is_some_and(|left| left.is_empty()),
        "the first attempt was refused and a second one ran"
    );
    assert_eq!(
        *seen.lock(),
        vec![before.clone(), before.clone()],
        "each attempt's legs are done and no snapshot of theirs is served"
    );
    let after = protected_snapshot_ids(&placed.provider);
    let added: Vec<&String> = after.iter().filter(|id| !before.contains(id)).collect();
    assert_eq!(
        added.len(),
        1,
        "the applied attempt's snapshot, and only it, is served after it: {added:?}"
    );
    let mut expected: Vec<(i64, i64)> = (0..10).map(|id| (id, id * 10 + 1)).collect();
    expected.extend(rows_in(10..SEEDED_WRITES * ROWS_PER_WRITE));
    expected.sort_unstable();
    assert_eq!(
        sorted_rows(&placed.provider).await,
        expected,
        "the UPDATE applied once"
    );
}

/// A held UPDATE whose rows go to a snapshot of their own, cancelled after its
/// legs ran and before its held change is handed over, leaves no snapshot of
/// its legs served: the table serves the protected snapshots and rows it had
/// before the UPDATE without a reload and in the store, and the next UPDATE
/// applies once.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_held_update_cancelled_before_its_hand_over_publishes_no_snapshot() {
    use crate::provider::update_exec::BEFORE_HELD_COMMIT;
    let placed = Placed::seeded("held_update_cancel_unpublished").await;
    let seeded = rows_in(0..SEEDED_WRITES * ROWS_PER_WRITE);
    let before = protected_snapshot_ids(&placed.provider);
    let seen = Arc::new(parking_lot::Mutex::new(Vec::new()));
    let (reached_tx, reached_rx) = tokio::sync::oneshot::channel::<()>();
    let stall = {
        let note = note_protected(&placed, &seen);
        Box::pin(async move {
            note.await;
            let _ = reached_tx.send(());
            futures::future::pending::<()>().await;
        }) as futures::future::BoxFuture<'static, ()>
    };
    BEFORE_HELD_COMMIT
        .lock()
        .insert(placed.name.to_string(), vec![stall]);
    let update = tokio::spawn({
        let table = placed.provider.clone_for_write();
        async move {
            let ctx = SessionContext::new();
            let plan = table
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
    });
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
    BEFORE_HELD_COMMIT.lock().remove(placed.name);
    assert_eq!(
        *seen.lock(),
        vec![before.clone()],
        "the legs were done and no snapshot of theirs was served"
    );
    assert_eq!(
        protected_snapshot_ids(&placed.provider),
        before,
        "the cancelled UPDATE left no snapshot served"
    );
    placed
        .provider
        .ensure_publication_outcome_known()
        .expect("the cancelled UPDATE handed nothing over, so the table serves without a reload");
    assert_eq!(
        sorted_rows(&placed.provider).await,
        seeded,
        "the cancelled UPDATE changed no row"
    );
    // The store as a new process opens it, which takes the table over: the
    // next UPDATE runs there.
    let reopened = placed.reopen().await;
    assert_eq!(
        sorted_rows(&reopened).await,
        seeded,
        "nothing of the cancelled UPDATE is in the store"
    );
    let before_next = protected_snapshot_ids(&reopened);
    let ctx = SessionContext::new();
    let plan = reopened
        .update(
            &ctx.state(),
            vec![(
                "v".to_string(),
                datafusion::prelude::col("v") + datafusion::prelude::lit(1_i64),
            )],
            vec![datafusion::prelude::col("id").lt(datafusion::prelude::lit(10_i64))],
        )
        .await
        .expect("plan the next UPDATE");
    let counts = collect(plan, ctx.task_ctx())
        .await
        .expect("the next UPDATE runs");
    assert_eq!(reported_counts(&counts), vec![10], "the rows it matched");
    let added: Vec<String> = protected_snapshot_ids(&reopened)
        .into_iter()
        .filter(|id| !before_next.contains(id))
        .collect();
    assert_eq!(
        added.len(),
        1,
        "premise: an UPDATE's new rows go to a snapshot of their own on this table: {added:?}"
    );
    let mut expected: Vec<(i64, i64)> = (0..10).map(|id| (id, id * 10 + 1)).collect();
    expected.extend(rows_in(10..SEEDED_WRITES * ROWS_PER_WRITE));
    expected.sort_unstable();
    assert_eq!(
        sorted_rows(&reopened).await,
        expected,
        "the next UPDATE applied once"
    );
}

/// What a scan would have been told when a held UPDATE released its scan
/// fences: `Ok` when it would have been served.
type SeenAtRelease = Arc<parking_lot::Mutex<Option<std::result::Result<(), String>>>>;

/// A committed UPDATE still publishing after its caller disconnects keeps the
/// replaced provider admitted until its replacement has loaded its rows.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_cancelled_update_keeps_its_committed_publisher_admitted_during_handover() {
    use crate::provider::update_exec::AFTER_HELD_COMMIT;

    let placed = Placed::seeded("held_update_publish_handover").await;
    let (arrived, paused) = tokio::sync::oneshot::channel();
    let (release, resume) = tokio::sync::oneshot::channel();
    AFTER_HELD_COMMIT.lock().insert(
        placed.name.to_string(),
        Box::pin(async move {
            let _ = arrived.send(());
            let _ = resume.await;
        }),
    );
    let ctx = SessionContext::new();
    let plan = placed
        .provider
        .update(
            &ctx.state(),
            vec![("v".to_string(), datafusion::prelude::lit(-1_i64))],
            vec![datafusion::prelude::col("id").lt(datafusion::prelude::lit(10_i64))],
        )
        .await
        .expect("plan the UPDATE");
    let update = tokio::spawn(collect(plan, ctx.task_ctx()));
    tokio::time::timeout(Duration::from_secs(30), paused)
        .await
        .expect("the committed publisher reaches its pause")
        .expect("the publisher reports its pause");
    update.abort();
    assert!(
        update
            .await
            .expect_err("the UPDATE caller was cancelled")
            .is_cancelled(),
        "the client disconnected while publication was paused"
    );
    let admitted = placed.provider.admitted_writes_running();
    let pins = placed.provider.snapshot_dir_pins();
    let waits_for_publisher = pins.hand_over.on_wait_for_writes();
    let replacement_ctx = SessionContext::new();
    let builder = Placed::builder(
        &placed.bucket,
        &placed.data_url,
        Arc::clone(placed.provider.catalog()),
        &replacement_ctx,
    )
    .with_snapshot_dir_pins(pins);
    let name = placed.name;
    let replacement = tokio::spawn(async move { builder.open(name).await });
    let waited = tokio::time::timeout(Duration::from_millis(500), waits_for_publisher).await;
    release.send(()).expect("resume the publisher");
    let reopened = tokio::time::timeout(Duration::from_secs(30), replacement)
        .await
        .expect("the replacement opens after publication")
        .expect("the replacement task finishes")
        .expect("the replacement loads the committed table");
    assert_eq!(admitted, 1, "the detached publisher keeps write admission");
    assert!(
        matches!(waited, Ok(Ok(()))),
        "the replacement waited for publication: {waited:?}"
    );
    let mut expected = rows_in(0..SEEDED_WRITES * ROWS_PER_WRITE);
    for (_, value) in expected.iter_mut().take(10) {
        *value = -1;
    }
    assert_eq!(sorted_rows(&reopened).await, expected);
}

/// A held UPDATE cancelled while the head write of its handed-over change is
/// unanswered marks the table's outcome unknown before it releases the scan
/// fences: the first scan the release lets through is refused until the
/// dataset reloads, never served the table without the mark. The check runs
/// at the release itself ([`crate::provider::update_exec::ON_HELD_FENCES_RELEASE`]),
/// as the scan's own outcome check does.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_cancelled_held_update_marks_its_outcome_before_it_releases_the_scan_fences() {
    use crate::provider::update_exec::{BEFORE_HELD_COMMIT, ON_HELD_FENCES_RELEASE};
    use object_store_sim::Op;
    use object_store_sim::fault::{Fault, FaultStore};

    let faults = Arc::new(FaultStore::new(
        Arc::new(InMemory::new()) as Arc<dyn ObjectStore>
    ));
    let placed = Placed::seeded_on(
        "held_update_cancel_mark",
        Shape::default(),
        Arc::clone(&faults) as Arc<dyn ObjectStore>,
    )
    .await;
    // Armed after the legs ran and before the change is handed over: the next
    // head write is the held change's.
    let arm = {
        let faults = Arc::clone(&faults);
        Box::pin(async move {
            faults.arm(
                Op::Cas,
                |path: &ObjectStorePath| path.as_ref().ends_with("/head"),
                Fault::Hold,
            );
        }) as futures::future::BoxFuture<'static, ()>
    };
    BEFORE_HELD_COMMIT
        .lock()
        .insert(placed.name.to_string(), vec![arm]);
    // What a scan would be told at the moment the fences are released.
    let at_release: SeenAtRelease = Arc::default();
    {
        let table = placed.provider.clone_for_write();
        let at_release = Arc::clone(&at_release);
        ON_HELD_FENCES_RELEASE.lock().insert(
            placed.name.to_string(),
            Box::new(move || {
                *at_release.lock() = Some(
                    table
                        .ensure_publication_outcome_known()
                        .map_err(|error| error.to_string()),
                );
            }),
        );
    }
    let update = tokio::spawn({
        let table = placed.provider.clone_for_write();
        async move {
            let ctx = SessionContext::new();
            let plan = table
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
    });
    tokio::time::timeout(Duration::from_secs(30), faults.wait_held(None))
        .await
        .expect("the UPDATE hands its change over and its head write is held");
    assert!(
        at_release.lock().is_none(),
        "precondition: the UPDATE holds the scan fences while its head write is unanswered"
    );
    update.abort();
    assert!(
        update
            .await
            .expect_err("the UPDATE was cancelled")
            .is_cancelled(),
        "the UPDATE ended by its cancellation"
    );
    faults.clear_rules();
    BEFORE_HELD_COMMIT.lock().remove(placed.name);
    ON_HELD_FENCES_RELEASE.lock().remove(placed.name);
    let seen = at_release
        .lock()
        .take()
        .expect("the cancelled UPDATE released its fences");
    let error = seen.expect_err(
        "a scan let through by the release is refused: the outcome was marked before the fences let it in",
    );
    assert!(
        error.contains("writes and queries are refused"),
        "the refusal names the reload: {error}"
    );
    assert!(
        placed.provider.ensure_publication_outcome_known().is_err(),
        "the table keeps refusing until its dataset reloads"
    );
}

/// Rows in each append to [`seeded_inline_in_two_files`] that is too large
/// to stay inline, so it writes a file.
const FILE_SIZED_WRITE: i64 = 1_100;

/// The ids of [`seeded_inline_in_two_files`]: `0..INLINE_TABLE_ROWS`.
const INLINE_TABLE_ROWS: i64 = SEEDED_WRITES * ROWS_PER_WRITE + 2 * FILE_SIZED_WRITE;

/// A [`Placed`] table that keeps small writes inline, with two appends too
/// large to stay inline after its seed, so its current snapshot names two
/// files for a rewrite beside a held UPDATE, and the UPDATE's own rows are
/// the only ones inline. Holds ids `0..INLINE_TABLE_ROWS`.
async fn seeded_inline_in_two_files(name: &'static str) -> Placed {
    let placed = Placed::seeded_with(
        name,
        Shape {
            inline: true,
            ..Shape::default()
        },
    )
    .await;
    assert!(
        usize::try_from(FILE_SIZED_WRITE).expect("a row count")
            > crate::metadata::DEFAULT_INLINE_MAX_ROWS,
        "precondition: each later append is too large to stay inline"
    );
    let base = SEEDED_WRITES * ROWS_PER_WRITE;
    for k in 0..2 {
        insert_batch(
            &placed.provider,
            rows(base + k * FILE_SIZED_WRITE, FILE_SIZED_WRITE),
        )
        .await;
    }
    let files = placed
        .provider
        .list_snapshot_files_with_sizes(&placed.provider.get_current_snapshot_id())
        .await
        .expect("list the current files");
    assert!(
        files.len() >= 2,
        "precondition: two files to rewrite, not {}",
        files.len()
    );
    assert_eq!(
        placed.provider.inlined_row_count.load(Ordering::Relaxed),
        0,
        "precondition: no row inline"
    );
    assert_eq!(
        sorted_rows(&placed.provider).await,
        rows_in(0..INLINE_TABLE_ROWS),
        "precondition: the seed"
    );
    placed
}

/// [`a_held_update_refused_once_applies_on_its_second_attempt`] on a table
/// that keeps the UPDATE's new rows inline: the refused attempt's inline
/// write leaves the table's outcome known, so the second attempt runs and
/// applies once.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_held_update_with_inline_writes_refused_once_applies_on_its_second_attempt() {
    use crate::provider::update_exec::BEFORE_HELD_COMMIT;
    let placed = seeded_inline_in_two_files("held_update_inline_retried").await;
    let second_attempt = Arc::new(AtomicBool::new(false));
    BEFORE_HELD_COMMIT.lock().insert(
        placed.name.to_string(),
        vec![
            rewrite_two_files_beside(&placed),
            note_attempt(&second_attempt),
        ],
    );
    let update = increment_first_ten(&placed).await;
    let left = BEFORE_HELD_COMMIT.lock().remove(placed.name);
    let ran_second = second_attempt.load(Ordering::SeqCst);
    let counts = update.unwrap_or_else(|error| {
        panic!(
            "the UPDATE applies on its second attempt (second attempt ran: {ran_second}): {error}"
        )
    });
    assert!(
        ran_second && left.is_some_and(|left| left.is_empty()),
        "the first attempt was refused and a second one ran"
    );
    assert_eq!(reported_counts(&counts), vec![10], "the rows it matched");
    assert_eq!(
        placed.provider.inlined_row_count.load(Ordering::Relaxed),
        10,
        "premise: the UPDATE's new rows went inline"
    );
    let mut expected: Vec<(i64, i64)> = (0..10).map(|id| (id, id * 10 + 1)).collect();
    expected.extend(rows_in(10..INLINE_TABLE_ROWS));
    expected.sort_unstable();
    assert_eq!(
        sorted_rows(&placed.provider).await,
        expected,
        "the UPDATE applied once"
    );
    assert_eq!(
        sorted_rows(&placed.reopen().await).await,
        expected,
        "and so it is in the store"
    );
}

/// A held UPDATE on a table that keeps its new rows inline, cancelled after
/// its legs ran and before its held change is handed over, committed nothing:
/// the table's outcome stays known, so it serves without a reload, keeps
/// every row as it was, and the next UPDATE applies once.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_held_update_with_inline_writes_cancelled_before_its_hand_over_needs_no_reload() {
    use crate::provider::update_exec::BEFORE_HELD_COMMIT;
    let placed = seeded_inline_in_two_files("held_update_inline_cancel_early").await;
    let seeded = rows_in(0..INLINE_TABLE_ROWS);
    let (reached_tx, reached_rx) = tokio::sync::oneshot::channel::<()>();
    let stall = Box::pin(async move {
        let _ = reached_tx.send(());
        futures::future::pending::<()>().await;
    }) as futures::future::BoxFuture<'static, ()>;
    BEFORE_HELD_COMMIT
        .lock()
        .insert(placed.name.to_string(), vec![stall]);
    let update = tokio::spawn({
        let table = placed.provider.clone_for_write();
        async move {
            let ctx = SessionContext::new();
            let plan = table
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
    });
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
    BEFORE_HELD_COMMIT.lock().remove(placed.name);
    placed
        .provider
        .ensure_publication_outcome_known()
        .expect("the cancelled UPDATE handed nothing over, so the table serves without a reload");
    assert_eq!(
        sorted_rows(&placed.provider).await,
        seeded,
        "the cancelled UPDATE changed no row"
    );
    let counts = increment_first_ten(&placed)
        .await
        .expect("the next UPDATE runs without a reload");
    assert_eq!(reported_counts(&counts), vec![10], "the rows it matched");
    assert_eq!(
        placed.provider.inlined_row_count.load(Ordering::Relaxed),
        10,
        "premise: an UPDATE's new rows go inline on this table"
    );
    let mut expected: Vec<(i64, i64)> = (0..10).map(|id| (id, id * 10 + 1)).collect();
    expected.extend(rows_in(10..INLINE_TABLE_ROWS));
    expected.sort_unstable();
    assert_eq!(
        sorted_rows(&placed.provider).await,
        expected,
        "only the next UPDATE applied"
    );
    assert_eq!(
        sorted_rows(&placed.reopen().await).await,
        expected,
        "and so it is in the store"
    );
}
/// Run `UPDATE <provider> SET v = v + 1` over every row, answering the counts it
/// reports or its error's text.
async fn increment_every_row(
    provider: &CayenneTableProvider,
) -> std::result::Result<Vec<u64>, String> {
    let ctx = SessionContext::new();
    let plan = provider
        .update(
            &ctx.state(),
            vec![(
                "v".to_string(),
                datafusion::prelude::col("v") + datafusion::prelude::lit(1_i64),
            )],
            Vec::new(),
        )
        .await
        .map_err(|error| error.to_string())?;
    collect(plan, ctx.task_ctx())
        .await
        .map(|batches| reported_counts(&batches))
        .map_err(|error| error.to_string())
}

/// A held UPDATE that runs while a keyed table's pass waits to join a commit
/// applies once: every row gains exactly 1, now and after a reopen, and the
/// table serves without a reload.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_held_update_beside_a_keyed_pass_waiting_to_join_applies_once() {
    let placed = picks_two("held_update_beside_joining_pass").await;
    let provider = &placed.provider;
    let before = last_commit(provider).await;
    let (committed, update) = pass_with_a_joining_record(provider, JOINS_UNTIL_CARRIED, |writer| {
        Box::pin(async move { increment_every_row(&writer).await })
    })
    .await;
    assert!(committed, "the pass committed");
    assert_eq!(
        last_commit(provider).await - before,
        1,
        "one commit carried the pass and the UPDATE"
    );
    let seeded = SEEDED_WRITES * ROWS_PER_WRITE;
    assert_eq!(
        update,
        Ok(vec![u64::try_from(seeded).expect("fits")]),
        "the UPDATE matched every row"
    );
    let expected: Vec<(i64, i64)> = rows_in(0..seeded)
        .into_iter()
        .map(|(id, v)| (id, v + 1))
        .collect();
    assert!(
        provider.ensure_publication_outcome_known().is_ok(),
        "the table serves without a reload"
    );
    assert_eq!(
        sorted_rows(provider).await,
        expected,
        "the UPDATE applied once"
    );
    assert_eq!(
        sorted_rows(&placed.reopen().await).await,
        expected,
        "and so it is in the store"
    );
}

/// A held UPDATE whose legs ran while a keyed table's pass waited to join a
/// commit applies once after that pass's own commit is known not to have
/// landed and its record is taken back.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_held_update_applies_once_after_a_joining_pass_is_taken_back() {
    use crate::provider::update_exec::BEFORE_HELD_COMMIT;
    use object_store_sim::Op;
    use object_store_sim::fault::FaultStore;

    let faults = Arc::new(FaultStore::new(
        Arc::new(InMemory::new()) as Arc<dyn ObjectStore>
    ));
    let placed = Placed::seeded_on(
        "held_update_after_pass_taken_back",
        Shape {
            picks_two: true,
            spills_records: true,
            ..Shape::default()
        },
        Arc::clone(&faults) as Arc<dyn ObjectStore>,
    )
    .await;
    let provider = &placed.provider;
    provider
        .flush_pending_maintenance()
        .await
        .expect("finish the seed's maintenance");
    *provider.test_in_place_commit_joins_for.lock() = Some(Duration::from_millis(500));

    let (pass_done_tx, pass_done_rx) = tokio::sync::watch::channel(false);
    let hold = {
        let faults = Arc::clone(&faults);
        let mut pass_done = pass_done_rx.clone();
        Box::pin(async move {
            for op in [Op::Create, Op::Put] {
                faults.fail_while(op, |path: &ObjectStorePath| {
                    path.as_ref().contains("/records/")
                });
            }
            tokio::time::timeout(Duration::from_secs(60), pass_done.wait_for(|done| *done))
                .await
                .expect("the pass ends")
                .expect("the pass reports its end");
            faults.clear_rules();
        }) as futures::future::BoxFuture<'static, ()>
    };
    BEFORE_HELD_COMMIT
        .lock()
        .insert(placed.name.to_string(), vec![hold]);

    let writer = provider.clone_for_write();
    let update = tokio::spawn(async move {
        tokio::time::timeout(Duration::from_secs(20), async {
            while !native(&writer).test_joining(writer.table_id()).await {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("the pass leaves its record to join");
        increment_every_row(&writer).await
    });
    let racer = provider.clone_for_write();
    *provider.test_pre_rewrite_commit_hook.lock() = Some(Box::new(move || {
        Box::pin(async move {
            drop(racer.admit_write().expect("a write beside the pass"));
        })
    }));
    let default_target = small_files_are_due(provider).await;
    let pass = provider.compact_current_snapshot_small_files().await;
    provider
        .context
        .set_compaction_picker(1_000, default_target);
    pass_done_tx
        .send(true)
        .expect("the UPDATE waits on the pass");
    let update = update.await.expect("the UPDATE task");
    BEFORE_HELD_COMMIT.lock().remove(placed.name);
    assert!(
        pass.is_err(),
        "precondition: the pass's commit did not land"
    );

    let seeded = SEEDED_WRITES * ROWS_PER_WRITE;
    let expected: Vec<(i64, i64)> = rows_in(0..seeded)
        .into_iter()
        .map(|(id, v)| (id, v + 1))
        .collect();
    assert_eq!(
        update,
        Ok(vec![u64::try_from(seeded).expect("fits")]),
        "the UPDATE matched every row"
    );
    assert!(
        provider.ensure_publication_outcome_known().is_ok(),
        "the table serves without a reload"
    );
    assert_eq!(
        sorted_rows(provider).await,
        expected,
        "the UPDATE applied once"
    );
    assert_eq!(
        sorted_rows(&placed.reopen().await).await,
        expected,
        "and so it is in the store"
    );
}

/// A query that runs after a joining pass's record is taken back, while a held
/// UPDATE whose legs read that record waits to commit, reads the table as it
/// was before the UPDATE, without the files the pass deleted.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_query_beside_a_held_update_after_a_joining_pass_is_taken_back_reads_the_seed() {
    use crate::provider::update_exec::BEFORE_HELD_COMMIT;
    use object_store_sim::Op;
    use object_store_sim::fault::FaultStore;

    let faults = Arc::new(FaultStore::new(
        Arc::new(InMemory::new()) as Arc<dyn ObjectStore>
    ));
    let placed = Placed::seeded_on(
        "query_after_pass_taken_back",
        Shape {
            picks_two: true,
            spills_records: true,
            ..Shape::default()
        },
        Arc::clone(&faults) as Arc<dyn ObjectStore>,
    )
    .await;
    let provider = &placed.provider;
    provider
        .flush_pending_maintenance()
        .await
        .expect("finish the seed's maintenance");
    *provider.test_in_place_commit_joins_for.lock() = Some(Duration::from_millis(500));

    let (pass_done_tx, pass_done_rx) = tokio::sync::watch::channel(false);
    let seen_beside = Arc::new(ParkingMutex::new(None));
    let hold = {
        let faults = Arc::clone(&faults);
        let reader = provider.clone_for_write();
        let seen_beside = Arc::clone(&seen_beside);
        let mut pass_done = pass_done_rx.clone();
        Box::pin(async move {
            for op in [Op::Create, Op::Put] {
                faults.fail_while(op, |path: &ObjectStorePath| {
                    path.as_ref().contains("/records/")
                });
            }
            tokio::time::timeout(Duration::from_secs(60), pass_done.wait_for(|done| *done))
                .await
                .expect("the pass ends")
                .expect("the pass reports its end");
            faults.clear_rules();
            // Its own task, so the query runs outside the UPDATE's held change.
            let seen = tokio::spawn(async move { sorted_rows(&reader).await })
                .await
                .map_err(|error| error.to_string());
            *seen_beside.lock() = Some(seen);
        }) as futures::future::BoxFuture<'static, ()>
    };
    BEFORE_HELD_COMMIT
        .lock()
        .insert(placed.name.to_string(), vec![hold]);

    let writer = provider.clone_for_write();
    let update = tokio::spawn(async move {
        tokio::time::timeout(Duration::from_secs(20), async {
            while !native(&writer).test_joining(writer.table_id()).await {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("the pass leaves its record to join");
        increment_every_row(&writer).await
    });
    let racer = provider.clone_for_write();
    *provider.test_pre_rewrite_commit_hook.lock() = Some(Box::new(move || {
        Box::pin(async move {
            drop(racer.admit_write().expect("a write beside the pass"));
        })
    }));
    let default_target = small_files_are_due(provider).await;
    let pass = provider.compact_current_snapshot_small_files().await;
    provider
        .context
        .set_compaction_picker(1_000, default_target);
    pass_done_tx
        .send(true)
        .expect("the UPDATE waits on the pass");
    let update = update.await.expect("the UPDATE task");
    BEFORE_HELD_COMMIT.lock().remove(placed.name);
    assert!(
        pass.is_err(),
        "precondition: the pass's commit did not land"
    );

    let seeded = SEEDED_WRITES * ROWS_PER_WRITE;
    let expected: Vec<(i64, i64)> = rows_in(0..seeded)
        .into_iter()
        .map(|(id, v)| (id, v + 1))
        .collect();
    assert_eq!(
        seen_beside.lock().take(),
        Some(Ok(rows_in(0..seeded))),
        "the query beside the UPDATE reads the seed"
    );
    assert_eq!(
        update,
        Ok(vec![u64::try_from(seeded).expect("fits")]),
        "the UPDATE matched every row"
    );
    assert!(
        provider.ensure_publication_outcome_known().is_ok(),
        "the table serves without a reload"
    );
    assert_eq!(
        sorted_rows(provider).await,
        expected,
        "the UPDATE applied once"
    );
    assert_eq!(
        sorted_rows(&placed.reopen().await).await,
        expected,
        "and so it is in the store"
    );
}

/// A keyed table's pass whose own commit is known not to have landed, with no
/// write beside it, is taken back: the table reads its seed, now and after a
/// reopen.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_joining_pass_taken_back_alone_leaves_the_seed() {
    use object_store_sim::Op;
    use object_store_sim::fault::FaultStore;

    let faults = Arc::new(FaultStore::new(
        Arc::new(InMemory::new()) as Arc<dyn ObjectStore>
    ));
    let placed = Placed::seeded_on(
        "pass_taken_back_alone",
        Shape {
            picks_two: true,
            spills_records: true,
            ..Shape::default()
        },
        Arc::clone(&faults) as Arc<dyn ObjectStore>,
    )
    .await;
    let provider = &placed.provider;
    provider
        .flush_pending_maintenance()
        .await
        .expect("finish the seed's maintenance");
    *provider.test_in_place_commit_joins_for.lock() = Some(Duration::from_millis(500));
    let racer = provider.clone_for_write();
    let arm = Arc::clone(&faults);
    *provider.test_pre_rewrite_commit_hook.lock() = Some(Box::new(move || {
        Box::pin(async move {
            drop(racer.admit_write().expect("a write beside the pass"));
            for op in [Op::Create, Op::Put] {
                arm.fail_while(op, |path: &ObjectStorePath| {
                    path.as_ref().contains("/records/")
                });
            }
        })
    }));
    let default_target = small_files_are_due(provider).await;
    let pass = provider.compact_current_snapshot_small_files().await;
    provider
        .context
        .set_compaction_picker(1_000, default_target);
    faults.clear_rules();
    assert!(
        pass.is_err(),
        "precondition: the pass's commit did not land"
    );
    let seeded = SEEDED_WRITES * ROWS_PER_WRITE;
    assert!(
        provider.ensure_publication_outcome_known().is_ok(),
        "the table serves without a reload"
    );
    assert_eq!(sorted_rows(provider).await, rows_in(0..seeded), "the seed");
    assert_eq!(
        sorted_rows(&placed.reopen().await).await,
        rows_in(0..seeded),
        "and so it is in the store"
    );
}
