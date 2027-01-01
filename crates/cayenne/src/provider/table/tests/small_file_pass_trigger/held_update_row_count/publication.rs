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

//! What a write attached to a keyless table's publication slot, such as an
//! index's entries, beside an UPDATE that commits as one held change. The
//! UPDATE's replacement rows are a staged append here, a write that prepares
//! what is attached. Inside the held change it prepares nothing, in whichever
//! task it runs, so in each of the UPDATE's endings nothing is prepared or
//! abandoned, and the write that attached publishes it once, in its own flip.
//! No compaction refuses an UPDATE of a keyless table: it waits for the write
//! lock the UPDATE holds.

use super::*;
use crate::provider::publication::recording::{self, PREPARED, PUBLISHED_UNDER_THE_FENCE};

const UNTOUCHED: [&str; 0] = [];

/// The write of the driver that attached: one more batch, a staged append.
async fn write_of_the_attacher(table: &Keyless) {
    insert_batch(
        &table.provider,
        rows(SEEDED_WRITES * ROWS_PER_WRITE, ROWS_PER_WRITE),
    )
    .await;
}

/// A held UPDATE of a keyless table that commits leaves what is attached to
/// the write that attached it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_held_update_of_a_keyless_table_leaves_what_is_attached_to_its_own_write() {
    let table = Keyless::seeded("held_update_attached_keyless").await;
    let (_attached, events) = recording::attach(&table.provider);
    increment_first_ten(table.provider.clone_for_write())
        .await
        .expect("the UPDATE commits");
    assert_eq!(*events.lock(), UNTOUCHED, "after the UPDATE");
    write_of_the_attacher(&table).await;
    assert_eq!(*events.lock(), [PREPARED, PUBLISHED_UNDER_THE_FENCE]);
}

/// A held UPDATE of a keyless table cancelled after its legs ran and before
/// its change is handed over leaves what is attached.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_held_update_of_a_keyless_table_cancelled_leaves_what_is_attached() {
    use crate::provider::update_exec::BEFORE_HELD_COMMIT;
    let table = Keyless::seeded("held_update_attached_keyless_cancelled").await;
    let (_attached, events) = recording::attach(&table.provider);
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
    assert_eq!(*events.lock(), UNTOUCHED, "after the cancelled UPDATE");
    write_of_the_attacher(&table).await;
    assert_eq!(*events.lock(), [PREPARED, PUBLISHED_UNDER_THE_FENCE]);
}

/// A held UPDATE of a keyless table cancelled while its replacement rows wait
/// to commit leaves what is attached: the rows' commit runs on in a task of its
/// own, after the UPDATE is gone, and still prepares nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_held_update_of_a_keyless_table_cancelled_while_its_rows_commit_leaves_what_is_attached()
{
    use crate::provider::append_commit::commit_pause;
    let table = Keyless::seeded("held_update_attached_keyless_cancelled_mid_leg").await;
    let (_attached, events) = recording::attach(&table.provider);
    let (reached_tx, reached_rx) = tokio::sync::oneshot::channel::<()>();
    let release = Arc::new(tokio::sync::Notify::new());
    commit_pause::pause_before_commit(
        table.provider.table_id(),
        Box::new({
            let release = Arc::clone(&release);
            move || {
                Box::pin(async move {
                    let _ = reached_tx.send(());
                    release.notified().await;
                }) as futures::future::BoxFuture<'static, ()>
            }
        }),
    );
    let update = tokio::spawn(increment_first_ten(table.provider.clone_for_write()));
    tokio::time::timeout(Duration::from_secs(30), reached_rx)
        .await
        .expect("the UPDATE's replacement rows reach their commit")
        .expect("the pause signals before it waits");
    update.abort();
    assert!(
        update
            .await
            .expect_err("the UPDATE was cancelled")
            .is_cancelled(),
        "the UPDATE ended by its cancellation"
    );
    // The rows' commit still holds the write lock the UPDATE handed it.
    release.notify_one();
    drop(
        tokio::time::timeout(Duration::from_secs(30), table.provider.write_lock().lock())
            .await
            .expect("the rows' commit ends and lets the write lock go"),
    );
    recording::assert_left_attached(&table.provider, &events).await;
}

/// A held UPDATE of a keyless table that fails after its legs ran leaves what
/// is attached.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_held_update_of_a_keyless_table_that_fails_leaves_what_is_attached() {
    use crate::provider::update_exec::{REPLACEMENT_FAULTS, ReplacementFault};
    let table = Keyless::seeded("held_update_attached_keyless_failed").await;
    let (_attached, events) = recording::attach(&table.provider);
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
    assert_eq!(*events.lock(), UNTOUCHED, "after the failed UPDATE");
    write_of_the_attacher(&table).await;
    assert_eq!(*events.lock(), [PREPARED, PUBLISHED_UNDER_THE_FENCE]);
}

/// A held UPDATE of a keyless table whose publishing task is dropped before
/// it first ran, after the change committed, leaves the table's outcome
/// unknown until it reloads and what is attached still attached, neither
/// published nor abandoned.
#[tokio::test(flavor = "current_thread")]
async fn a_held_update_of_a_keyless_table_left_unpublished_leaves_what_is_attached() {
    use crate::provider::update_exec::ABORT_HELD_PUBLISH_UNRUN;
    let table = Keyless::seeded("held_update_attached_keyless_unrun").await;
    let (_attached, events) = recording::attach(&table.provider);
    ABORT_HELD_PUBLISH_UNRUN
        .lock()
        .insert(table.name.to_string());
    let error = increment_first_ten(table.provider.clone_for_write())
        .await
        .expect_err("the UPDATE reports its publish that never ran")
        .to_string();
    assert!(
        !ABORT_HELD_PUBLISH_UNRUN.lock().contains(table.name),
        "precondition: the fault ended the publishing task"
    );
    assert!(
        error.contains("The UPDATE committed, so do not run it again"),
        "the committed-UPDATE error: {error}"
    );
    recording::assert_left_attached(&table.provider, &events).await;
}
