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

//! What a write attached to a table's publication slot, such as an index's
//! entries, beside an UPDATE that commits as one held change. The UPDATE's
//! new rows stay inline here, a write that prepares what is attached. Inside
//! the held change it prepares nothing, so in each of the UPDATE's endings
//! nothing is prepared or abandoned, and the write that attached publishes it
//! once, in its own flip.

use super::*;
use crate::provider::publication::recording::{self, Events, PREPARED, PUBLISHED_UNDER_THE_FENCE};

const UNTOUCHED: [&str; 0] = [];

/// The write of the driver that attached: one new row, which stays inline.
async fn write_of_the_attacher(table: &CayenneTableProvider) {
    insert_batch(table, rows(INLINE_TABLE_ROWS, 1)).await;
}

/// Work for an attempt of a held UPDATE that notes what `events` held then.
fn note_events(
    events: &Events,
    seen: &Arc<parking_lot::Mutex<Option<Vec<&'static str>>>>,
) -> futures::future::BoxFuture<'static, ()> {
    let (events, seen) = (Arc::clone(events), Arc::clone(seen));
    Box::pin(async move { *seen.lock() = Some(events.lock().clone()) })
}

/// A held UPDATE that commits leaves what is attached to the write that
/// attached it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_held_update_that_commits_leaves_what_is_attached_to_its_own_write() {
    let placed = seeded_inline_in_two_files("held_update_attached_commits").await;
    let (_attached, events) = recording::attach(&placed.provider);
    let counts = increment_first_ten(&placed)
        .await
        .expect("the UPDATE applies");
    assert_eq!(reported_counts(&counts), vec![10]);
    assert_eq!(
        placed.provider.inlined_row_count.load(Ordering::Relaxed),
        10,
        "premise: the UPDATE's new rows went inline"
    );
    assert_eq!(*events.lock(), UNTOUCHED, "after the UPDATE");
    write_of_the_attacher(&placed.provider).await;
    assert_eq!(*events.lock(), [PREPARED, PUBLISHED_UNDER_THE_FENCE]);
}

/// A held UPDATE whose first attempt is refused and whose second commits
/// leaves what is attached to the write that attached it: the refused attempt
/// abandons nothing, and the attempt that commits finds it still attached.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_held_update_refused_once_leaves_what_is_attached_to_its_own_write() {
    use crate::provider::update_exec::BEFORE_HELD_COMMIT;
    let placed = seeded_inline_in_two_files("held_update_attached_refused").await;
    let (_attached, events) = recording::attach(&placed.provider);
    let in_second_attempt = Arc::new(parking_lot::Mutex::new(None));
    BEFORE_HELD_COMMIT.lock().insert(
        placed.name.to_string(),
        vec![
            rewrite_two_files_beside(&placed),
            note_events(&events, &in_second_attempt),
        ],
    );
    let update = increment_first_ten(&placed).await;
    BEFORE_HELD_COMMIT.lock().remove(placed.name);
    let counts = update.expect("the UPDATE applies on its second attempt");
    assert_eq!(reported_counts(&counts), vec![10]);
    assert_eq!(
        *in_second_attempt.lock(),
        Some(Vec::new()),
        "the first attempt was refused, and the second ran with nothing touched"
    );
    assert_eq!(*events.lock(), UNTOUCHED, "after the UPDATE");
    write_of_the_attacher(&placed.provider).await;
    assert_eq!(*events.lock(), [PREPARED, PUBLISHED_UNDER_THE_FENCE]);
}

/// A write that attached and then waits for a held UPDATE, which is refused
/// once and runs again meanwhile, publishes what it attached itself, once.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_write_waiting_for_a_held_update_refused_once_publishes_what_it_attached() {
    use crate::provider::update_exec::BEFORE_HELD_COMMIT;
    let placed = seeded_inline_in_two_files("held_update_attached_waiting_write").await;
    let (_attached, events) = recording::attach(&placed.provider);
    let waiting = Arc::new(parking_lot::Mutex::new(None));
    let start_the_write_then_refuse = {
        let table = placed.provider.clone_for_write();
        let waiting = Arc::clone(&waiting);
        let refuse = rewrite_two_files_beside(&placed);
        Box::pin(async move {
            let mut write = tokio::spawn(async move { write_of_the_attacher(&table).await });
            assert!(
                tokio::time::timeout(Duration::from_millis(500), &mut write)
                    .await
                    .is_err(),
                "the write waits for the UPDATE"
            );
            *waiting.lock() = Some(write);
            refuse.await;
        }) as futures::future::BoxFuture<'static, ()>
    };
    let in_second_attempt = Arc::new(parking_lot::Mutex::new(None));
    BEFORE_HELD_COMMIT.lock().insert(
        placed.name.to_string(),
        vec![
            start_the_write_then_refuse,
            note_events(&events, &in_second_attempt),
        ],
    );
    let update = increment_first_ten(&placed).await;
    BEFORE_HELD_COMMIT.lock().remove(placed.name);
    let counts = update.expect("the UPDATE applies on its second attempt");
    assert_eq!(reported_counts(&counts), vec![10]);
    assert_eq!(
        *in_second_attempt.lock(),
        Some(Vec::new()),
        "the first attempt was refused, and the second ran with nothing touched"
    );
    let write = waiting.lock().take().expect("the write was started");
    tokio::time::timeout(Duration::from_secs(60), write)
        .await
        .expect("the write ends once the UPDATE has")
        .expect("the write");
    assert_eq!(*events.lock(), [PREPARED, PUBLISHED_UNDER_THE_FENCE]);
}

/// A write attaches while a held UPDATE's first attempt runs. The attempt is
/// refused, and the one that commits leaves what was attached to that write.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_held_update_leaves_what_is_attached_during_its_refused_attempt() {
    use crate::provider::update_exec::BEFORE_HELD_COMMIT;
    let placed = seeded_inline_in_two_files("held_update_attached_meanwhile").await;
    let attached = Arc::new(parking_lot::Mutex::new(None));
    let attach_then_refuse = {
        let table = placed.provider.clone_for_write();
        let attached = Arc::clone(&attached);
        let refuse = rewrite_two_files_beside(&placed);
        Box::pin(async move {
            *attached.lock() = Some(recording::attach(&table));
            refuse.await;
        }) as futures::future::BoxFuture<'static, ()>
    };
    let second_attempt = Arc::new(AtomicBool::new(false));
    BEFORE_HELD_COMMIT.lock().insert(
        placed.name.to_string(),
        vec![attach_then_refuse, note_attempt(&second_attempt)],
    );
    let update = increment_first_ten(&placed).await;
    BEFORE_HELD_COMMIT.lock().remove(placed.name);
    let counts = update.expect("the UPDATE applies on its second attempt");
    assert_eq!(reported_counts(&counts), vec![10]);
    assert!(
        second_attempt.load(Ordering::SeqCst),
        "the first attempt was refused and a second one ran"
    );
    let (_attached, events) = attached.lock().take().expect("the first attempt attached");
    assert_eq!(*events.lock(), UNTOUCHED, "after the UPDATE");
    write_of_the_attacher(&placed.provider).await;
    assert_eq!(*events.lock(), [PREPARED, PUBLISHED_UNDER_THE_FENCE]);
}

/// A held UPDATE, refused once, that runs after the write that attached has
/// committed, while its driver still holds the attachment, touches nothing
/// that write published.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_held_update_after_the_attachers_write_touches_nothing_it_published() {
    use crate::provider::update_exec::BEFORE_HELD_COMMIT;
    let placed = seeded_inline_in_two_files("held_update_attached_published").await;
    let (_attached, events) = recording::attach(&placed.provider);
    write_of_the_attacher(&placed.provider).await;
    assert_eq!(*events.lock(), [PREPARED, PUBLISHED_UNDER_THE_FENCE]);
    let second_attempt = Arc::new(AtomicBool::new(false));
    BEFORE_HELD_COMMIT.lock().insert(
        placed.name.to_string(),
        vec![
            rewrite_two_files_beside(&placed),
            note_attempt(&second_attempt),
        ],
    );
    let update = increment_first_ten(&placed).await;
    BEFORE_HELD_COMMIT.lock().remove(placed.name);
    let counts = update.expect("the UPDATE applies on its second attempt");
    assert_eq!(reported_counts(&counts), vec![10]);
    assert!(
        second_attempt.load(Ordering::SeqCst),
        "the first attempt was refused and a second one ran"
    );
    assert_eq!(*events.lock(), [PREPARED, PUBLISHED_UNDER_THE_FENCE]);
}

/// A held UPDATE cancelled after its legs ran and before its change is handed
/// over leaves what is attached to the write that attached it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_held_update_cancelled_before_its_hand_over_leaves_what_is_attached() {
    use crate::provider::update_exec::BEFORE_HELD_COMMIT;
    let placed = seeded_inline_in_two_files("held_update_attached_cancelled").await;
    let (_attached, events) = recording::attach(&placed.provider);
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
    assert_eq!(*events.lock(), UNTOUCHED, "after the cancelled UPDATE");
    write_of_the_attacher(&placed.provider).await;
    assert_eq!(*events.lock(), [PREPARED, PUBLISHED_UNDER_THE_FENCE]);
}

/// Run `UPDATE ... SET v = v + 1 WHERE id < 10` on a seeded table `name`
/// whose publishing task the fault in `faults` ends after the change
/// committed. The table's outcome is unknown until it reloads, and what is
/// attached is still attached, neither published nor abandoned: the driver
/// that attached it settles it with its own write's outcome.
async fn publish_failed_after_commit_leaves_what_is_attached(
    name: &'static str,
    faults: &parking_lot::Mutex<std::collections::HashSet<String>>,
) {
    let placed = seeded_inline_in_two_files(name).await;
    let (_attached, events) = recording::attach(&placed.provider);
    faults.lock().insert(placed.name.to_string());
    let error = increment_first_ten(&placed)
        .await
        .expect_err("the UPDATE reports its failed publish")
        .to_string();
    assert!(
        !faults.lock().contains(placed.name),
        "precondition: the fault ended the publishing task"
    );
    assert!(
        error.contains("The UPDATE committed, so do not run it again"),
        "the committed-UPDATE error: {error}"
    );
    recording::assert_left_attached(&placed.provider, &events).await;
}

/// A held UPDATE whose publishing task panics after its change committed and
/// its publishes ran leaves what is attached.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_held_update_whose_publish_fails_after_its_commit_leaves_what_is_attached() {
    use crate::provider::update_exec::PANIC_AFTER_HELD_PUBLISH;
    publish_failed_after_commit_leaves_what_is_attached(
        "held_update_attached_publish_failed",
        &PANIC_AFTER_HELD_PUBLISH,
    )
    .await;
}

/// As [`a_held_update_whose_publish_fails_after_its_commit_leaves_what_is_attached`],
/// for a publishing task dropped before it first ran.
#[tokio::test(flavor = "current_thread")]
async fn a_held_update_whose_publish_is_dropped_unrun_leaves_what_is_attached() {
    use crate::provider::update_exec::ABORT_HELD_PUBLISH_UNRUN;
    publish_failed_after_commit_leaves_what_is_attached(
        "held_update_attached_publish_unrun",
        &ABORT_HELD_PUBLISH_UNRUN,
    )
    .await;
}
