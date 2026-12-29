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

//! Merges of data files that this instance runs for the instances that write
//! the datasets it replicates, over the channel of [`super`]. The writer
//! chooses the files (`TakeMerge`) and commits the result (`Publish` with
//! `replace_files`), and merges them itself when no instance returns them in
//! time, so nothing here has to succeed.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::Duration;

use data_accelerator_api::{
    AcceleratedStore, MergeCommitOutcome, MergeNeeds, MergeRoom, PublishOutcome,
};
use datafusion::common::TableReference;
use parking_lot::Mutex;
use rand::seq::SliceRandom;
use runtime_proto::{TakeMergeReply, TakeMergeRequest, publish_request::Change};
use tokio::time::Instant;
use tonic::Status;

use super::{
    Destination, Error, FORMAT, Sent, StoreLookup, connect, find_publisher, send_change_to,
    staging_store, writer_elsewhere,
};
use crate::datafusion::DataFusion;
use crate::otlp_staging::staged_name;

/// How often this instance asks each writer for files to merge.
const ASK_EVERY: Duration = Duration::from_secs(5);

/// How long a writer may take to answer an ask.
const ASK_TIMEOUT: Duration = Duration::from_secs(10);

/// How long asking a writer fails before it is reported: longer than another
/// instance takes to become the writer.
const REPORT_UNREACHABLE_AFTER: Duration = Duration::from_mins(1);

/// Answers `TakeMerge` on the dataset's writer.
pub(super) async fn hand_out(
    df: &Arc<DataFusion>,
    request: TakeMergeRequest,
) -> Result<TakeMergeReply, Status> {
    if request.format != FORMAT {
        return Err(Status::invalid_argument(format!(
            "TakeMerge request format {} is not supported by this instance, which reads format {FORMAT}; finish upgrading every instance",
            request.format
        )));
    }
    let room = MergeRoom {
        max_bytes: request.max_bytes,
        can_bake: request.can_bake,
    };
    let choose = {
        let df = Arc::clone(df);
        async move {
            match staging_store(&df, &request.dataset, None).await {
                Ok(store) => store
                    .hand_out_merge(room)
                    .await
                    .map_err(|error| Status::internal(error.to_string())),
                Err(StoreLookup::NotLoaded(cause)) => Err(Status::unavailable(cause)),
                Err(StoreLookup::Unsupported(_) | StoreLookup::Replaced(_)) => Ok(None),
            }
        }
    };
    let merge =
        df.ingest_runtime().spawn(choose).await.map_err(|error| {
            Status::internal(format!("choosing files to merge stopped: {error}"))
        })??;
    Ok(TakeMergeReply {
        format: FORMAT,
        merge,
    })
}

/// Commits files another instance merged, on the dataset's writer.
pub(super) async fn commit(
    df: &DataFusion,
    dataset: &str,
    merged: &[u8],
) -> Result<PublishOutcome, Status> {
    let store = match staging_store(df, dataset, None).await {
        Ok(store) => store,
        Err(StoreLookup::NotLoaded(cause)) => return Err(Status::unavailable(cause)),
        Err(StoreLookup::Unsupported(reason) | StoreLookup::Replaced(reason)) => {
            return Ok(PublishOutcome::Refused { reason });
        }
    };
    let outcome = store
        .commit_handed_out_merge(merged)
        .await
        .map_err(|error| Status::internal(error.to_string()))?;
    Ok(match outcome {
        MergeCommitOutcome::Committed => PublishOutcome::Committed { rows: 0 },
        MergeCommitOutcome::AlreadyCommitted => PublishOutcome::AlreadyCommitted { position: 0 },
        MergeCommitOutcome::Overtaken => PublishOutcome::Conflict {
            reason: "another change took one of the files it merged".to_string(),
        },
        MergeCommitOutcome::Refused { reason } => PublishOutcome::Refused { reason },
        MergeCommitOutcome::NotWriter => PublishOutcome::NotPublisher,
    })
}

/// What came of asking a writer for files to merge.
#[derive(Debug, PartialEq, Eq)]
enum Asked {
    /// Nothing, for now.
    Not,
    /// The writer had none to hand out, or cannot hand any out.
    Nothing,
    /// The writer committed a merge.
    Merged,
    /// Another change took one of the files of a merge first.
    Overtaken,
    /// A merge was taken and lost, for this reason.
    Failed(String),
    /// A merge was run, and whether the writer committed it is not known.
    Unanswered(String),
    /// The writer did not answer.
    Unreachable(String),
}

/// What was reported of one dataset, so a lasting fault is reported once.
#[derive(Debug, Default)]
struct Reported {
    unreachable_since: Option<Instant>,
    /// Since when no merge's return was answered: an answer to an ask does not
    /// end it.
    unanswered_since: Option<Instant>,
    /// When its fault was reported.
    warned: Option<Instant>,
}

impl Reported {
    /// The cause to report now, if any, after what was asked for at `taken`.
    fn after(&mut self, asked: Asked, taken: Instant, now: Instant) -> Option<String> {
        let (since, cause) = match asked {
            // A merge taken before the report can still end well, uploaded before
            // the fault.
            Asked::Merged if self.warned.is_some_and(|warned| taken < warned) => return None,
            Asked::Merged => {
                *self = Self::default();
                return None;
            }
            Asked::Not => return None,
            Asked::Nothing => {
                self.unreachable_since = None;
                return None;
            }
            Asked::Overtaken => {
                self.unreachable_since = None;
                self.unanswered_since = None;
                return None;
            }
            Asked::Failed(cause) => (None, cause),
            Asked::Unanswered(cause) => {
                self.unreachable_since = None;
                (Some(*self.unanswered_since.get_or_insert(now)), cause)
            }
            Asked::Unreachable(cause) => (Some(*self.unreachable_since.get_or_insert(now)), cause),
        };
        (since.is_none_or(|since| now.duration_since(since) >= REPORT_UNREACHABLE_AFTER)
            && self.warned.is_none())
        .then(|| {
            self.warned = Some(now);
            cause
        })
    }
}

/// The merges this instance runs, which their loops share.
#[derive(Default)]
struct Merger {
    /// Held while one loop asks, so that no two count on the same room.
    asking: tokio::sync::Mutex<()>,
    running: Mutex<Running>,
    /// Until when each dataset's writer is not asked, by any loop.
    rests: Mutex<HashMap<String, Instant>>,
    reported: Mutex<HashMap<TableReference, Reported>>,
}

#[derive(Debug, Default)]
struct Running {
    merges: usize,
    bytes: u64,
    bakes: usize,
}

impl Running {
    /// What fits beside the running merges, whose files together stay within
    /// `budget`. `None` when nothing does.
    fn room(&self, budget: Option<u64>) -> Option<MergeRoom> {
        let max_bytes = budget.map(|budget| budget.saturating_sub(self.bytes));
        (max_bytes != Some(0)).then_some(MergeRoom {
            max_bytes,
            can_bake: self.bakes == 0,
        })
    }
}

/// Whether a merge that takes `needs` runs in `room`, which a writer on an earlier
/// version does not read. One that nothing runs beside is the writer's to bound.
fn fits(room: MergeRoom, needs: MergeNeeds, alone: bool) -> bool {
    alone
        || (room.max_bytes.is_none_or(|most| needs.bytes <= most) && (room.can_bake || !needs.bake))
}

/// Holds the room of a merge until it was run and returned.
struct RunningMerge<'a> {
    running: &'a Mutex<Running>,
    bytes: u64,
    bake: bool,
}

impl<'a> RunningMerge<'a> {
    fn start(running: &'a Mutex<Running>, needs: MergeNeeds) -> Self {
        let MergeNeeds { bytes, bake, .. } = needs;
        {
            let mut running = running.lock();
            running.merges += 1;
            running.bytes = running.bytes.saturating_add(bytes);
            running.bakes += usize::from(bake);
        }
        Self {
            running,
            bytes,
            bake,
        }
    }
}

impl Drop for RunningMerge<'_> {
    fn drop(&mut self) {
        let mut running = self.running.lock();
        running.merges = running.merges.saturating_sub(1);
        running.bytes = running.bytes.saturating_sub(self.bytes);
        running.bakes = running.bakes.saturating_sub(usize::from(self.bake));
    }
}

/// Asks the writer of each dataset this instance replicates for files to
/// merge, and merges them, a few merges at a time, for as long as it is polled.
pub(crate) async fn merge_for_writers(df: Arc<DataFusion>) {
    let merger = Merger::default();
    let at_once = cpu_budget::cpu_budget().cayenne_merges_for_other_instances();
    futures::future::join_all((0..at_once).map(|_| merger.merge_one_at_a_time(&df))).await;
}

impl Merger {
    async fn merge_one_at_a_time(&self, df: &DataFusion) {
        let mut more = false;
        loop {
            // A writer with more due answers again at once. Every dataset is asked
            // again with it, so that a busy one leaves none unasked.
            if !more {
                tokio::time::sleep(ASK_EVERY).await;
            }
            more = false;
            let mut tables = df.accelerated_table_names().await;
            // Several instances ask in different orders, so they start apart.
            tables.shuffle(&mut rand::rng());
            for table in tables {
                let dataset = staged_name(&table);
                let Some(writer) = writer_elsewhere(df, &dataset) else {
                    self.reported.lock().remove(&table);
                    continue;
                };
                let Ok(store) = staging_store(df, &dataset, None).await else {
                    continue;
                };
                if !store.merges_on_other_instances() {
                    self.reported.lock().remove(&table);
                    continue;
                }
                let (taken_at, asked) = self.merge_once(df, &dataset, store.as_ref()).await;
                more |= asked == Asked::Merged;
                let cause = self
                    .reported
                    .lock()
                    .entry(table.clone())
                    .or_default()
                    .after(asked, taken_at, Instant::now());
                if let Some(cause) = cause {
                    tracing::warn!("{}", merge_failed_message(&table, &writer, &cause));
                }
            }
            let loaded: HashSet<TableReference> =
                df.accelerated_table_names().await.into_iter().collect();
            self.reported
                .lock()
                .retain(|table, _| loaded.contains(table));
            let now = Instant::now();
            self.rests.lock().retain(|_, until| *until > now);
        }
    }

    /// Asks `dataset`'s writer for files that fit beside the running merges,
    /// merges them and returns them. Says when it took them, or asked.
    async fn merge_once(
        &self,
        df: &DataFusion,
        dataset: &str,
        store: &dyn AcceleratedStore,
    ) -> (Instant, Asked) {
        let (merge, needs, taken_at, _running) = {
            let _asking = self.asking.lock().await;
            if self.rests(dataset, Instant::now()) {
                return (Instant::now(), Asked::Not);
            }
            let (room, alone) = {
                let running = self.running.lock();
                let Some(room) = running.room(store.merge_budget_bytes()) else {
                    return (Instant::now(), Asked::Not);
                };
                (room, running.merges == 0)
            };
            let taken = take(df, dataset, room).await;
            let now = Instant::now();
            // Until the answer can differ, for every loop.
            self.rest(dataset, now + ASK_EVERY);
            let merge = match taken {
                Ok(Some(merge)) => merge,
                Ok(None) => return (now, Asked::Nothing),
                Err(cause) => return (now, Asked::Unreachable(cause)),
            };
            // Read from the merge: the reply of a writer on an earlier version
            // cannot say what it takes.
            let needs = match store.merge_needs(&merge) {
                Ok(needs) => needs,
                Err(error) => return (now, Asked::Failed(error.to_string())),
            };
            if !fits(room, needs, alone) {
                self.rest(dataset, now + needs.claimed_for);
                return (now, Asked::Nothing);
            }
            self.wake(dataset);
            (merge, needs, now, RunningMerge::start(&self.running, needs))
        };
        let asked = run_and_return(df, dataset, store, &merge).await;
        match asked {
            // More can be due, or fit, than before.
            Asked::Merged => self.wake(dataset),
            Asked::Overtaken => {}
            // The writer waits for this merge for as long, so an instance that
            // cannot merge does not hold every file that is due.
            _ => self.rest(dataset, taken_at + needs.claimed_for),
        }
        (taken_at, asked)
    }

    fn wake(&self, dataset: &str) {
        self.rests.lock().remove(dataset);
    }

    fn rests(&self, dataset: &str, now: Instant) -> bool {
        self.rests
            .lock()
            .get(dataset)
            .is_some_and(|until| *until > now)
    }

    fn rest(&self, dataset: &str, until: Instant) {
        let mut rests = self.rests.lock();
        let rest = rests.entry(dataset.to_string()).or_insert(until);
        *rest = until.max(*rest);
    }
}

fn merge_failed_message(dataset: &TableReference, writer: &str, cause: &str) -> String {
    format!(
        "Dataset '{dataset}' (cayenne) could not merge files for instance '{writer}', so that instance merges the files it did not get back. Queries and writes are not affected. Cause: {cause}"
    )
}

/// Merges what `dataset`'s writer handed out, and returns it.
async fn run_and_return(
    df: &DataFusion,
    dataset: &str,
    store: &dyn AcceleratedStore,
    merge: &[u8],
) -> Asked {
    let merged = match store.run_handed_out_merge(merge).await {
        Ok(Some(merged)) => merged,
        Ok(None) => return Asked::Nothing,
        Err(error) => return Asked::Failed(error.to_string()),
    };
    let sent = match find_publisher(df, dataset) {
        Ok(Destination::At { id, endpoint, tls }) => {
            let change = Change::ReplaceFiles(merged);
            send_change_to(dataset, &id, &endpoint, tls, change, None).await
        }
        // This instance became the writer.
        Ok(Destination::Here) => return Asked::Nothing,
        Err(error) => Err(error),
    };
    match sent.map(|answer| answer.sent) {
        Ok(Sent::Committed { .. } | Sent::AlreadyCommitted { .. }) => Asked::Merged,
        Ok(Sent::Conflict { .. }) => Asked::Overtaken,
        Ok(Sent::Refused { reason } | Sent::OutOfOrder { reason, .. }) => Asked::Failed(reason),
        Err(Error::NotSent { cause, .. } | Error::OutcomeUnknown { cause, .. }) => {
            Asked::Unanswered(cause)
        }
        Err(error) => Asked::Unanswered(error.to_string()),
    }
}

/// Takes files to merge from `dataset`'s writer, or says why it did not answer.
async fn take(df: &DataFusion, dataset: &str, room: MergeRoom) -> Result<Option<Vec<u8>>, String> {
    let cause = |error: Error| match error {
        Error::NotSent { cause, .. } => cause,
        other => other.to_string(),
    };
    let Destination::At { id, endpoint, tls } = find_publisher(df, dataset).map_err(cause)? else {
        return Ok(None);
    };
    let mut client = connect(dataset, &id, &endpoint, tls).await.map_err(cause)?;
    let request = TakeMergeRequest {
        format: FORMAT,
        dataset: dataset.to_string(),
        max_bytes: room.max_bytes,
        can_bake: room.can_bake,
    };
    match tokio::time::timeout(ASK_TIMEOUT, client.take_merge(request)).await {
        Ok(Ok(reply)) => Ok(reply.into_inner().merge),
        // A writer still on an earlier version merges its own files.
        Ok(Err(status)) if status.code() == tonic::Code::Unimplemented => Ok(None),
        Ok(Err(status)) => Err(format!("its writer '{id}' answered: {status}")),
        Err(_) => Err(format!(
            "its writer '{id}' did not answer within {ASK_TIMEOUT:?}"
        )),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_lasting_fault_is_reported_once_until_a_merge_succeeds() {
        let failed = || Asked::Failed("disk full".to_string());
        let lost = || Asked::Unreachable("refused".to_string());
        let start = Instant::now();
        let at = |secs| start + Duration::from_secs(secs);
        let mut reported = Reported::default();
        assert_eq!(reported.after(lost(), at(0), at(0)), None);
        assert_eq!(reported.after(lost(), at(59), at(59)), None);
        assert_eq!(reported.after(Asked::Nothing, at(60), at(60)), None);
        assert_eq!(
            reported.after(lost(), at(61), at(61)),
            None,
            "an answer starts the wait again"
        );
        assert_eq!(
            reported.after(lost(), at(121), at(121)),
            Some("refused".to_string())
        );
        assert_eq!(reported.after(failed(), at(122), at(122)), None);
        assert_eq!(reported.after(Asked::Merged, at(120), at(123)), None);
        assert_eq!(
            reported.after(failed(), at(123), at(123)),
            None,
            "a merge taken before the report does not end the fault"
        );
        assert_eq!(reported.after(Asked::Merged, at(123), at(123)), None);
        assert_eq!(
            reported.after(failed(), at(124), at(124)),
            Some("disk full".to_string())
        );
        assert_eq!(reported.after(Asked::Nothing, at(125), at(125)), None);
        assert_eq!(reported.after(failed(), at(126), at(126)), None);
    }

    #[test]
    fn a_return_that_is_never_answered_is_reported_although_asks_are() {
        let unanswered = || Asked::Unanswered("reset".to_string());
        let start = Instant::now();
        let at = |secs| start + Duration::from_secs(secs);
        let mut reported = Reported::default();
        assert_eq!(
            reported.after(unanswered(), at(0), at(0)),
            None,
            "one lost answer, as when the writer changes, is no fault"
        );
        assert_eq!(reported.after(Asked::Nothing, at(30), at(30)), None);
        assert_eq!(
            reported.after(unanswered(), at(60), at(60)),
            Some("reset".to_string())
        );
        assert_eq!(reported.after(unanswered(), at(90), at(90)), None);
        let mut reached = Reported::default();
        let lost = || Asked::Unreachable("refused".to_string());
        assert_eq!(reached.after(lost(), at(0), at(0)), None);
        assert_eq!(reached.after(unanswered(), at(30), at(30)), None);
        assert_eq!(
            reached.after(lost(), at(61), at(61)),
            None,
            "the writer answered the ask before"
        );
        let mut answered = Reported::default();
        assert_eq!(answered.after(unanswered(), at(0), at(0)), None);
        assert_eq!(answered.after(Asked::Overtaken, at(30), at(30)), None);
        assert_eq!(answered.after(unanswered(), at(60), at(60)), None);
    }

    #[test]
    fn a_skipped_ask_does_not_end_a_fault() {
        let lost = || Asked::Unreachable("refused".to_string());
        let start = Instant::now();
        let at = |secs| start + Duration::from_secs(secs);
        let mut reported = Reported::default();
        assert_eq!(reported.after(lost(), at(0), at(0)), None);
        assert_eq!(reported.after(Asked::Not, at(30), at(30)), None);
        assert_eq!(
            reported.after(lost(), at(60), at(60)),
            Some("refused".to_string())
        );
    }

    #[test]
    fn a_dataset_rests_for_the_longest_of_its_rests() {
        let start = Instant::now();
        let merger = Merger::default();
        assert!(!merger.rests("orders", start));
        merger.rest("orders", start + ASK_EVERY * 6);
        merger.rest("orders", start + ASK_EVERY);
        assert!(merger.rests("orders", start + ASK_EVERY));
        assert!(!merger.rests("orders", start + ASK_EVERY * 6));
        assert!(!merger.rests("lines", start));
        merger.wake("orders");
        assert!(!merger.rests("orders", start));
    }

    #[test]
    fn a_running_merge_takes_its_room_until_it_ends() {
        let running = Mutex::new(Running::default());
        let needs = |bytes, bake| MergeNeeds {
            claimed_for: Duration::from_secs(30),
            bytes,
            bake,
        };
        let start = |bytes, bake| RunningMerge::start(&running, needs(bytes, bake));
        let room = |max_bytes, can_bake| {
            Some(MergeRoom {
                max_bytes,
                can_bake,
            })
        };
        let left = |budget| running.lock().room(budget);
        assert_eq!(left(Some(100)), room(Some(100), true));
        let bake = start(60, true);
        assert_eq!(left(Some(100)), room(Some(40), false));
        assert_eq!(left(None), room(None, false));
        let busy = left(Some(100)).expect("room beside the bake");
        assert!(fits(busy, needs(40, false), false));
        assert!(!fits(busy, needs(41, false), false));
        assert!(!fits(busy, needs(40, true), false));
        assert!(fits(busy, needs(41, false), true), "nothing runs beside it");
        let merge = start(40, false);
        assert_eq!(left(Some(100)), None);
        drop(bake);
        assert_eq!(left(Some(100)), room(Some(60), true));
        drop(merge);
        assert_eq!(left(Some(100)), room(Some(100), true));
    }
}
