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

use data_accelerator_api::{AcceleratedStore, MergeCommitOutcome, PublishOutcome};
use rand::seq::SliceRandom;
use runtime_proto::{TakeMergeReply, TakeMergeRequest, publish_request::Change};
use tokio::time::Instant;
use tonic::Status;

use super::{
    Destination, Error, FORMAT, Sent, StoreLookup, connect, find_publisher, send_change_to,
    staging_store, writer_elsewhere,
};
use crate::datafusion::DataFusion;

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
    let choose = {
        let df = Arc::clone(df);
        async move {
            match staging_store(&df, &request.dataset, None).await {
                Ok(store) => store
                    .hand_out_merge()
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
    /// The writer had none to hand out, or cannot hand any out.
    Nothing,
    /// A merge was taken, whatever became of it.
    Merged,
    /// A merge was taken and lost, for this reason.
    Failed(String),
    /// The writer did not answer.
    Unreachable(String),
}

/// What was reported of one dataset, so a lasting fault is reported once.
#[derive(Debug, Default)]
struct Reported {
    unreachable_since: Option<Instant>,
    warned: bool,
}

impl Reported {
    /// The cause to report now, if any.
    fn after(&mut self, asked: Asked, now: Instant) -> Option<String> {
        let cause = match asked {
            Asked::Nothing => {
                self.unreachable_since = None;
                return None;
            }
            Asked::Merged => {
                *self = Self::default();
                return None;
            }
            Asked::Failed(cause) => cause,
            Asked::Unreachable(cause) => {
                let since = *self.unreachable_since.get_or_insert(now);
                if now.duration_since(since) < REPORT_UNREACHABLE_AFTER {
                    return None;
                }
                cause
            }
        };
        (!std::mem::replace(&mut self.warned, true)).then_some(cause)
    }
}

/// Asks the writer of each dataset this instance replicates for files to
/// merge, and merges them, one merge at a time, for as long as it is polled.
pub(crate) async fn merge_for_writers(df: Arc<DataFusion>) {
    let mut reported: HashMap<String, Reported> = HashMap::new();
    loop {
        tokio::time::sleep(ASK_EVERY).await;
        let mut datasets: Vec<String> = df
            .accelerated_table_names()
            .await
            .iter()
            .map(ToString::to_string)
            .collect();
        // Several instances ask in different orders, so they start apart.
        datasets.shuffle(&mut rand::rng());
        let mut asked_of = HashSet::new();
        // A writer with more due answers again at once.
        while !datasets.is_empty() {
            let mut more = Vec::new();
            for dataset in datasets {
                let Some(writer) = writer_elsewhere(&df, &dataset) else {
                    continue;
                };
                let Ok(store) = staging_store(&df, &dataset, None).await else {
                    continue;
                };
                if !store.merges_on_other_instances() {
                    continue;
                }
                let asked = merge_once(&df, &dataset, store.as_ref()).await;
                if asked == Asked::Merged {
                    more.push(dataset.clone());
                }
                asked_of.insert(dataset.clone());
                let report = reported.entry(dataset.clone()).or_default();
                if let Some(cause) = report.after(asked, Instant::now()) {
                    tracing::warn!("{}", merge_failed_message(&dataset, &writer, &cause));
                }
            }
            datasets = more;
        }
        reported.retain(|dataset, _| asked_of.contains(dataset));
    }
}

fn merge_failed_message(dataset: &str, writer: &str, cause: &str) -> String {
    format!(
        "Dataset '{dataset}' (cayenne) could not merge files for instance '{writer}', so that instance merges them itself. Queries and writes are not affected. Cause: {cause}"
    )
}

/// Asks `dataset`'s writer for files, merges them and returns them.
async fn merge_once(df: &DataFusion, dataset: &str, store: &dyn AcceleratedStore) -> Asked {
    let merge = match take(df, dataset).await {
        Ok(Some(merge)) => merge,
        Ok(None) => return Asked::Nothing,
        Err(cause) => return Asked::Unreachable(cause),
    };
    let merged = match store.run_handed_out_merge(&merge).await {
        Ok(Some(merged)) => merged,
        Ok(None) => return Asked::Nothing,
        Err(error) => return Asked::Failed(error.to_string()),
    };
    let sent = match find_publisher(df, dataset) {
        Ok(Destination::At { id, endpoint, tls }) => {
            let change = Change::ReplaceFiles(merged.into());
            send_change_to(dataset, &id, &endpoint, tls, change, None).await
        }
        // This instance became the writer.
        Ok(Destination::Here) => return Asked::Nothing,
        Err(error) => Err(error),
    };
    match sent.map(|answer| answer.sent) {
        Ok(Sent::Committed { .. } | Sent::AlreadyCommitted { .. } | Sent::Conflict { .. }) => {
            Asked::Merged
        }
        Ok(Sent::Refused { reason } | Sent::OutOfOrder { reason, .. }) => Asked::Failed(reason),
        Err(Error::NotSent { cause, .. } | Error::OutcomeUnknown { cause, .. }) => {
            Asked::Failed(cause)
        }
        Err(error) => Asked::Failed(error.to_string()),
    }
}

/// Takes files to merge from `dataset`'s writer, or says why it did not answer.
async fn take(df: &DataFusion, dataset: &str) -> Result<Option<Vec<u8>>, String> {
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
        assert_eq!(reported.after(lost(), at(0)), None);
        assert_eq!(reported.after(lost(), at(59)), None);
        assert_eq!(reported.after(Asked::Nothing, at(60)), None);
        assert_eq!(
            reported.after(lost(), at(61)),
            None,
            "an answer starts the wait again"
        );
        assert_eq!(reported.after(lost(), at(121)), Some("refused".to_string()));
        assert_eq!(reported.after(failed(), at(122)), None);
        assert_eq!(reported.after(Asked::Merged, at(123)), None);
        assert_eq!(
            reported.after(failed(), at(124)),
            Some("disk full".to_string())
        );
        assert_eq!(reported.after(Asked::Nothing, at(125)), None);
        assert_eq!(reported.after(failed(), at(126)), None);
    }
}
