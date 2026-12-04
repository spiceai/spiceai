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

//! Transactions across dataset logs.

use super::{
    Domain, invalid,
    registry::{
        DROPPED, ObjectNativeCatalog, REGISTRY, TableDeletionHolds, delete_under,
        registered_folders,
    },
    replay_state,
    slot::HeldReservation,
};
use crate::catalog::CatalogResult;
use cayenne_metastore_actions::proto;
use futures::TryStreamExt;
use object_store::{ObjectStore, ObjectStoreExt, PutMode, PutPayload, path::Path};
use prost::Message;
use std::{
    collections::{HashMap, HashSet},
    sync::Arc,
};

#[cfg(test)]
mod replay_tests;

/// A transaction's records under `transactions/<id>/`: the intent, created
/// before the first `Prepare`, and the decision, created if absent. Both are
/// [`proto::Intent`] and [`proto::Decision`] messages.
const INTENT: &str = "intent";
const DECISION: &str = "decision";

fn encode_decision(commit: bool) -> Vec<u8> {
    proto::Decision {
        outcome: if commit {
            proto::Outcome::Commit
        } else {
            proto::Outcome::Abort
        } as i32,
    }
    .encode_to_vec()
}

fn decode_decision(txn: &str, bytes: &[u8]) -> CatalogResult<bool> {
    let decision = proto::Decision::decode(bytes).map_err(invalid)?;
    match proto::Outcome::try_from(decision.outcome) {
        Ok(proto::Outcome::Commit) => Ok(true),
        Ok(proto::Outcome::Abort) => Ok(false),
        _ => Err(invalid(format!(
            "transaction {txn} has an unreadable decision (outcome {})",
            decision.outcome
        ))),
    }
}

/// The bytes of `transactions/<txn>/<name>`, or `None` when it does not exist.
async fn read_record(
    store: &Arc<dyn ObjectStore>,
    transactions: &Path,
    txn: &str,
    name: &str,
) -> CatalogResult<Option<bytes::Bytes>> {
    match store.get(&transactions.clone().join(txn).join(name)).await {
        Ok(object) => Ok(Some(object.bytes().await.map_err(invalid)?)),
        Err(object_store::Error::NotFound { .. }) => Ok(None),
        Err(error) => Err(invalid(error)),
    }
}

async fn read_intent(
    store: &Arc<dyn ObjectStore>,
    transactions: &Path,
    txn: &str,
) -> CatalogResult<Option<proto::Intent>> {
    read_record(store, transactions, txn, INTENT)
        .await?
        .map(|bytes| proto::Intent::decode(bytes).map_err(invalid))
        .transpose()
}

/// The recorded outcome of `txn`: `Some(true)` to commit.
pub(super) async fn read_decision(
    store: &Arc<dyn ObjectStore>,
    transactions: &Path,
    txn: &str,
) -> CatalogResult<Option<bool>> {
    read_record(store, transactions, txn, DECISION)
        .await?
        .map(|bytes| decode_decision(txn, &bytes))
        .transpose()
}

/// What a reader found of a transaction it holds prepared.
pub(super) enum Seen {
    /// Its decision commits, read while its intent exists.
    Commit,
    /// Its decision aborts.
    Abort,
    /// No decision is recorded yet: it has not committed.
    Undecided,
    /// Its records are gone, so every participant resolved it.
    Gone,
}

/// The outcome a reader holding `txn` prepared serves: its decision, then its
/// intent. The intent is removed only once every participant resolved, and
/// before the decision, so a decision read before an intent that is still
/// there is the transaction's one outcome, and an intent still there after no
/// decision was read means none was recorded then.
pub(super) async fn read_outcome(
    store: &Arc<dyn ObjectStore>,
    transactions: &Path,
    txn: &str,
) -> CatalogResult<Seen> {
    let decision = read_decision(store, transactions, txn).await?;
    if !intent_exists(store, transactions, txn).await? {
        return Ok(Seen::Gone);
    }
    Ok(match decision {
        Some(true) => Seen::Commit,
        Some(false) => Seen::Abort,
        None => Seen::Undecided,
    })
}

/// Record `commit` as the outcome of `txn` under `transactions` unless one is
/// recorded, and return the recorded outcome. Exactly one outcome is recorded
/// while the transaction's records exist.
async fn decide(
    store: &Arc<dyn ObjectStore>,
    transactions: &Path,
    txn: &str,
    commit: bool,
) -> CatalogResult<bool> {
    const ATTEMPTS: u32 = 8;
    let path = transactions.clone().join(txn).join(DECISION);
    let body = encode_decision(commit);
    let mut last = None;
    for attempt in 0..ATTEMPTS {
        if attempt > 0 {
            tokio::time::sleep(std::time::Duration::from_millis(50 << attempt.min(6))).await;
        }
        match store
            .put_opts(
                &path,
                PutPayload::from(body.clone()),
                PutMode::Create.into(),
            )
            .await
        {
            Ok(_) => return Ok(commit),
            Err(object_store::Error::AlreadyExists { .. }) => {}
            // Unknown whether it landed: read it back, or try again.
            Err(error) => {
                last = Some(error.to_string());
                continue;
            }
        }
        match read_decision(store, transactions, txn).await {
            Ok(Some(recorded)) => return Ok(recorded),
            // Removed between the create and the read: try again.
            Ok(None) => last = Some("the decision was removed while it was read".to_string()),
            Err(error) => last = Some(error.to_string()),
        }
    }
    Err(invalid(format!(
        "could not record the decision of transaction {txn}: {}",
        last.unwrap_or_default()
    )))
}

/// Whether `txn`'s intent exists.
async fn intent_exists(
    store: &Arc<dyn ObjectStore>,
    transactions: &Path,
    txn: &str,
) -> CatalogResult<bool> {
    match store
        .head(&transactions.clone().join(txn).join(INTENT))
        .await
    {
        Ok(_) => Ok(true),
        Err(object_store::Error::NotFound { .. }) => Ok(false),
        Err(error) => Err(invalid(error)),
    }
}

/// The outcome of `txn` its coordinator may report: the decision object, read
/// while the intent exists. The intent is written once, before any decision,
/// and removed before the decision, so a decision read before the intent is
/// seen is the transaction's only one. Once the intent is gone, a decision may
/// be one created after the records were removed, so this returns `None`: the
/// transaction was finished by another process.
async fn confirmed_outcome(
    store: &Arc<dyn ObjectStore>,
    transactions: &Path,
    txn: &str,
) -> CatalogResult<Option<bool>> {
    let Some(decision) = read_decision(store, transactions, txn).await? else {
        return Ok(None);
    };
    Ok(intent_exists(store, transactions, txn)
        .await?
        .then_some(decision))
}

/// One attempt to record `commit` as the outcome of `txn` create-if-absent,
/// returning the outcome its coordinator may report ([`confirmed_outcome`]).
/// An error leaves it unknown whether the create landed.
async fn try_decide(
    store: &Arc<dyn ObjectStore>,
    transactions: &Path,
    txn: &str,
    commit: bool,
) -> CatalogResult<Option<bool>> {
    match store
        .put_opts(
            &transactions.clone().join(txn).join(DECISION),
            PutPayload::from(encode_decision(commit)),
            PutMode::Create.into(),
        )
        .await
    {
        Ok(_) => Ok(intent_exists(store, transactions, txn)
            .await?
            .then_some(commit)),
        Err(object_store::Error::AlreadyExists { .. }) => {
            confirmed_outcome(store, transactions, txn).await
        }
        Err(error) => Err(invalid(error)),
    }
}

/// Record an abort of `txn` unless a decision is recorded, for a process that
/// took over a log holding it prepared and undecided, and return its outcome
/// ([`confirmed_outcome`]): `None` when its records are gone.
pub(super) async fn abort_unless_decided(
    store: &Arc<dyn ObjectStore>,
    transactions: &Path,
    txn: &str,
) -> CatalogResult<Option<bool>> {
    try_decide(store, transactions, txn, false).await
}

/// What a coordinator learned of its transaction's decision.
enum Decided {
    /// The transaction's decision.
    Recorded(bool),
    /// The records are gone: another process took the datasets over and
    /// finished the transaction.
    Finished,
    /// Storage did not confirm a decision before the deadline.
    Unrecorded(String),
}

/// Record `commit` as the outcome of `txn`, retrying until `deadline`; a commit
/// not recorded by then is aborted instead, so the outcome is settled in
/// bounded time whenever storage answers. An attempt still waiting at the
/// deadline is abandoned: if its create lands later, it is refused by the
/// decision already recorded, or it is the decision the abort reads back.
async fn decide_by(
    store: &Arc<dyn ObjectStore>,
    transactions: &Path,
    txn: &str,
    commit: bool,
    deadline: tokio::time::Instant,
) -> Decided {
    // Attempts to record the abort once the deadline has passed, and how long
    // each may wait for storage.
    const ABORT_ATTEMPTS: u32 = 3;
    const ABORT_ATTEMPT_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(5);
    let mut wanted = commit;
    let mut aborts = 0;
    let mut attempt: u32 = 0;
    loop {
        let now = tokio::time::Instant::now();
        let limit = if now < deadline {
            deadline - now
        } else {
            ABORT_ATTEMPT_TIMEOUT
        };
        let attempted = tokio::time::timeout(limit, try_decide(store, transactions, txn, wanted))
            .await
            .unwrap_or_else(|_| Err(invalid("storage did not answer in time")));
        match attempted {
            Ok(Some(outcome)) => return Decided::Recorded(outcome),
            Ok(None) => return Decided::Finished,
            Err(error) => {
                if tokio::time::Instant::now() >= deadline {
                    if wanted {
                        wanted = false;
                    } else {
                        aborts += 1;
                        if aborts >= ABORT_ATTEMPTS {
                            return Decided::Unrecorded(error.to_string());
                        }
                    }
                }
            }
        }
        attempt += 1;
        let backoff = std::time::Duration::from_millis(50 << attempt.min(6));
        let now = tokio::time::Instant::now();
        let wait = if now < deadline {
            backoff.min(deadline - now)
        } else {
            backoff
        };
        tokio::time::sleep(wait).await;
    }
}

/// Resolve every prepared participant of `txn` on its `commit` outcome, in
/// participant order: `None` for a participant whose `Prepare` did not land.
/// The caller holds each participant's reservation.
async fn resolve_participants(
    txn: &str,
    participants: &[(HeldReservation, Option<Vec<String>>)],
    commit: bool,
) -> Vec<Option<CatalogResult<()>>> {
    futures::future::join_all(participants.iter().map(|(held, footprint)| async move {
        match footprint {
            Some(footprint) => Some(held.0.resolve(txn, footprint.clone(), commit).await),
            None => None,
        }
    }))
    .await
}

/// Each participant's log and the lease its coordinator prepared under, as the
/// intent records them, in participant order.
type ParticipantLogs = Vec<(Path, u64)>;

fn outcome_word(commit: bool) -> &'static str {
    if commit { "committed" } else { "aborted" }
}

/// A coordinator recorded `txn`'s outcome and could not apply it to a dataset
/// it still writes.
fn unapplied_outcome_message(txn: &str, commit: bool, error: &str) -> String {
    format!(
        "Cayenne object-native metastore recorded the outcome of transaction {txn} across datasets ({}) but could not apply it, so its datasets stop updating until spiced restarts, which applies it: {error}",
        outcome_word(commit)
    )
}

/// A coordinator recorded `txn`'s outcome while another instance took over
/// writing one of its datasets, which applies the outcome there itself.
fn taken_over_outcome_message(txn: &str, commit: bool) -> String {
    format!(
        "Cayenne object-native metastore recorded the outcome of transaction {txn} across datasets ({}), and another instance took over writing one of its datasets before this one applied it there; that instance applies the outcome when it takes the dataset over, so no restart is needed",
        outcome_word(commit)
    )
}

/// Where a participant whose `Resolve` did not land stands, read from storage.
enum Unresolved {
    /// Another instance took its log over (its head lease is past the one the
    /// coordinator prepared under), so the coordinator's `Resolve` can never
    /// land there; the new writer applies the outcome when it takes the log
    /// over. `settled` once it no longer holds the transaction prepared.
    TakenOver { settled: bool },
    /// Still written at the coordinator's lease, or unreadable: the outcome is
    /// not applied there.
    Unapplied,
}

async fn unresolved_state(
    store: &Arc<dyn ObjectStore>,
    log: &Path,
    lease: u64,
    txn: &str,
) -> Unresolved {
    match participant_state(store, log.clone(), txn).await {
        Ok((head_lease, holds)) if head_lease > lease => Unresolved::TakenOver { settled: !holds },
        _ => Unresolved::Unapplied,
    }
}

/// Report what resolving `txn` did and remove its records when nothing can
/// read them again. A participant taken over by another instance is settled by
/// that instance, which reads the outcome from the records when it takes the
/// log over: they go once every such participant no longer holds the
/// transaction prepared, at once or in the background, and otherwise at the
/// next catalog open ([`remove_if_finished`]). A participant left unapplied
/// keeps them for that recovery. With `forget` false (a `Prepare` whose
/// outcome is unknown may still land) they are kept in every case.
async fn after_resolve(
    store: &Arc<dyn ObjectStore>,
    transactions: &Path,
    txn: &str,
    commit: bool,
    resolved: Vec<Option<CatalogResult<()>>>,
    logs: &[(Path, u64)],
    forget: bool,
) -> Result<(), ()> {
    let mut unapplied = None;
    let mut taken_over = false;
    let mut unsettled = Vec::new();
    for (result, (log, lease)) in resolved.into_iter().zip(logs) {
        let Some(Err(error)) = result else {
            continue;
        };
        match unresolved_state(store, log, *lease, txn).await {
            Unresolved::TakenOver { settled } => {
                taken_over = true;
                if !settled {
                    unsettled.push(log.clone());
                }
            }
            Unresolved::Unapplied => {
                unapplied.get_or_insert(error);
            }
        }
    }
    if let Some(error) = unapplied {
        // The decision is durable, so the outcome stands; this process stops
        // changing the dataset until a reopen applies it.
        tracing::error!(
            "{}",
            unapplied_outcome_message(txn, commit, &error.to_string())
        );
        return Err(());
    }
    if taken_over {
        tracing::info!("{}", taken_over_outcome_message(txn, commit));
    }
    if !forget {
        return Ok(());
    }
    if unsettled.is_empty() {
        forget_logged(store, transactions, txn).await;
    } else {
        tokio::spawn(forget_once_settled(
            Arc::clone(store),
            transactions.clone(),
            txn.to_string(),
            unsettled,
        ));
    }
    Ok(())
}

/// How often, and how many times, a coordinator checks that the instances
/// that took its transaction's participants over have applied its outcome,
/// before it leaves the records to the next catalog open.
const SETTLE_POLL: std::time::Duration = std::time::Duration::from_millis(200);
const SETTLE_ATTEMPTS: u32 = 50;

async fn forget_once_settled(
    store: Arc<dyn ObjectStore>,
    transactions: Path,
    txn: String,
    logs: Vec<Path>,
) {
    for _ in 0..SETTLE_ATTEMPTS {
        let mut settled = true;
        for log in &logs {
            settled &= matches!(
                participant_state(&store, log.clone(), &txn).await,
                Ok((_, false))
            );
        }
        if settled {
            forget_logged(&store, &transactions, &txn).await;
            return;
        }
        tokio::time::sleep(SETTLE_POLL).await;
    }
    tracing::debug!(
        "Cayenne object-native metastore left the records of transaction {txn}, which another instance has not applied yet, for the next open to remove"
    );
}

async fn forget_logged(store: &Arc<dyn ObjectStore>, transactions: &Path, txn: &str) {
    if let Err(error) = forget_records(store, transactions, txn).await {
        tracing::debug!(
            "Cayenne object-native metastore left the records of resolved transaction {txn} for the next open to remove: {error}"
        );
    }
}

/// Finish `txn` once storage answers, for a coordinator that returned before
/// its outcome was recorded. Its deadline has passed, so it records an abort
/// unless a decision is recorded, resolves every participant it prepared, and
/// removes the records; it keeps the participants' reservations until then, so
/// other changes to them wait rather than being refused.
async fn finish_in_background(
    store: Arc<dyn ObjectStore>,
    transactions: Path,
    txn: String,
    participants: Vec<(HeldReservation, Option<Vec<String>>)>,
    logs: ParticipantLogs,
) {
    let mut attempt: u32 = 0;
    let commit = loop {
        match try_decide(&store, &transactions, &txn, false).await {
            Ok(Some(commit)) => break commit,
            Ok(None) => return,
            Err(error) => {
                attempt += 1;
                tracing::debug!(
                    "Cayenne object-native metastore could not yet record the outcome of transaction {txn}, retrying: {error}"
                );
                tokio::time::sleep(std::time::Duration::from_millis(100 << attempt.min(7))).await;
            }
        }
    };
    let resolved = resolve_participants(&txn, &participants, commit).await;
    drop(participants);
    if after_resolve(&store, &transactions, &txn, commit, resolved, &logs, true)
        .await
        .is_ok()
    {
        tracing::info!(
            "Cayenne object-native metastore recorded the outcome of transaction {txn} across datasets after its coordinator returned: {}",
            outcome_word(commit)
        );
    }
}

/// Remove `txn`'s records: the intent first, so a decision left by a failure
/// between the two is one with no intent, which [`remove_if_finished`] removes.
async fn forget_records(
    store: &Arc<dyn ObjectStore>,
    transactions: &Path,
    txn: &str,
) -> CatalogResult<()> {
    for name in [INTENT, DECISION] {
        match store
            .delete(&transactions.clone().join(txn).join(name))
            .await
        {
            Ok(()) | Err(object_store::Error::NotFound { .. }) => {}
            Err(error) => return Err(invalid(error)),
        }
    }
    Ok(())
}

/// A participant's log as storage holds it: its head lease, and whether it
/// holds `txn` prepared. A log that does not exist can take no `Prepare`.
async fn participant_state(
    store: &Arc<dyn ObjectStore>,
    log: Path,
    txn: &str,
) -> CatalogResult<(u64, bool)> {
    match store.head(&log.clone().join("head")).await {
        Ok(_) => {}
        Err(object_store::Error::NotFound { .. }) => return Ok((u64::MAX, false)),
        Err(error) => return Err(invalid(error)),
    }
    let (reader, opened) = object_store_occ::headlog::Reader::open(Arc::clone(store), log)
        .await
        .map_err(invalid)?;
    let lease = reader.state().head.lease;
    Ok((
        lease,
        replay_state(opened)?.state.prepared.contains_key(txn),
    ))
}

/// Whether every participant of `intent` is past the coordinator's lease, from
/// storage alone, and the participants still holding `txn` prepared.
async fn participants(
    store: &Arc<dyn ObjectStore>,
    intent: &proto::Intent,
    log: &impl Fn(&str) -> Path,
    txn: &str,
) -> CatalogResult<(bool, Vec<String>)> {
    let mut fenced = true;
    let mut prepared = Vec::new();
    for participant in &intent.participants {
        let (lease, holds) = participant_state(store, log(&participant.folder), txn).await?;
        fenced &= lease > participant.lease;
        if holds {
            prepared.push(participant.folder.clone());
        }
    }
    Ok((fenced, prepared))
}

/// Remove `txn`'s records when nothing can still need them, read from storage
/// alone: a decision is recorded, every participant's head lease is past the
/// lease the coordinator prepares under (so no `Prepare` of the coordinator's
/// can land), and no participant holds the transaction prepared. A decision with
/// no intent, created after the records were removed, goes too: no participant
/// holds the transaction prepared, so nothing applies it. `log` maps a
/// participant's folder to its log's prefix. Returns whether anything was
/// removed.
async fn remove_if_finished(
    store: &Arc<dyn ObjectStore>,
    transactions: &Path,
    log: &impl Fn(&str) -> Path,
    txn: &str,
) -> CatalogResult<bool> {
    let Some(intent) = read_intent(store, transactions, txn).await? else {
        let stray = read_record(store, transactions, txn, DECISION)
            .await?
            .is_some();
        if stray {
            forget_records(store, transactions, txn).await?;
        }
        return Ok(stray);
    };
    if read_decision(store, transactions, txn).await?.is_none() {
        return Ok(false);
    }
    let (fenced, prepared) = participants(store, &intent, log, txn).await?;
    if !fenced || !prepared.is_empty() {
        return Ok(false);
    }
    forget_records(store, transactions, txn).await?;
    Ok(true)
}

impl ObjectNativeCatalog {
    /// Commit publications on several datasets' logs as one transaction:
    /// write the intent, `Prepare` on every participant, decide by
    /// create-if-absent of the decision, then `Resolve` on every participant.
    /// Participants are reserved in folder order, so two transactions never
    /// wait on each other.
    pub(super) async fn commit_across(
        &self,
        mut groups: Vec<(Arc<Domain>, super::TransactionChanges<'_>)>,
    ) -> CatalogResult<()> {
        groups.sort_by(|(a, _), (b, _)| a.folder.cmp(&b.folder));
        let mut reservations = Vec::with_capacity(groups.len());
        for (domain, _) in &groups {
            reservations.push(HeldReservation::take(domain).await);
        }
        let txn = uuid::Uuid::now_v7().to_string();
        let deadline = tokio::time::Instant::now() + self.config.transaction_deadline;
        // The lease each log's writer writes it under now, which its `Prepare`
        // carries: a log taken over after it was opened is at a newer lease
        // than it was opened at, and another process's recovery takes a
        // participant whose head is past the intent's lease as taken over from
        // this coordinator. A log this process does not write keeps the lease
        // it was opened at; its `Prepare` is refused.
        let mut leases = Vec::with_capacity(groups.len());
        for (domain, _) in &groups {
            leases.push(
                domain
                    .reserved_writer_generation()
                    .await
                    .unwrap_or(domain.opened.lease),
            );
        }
        let intent = proto::Intent {
            participants: groups
                .iter()
                .zip(&leases)
                .map(|((domain, _), lease)| proto::Participant {
                    folder: domain.folder.clone(),
                    lease: *lease,
                })
                .collect(),
            deadline_unix_millis: (chrono::Utc::now()
                + chrono::Duration::from_std(self.config.transaction_deadline).map_err(invalid)?)
            .timestamp_millis(),
        };
        self.store
            .put_opts(
                &self.transactions.clone().join(txn.as_str()).join(INTENT),
                PutPayload::from(intent.encode_to_vec()),
                PutMode::Create.into(),
            )
            .await
            .map_err(invalid)?;
        let prepared = futures::future::join_all(
            groups
                .iter()
                .map(|(domain, publications)| domain.prepare(&txn, publications)),
        )
        .await;
        let all_prepared = prepared.iter().all(Result::is_ok);
        let mut prepare_error = None;
        let participants: Vec<(HeldReservation, Option<Vec<String>>)> = reservations
            .into_iter()
            .zip(prepared)
            .map(|(held, footprint)| match footprint {
                Ok(footprint) => (held, Some(footprint)),
                Err(error) => {
                    prepare_error.get_or_insert(error);
                    (held, None)
                }
            })
            .collect();
        let logs: ParticipantLogs = groups
            .iter()
            .zip(&leases)
            .map(|((domain, _), lease)| (self.log_of(&domain.folder), *lease))
            .collect();
        let commit = match decide_by(
            &self.store,
            &self.transactions,
            &txn,
            all_prepared,
            deadline,
        )
        .await
        {
            Decided::Recorded(commit) => commit,
            Decided::Finished => {
                return Err(invalid(format!(
                    "the outcome of transaction {txn} across datasets is unknown: another process took its datasets over and finished it; check whether its changes are visible before retrying"
                )));
            }
            Decided::Unrecorded(cause) => {
                tokio::spawn(finish_in_background(
                    Arc::clone(&self.store),
                    self.transactions.clone(),
                    txn.clone(),
                    participants,
                    logs,
                ));
                // Only the coordinator records a commit, so one it never
                // tried to record cannot be the outcome.
                if !all_prepared {
                    return Err(prepare_error.unwrap_or_else(|| {
                        invalid(format!("transaction {txn} across datasets was aborted"))
                    }));
                }
                tracing::warn!(
                    "Cayenne object-native metastore could not record the outcome of transaction {txn} across datasets before its deadline, so it reports the outcome as unknown, and changes to its datasets wait until spiced records it: {cause}"
                );
                return Err(invalid(format!(
                    "the outcome of transaction {txn} across datasets is unknown: it could not be recorded before its deadline ({cause}); check whether its changes are visible before retrying"
                )));
            }
        };
        let resolved = resolve_participants(&txn, &participants, commit).await;
        drop(participants);
        // Once every participant has resolved it, or been taken over by an
        // instance that resolves it, nothing reads the transaction's records
        // again. A participant whose `Prepare` did not land keeps them for
        // recovery: that `Prepare` may still land.
        let _ = after_resolve(
            &self.store,
            &self.transactions,
            &txn,
            commit,
            resolved,
            &logs,
            all_prepared,
        )
        .await;
        if commit {
            Ok(())
        } else {
            Err(prepare_error.unwrap_or_else(|| {
                invalid(format!(
                    "transaction {txn} across datasets was aborted, so none of its changes were applied"
                ))
            }))
        }
    }

    /// The prefix of the log in folder `folder`: the registry's for the empty
    /// folder, a dataset's otherwise.
    fn log_of(&self, folder: &str) -> Path {
        if folder.is_empty() {
            self.prefix.clone()
        } else {
            self.log_prefix(folder)
        }
    }

    /// Remove the logs no name refers to: a dataset dropped, or a create stopped
    /// before it was named. Only what is older than `reclaim_after` goes, since
    /// a newer one may belong to a process that took the registry over after this
    /// one opened it.
    ///
    /// Ages are measured on the store's clock alone: a log's time is the one the
    /// store stamped on its `dropped` marker, or on its newest object when it has
    /// none, against the time it stamped on the registry's head when this
    /// process took it over. The process's clock, and the time in a folder's
    /// name, may be off from the store's by more than `reclaim_after`.
    pub(super) async fn reclaim(&self) -> CatalogResult<()> {
        if self.config.access == super::Access::Replica {
            return Ok(());
        }
        let store_now = self
            .store
            .head(&self.prefix.clone().join("head"))
            .await
            .map_err(invalid)?
            .last_modified;
        let cutoff =
            store_now - chrono::Duration::from_std(self.config.reclaim_after).map_err(invalid)?;
        let mut removed = 0;
        // An entry that does not decode fails the reclaim: its folders must never
        // read as folders nothing names.
        let mut named = HashSet::new();
        for (dataset, entry) in self.registry.positions_under(REGISTRY).await {
            named.extend(registered_folders(&dataset, &entry)?);
        }
        let listed = self
            .store
            .list_with_delimiter(Some(&self.datasets))
            .await
            .map_err(invalid)?;
        for prefix in listed.common_prefixes {
            let Some(folder) = prefix.filename() else {
                continue;
            };
            if named.contains(folder) {
                continue;
            }
            let ended = match self.store.head(&prefix.clone().join(DROPPED)).await {
                Ok(marker) => Some(marker.last_modified),
                Err(object_store::Error::NotFound { .. }) => self
                    .store
                    .list(Some(&prefix))
                    .try_fold(None, |newest, meta| async move {
                        Ok(newest.max(Some(meta.last_modified)))
                    })
                    .await
                    .map_err(invalid)?,
                Err(error) => return Err(invalid(error)),
            };
            if ended.is_some_and(|ended| ended < cutoff) {
                delete_under(&self.store, &prefix).await?;
                removed += 1;
            }
        }
        if removed > 0 {
            tracing::debug!(
                "Cayenne object-native metastore removed {removed} dataset logs no dataset uses"
            );
        }
        Ok(())
    }

    /// Record `commit` as the outcome of `txn` unless one is recorded, and
    /// return the recorded outcome.
    async fn decide(&self, txn: &str, commit: bool) -> CatalogResult<bool> {
        decide(&self.store, &self.transactions, txn, commit).await
    }

    /// Finish every transaction a stopped process left behind. Opening the
    /// catalog took every log over, so the coordinator of each transaction under
    /// `transactions/` can prepare and decide nothing more: one with no decision
    /// is aborted, every participant holding it prepared is resolved from its
    /// decision, and its records are removed once storage shows no participant
    /// needs them ([`remove_if_finished`]).
    pub(super) async fn recover(&self) -> CatalogResult<()> {
        // A replica writes nothing: it serves what is prepared from each
        // transaction's decision instead (see `views`).
        if self.config.access == super::Access::Replica {
            return Ok(());
        }
        let listed = self
            .store
            .list_with_delimiter(Some(&self.transactions))
            .await
            .map_err(invalid)?;
        let mut finished = HashSet::new();
        for prefix in listed.common_prefixes {
            let Some(txn) = prefix.filename() else {
                continue;
            };
            self.finish(txn).await?;
            finished.insert(txn.to_string());
        }
        // Records survive while a log holds their transaction prepared, so a
        // prepared transaction without them means its outcome is lost.
        for domain in self.domains() {
            if domain.writer_generation().await.is_none() {
                continue;
            }
            if let Some((txn, _)) = domain
                .unresolved()
                .await
                .into_iter()
                .find(|(txn, _)| !finished.contains(txn))
            {
                return Err(invalid(format!(
                    "transaction {txn} is prepared on the dataset log '{}' but its records under `transactions/` are gone, so its outcome is unknown",
                    domain.folder
                )));
            }
        }
        Ok(())
    }

    /// Decide, resolve and remove `txn` as [`Self::recover`] describes.
    async fn finish(&self, txn: &str) -> CatalogResult<()> {
        let log = |folder: &str| self.log_of(folder);
        if let Some(intent) = read_intent(&self.store, &self.transactions, txn).await? {
            let (fenced, prepared) = participants(&self.store, &intent, &log, txn).await?;
            let decision = match read_decision(&self.store, &self.transactions, txn).await? {
                Some(commit) => Some(commit),
                None if fenced => Some(self.decide(txn, false).await?),
                None => None,
            };
            if let Some(commit) = decision {
                for domain in self.domains() {
                    // A log another instance writes is resolved by that instance.
                    if !prepared.contains(&domain.folder)
                        || domain.writer_generation().await.is_none()
                    {
                        continue;
                    }
                    for (_, footprint) in domain
                        .unresolved()
                        .await
                        .into_iter()
                        .filter(|(prepared, _)| prepared == txn)
                    {
                        let reservation = domain.inner.reserve().await;
                        domain.resolve(txn, footprint, commit).await?;
                        drop(reservation);
                        tracing::info!(
                            "Cayenne object-native metastore resolved transaction {txn}, left prepared when spiced stopped: {}",
                            if commit { "committed" } else { "aborted" }
                        );
                    }
                }
            }
        }
        if remove_if_finished(&self.store, &self.transactions, &log, txn).await? {
            tracing::debug!(
                "Cayenne object-native metastore removed the records of finished transaction {txn}"
            );
        }
        Ok(())
    }
}

/// Delete a dropped dataset's folder at `prefix`: its data through
/// `data_store`, its log through `store`, in batched requests, and its `dropped`
/// marker last. Returns the data files and bytes deleted.
async fn delete_dropped_folder(
    store: &Arc<dyn ObjectStore>,
    data_store: &Arc<dyn ObjectStore>,
    prefix: &Path,
) -> CatalogResult<(u64, u64)> {
    let marker = prefix.clone().join(DROPPED);
    let data = prefix.clone().join("data");
    let listed: Vec<object_store::ObjectMeta> = store
        .list(Some(prefix))
        .try_collect()
        .await
        .map_err(invalid)?;
    let (data_objects, log_objects): (Vec<_>, Vec<_>) = listed
        .into_iter()
        .filter(|meta| meta.location != marker)
        .partition(|meta| meta.location.prefix_matches(&data));
    let sizes: HashMap<Path, u64> = data_objects
        .iter()
        .map(|meta| (meta.location.clone(), meta.size))
        .collect();
    let data_deleted = crate::dataset_storage::delete_in_batches(
        data_store,
        data_objects.into_iter().map(|meta| meta.location).collect(),
    )
    .await;
    let log_deleted = crate::dataset_storage::delete_in_batches(
        store,
        log_objects.into_iter().map(|meta| meta.location).collect(),
    )
    .await;
    for outcome in [&data_deleted, &log_deleted] {
        if let Some(error) = &outcome.first_error {
            return Err(invalid(error));
        }
        if outcome.failed > 0 {
            return Err(invalid(format!(
                "{} object(s) were neither deleted nor reported absent",
                outcome.failed
            )));
        }
    }
    let files = u64::try_from(data_deleted.deleted.len()).unwrap_or(u64::MAX);
    let bytes = data_deleted
        .deleted
        .iter()
        .map(|path| sizes.get(path).copied().unwrap_or(0))
        .sum();
    match store.delete(&marker).await {
        Ok(()) | Err(object_store::Error::NotFound { .. }) => Ok((files, bytes)),
        Err(error) => Err(invalid(error)),
    }
}

impl ObjectNativeCatalog {
    /// Delete a dropped dataset's folder after `dropped_grace` and once no
    /// restore point or export holds its deletions. The marker goes last so a
    /// later open can resume deletion after a process stops.
    pub(super) fn reclaim_dropped_folder(
        &self,
        name: &str,
        folder: &str,
        readers: Vec<TableDeletionHolds>,
    ) {
        let store = Arc::clone(&self.store);
        let data_store = self.data_store();
        let prefix = self.log_prefix(folder);
        let grace = self.config.dropped_grace;
        let name = name.to_string();
        let folder = folder.to_string();
        let ddl = Arc::clone(&self.ddl);
        let dropping = Arc::clone(&self.dropping);
        dropping.lock().insert(folder.clone());
        tokio::spawn(async move {
            tokio::time::sleep(grace).await;
            let grace = grace.min(std::time::Duration::from_secs(1));
            while readers.iter().any(TableDeletionHolds::held) {
                tokio::time::sleep(grace.max(std::time::Duration::from_millis(100))).await;
            }
            // Under the DDL lock, so no create can take the folder while it goes.
            let _ddl = ddl.lock().await;
            if !dropping.lock().remove(&folder) {
                return;
            }
            match delete_dropped_folder(&store, &data_store, &prefix).await {
                Ok((files, bytes)) => {
                    crate::provider::maintenance_metrics::track_reclaimed(
                        &name,
                        crate::provider::maintenance_metrics::MaintenanceOp::RetiredDirSweep,
                        files,
                        bytes,
                        0,
                    );
                    tracing::debug!(
                        "Deleted the {files} object(s) of dataset '{name}''s dropped acceleration in '{prefix}'"
                    );
                }
                Err(error) => {
                    crate::provider::maintenance_metrics::track_maintenance(
                        &name,
                        crate::provider::maintenance_metrics::MaintenanceOp::RetiredDirSweep,
                        crate::provider::maintenance_metrics::MaintenanceOutcome::Failed,
                    );
                    tracing::warn!(
                        "Failed to delete the files of dataset '{name}''s dropped acceleration under '{prefix}', so they keep using storage until Spice deletes them at a start at least an hour after the drop; no data is lost. Cause: {error}"
                    );
                }
            }
        });
    }
    /// Whether all tables route to one log. Empty inputs share no commit work.
    /// Partitioned overwrite callers use this to retain prepared files whenever
    /// a cross-log attempt fails: its durable decision may already be a commit.
    #[must_use]
    pub fn tables_share_log<'a>(&self, tables: impl IntoIterator<Item = &'a str>) -> bool {
        let mut tables = tables.into_iter();
        let Some(first) = tables.next() else {
            return true;
        };
        let domain = self.for_table(first);
        tables.all(|id| Arc::ptr_eq(&domain, &self.for_table(id)))
    }

    /// Commit `overwrites` atomically: one record when the tables share a log,
    /// otherwise the intent protocol across their logs.
    /// # Errors
    /// Returns an error when an overwrite is invalid or the transaction cannot commit.
    pub async fn commit_overwrites(
        &self,
        overwrites: &[super::OverwriteCommit<'_>],
    ) -> CatalogResult<()> {
        let Some(first) = overwrites.first() else {
            return Ok(());
        };
        let domain = self.for_table(first.table_id);
        if overwrites
            .iter()
            .any(|overwrite| !Arc::ptr_eq(&self.for_table(overwrite.table_id), &domain))
        {
            let mut groups: Vec<(Arc<Domain>, Vec<&super::OverwriteCommit<'_>>)> = Vec::new();
            for overwrite in overwrites {
                let domain = self.for_table(overwrite.table_id);
                if let Some((_, entries)) = groups
                    .iter_mut()
                    .find(|(entry, _)| Arc::ptr_eq(entry, &domain))
                {
                    entries.push(overwrite);
                } else {
                    groups.push((domain, vec![overwrite]));
                }
            }
            return self
                .commit_across(
                    groups
                        .into_iter()
                        .map(|(domain, entries)| {
                            (domain, super::TransactionChanges::Overwrites(entries))
                        })
                        .collect(),
                )
                .await;
        }
        domain.commit_overwrites(overwrites).await
    }
    /// Discard every change buffered on the log that holds `table_id` and stop
    /// it until a background reopen reads back what committed. For a write that
    /// buffered changes for several tables in a deferred scope and failed before
    /// recording all of them: none of them may commit.
    pub async fn abandon_pending(&self, table_id: &str) {
        self.for_table(table_id).abandon_pending().await;
    }
    /// Whether a transaction across datasets is prepared, and not yet resolved,
    /// with `table_id` in its footprint: its commit would add the files its
    /// `Prepare` names, so nothing may reclaim them meanwhile.
    pub async fn has_prepared_transaction(&self, table_id: &str) -> bool {
        self.for_table(table_id)
            .unresolved()
            .await
            .iter()
            .any(|(_, footprint)| footprint.iter().any(|table| table == table_id))
    }
    /// Register a lookup-index run over the data files `files`, persisted at
    /// `run_key` (relative to the table's directory), unless one of them is
    /// gone or the file is retired. `in_flight` names the files this
    /// process's writes hold uncommitted, which are not gone. Returns whether
    /// it registered the run.
    /// # Errors
    /// Returns an error when the commit is not accepted, as when another
    /// instance has taken writing the table over.
    pub async fn register_index_run_covering(
        &self,
        run: &crate::metadata::IndexRunRecord,
        files: &[String],
        run_key: &str,
        in_flight: &std::collections::HashSet<String>,
    ) -> CatalogResult<bool> {
        self.for_table(&run.table_id)
            .register_index_run_covering(run, files, run_key, in_flight)
            .await
    }

    /// Unregister lookup-index run `run_name` of `index_key` and retire its
    /// file `run_key`, in one commit, once one of the data files `files` it
    /// covers is gone (`in_flight`, the files this process's writes hold
    /// uncommitted, are not). Returns whether the file is retired.
    /// # Errors
    /// Returns an error when the commit is not accepted, as when another
    /// instance has taken writing the table over.
    pub async fn retire_index_run(
        &self,
        table_id: &str,
        index_key: &str,
        run_name: &str,
        files: &[String],
        run_key: &str,
        in_flight: &std::collections::HashSet<String>,
    ) -> CatalogResult<bool> {
        let run = super::IndexRunFile {
            index_key,
            run_name,
            files,
            run_key,
        };
        Ok(self
            .retire_index_runs(table_id, &[run], in_flight)
            .await?
            .first()
            .copied()
            .unwrap_or(false))
    }

    /// [`Self::retire_index_run`] for every run of `runs`, in one commit, with
    /// one judgment of which data files are gone. Returns, per run, whether its
    /// file is retired.
    /// # Errors
    /// Returns an error when the commit is not accepted, as when another
    /// instance has taken writing the table over.
    pub async fn retire_index_runs(
        &self,
        table_id: &str,
        runs: &[super::IndexRunFile<'_>],
        in_flight: &std::collections::HashSet<String>,
    ) -> CatalogResult<Vec<bool>> {
        self.for_table(table_id)
            .retire_index_runs(table_id, runs, in_flight)
            .await
    }

    /// Retire `keys` of `table_id`, objects the orphan sweep found that no
    /// committed state names, in one commit; the retirement sweep deletes them
    /// after the retention. Returns the keys retired, or `None` while the log
    /// is stopped or a transaction reserves the table.
    /// # Errors
    /// Returns an error when the commit is not accepted, as when another
    /// instance has taken writing the table over.
    pub async fn retire_orphans(
        &self,
        table_id: &str,
        keys: &[String],
    ) -> CatalogResult<Option<Vec<String>>> {
        self.for_table(table_id)
            .retire_orphans(table_id, keys)
            .await
    }
    /// The time the store stamped on the head of the log that holds `table_id`
    /// when it was last written: the store's clock as of the table's latest
    /// commit or takeover, which the orphan sweep measures object ages against.
    /// # Errors
    /// Returns an error when the head cannot be read.
    pub async fn head_store_time(
        &self,
        table_id: &str,
    ) -> CatalogResult<chrono::DateTime<chrono::Utc>> {
        let domain = self.for_table(table_id);
        let prefix = self.log_of(&domain.folder);
        Ok(self
            .store
            .head(&prefix.join("head"))
            .await
            .map_err(invalid)?
            .last_modified)
    }
}

#[cfg(test)]
mod message_tests {
    #[test]
    fn an_unapplied_outcome_says_the_datasets_stop_until_a_restart() {
        assert_eq!(
            super::unapplied_outcome_message("t1", true, "storage is unavailable"),
            "Cayenne object-native metastore recorded the outcome of transaction t1 across datasets (committed) but could not apply it, so its datasets stop updating until spiced restarts, which applies it: storage is unavailable"
        );
    }

    #[test]
    fn a_taken_over_outcome_says_the_new_writer_applies_it_with_no_restart() {
        assert_eq!(
            super::taken_over_outcome_message("t1", false),
            "Cayenne object-native metastore recorded the outcome of transaction t1 across datasets (aborted), and another instance took over writing one of its datasets before this one applied it there; that instance applies the outcome when it takes the dataset over, so no restart is needed"
        );
    }
}
