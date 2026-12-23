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

//! Group commit: one commit in flight at a time, carrying every buffered
//! change due when it begins.
//!
//! A write buffers its changes, then waits for the commit that carries them.
//! While a commit is in flight its head writer is lent to it
//! ([`super::Head::Lent`]), and other writes keep buffering; the next commit
//! carries everything they buffered meanwhile. So the number of commits no
//! longer grows with the number of concurrent writes.
//!
//! Each buffered change has an id. Every path that commits or drops buffered
//! changes records their outcome here: a group commit, a commit made at once
//! outside a deferred scope, a transaction's commit, and a reload that drops
//! what never committed. A write is acknowledged only once every change it
//! waited for is recorded as committed. A change with no recorded outcome
//! that is no longer buffered or in flight fails the write: it is never
//! taken as committed.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use futures::FutureExt;
use object_store_occ::headlog::{Outcome, PreparedAttempt, Writer};
use prost::Message;
use tokio::sync::Notify;

use super::{
    Domain, Head, Inner, Pending, Stop, Unconfirmed, UnresolvedAttempt, fenced_message, invalid,
    subject,
};
use crate::catalog::{CatalogError, CatalogResult};
use cayenne_metastore_actions::Record;

/// The outcome of each buffered change, by id. Ids count up for the life of
/// the dataset's log in this process, across reopens, so an id names one
/// change only.
///
/// Outcomes are kept as ranges of consecutive ids with the same outcome, and
/// none is dropped: a write may wait on any of them, and a group commit's ids
/// are consecutive, so the ranges grow with the failures, not the changes.
pub(super) struct BufferOutcomes {
    next: u64,
    /// By first id: the id past the range's last, and `None` for committed or
    /// `Some(message)` for changes that will never commit.
    decided: BTreeMap<u64, (u64, Option<Arc<str>>)>,
    /// Notified whenever an outcome is recorded.
    pub(super) changed: Arc<Notify>,
}

impl Default for BufferOutcomes {
    fn default() -> Self {
        Self {
            next: 1,
            decided: BTreeMap::new(),
            changed: Arc::new(Notify::new()),
        }
    }
}

impl BufferOutcomes {
    /// A new id for a buffered change.
    pub(super) fn allocate(&mut self) -> u64 {
        let id = self.next;
        self.next += 1;
        id
    }

    pub(super) fn committed(&mut self, ids: impl IntoIterator<Item = u64>) {
        self.record(ids, None.as_ref());
    }

    pub(super) fn failed(&mut self, ids: impl IntoIterator<Item = u64>, why: &str) {
        self.record(ids, Some(&Arc::from(why)));
    }

    /// The outcome recorded for `id`: `None` while it has none.
    pub(super) fn outcome(&self, id: u64) -> Option<&Option<Arc<str>>> {
        self.decided
            .range(..=id)
            .next_back()
            .filter(|(_, (end, _))| id < *end)
            .map(|(_, (_, outcome))| outcome)
    }

    /// Record `outcome` for each of `ids`. An outcome once recorded is final:
    /// an id already decided keeps its first outcome.
    fn record(&mut self, ids: impl IntoIterator<Item = u64>, outcome: Option<&Arc<str>>) {
        let mut any = false;
        for id in ids {
            if self.outcome(id).is_some() {
                continue;
            }
            self.insert(id, outcome);
            any = true;
        }
        if any {
            self.changed.notify_waiters();
        }
    }

    /// Insert the undecided `id`, joining the ranges on either side that end
    /// or start next to it with the same outcome.
    fn insert(&mut self, id: u64, outcome: Option<&Arc<str>>) {
        let same = |other: &Option<Arc<str>>| other.as_deref() == outcome.map(|why| &**why);
        let mut start = id;
        if let Some((&before, (end, kept))) = self.decided.range(..id).next_back()
            && *end == id
            && same(kept)
        {
            start = before;
        }
        let mut end = id + 1;
        if let Some((_, (after_end, kept))) = self.decided.get_key_value(&end)
            && same(kept)
        {
            let after_end = *after_end;
            self.decided.remove(&end);
            end = after_end;
        }
        self.decided.insert(start, (end, outcome.cloned()));
    }
}

/// The changes a commit in flight carries.
pub(super) struct InFlight {
    pub(super) tables: BTreeSet<String>,
    pub(super) ids: BTreeSet<u64>,
}

/// A commit in flight, holding the head writer lent to it.
struct Flight {
    record: Record,
    attempt: PreparedAttempt,
    writer: Box<Writer>,
    ids: Vec<u64>,
}

/// Whether a write's changes are committed yet.
enum Waited {
    Committed,
    Waiting { due: bool },
}

fn due_for(buffer: &Pending, table: Option<&str>) -> bool {
    table.is_none_or(|table| buffer.tables.contains(table) || buffer.tables.contains(""))
}

impl Inner {
    /// The ids of the changes a flush for `table` commits, buffered or in
    /// flight: every change of the table, and the changes no table owns.
    fn due_ids(&self, table: Option<&str>) -> BTreeSet<u64> {
        let mut ids: BTreeSet<u64> = self
            .pending
            .iter()
            .filter(|buffer| due_for(buffer, table))
            .flat_map(|buffer| buffer.ids.iter().copied())
            .collect();
        if let Some(flight) = &self.in_flight
            && table.is_none_or(|table| flight.tables.contains(table) || flight.tables.contains(""))
        {
            ids.extend(flight.ids.iter().copied());
        }
        ids
    }

    /// Where the changes `ids` stand. A change with no outcome that is
    /// neither buffered nor in flight was dropped without one recorded, so the
    /// write fails rather than be acknowledged.
    fn waited(&self, ids: &BTreeSet<u64>) -> CatalogResult<Waited> {
        let mut waiting = false;
        let mut due = false;
        for id in ids {
            match self.outcomes.outcome(*id) {
                Some(None) => {}
                Some(Some(why)) => {
                    return Err(CatalogError::InvalidOperationNoSource {
                        message: why.to_string(),
                    });
                }
                None => {
                    let buffered = self.pending.iter().any(|b| b.ids.contains(id));
                    let flying = self
                        .in_flight
                        .as_ref()
                        .is_some_and(|flight| flight.ids.contains(id));
                    if !buffered && !flying {
                        return Err(CatalogError::InvalidOperationNoSource {
                            message: format!(
                                "{} lost track of whether a change committed, so the write was not acknowledged; retry it.",
                                subject(&self.dataset)
                            ),
                        });
                    }
                    waiting = true;
                    due |= buffered;
                }
            }
        }
        Ok(if waiting {
            Waited::Waiting { due }
        } else {
            Waited::Committed
        })
    }

    /// Take the buffers due for `table` into one record, prepare its commit,
    /// and lend the head writer to it, so changes keep buffering while it is
    /// in flight. `None` when nothing is due.
    async fn begin_flight(&mut self, table: Option<&str>) -> CatalogResult<Option<Flight>> {
        self.ensure_accepting()?;
        self.writer()?;
        // The due changes are applied here and leave `pending` below. If the
        // caller stops waiting before the commit is prepared, they would stay
        // applied with nothing to commit them: the log stops first, as a
        // commit with an unknown outcome does, so a cancelled caller leaves it
        // to be reopened from what committed. Cleared once prepared.
        self.stop = Some(Stop::Unresolved);
        let (due, kept): (Vec<_>, Vec<_>) = std::mem::take(&mut self.pending)
            .into_iter()
            .partition(|buffer| due_for(buffer, table));
        self.pending = kept;
        if due.is_empty() {
            self.stop = None;
            return Ok(None);
        }
        let mut tables = BTreeSet::new();
        let mut ids = Vec::new();
        let mut actions = Vec::new();
        let mut scopes: Vec<Arc<crate::catalog::ScopeChanges>> = Vec::new();
        for buffer in due {
            tables.extend(buffer.tables);
            ids.extend(buffer.ids);
            actions.extend(buffer.actions);
            for scope in buffer.scopes {
                if !scopes.iter().any(|held| Arc::ptr_eq(held, &scope)) {
                    scopes.push(scope);
                }
            }
        }
        // Until the record lands, the scopes whose changes it carries learn
        // they were dropped if the log goes on without it, as for a commit
        // made under the lock ([`Inner::publish_record`]).
        self.unconfirmed = Some(Unconfirmed {
            scopes,
            message: self.stop_message(Stop::Unresolved),
            attempt: None,
        });
        let record = Record {
            committed_unix_ms: std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map_or(0, |since| {
                    u64::try_from(since.as_millis()).unwrap_or(u64::MAX)
                }),
            actions,
        };
        let prepared = self
            .writer_mut()?
            .prepare_group(vec![record.encode_to_vec().into()])
            .await;
        let attempt = match prepared {
            Ok(attempt) => {
                self.stop = None;
                attempt
            }
            Err(error) => {
                // Nothing was sent. The changes are applied here and will
                // never commit, so the log stops as an unknown outcome does,
                // and is reopened from what committed.
                let error = self.unresolved(&error.to_string());
                self.unconfirmed_by(&error);
                self.fail_all(ids, &error.to_string());
                return Err(error);
            }
        };
        // From here the attempt may land, even once the caller stops waiting:
        // the recovery reads from the head whether it did before telling the
        // scopes.
        if let Some(unconfirmed) = &mut self.unconfirmed {
            unconfirmed.attempt = Some(attempt.clone());
        }
        let Head::Writer(writer) = std::mem::replace(&mut self.head, Head::Lent) else {
            return Err(invalid("the head writer was not available for a commit"));
        };
        self.in_flight = Some(InFlight {
            tables,
            ids: ids.iter().copied().collect(),
        });
        Ok(Some(Flight {
            record,
            attempt,
            writer,
            ids,
        }))
    }

    /// Return the lent writer and record the commit's outcome.
    async fn end_flight(&mut self, flight: Flight, outcome: CatalogResult<Outcome>) {
        let Flight {
            record,
            attempt,
            writer,
            ids,
        } = flight;
        self.head = Head::Writer(writer);
        self.in_flight = None;
        let outcome = match outcome {
            Ok(outcome) => outcome,
            Err(error) => {
                self.unresolved_attempt = Some(UnresolvedAttempt { attempt, record });
                let error = self.unresolved(&error.to_string());
                self.unconfirmed_by(&error);
                self.fail_all(ids, &error.to_string());
                return;
            }
        };
        match outcome {
            Outcome::Accepted { commit } => {
                self.accepted(commit, record).await;
                self.outcomes.committed(ids);
            }
            Outcome::Unresolved => {
                self.unresolved_attempt = Some(UnresolvedAttempt { attempt, record });
                let error = self.unresolved("the outcome was unresolved");
                self.unconfirmed_by(&error);
                self.fail_all(ids, &error.to_string());
            }
            Outcome::Fenced { .. } | Outcome::Rejected => {
                tracing::info!("{}", fenced_message(&self.dataset));
                self.stop = Some(Stop::Fenced);
                let message = format!(
                    "{} The change was not saved (the commit was {outcome:?}).",
                    fenced_message(&self.dataset)
                );
                self.unconfirmed_by(&CatalogError::InvalidOperationNoSource {
                    message: message.clone(),
                });
                self.fail_all(ids, &message);
                // Known not to have landed: its scopes learn so at the reload.
                if let Some(unconfirmed) = &mut self.unconfirmed {
                    unconfirmed.attempt = None;
                }
                if let Err(error) = self.reload_committed(fenced_message(&self.dataset)).await {
                    tracing::debug!(
                        "{} could not reload its committed state yet, so its queries wait for a background retry: {error}",
                        subject(&self.dataset)
                    );
                }
            }
        }
    }

    /// A commit failed: its changes, and every change buffered after them,
    /// which this node applied on top of them, will never commit.
    fn fail_all(&mut self, ids: Vec<u64>, why: &str) {
        let buffered: Vec<u64> = self
            .pending
            .iter()
            .flat_map(|buffer| buffer.ids.iter().copied())
            .collect();
        self.outcomes.failed(ids.into_iter().chain(buffered), why);
    }

    /// What a flush with nothing left to wait for returns, as
    /// [`Self::flush`] and [`Self::flush_table`] do: a full flush on a replica
    /// succeeds, and otherwise a log that accepts no change refuses.
    fn flush_settled(&self, table: Option<&str>) -> CatalogResult<()> {
        if table.is_none() && self.stop == Some(Stop::Replica) {
            return Ok(());
        }
        self.ensure_accepting()
    }
}

impl Domain {
    /// Commit the changes due for `table` (every change when `None`), joining
    /// the commit in flight or the next one instead of committing alone.
    /// Returns once every change that was due when it was called committed.
    pub(super) async fn group_flush(&self, table: Option<&str>) -> CatalogResult<()> {
        let mut watched: Option<BTreeSet<u64>> = None;
        loop {
            let mut inner = self.inner.take_for_flush().await;
            let changed = Arc::clone(&inner.outcomes.changed);
            let notified = changed.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            // The acknowledgement point of a deferred scope whose buffered
            // changes were dropped is refused, as [`Inner::flush`] refuses it.
            Inner::ensure_scope_kept()?;
            let ids = watched.get_or_insert_with(|| {
                let mut ids = inner.due_ids(table);
                ids.extend(crate::catalog::scope_changes_due(&changed, table));
                ids
            });
            let due = match inner.waited(ids) {
                Ok(Waited::Waiting { due }) => due,
                // Settled: committed, or failed and answered here once, so a
                // retry later in the scope waits only for its own changes.
                settled => {
                    crate::catalog::forget_scope_changes(&changed, ids);
                    settled?;
                    return inner.flush_settled(table);
                }
            };
            if inner.in_flight.is_some() || !due {
                drop(inner);
                notified.await;
                continue;
            }
            let flight = match inner.begin_flight(table).await {
                Ok(Some(flight)) => flight,
                Ok(None) => continue,
                Err(error) => {
                    crate::catalog::forget_scope_changes(&changed, ids);
                    return Err(error);
                }
            };
            let lending = self.inner.lend();
            let attempts = inner.config.publish_attempts;
            let base = inner.config.retry_delay;
            let dataset = Arc::clone(&inner.dataset);
            drop(inner);
            let slot = Arc::clone(&self.inner);
            // Spawned, so a cancelled caller cannot strand the lent writer.
            let commit = tokio::spawn(async move {
                let mut flight = flight;
                // A panic while the commit is sent leaves its outcome unknown:
                // it is caught here, so the lent writer is returned and the
                // log stops as it does for an unresolved commit, then learns
                // the outcome from the head. Uncaught, the writer would stay
                // lent and the log could never commit again.
                let outcome = std::panic::AssertUnwindSafe(publish_lent(
                    &mut flight.writer,
                    &flight.attempt,
                    attempts,
                    base,
                    &dataset,
                ))
                .catch_unwind()
                .await
                .unwrap_or_else(|_| Err(invalid("the commit stopped while it was being sent")));
                {
                    let mut inner = slot.take_for_flush().await;
                    // Declared after the state, so it drops first, by a panic
                    // too: once the state is returned the next commit can
                    // start, and this would end that commit's lending.
                    let _lending = lending;
                    inner.end_flight(flight, outcome).await;
                    #[cfg(test)]
                    if let Some(hook) = slot.in_commit_return.lock().take() {
                        hook(&slot);
                    }
                }
                #[cfg(test)]
                {
                    let pause = slot.after_commit_return.lock().take();
                    if let Some(pause) = pause {
                        pause.await;
                    }
                }
            });
            if let Err(error) = commit.await {
                return Err(invalid(format!("a commit did not finish: {error}")));
            }
        }
    }
}

/// [`Inner::publish`] for a writer lent to a commit in flight: the same
/// retries of the same bytes under the same condition, without the state.
async fn publish_lent(
    writer: &mut Writer,
    attempt: &PreparedAttempt,
    attempts: u32,
    base: std::time::Duration,
    dataset: &str,
) -> CatalogResult<Outcome> {
    let mut outcome = writer.commit(attempt).await;
    for retry in 1..=attempts {
        let error = match outcome {
            Ok(Outcome::Unresolved) => "the outcome was unresolved".to_string(),
            Ok(final_outcome) => return Ok(final_outcome),
            Err(error) => error.to_string(),
        };
        let delay = base.saturating_mul(2_u32.pow(retry.min(6)));
        tracing::warn!(
            "{} could not confirm a commit ({error}), so it is checking whether the commit landed and retrying it in {} ms (attempt {retry} of {attempts})",
            subject(dataset),
            delay.as_millis()
        );
        tokio::time::sleep(delay).await;
        outcome = writer.resolve(attempt).await;
    }
    outcome.map_err(invalid)
}

#[cfg(test)]
mod tests {
    use super::BufferOutcomes;
    use std::collections::BTreeMap;
    use std::sync::Arc;

    /// The ranges answer every id as a plain map of ids to their first
    /// recorded outcome does, over seeded runs of commits and failures in
    /// any order, repeated ids included.
    #[test]
    fn outcome_ranges_match_a_map_of_first_outcomes() {
        for seed in 1..=200_u64 {
            let mut state = seed;
            let mut next = || {
                state ^= state << 13;
                state ^= state >> 7;
                state ^= state << 17;
                state
            };
            let mut outcomes = BufferOutcomes::default();
            let mut oracle: BTreeMap<u64, Option<Arc<str>>> = BTreeMap::new();
            for _ in 0..60 {
                let start = next() % 50 + 1;
                let ids: Vec<u64> = (start..start + next() % 6).collect();
                let outcome: Option<Arc<str>> = match next() % 3 {
                    0 => None,
                    1 => Some(Arc::from("refused")),
                    _ => Some(Arc::from("unknown")),
                };
                for id in &ids {
                    oracle.entry(*id).or_insert_with(|| outcome.clone());
                }
                match &outcome {
                    None => outcomes.committed(ids),
                    Some(why) => outcomes.failed(ids, why),
                }
            }
            for id in 0..=60 {
                assert_eq!(
                    outcomes.outcome(id),
                    oracle.get(&id),
                    "seed {seed}, id {id}"
                );
            }
        }
    }
}
