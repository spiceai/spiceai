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

//! Buffered changes and publication.

use super::{
    super::{actions, state_reader},
    Head, Inner, NativeCatalogConfig, Pending, Stop, Unconfirmed, UnresolvedAttempt,
    fenced_message, invalid, not_saved_message, subject, unknown_outcome_message,
    unresolved_commit_message,
};
use crate::{
    catalog::{CatalogError, CatalogResult, SnapshotSequenceCommit},
    metadata::{DeleteFile, InlinedData, SnapshotFile},
};
use cayenne_metastore_actions::{Action, Kind, Record, proto};
use object_store_occ::headlog::{Error as LogError, Outcome, PreparedAttempt, Writer};
use prost::Message;
use std::sync::Arc;

/// What sending a commit came to.
pub(super) enum Sent {
    /// No head that names the commit's record was ever sent, so it is known
    /// not to have committed, and nothing sent can commit it later.
    NotSaved {
        cause: String,
        /// Whether the log has to be read back before it commits again: what
        /// failed was not a request to the store.
        reopen: bool,
    },
    /// What the head write came to, or why its outcome is unknown.
    Head(CatalogResult<Outcome>),
}

/// The wait before retry `retry` of a request, counted from 1: it doubles
/// from `base`.
fn retry_delay(base: std::time::Duration, retry: u32) -> std::time::Duration {
    base.saturating_mul(2_u32.pow(retry.min(6)))
}

/// Commit `record` with `writer`: upload the objects its head names, then
/// write the head. `attempt` is set as soon as a head that names the record
/// may be sent, so a caller that stops waiting, or a panic, leaves it set
/// exactly when the commit may have landed.
///
/// An upload that fails is sent again, up to `publish_attempts` times: no head
/// names its object yet, so nothing can have committed. Each retry prepares
/// the commit under a new attempt id, which cannot commit the changes twice:
/// preparing fails before it builds a head, and only the one attempt that
/// prepared is ever sent. An object an earlier one uploaded is named by no
/// head, and is collected once the log's floor passes the commit in its name.
///
/// A head write is different: an attempt whose answer was lost may have
/// landed, so only that attempt is resolved and sent again, the same bytes
/// under the same condition, and a transient store error neither loses nor
/// duplicates the commit. `Rejected` and `Fenced` are final: another writer
/// owns the log.
pub(super) async fn send_commit(
    writer: &mut Writer,
    record: &Record,
    attempt: &mut Option<PreparedAttempt>,
    config: &NativeCatalogConfig,
    dataset: &str,
) -> Sent {
    let attempts = config.publish_attempts;
    let payload = bytes::Bytes::from(record.encode_to_vec());
    let mut retry = 0;
    let prepared = loop {
        let error = match writer.prepare_group(vec![payload.clone()]).await {
            Ok(prepared) => break prepared,
            Err(error) => error,
        };
        let store_failed = matches!(error, LogError::Storage { .. });
        if !store_failed || retry == attempts {
            return Sent::NotSaved {
                cause: error.to_string(),
                reopen: !store_failed,
            };
        }
        retry += 1;
        let delay = retry_delay(config.retry_delay, retry);
        tracing::warn!(
            "{} could not upload a change to its state location ({error}), so the change is not saved yet and the upload is retried in {} ms (attempt {retry} of {attempts})",
            subject(dataset),
            delay.as_millis()
        );
        tokio::time::sleep(delay).await;
        // An instance that took the log over meanwhile has moved its head to
        // a later generation, at which no commit of this writer lands.
        if let Ok(Some(head)) = writer.changed_head().await
            && head.lease > writer.generation()
        {
            return Sent::Head(Ok(Outcome::Fenced {
                head_lease: head.lease,
            }));
        }
    };
    let prepared = &*attempt.insert(prepared);
    let mut outcome = writer.commit(prepared).await;
    for retry in 1..=attempts {
        let error = match outcome {
            Ok(Outcome::Unresolved) => "the outcome was unresolved".to_string(),
            Ok(final_outcome) => return Sent::Head(Ok(final_outcome)),
            Err(error) => error.to_string(),
        };
        let delay = retry_delay(config.retry_delay, retry);
        tracing::warn!(
            "{} could not confirm a commit ({error}), so it is checking whether the commit landed and retrying it in {} ms (attempt {retry} of {attempts})",
            subject(dataset),
            delay.as_millis()
        );
        tokio::time::sleep(delay).await;
        outcome = writer.resolve(prepared).await;
    }
    Sent::Head(outcome.map_err(invalid))
}

/// The action that records `files` as manifest rows of `snapshot_id`, refusing a
/// row of another table or snapshot. `upsert` replaces rows the snapshot already
/// names instead of refusing them.
pub(super) fn snapshot_manifest_action(
    table_id: &str,
    snapshot_id: &str,
    files: &[SnapshotFile],
    upsert: bool,
) -> CatalogResult<Action> {
    if files
        .iter()
        .any(|f| f.table_id != table_id || f.snapshot_id != snapshot_id)
    {
        return Err(invalid(format!(
            "snapshot file identity does not match snapshot '{snapshot_id}' of table '{table_id}'"
        )));
    }
    Ok(actions::add_files(table_id, snapshot_id, files, upsert))
}

pub(super) fn full_text_run_action(
    table: &str,
    run: &crate::metadata::IndexRunRecord,
) -> CatalogResult<Action> {
    if run.table_id != table || !crate::full_text_index::owns_index_key(&run.index_key) {
        return Err(invalid(format!(
            "full-text run identity does not match table '{table}'"
        )));
    }
    Ok(Action::new(Kind::AddIndexRun(proto::IndexRun {
        table_id: run.table_id.clone(),
        index_key: run.index_key.clone(),
        run_name: run.run_name.clone(),
        rows: run.row_count,
        size: run.size_bytes,
    })))
}

pub(super) fn add_lookup_run_actions(
    batch: &mut Vec<Action>,
    table: &str,
    files: &[crate::metadata::SnapshotFile],
    runs: &[crate::metadata::IndexRunRecord],
) -> CatalogResult<()> {
    for run in runs {
        if files.is_empty()
            || run.table_id != table
            || crate::full_text_index::owns_index_key(&run.index_key)
        {
            return Err(invalid(format!(
                "lookup-index run requires data files of table '{table}'"
            )));
        }
        batch.push(Action::new(Kind::AddIndexRun(proto::IndexRun {
            table_id: run.table_id.clone(),
            index_key: run.index_key.clone(),
            run_name: run.run_name.clone(),
            rows: run.row_count,
            size: run.size_bytes,
        })));
    }
    Ok(())
}

pub(super) fn add_manifest_actions(
    batch: &mut Vec<Action>,
    table: &str,
    snapshot: &str,
    manifest: crate::catalog::SnapshotManifest<'_>,
    upsert: bool,
) -> CatalogResult<()> {
    batch.push(snapshot_manifest_action(
        table,
        snapshot,
        manifest.files,
        upsert,
    )?);
    if !manifest.full_text_runs.is_empty() && manifest.files.is_empty() {
        return Err(invalid("full-text run requires data files".to_owned()));
    }
    for run in manifest.full_text_runs {
        batch.push(full_text_run_action(table, run)?);
    }
    add_lookup_run_actions(batch, table, manifest.files, manifest.lookup_runs)
}

impl Inner {
    /// A same-record scope owns its buffered change until its caller commits
    /// or discards it. An unrelated flush must not publish only the first leg
    /// of that scope's write.
    pub(super) fn ensure_exclusive_scope_mutation<'a>(
        buffers: impl IntoIterator<Item = &'a Pending>,
        dataset: &str,
    ) -> CatalogResult<()> {
        let current = crate::catalog::exclusive_write_scope();
        if buffers.into_iter().any(|buffer| {
            buffer.exclusive_scope.as_ref().is_some_and(|owner| {
                current
                    .as_ref()
                    .is_none_or(|scope| !Arc::ptr_eq(owner, scope))
            })
        }) {
            return Err(invalid(format!(
                "Failed to change dataset '{dataset}': another atomic write owns its buffered changes; retry after that write completes"
            )));
        }
        Ok(())
    }

    /// Only the owner after the whole write succeeds may publish its buffer.
    /// Sharing the receipt with a nested deferred scope does not give that
    /// scope permission to commit the outer write's first leg.
    pub(super) fn ensure_exclusive_scope_publication<'a>(
        buffers: impl IntoIterator<Item = &'a Pending>,
        dataset: &str,
    ) -> CatalogResult<()> {
        if buffers.into_iter().any(|buffer| {
            buffer
                .exclusive_scope
                .as_ref()
                .is_some_and(|owner| !crate::catalog::scope_may_publish(owner))
        }) {
            return Err(invalid(format!(
                "Failed to commit dataset '{dataset}': an atomic write owns its buffered changes; retry after that write completes"
            )));
        }
        Ok(())
    }

    /// Withdraw a failed same-record write before a reload or later commit
    /// could carry its delete without its replacement. Other still-buffered
    /// changes in this log are also refused, since they were applied on top of
    /// this scope's uncommitted state.
    pub(super) fn discard_same_record_scope(
        &mut self,
        table_id: &str,
        scope: &Arc<crate::catalog::ScopeChanges>,
    ) -> CatalogResult<()> {
        let pending = self.pending.iter().any(|buffer| {
            buffer.tables.contains(table_id)
                && buffer
                    .exclusive_scope
                    .as_ref()
                    .is_some_and(|owner| Arc::ptr_eq(owner, scope))
        });
        if !pending {
            return Ok(());
        }
        self.ensure_accepting()?;
        if self.in_flight.is_some() || self.unconfirmed.is_some() {
            return Err(invalid(format!(
                "Failed to discard the failed atomic write of dataset '{}': a catalog commit is still being resolved",
                self.dataset
            )));
        }
        self.go_on_without_unsaved(
            format!("the atomic write of dataset '{}' failed", self.dataset),
            false,
        );
        if !self.pending.is_empty() || self.stop.is_some() {
            return Err(invalid(format!(
                "Failed to discard the failed atomic write of dataset '{}': the catalog must finish recovery first",
                self.dataset
            )));
        }
        Ok(())
    }

    /// Buffer an applied record with the buffers it shares a table with, or
    /// commit it now outside a deferred scope.
    pub(super) async fn buffer(&mut self, record: Record) -> CatalogResult<()> {
        let mut tables = self.tables_of(&record.actions);
        // Creating or dropping a table changes which table a name refers to, which
        // table ids alone do not order: a create under a name whose drop is still
        // buffered must not commit first, or the log would hold the name twice. Such
        // a record therefore takes every buffered change with it.
        if record.actions.iter().any(|action| {
            matches!(
                action.kind,
                Some(Kind::CreateTable(_) | Kind::DropTable(_) | Kind::Unconverted(_))
            )
        }) {
            for buffer in &self.pending {
                tables.extend(buffer.tables.iter().cloned());
            }
        }
        // Keep the oldest matching buffer's storage. Rebuilding the group on
        // every append would copy all earlier actions and ids each time.
        let id = self.outcomes.allocate();
        let prior = self
            .pending
            .extract_if(.., |buffer| !buffer.tables.is_disjoint(&tables))
            .reduce(|mut older, newer| {
                if older.exclusive_scope.is_none() {
                    older.exclusive_scope.clone_from(&newer.exclusive_scope);
                }
                older.tables.extend(newer.tables);
                older.actions.extend(newer.actions);
                older.ids.extend(newer.ids);
                for scope in newer.scopes {
                    older.add_scope(scope);
                }
                older
            });
        let mut merged = if let Some(mut buffer) = prior {
            buffer.tables.extend(tables);
            buffer.actions.extend(record.actions);
            buffer.ids.push(id);
            buffer
        } else {
            Pending {
                tables,
                actions: record.actions,
                ids: vec![id],
                scopes: Vec::new(),
                exclusive_scope: None,
            }
        };
        if let Some(owner) = crate::catalog::exclusive_write_scope() {
            merged.exclusive_scope = Some(owner);
        }
        if let Some(scope) = crate::catalog::scope_changes() {
            merged.add_scope(scope);
        }
        // Outside a deferred scope a change is durable when its method returns.
        // Inside one it waits for the scope's acknowledgement point however large
        // or old it grows, so the position staged last shares its record; every
        // deferred scope ends at such a point.
        if self.immediate || !crate::catalog::commits_deferred() {
            return self.publish_buffers(vec![merged]).await;
        }
        crate::catalog::note_scope_change(&self.outcomes.changed, id, &merged.tables);
        self.pending.push(merged);
        Ok(())
    }

    /// The tables `actions` change: each action's table, and for a source
    /// position the table of the dataset its key names (`<store>/<dataset>`).
    /// `""` stands for a change no table owns.
    pub(super) fn tables_of(&self, actions: &[Action]) -> std::collections::BTreeSet<String> {
        actions
            .iter()
            .map(|action| match action.kind.as_ref() {
                Some(Kind::AdvanceSourcePosition(position)) => position
                    .source
                    .split_once('/')
                    .and_then(|(_, dataset)| {
                        self.reader
                            .state
                            .tables
                            .iter()
                            .find(|(_, table)| table.name == dataset)
                            .map(|(id, _)| id.clone())
                    })
                    .unwrap_or_default(),
                _ => action.table_id().unwrap_or_default().to_string(),
            })
            .collect()
    }

    /// Commit every buffered change as one record. Nothing that depends on a
    /// buffered change may be acknowledged before this returns `Ok`.
    pub(super) async fn flush(&mut self) -> CatalogResult<()> {
        // What a flush commits, and a checkpoint it writes, never holds a
        // one-change scope's uncommitted view.
        self.leave_held_view();
        // A replica buffers nothing, so it has nothing to commit.
        if self.stop == Some(Stop::Replica) && self.pending.is_empty() {
            return Ok(());
        }
        self.ensure_accepting()?;
        Self::ensure_scope_kept()?;
        Self::ensure_exclusive_scope_publication(&self.pending, &self.dataset)?;
        let buffers = std::mem::take(&mut self.pending);
        self.publish_buffers(buffers).await
    }

    /// Refuse the acknowledgement point of a deferred scope whose buffered
    /// changes were dropped: it would acknowledge what depends on them.
    pub(super) fn ensure_scope_kept() -> CatalogResult<()> {
        match crate::catalog::scope_changes() {
            Some(scope) => scope.ensure_kept(),
            None => Ok(()),
        }
    }

    /// Commit `buffers`, oldest first, as one record.
    async fn publish_buffers(&mut self, buffers: Vec<Pending>) -> CatalogResult<()> {
        self.leave_held_view();
        self.ensure_accepting()?;
        if buffers.is_empty() {
            return Ok(());
        }
        let ids: Vec<u64> = buffers
            .iter()
            .flat_map(|buffer| buffer.ids.iter().copied())
            .collect();
        let mut scopes = Vec::new();
        for buffer in &buffers {
            for scope in &buffer.scopes {
                if !scopes.iter().any(|held| Arc::ptr_eq(held, scope)) {
                    scopes.push(Arc::clone(scope));
                }
            }
        }
        let record = Record {
            committed_unix_ms: std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map_or(0, |since| {
                    u64::try_from(since.as_millis()).unwrap_or(u64::MAX)
                }),
            actions: buffers
                .into_iter()
                .flat_map(|buffer| buffer.actions)
                .collect(),
        };
        let result = self.publish_record(record, scopes).await;
        match &result {
            Ok(()) => self.outcomes.committed(ids),
            Err(error) => {
                let why = error.to_string();
                let buffered: Vec<u64> = self
                    .pending
                    .iter()
                    .flat_map(|buffer| buffer.ids.iter().copied())
                    .collect();
                self.outcomes.failed(ids.into_iter().chain(buffered), &why);
            }
        }
        result
    }

    /// Commit `record`, and stop the log unless it is accepted.
    /// `scopes` are the deferred scopes whose buffered changes `record`
    /// carries: each learns its changes were dropped if the log goes on
    /// without the record ([`super::Unconfirmed`]).
    async fn publish_record(
        &mut self,
        record: Record,
        scopes: Vec<Arc<crate::catalog::ScopeChanges>>,
    ) -> CatalogResult<()> {
        // Buffered changes are already applied on this node. If this record does
        // not commit, they must never be acknowledged: the log refuses all
        // further work until it is reopened from what did commit. Set before the
        // first await, so a cancelled caller leaves the log to be resolved too.
        // A replica has no writer and refuses here, before anything changes.
        if let Err(error) = self.writer() {
            // The buffers are out of the log already, so their changes are gone.
            let message = refusal_message(&error);
            for scope in scopes {
                scope.dropped_by(&message);
            }
            return Err(error);
        }
        self.stop = Some(Stop::Unresolved);
        // Until the record lands, the scopes whose changes it carries learn
        // they were dropped if the log goes on without it; a cancelled caller
        // leaves them to the recovery too, which reads from the head whether
        // an attempt that may have been sent landed before telling them.
        self.unconfirmed = Some(Unconfirmed {
            scopes,
            message: self.stop_message(Stop::Unresolved),
            attempt: None,
        });
        let sent = self.send(&record).await;
        self.sent(record, Vec::new(), sent).await
    }

    /// [`send_commit`] with this log's own writer.
    async fn send(&mut self, record: &Record) -> Sent {
        self.follow_head_features();
        let Self {
            head: Head::Writer(writer),
            unconfirmed: Some(unconfirmed),
            config,
            dataset,
            ..
        } = self
        else {
            return Sent::NotSaved {
                cause: "the head writer was not available for a commit".to_string(),
                reopen: true,
            };
        };
        send_commit(writer, record, &mut unconfirmed.attempt, config, dataset).await
    }

    /// Record what sending `record`, which carries the buffered changes `ids`,
    /// came to: it committed, it is known not to have, and either way the log
    /// accepts changes again, or the log stops until it is read back. The
    /// error is the one the writers of those changes get.
    /// [`Self::unconfirmed`] holds the attempt, when one may have landed.
    pub(super) async fn sent(
        &mut self,
        record: Record,
        ids: Vec<u64>,
        sent: Sent,
    ) -> CatalogResult<()> {
        let cause = match sent {
            Sent::Head(Ok(Outcome::Accepted { commit })) => {
                self.accepted(commit, record).await;
                self.outcomes.committed(ids);
                return Ok(());
            }
            // Another instance owns the log: normal when one takes over from
            // another, so it is reported, not raised as an error. Its reads keep
            // working once the committed state is reloaded.
            Sent::Head(Ok(outcome @ (Outcome::Fenced { .. } | Outcome::Rejected))) => {
                tracing::info!("{}", fenced_message(&self.dataset));
                self.stop = Some(Stop::Fenced);
                let message = format!(
                    "{} The change was not saved (the commit was {outcome:?}).",
                    fenced_message(&self.dataset)
                );
                let error = CatalogError::InvalidOperationNoSource {
                    message: message.clone(),
                };
                self.unconfirmed_by(&error);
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
                return Err(error);
            }
            Sent::NotSaved { cause, reopen } => {
                let message = not_saved_message(&self.dataset, &cause);
                tracing::warn!("{message}");
                let error = CatalogError::InvalidOperationNoSource {
                    message: message.clone(),
                };
                self.unconfirmed_by(&error);
                self.fail_all(ids, &message);
                self.go_on_without_unsaved(message, reopen);
                return Err(error);
            }
            Sent::Head(Ok(Outcome::Unresolved)) => "the outcome was unresolved".to_string(),
            Sent::Head(Err(error)) => error.to_string(),
        };
        self.unresolved_attempt = self
            .unconfirmed
            .as_ref()
            .and_then(|unconfirmed| unconfirmed.attempt.clone())
            .map(|attempt| UnresolvedAttempt { attempt, record });
        let error = self.unresolved(&cause);
        self.unconfirmed_by(&error);
        self.fail_all(ids, &error.to_string());
        Err(error)
    }

    /// Go on from what committed, after a commit known not to have landed:
    /// its changes, and the changes buffered after them, which were applied on
    /// top of them, are taken back, and each scope that buffered one learns it
    /// with `message`. Nothing is read from the store, and reads, which serve
    /// what committed, see no change.
    ///
    /// The log is read back instead, as after a commit whose outcome is
    /// unknown, when `reopen`, and while it holds a transaction across
    /// datasets prepared: the commit may have been the transaction's outcome,
    /// and only the reopen applies that from the recorded decision.
    fn go_on_without_unsaved(&mut self, message: String, reopen: bool) {
        if reopen || !self.readers_state().state.prepared.is_empty() {
            self.stop = Some(Stop::Unresolved);
            return;
        }
        if let Some(committed) = self.committed.take() {
            self.reader = committed;
        }
        self.revision += 1;
        self.stop = None;
        self.drop_unconfirmed(message, false);
    }

    /// Record `error`, the error this commit's caller gets, as the one the
    /// scopes it carried changes for are refused with if it does not land.
    pub(super) fn unconfirmed_by(&mut self, error: &CatalogError) {
        if let Some(unconfirmed) = &mut self.unconfirmed {
            unconfirmed.message = refusal_message(error);
        }
    }

    /// Record that `record` committed as `commit`, and accept changes again. The
    /// commit is acknowledged whatever happens to the checkpoint: a failed one
    /// leaves the batch index to grow until a later one lands.
    pub(super) async fn accepted(&mut self, commit: u64, record: Record) {
        self.stop = None;
        self.committed_record(commit, &record);
        // The record landed with every change it carried.
        self.unconfirmed = None;
        self.since_floor.push((commit, vec![record]));
        if let Err(error) = self.maybe_checkpoint().await {
            tracing::warn!(
                "Cayenne object-native catalog could not checkpoint, so its history keeps growing until a later checkpoint succeeds: {error}"
            );
        }
    }

    /// Commit a transaction's `Prepare` or `Resolve` now, as its own record,
    /// after every buffered change. A record whose guard fails is refused and
    /// leaves the state as it was.
    pub(super) async fn commit_now(&mut self, action: Action) -> CatalogResult<()> {
        self.ensure_accepting()?;
        self.flush().await?;
        // A `Resolve` that commits applies every prepared action.
        let (record, applied) = self.apply_next(vec![action], false).await?;
        applied.map_err(invalid)?;
        self.publish_buffers(vec![Pending {
            tables: std::collections::BTreeSet::new(),
            actions: record.actions,
            ids: Vec::new(),
            scopes: Vec::new(),
            exclusive_scope: None,
        }])
        .await
    }

    /// The actions that publish `publications` in one record.
    pub(super) fn publication_actions(
        &self,
        publications: &[crate::catalog::CatalogPublication<'_>],
    ) -> CatalogResult<Vec<Action>> {
        let mut batch = Vec::new();
        for publication in publications {
            if publication.joins_current_snapshot {
                return Err(invalid(format!(
                    "Table {} loads the protected snapshots its transactions publish, so their files do not join its current snapshot",
                    publication.table_id
                )));
            }
            if !publication.files.is_empty() {
                batch.push(snapshot_manifest_action(
                    publication.table_id,
                    publication.snapshot_id,
                    publication.files,
                    true,
                )?);
            }
            if !publication.full_text_runs.is_empty() && publication.files.is_empty() {
                return Err(invalid("full-text run requires data files".to_owned()));
            }
            for run in publication.full_text_runs {
                batch.push(full_text_run_action(publication.table_id, run)?);
            }
            add_lookup_run_actions(
                &mut batch,
                publication.table_id,
                publication.files,
                publication.lookup_runs,
            )?;
            batch.extend(self.conflict_batch(
                publication.delete_files.to_vec(),
                publication.table_id,
                publication.insert_pk_bytes,
                publication.insert_sequence,
                Some(SnapshotSequenceCommit {
                    snapshot_id: publication.snapshot_id.to_string(),
                    sequence_number: publication.snapshot_sequence,
                }),
            )?);
            if let Some(tombstone) = publication.inline_tombstone {
                batch.push(actions::inlined_delete(
                    tombstone,
                    &tombstone.inlined_id,
                    true,
                ));
            }
            if !publication.pending_durable_flips.is_empty() {
                batch.push(actions::set_published(
                    publication.table_id,
                    proto::Select::Listed,
                    publication.pending_durable_flips,
                    true,
                ));
            }
            if !publication.dirty_pk_bytes.is_empty() {
                batch.push(Action::new(Kind::MarkDirty(proto::AddKeys {
                    table_id: publication.table_id.to_string(),
                    keys: publication
                        .dirty_pk_bytes
                        .iter()
                        .map(|pk| proto::PkSeq {
                            pk: pk.clone(),
                            seq: publication.snapshot_sequence,
                        })
                        .collect(),
                })));
            }
        }
        Ok(batch)
    }
}

pub(super) fn rewrite_inline(
    table_id: &str,
    updated: &[InlinedData],
    deleted: &[String],
    require_present: bool,
) -> CatalogResult<Vec<Action>> {
    let mut batch = Vec::new();
    for entry in updated {
        if entry.table_id != table_id || entry.inlined_id.is_empty() {
            return Err(invalid(
                "updated inline row must match commit table and include an id",
            ));
        }
        batch.push(Action::new(Kind::UpdateInlinedData(
            proto::UpdateInlinedData {
                table_id: table_id.to_string(),
                id: entry.inlined_id.clone(),
                payload: entry.data_ipc.clone(),
                encoding: entry.encoding.to_recorded(),
                count: entry.record_count,
                require_present,
            },
        )));
    }
    if !deleted.is_empty() {
        batch.push(actions::remove_inlined(
            table_id,
            proto::Select::Listed,
            deleted,
        ));
    }
    Ok(batch)
}
impl Inner {
    pub(super) fn delete_batch(
        &self,
        files: &[DeleteFile],
    ) -> CatalogResult<(Option<String>, Vec<Action>)> {
        self.delete_batch_after_removal(files, &[])
    }
    pub(super) fn delete_batch_after_removal(
        &self,
        files: &[DeleteFile],
        removed_ids: &[String],
    ) -> CatalogResult<(Option<String>, Vec<Action>)> {
        let mut first_id = None;
        let mut batch = Vec::new();
        let mut seen = std::collections::BTreeMap::new();
        // Compared and recorded as the state keeps them.
        let files: Vec<DeleteFile> = files
            .iter()
            .map(|file| {
                let (path, path_is_relative) =
                    state_reader::stored_path(self.reader.anchor.as_deref(), &file.path);
                DeleteFile {
                    path,
                    path_is_relative,
                    ..file.clone()
                }
            })
            .collect();
        for file in &files {
            let table = self.table(&file.table_id)?;
            let existing = table
                .delete_files
                .values()
                .filter(|f| !removed_ids.contains(&f.id))
                .find(|f| f.path == file.path)
                .or_else(|| seen.get(&file.path));
            let entry = actions::dv(file);
            if let Some(existing) = existing {
                let mut compared = entry;
                compared.id.clone_from(&existing.id);
                if existing != &compared {
                    return Err(invalid(format!(
                        "delete file {} has conflicting metadata",
                        file.path
                    )));
                }
                if first_id.is_none() {
                    first_id = Some(existing.id.clone());
                }
            } else {
                let mut file = file.clone();
                file.delete_file_id = uuid::Uuid::now_v7().to_string();
                if first_id.is_none() {
                    first_id = Some(file.delete_file_id.clone());
                }
                seen.insert(file.path.clone(), actions::dv(&file));
                batch.extend(actions::add_delete_files(
                    &file.table_id,
                    std::slice::from_ref(&file),
                ));
            }
        }
        Ok((first_id, batch))
    }
    pub(super) fn conflict_batch(
        &self,
        mut files: Vec<DeleteFile>,
        table_id: &str,
        keys: &[Vec<u8>],
        insert_sequence: Option<i64>,
        snapshot: Option<SnapshotSequenceCommit>,
    ) -> CatalogResult<Vec<Action>> {
        if files.iter().any(|f| f.table_id != table_id) {
            return Err(invalid("delete file table does not match commit table"));
        }
        let reinsert_sequence = insert_sequence.filter(|_| !keys.is_empty());
        if !keys.is_empty() {
            if !files
                .iter()
                .any(|f| f.deletion_type == crate::metadata::DeletionType::KeyBased)
            {
                return Err(invalid("reinsert keys require a key-based delete file"));
            }
            if files
                .iter()
                .any(|f| reinsert_sequence.is_some_and(|sequence| sequence <= f.sequence_number))
            {
                return Err(invalid("insert sequence must exceed delete sequence"));
            }
        }
        for file in &mut files {
            file.reinsert_sequence = (file.deletion_type
                == crate::metadata::DeletionType::KeyBased)
                .then_some(reinsert_sequence)
                .flatten();
        }
        let (_, mut batch) = self.delete_batch(&files)?;
        if let Some(snapshot) = snapshot {
            batch.push(actions::set_group(
                table_id,
                &snapshot.snapshot_id,
                snapshot.sequence_number,
            ));
        }
        Ok(batch)
    }
    /// Whether a change to `table_id` is applied here but not yet committed.
    pub(super) fn has_uncommitted(&self, table_id: &str) -> bool {
        self.pending
            .iter()
            .any(|buffer| buffer.tables.contains(table_id) || buffer.tables.contains(""))
            || self.in_flight.as_ref().is_some_and(|flight| {
                flight.tables.contains(table_id) || flight.tables.contains("")
            })
    }
    /// Whether an unresolved transaction across datasets reserves `table_id`.
    pub(super) fn reserved(&self, table_id: &str) -> bool {
        self.reader
            .state
            .prepared
            .values()
            .any(|prepared| prepared.footprint.contains(table_id))
    }
    /// Stop the log for a commit whose outcome is unknown, and the error its
    /// caller gets. The lease's drop starts the background reopen.
    pub(super) fn unresolved(&mut self, cause: &str) -> CatalogError {
        self.stop = Some(Stop::Unresolved);
        tracing::warn!("{}", unresolved_commit_message(&self.dataset, cause));
        CatalogError::InvalidOperationNoSource {
            message: unknown_outcome_message(&self.dataset, cause),
        }
    }
}

/// The message a scope whose changes `error` dropped is refused with: the
/// error's own, as its caller read it.
fn refusal_message(error: &CatalogError) -> String {
    match error {
        CatalogError::InvalidOperationNoSource { message } => message.clone(),
        other => other.to_string(),
    }
}
