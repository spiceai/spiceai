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

use std::collections::VecDeque;
use std::panic::AssertUnwindSafe;
use std::sync::atomic::AtomicBool;
use std::sync::{Arc, Weak};
use std::time::{Duration, Instant, SystemTime};

use cache::Caching;
use data_components::cdc::{self, ChangesStream};
use datafusion::error::{DataFusionError, Result};
use futures::{FutureExt, Stream, StreamExt};
use runtime_acceleration::change_sink::batching::{CdcIngress, CoalescingLimits};
use runtime_acceleration::change_sink::{
    ChangeBatch, DurabilityObserver, Recovery, StorageDurability, Submission, WriteOptions,
    WriteReceipt,
};
use runtime_metrics::acceleration as metrics;
use runtime_status as status;
use tokio::sync::{RwLock, mpsc};

use super::{
    ApplyContext, CdcConfig, RefreshTask, SourceDurabilityObserver, StreamErrorType,
    flush_pending_source_commits, fold_committers, format_datafusion_error, handle_stream_error,
    is_unrecoverable_dynamodb_stream_error, join_pending_commit,
};
use crate::accelerated::refresh::Refresh;
use crate::accelerated::refresh_completion::{RefreshCompletion, RefreshRequestId};

type Committer = Box<dyn cdc::CommitChange + Send + Sync>;

/// One item from a CDC change stream: a change envelope, or the stream error
/// that stopped it.
pub(super) type ChangeStreamItem = Result<cdc::ChangeEnvelope, cdc::StreamError>;

/// A change stream item, or the panic that ended the source.
pub(super) type SourceItem = std::thread::Result<ChangeStreamItem>;

/// Most envelopes the consume loop takes from the source into one build group.
pub(super) const PREBUILD_GROUP_MAX_ENVELOPES: usize = 1024;

/// Most encoded bytes (`ChangeEnvelope::encoded_len`, the decode-free estimate)
/// the consume loop takes into one build group, so one group's build stays short
/// and the first envelope of a backlog is not held behind a large one.
pub(super) const PREBUILD_GROUP_MAX_BYTES: usize = 8 * 1024 * 1024;

fn cdc_item_budget_bytes(item: &ChangeStreamItem) -> usize {
    // `encoded_len` answers without forcing a build: a deferred envelope from a
    // schema-aware estimate of its buffered wire size, and an envelope built
    // ahead keeps answering with that same estimate.
    item.as_ref().map_or(0, cdc::ChangeEnvelope::encoded_len)
}

/// `first` plus whatever else `stream` has ready right now, without waiting,
/// as one [`cdc::prebuild_offloaded`] group of at most `max_envelopes`
/// envelopes and [`PREBUILD_GROUP_MAX_BYTES`]; whether the stream ended while
/// gathering; and the next source item, which must follow the group in source
/// order: an envelope that would push the group over the byte budget, or the
/// panic that ended the source.
///
/// The group grows only when `first` has a deferred batch to build, so an eager
/// source's envelopes reach the sink one at a time, as they arrive. An envelope
/// that alone exceeds the budget is still allowed when it is the only member of
/// the group.
pub(super) fn take_ready_group<S>(
    first: ChangeStreamItem,
    stream: &mut S,
    max_envelopes: usize,
) -> (Vec<ChangeStreamItem>, bool, Option<SourceItem>)
where
    S: Stream<Item = SourceItem> + Unpin,
{
    let needs_build = first
        .as_ref()
        .is_ok_and(|envelope| !envelope.is_materialized());
    let mut bytes = cdc_item_budget_bytes(&first);
    let mut group = vec![first];
    if !needs_build {
        return (group, false, None);
    }
    while group.len() < max_envelopes && bytes < PREBUILD_GROUP_MAX_BYTES {
        match stream.next().now_or_never() {
            Some(Some(Ok(item))) => {
                let item_bytes = cdc_item_budget_bytes(&item);
                // Check the combined size before appending. Two ready envelopes
                // each under the budget must not form an over-budget group; the
                // overflowing one starts the next group. An individually
                // oversized envelope is allowed only when alone.
                if bytes.saturating_add(item_bytes) > PREBUILD_GROUP_MAX_BYTES {
                    return (group, false, Some(Ok(item)));
                }
                bytes = bytes.saturating_add(item_bytes);
                group.push(item);
            }
            Some(Some(panic)) => return (group, false, Some(panic)),
            Some(None) => return (group, true, None),
            None => break,
        }
    }
    (group, false, None)
}

/// Metadata only. Accepted row buffers belong exclusively to the sink owner.
struct PendingSource {
    submission: Submission,
    receipt: Option<WriteReceipt>,
    committer: Committer,
    ready: bool,
    source_timestamp: Option<i64>,
}

impl PendingSource {
    async fn published(&mut self) -> Result<()> {
        if self.receipt.is_none() {
            self.receipt = Some(self.submission.wait().await?);
        }
        let receipt = self
            .receipt
            .as_ref()
            .ok_or_else(|| DataFusionError::Internal("Missing CDC write receipt".into()))?;
        receipt.published().await
    }
}

#[derive(Default)]
struct SourceGroup {
    committers: Vec<Committer>,
    ready: bool,
    changed: bool,
    source_timestamp: Option<i64>,
}

/// The next request to reload the served partitions, or `None` once every
/// trigger is dropped. Never resolves for a stream that takes no requests.
async fn next_reload(
    requests: &mut Option<mpsc::Receiver<RefreshRequestId>>,
) -> Option<RefreshRequestId> {
    match requests {
        Some(requests) => requests.recv().await,
        None => std::future::pending().await,
    }
}

/// How long a dataset waits before it reloads for the `attempt`th time in a row
/// to store a change its storage did not take. The first is made at once: the
/// reload itself waits until the storage can be read. It never gives up, since
/// the source keeps the changes until they are stored. The longest pause stays
/// well below the time a shared replication slot keeps the place of a table
/// whose dataset has not joined
/// (`postgres_replication::shared::DEFAULT_UNCLAIMED_RESERVATION_GRACE`): past
/// it, the dataset has to be loaded from the source again.
fn reload_pause(attempt: u32) -> Duration {
    Duration::from_secs(match attempt {
        0 | 1 => 0,
        2 => 5,
        3 => 10,
        4 => 20,
        5 => 40,
        6 => 60,
        _ => 120,
    })
}

async fn await_front(pending: &mut VecDeque<PendingSource>) -> Result<()> {
    match pending.front_mut() {
        Some(front) => front.published().await,
        None => std::future::pending().await,
    }
}

enum Event {
    Source(Option<SourceItem>),
    /// An item the consume loop already took from the source and built ahead.
    Built(ChangeStreamItem),
    Admission,
    Published(Result<()>),
    /// A request to reload the served partitions; `None` once no trigger remains.
    Reload(Option<RefreshRequestId>),
}

impl RefreshTask {
    pub(super) async fn consume_changes(
        &self,
        config: CdcConfig,
        refresh: Arc<RwLock<Refresh>>,
        changes_stream: ChangesStream,
        caching: Option<Weak<Caching>>,
        refresh_completion: Option<RefreshCompletion>,
        initial_load_completed: Arc<AtomicBool>,
    ) -> crate::accelerated::Result<()> {
        let dataset_name = self.dataset_name.clone();
        let labels = self.dataset_metric_labels.clone();
        let sql = refresh.read().await.display_sql();
        self.set_refresh_status(sql.as_deref(), status::ComponentStatus::Refreshing)
            .await;
        let sink = self.change_sink().await;
        let ingress = Arc::new(CdcIngress::new(
            &dataset_name,
            Arc::new(self.cdc_policy()),
            CoalescingLimits {
                max_inputs: config.max_coalesced_envelopes,
                max_bytes: config.max_coalesced_bytes,
                max_age: Duration::from_millis(config.max_coalesce_age_ms),
            },
        ));
        let observer = sink.capabilities().deferred_durability.then(|| {
            let observer = Arc::new(SourceDurabilityObserver::new(
                dataset_name.clone(),
                Arc::clone(&self.runtime_status),
            ));
            sink.set_durability_observer(Arc::clone(&observer) as Arc<dyn DurabilityObserver>);
            observer
        });
        #[cfg(test)]
        let write_context = util::session_state::session_context();
        #[cfg(test)]
        let state = write_context.state();
        let mut pending_commit = None;
        #[cfg(test)]
        let mut pending_finalize = None;
        let mut context = ApplyContext {
            refresh_sql: sql.as_deref(),
            dataset_name: &dataset_name,
            refresh: &refresh,
            metric_labels: &labels,
            caching: caching.as_ref(),
            refresh_completion: refresh_completion.as_ref(),
            initial_load_completed: &initial_load_completed,
            #[cfg(test)]
            write_ctx: &write_context,
            #[cfg(test)]
            write_session_state: &state,
            commit_timeout: config.commit_timeout,
            #[cfg(test)]
            pending_finalize: &mut pending_finalize,
            pending_commit: &mut pending_commit,
            deferred_commits: observer.as_ref(),
            not_stored: None,
        };
        // Whether a change that is sent again leaves each row in the table once.
        // A row with a key replaces the one stored before; without a key, only
        // a source position stored with every change keeps it from coming twice.
        let keyed = self.accelerator_has_primary_key();
        let mut replays_once = true;
        let mut source = AssertUnwindSafe(changes_stream).catch_unwind();
        let mut pending = VecDeque::new();
        let mut group = SourceGroup::default();
        let mut held: Option<cdc::ChangeEnvelope> = None;
        let mut built: VecDeque<ChangeStreamItem> = VecDeque::new();
        let mut carried: Option<SourceItem> = None;
        let mut source_ended = false;
        // Set once the acceleration declines the snapshot bulk append, so the rest
        // of that snapshot takes the sink without probing storage per envelope.
        // Only a decline is remembered: an acceptance is probed again once pending
        // writes have published, because those writes can make the table non-empty.
        let mut snapshot_bulk_declined = false;
        let mut received_timestamp = None;
        let mut metadata_flush_count = 0_u64;
        let mut reload_requests = self.reload_requests.lock().take();
        let mut reloads: Vec<RefreshRequestId> = Vec::new();
        // Bound source metadata as well as storage admission. Unaccepted
        // envelopes are one held envelope, or one group built ahead while the
        // sink applies, which takes no more than this limit leaves room for.
        let metadata_limit = config
            .prefetch_buffer
            .max(1)
            .saturating_add(config.max_coalesced_envelopes.max(1));

        loop {
            if source_ended
                && held.is_none()
                && built.is_empty()
                && carried.is_none()
                && pending.is_empty()
            {
                break;
            }
            let retained = pending
                .len()
                .saturating_add(group.committers.len())
                .saturating_add(
                    observer
                        .as_ref()
                        .map_or(0, |observer| observer.pending_count()),
                );
            if retained >= metadata_limit
                && pending.is_empty()
                && let Some(observer) = &observer
            {
                // Published-but-not-durable committers are source metadata too.
                // A durability barrier releases them before more rows are admitted.
                metadata_flush_count = metadata_flush_count.saturating_add(1);
                let trace_enabled = tracing::enabled!(
                    target: "changesink_diagnostic",
                    tracing::Level::DEBUG
                );
                let trace_start = (trace_enabled && metadata_flush_count <= 128).then(|| {
                    tracing::debug!(
                        target: "changesink_diagnostic",
                        dataset = %dataset_name,
                        sequence = metadata_flush_count,
                        pending_sources = pending.len(),
                        deferred_committers = observer.pending_count(),
                        retained,
                        metadata_limit,
                        received_commit_ms = ?received_timestamp,
                        "CDC metadata pressure flush started"
                    );
                    Instant::now()
                });
                if trace_enabled && metadata_flush_count == 129 {
                    tracing::debug!(
                        target: "changesink_diagnostic",
                        dataset = %dataset_name,
                        limit = 128,
                        "CDC metadata pressure trace limit reached; further flushes are not traced"
                    );
                }
                let flush_error = flush_pending_source_commits(
                    sink,
                    observer,
                    &dataset_name,
                    &self.runtime_status,
                )
                .await;
                if let Some(start) = trace_start {
                    tracing::debug!(
                        target: "changesink_diagnostic",
                        dataset = %dataset_name,
                        sequence = metadata_flush_count,
                        elapsed_ms = start.elapsed().as_secs_f64() * 1000.0,
                        deferred_committers = observer.pending_count(),
                        failed = flush_error.is_some(),
                        "CDC metadata pressure flush completed"
                    );
                }
                if let Some(unflushed) = flush_error {
                    let message = context.unflushed(unflushed);
                    self.set_refresh_status(
                        sql.as_deref(),
                        status::ComponentStatus::error_with_message(message),
                    )
                    .await;
                    break;
                }
                continue;
            }
            let mut admission = None;
            // A reload replaces the acceleration, so it waits for every accepted
            // write to publish; changes received meanwhile apply after it.
            let event = if !reloads.is_empty() && held.is_none() {
                if pending.is_empty() {
                    let Some(reloaded) = self.reload_served_partitions(&mut context).await else {
                        break;
                    };
                    if let Some(completion) = context.refresh_completion {
                        for id in reloads.drain(..) {
                            if reloaded {
                                completion.record(id);
                            } else {
                                completion.record_terminal_failure(id);
                            }
                        }
                    }
                    reloads.clear();
                    continue;
                }
                Event::Published(await_front(&mut pending).await)
            } else if let Some(envelope) = held.as_ref() {
                if !envelope.is_snapshot_rows() {
                    snapshot_bulk_declined = false;
                }
                let bulk_snapshot = envelope.is_snapshot_rows()
                    && !envelope.history_unavailable()
                    && !snapshot_bulk_declined
                    && {
                        let accepted = self.accelerator_takes_versioned_append().await;
                        snapshot_bulk_declined = !accepted;
                        accepted
                    };
                if bulk_snapshot {
                    if pending.is_empty() {
                        let Some(envelope) = held.take() else {
                            continue;
                        };
                        match self
                            .consume_snapshot(
                                &mut context,
                                envelope,
                                &mut source,
                                &mut built,
                                &mut carried,
                                source_ended,
                            )
                            .await
                        {
                            Ok((boundary, rows)) => {
                                if rows > 0 {
                                    self.update_last_updated_at();
                                    if let Some(cache) = context.caching.and_then(Weak::upgrade)
                                        && let Err(error) = cache
                                            .invalidate_for_refresh(context.dataset_name.clone())
                                            .await
                                        && !self.runtime_status.is_shutdown()
                                    {
                                        tracing::error!(
                                            "Failed to invalidate cached query plans and search results for dataset {} after a refresh, so they may reflect the previous data until they expire: {error}",
                                            context.dataset_name
                                        );
                                    }
                                }
                                // Re-enter source handling so heartbeats, readiness,
                                // and timestamps retain their normal treatment.
                                built.push_front(Ok(boundary));
                            }
                            Err(error) => {
                                self.source_error(&context, &error).await;
                                break;
                            }
                        }
                        continue;
                    }
                    Event::Published(await_front(&mut pending).await)
                } else if envelope.history_unavailable() {
                    if pending.is_empty() {
                        let Some(envelope) = held.take() else {
                            continue;
                        };
                        if !self.consume_rebuild(&mut context, envelope, &ingress).await {
                            break;
                        }
                        continue;
                    }
                    Event::Published(await_front(&mut pending).await)
                } else {
                    // reserve does not own `held`. Losing this select race to a
                    // completion cannot drop source rows or their committer.
                    tokio::select! {
                        biased;
                        result = await_front(&mut pending) => Event::Published(result),
                        permit = sink.reserve() => {
                            admission = Some(permit);
                            Event::Admission
                        }
                    }
                }
            } else if let Some(item) = built.pop_front() {
                Event::Built(item)
            } else if let Some(item) = carried.take() {
                Event::Source(Some(item))
            } else if source_ended || retained >= metadata_limit {
                Event::Published(await_front(&mut pending).await)
            } else {
                let receive_start = Instant::now();
                tokio::select! {
                    biased;
                    result = await_front(&mut pending) => Event::Published(result),
                    request = next_reload(&mut reload_requests) => Event::Reload(request),
                    item = source.next() => {
                        ingress.record_receive_wait(receive_start);
                        Event::Source(item)
                    },
                }
            };
            let event = match event {
                // While the sink applies a burst, build the deferred rows of this
                // envelope and of whatever else the source already has ready, so
                // the build overlaps that apply instead of adding to the next one.
                // An idle or lingering sink builds its burst in one handoff, so
                // envelopes then go to it unbuilt.
                Event::Source(Some(Ok(Ok(envelope))))
                    if ingress.is_applying() && !envelope.is_materialized() =>
                {
                    let room = metadata_limit
                        .saturating_sub(retained)
                        .clamp(1, PREBUILD_GROUP_MAX_ENVELOPES);
                    let (group, ended, next) = take_ready_group(Ok(envelope), &mut source, room);
                    source_ended |= ended;
                    carried = next;
                    built.extend(cdc::prebuild_offloaded(group).await);
                    continue;
                }
                event => event,
            };
            let result: Result<bool> = match event {
                Event::Admission => {
                    let permit = match admission {
                        Some(Ok(permit)) => permit,
                        Some(Err(error)) => {
                            let error = context.change_not_stored(error);
                            self.source_error(&context, &error).await;
                            break;
                        }
                        None => {
                            self.source_error(
                                &context,
                                &DataFusionError::Internal("Missing CDC admission permit".into()),
                            )
                            .await;
                            break;
                        }
                    };
                    let Some(envelope) = held.take() else {
                        continue;
                    };
                    let timestamp = (!envelope.is_heartbeat())
                        .then(|| envelope.source_commit_ts_ms())
                        .flatten();
                    let (committer, rows, ready, _, _) = envelope.into_lazy_parts();
                    let options = WriteOptions {
                        recovery: if committer.supports_deferral() {
                            Recovery::Replayable
                        } else {
                            Recovery::Durable
                        },
                        delete_batch_size: config.delete_subbatch_max.max(1),
                    };
                    let position = position_write(committer.as_ref());
                    replays_once &= keyed || position.is_some();
                    match permit.submit_with_position(
                        ChangeBatch::cdc_rows(rows, Arc::clone(&ingress)),
                        options,
                        position,
                    ) {
                        Ok(submission) => {
                            pending.push_back(PendingSource {
                                submission,
                                receipt: None,
                                committer,
                                ready,
                                source_timestamp: timestamp,
                            });
                            Ok(true)
                        }
                        Err(error) => Err(context.change_not_stored(error)),
                    }
                }
                Event::Published(Ok(())) => {
                    self.consume_published(&mut context, &mut pending, &mut group)
                        .await
                }
                Event::Published(Err(error)) => Err(context.change_not_stored(error)),
                Event::Reload(Some(id)) => {
                    reloads.push(id);
                    Ok(true)
                }
                Event::Reload(None) => {
                    reload_requests = None;
                    Ok(true)
                }
                Event::Source(None) => {
                    source_ended = true;
                    Ok(true)
                }
                Event::Source(Some(Err(_))) => Err(DataFusionError::Execution(
                    "CDC source stream panicked".into(),
                )),
                Event::Source(Some(Ok(Err(error)))) | Event::Built(Err(error)) => {
                    self.consume_source_error(&mut context, &mut pending, &mut group, &error)
                        .await
                }
                Event::Source(Some(Ok(Ok(envelope)))) | Event::Built(Ok(envelope)) => {
                    if !envelope.is_heartbeat()
                        && let Some(timestamp) = envelope.source_commit_ts_ms()
                    {
                        received_timestamp = Some(
                            received_timestamp
                                .map_or(timestamp, |previous: i64| previous.max(timestamp)),
                        );
                        metrics::CDC_RECEIVED_COMMIT_UNIX_TIME_MS
                            .record(received_timestamp.unwrap_or(timestamp), labels.dataset());
                        if let Some(now) = util::time::system_time_to_unix_ms(SystemTime::now()) {
                            #[expect(
                                clippy::cast_precision_loss,
                                reason = "arrival lag is a millisecond histogram"
                            )]
                            let lag = now.saturating_sub(timestamp).max(0) as f64;
                            metrics::CDC_SOURCE_ARRIVAL_LAG_MS.record(lag, labels.dataset());
                        }
                    }
                    if envelope.is_no_op_heartbeat()
                        && !envelope.history_unavailable()
                        && !envelope.is_snapshot_rows()
                    {
                        if envelope.is_dataset_ready() {
                            if let Some(last) = pending.back_mut() {
                                last.ready = true;
                            } else {
                                self.changes_are_stored(&context, StorageDurability::Durable);
                                self.signal_dataset_ready(&context).await;
                            }
                        }
                    } else {
                        held = Some(envelope);
                    }
                    Ok(true)
                }
            };
            match result {
                Ok(true) => {}
                Ok(false) => break,
                Err(error) => {
                    self.source_error(&context, &error).await;
                    break;
                }
            }
        }
        // A reload that will not run is answered as failed, so its caller does not
        // wait on a stream that has stopped.
        if let Some(requests) = reload_requests.as_mut() {
            requests.close();
            while let Ok(id) = requests.try_recv() {
                reloads.push(id);
            }
        }
        if let Some(completion) = context.refresh_completion {
            for id in reloads {
                completion.record_terminal_failure(id);
            }
        }
        // Dropped metadata is never acknowledged. Accepted storage work still
        // belongs to the sink and does not depend on these observers.
        drop(pending);
        drop(held);
        drop(built);
        drop(carried);
        if let Some(observer) = &observer
            && let Some(unflushed) =
                flush_pending_source_commits(sink, observer, &dataset_name, &self.runtime_status)
                    .await
        {
            let message = context.unflushed(unflushed);
            self.set_refresh_status(
                sql.as_deref(),
                status::ComponentStatus::error_with_message(message),
            )
            .await;
        }
        if let Some(commit) = context.pending_commit.take()
            && let Some(message) = join_pending_commit(
                commit,
                &dataset_name,
                self.runtime_status.is_shutdown(),
                config.commit_timeout,
            )
            .await
        {
            self.set_refresh_status(
                sql.as_deref(),
                status::ComponentStatus::error_with_message(message),
            )
            .await;
        }
        if source_ended && !self.runtime_status.is_shutdown() {
            tracing::warn!("Changes stream ended for dataset {dataset_name}");
        }
        // A dataset that a replay would give rows twice stays stopped, unless its
        // table refuses all work until a reload.
        if let Some(error) = context.not_stored.take()
            && !self.runtime_status.is_shutdown()
            && (replays_once
                || crate::accelerated::write::dual_write::cayenne_refuses_work_until_reload(
                    &self.accelerator,
                )
                .await)
        {
            self.reload_to_store_again(&error).await;
        }
        Ok(())
    }

    /// Whether the acceleration's table has a primary key.
    fn accelerator_has_primary_key(&self) -> bool {
        self.accelerator.constraints().is_some_and(|constraints| {
            !data_accelerator_api::get_primary_keys_from_constraints(
                constraints,
                &self.accelerator.schema(),
            )
            .is_empty()
        })
    }

    /// Nothing restarts a stream that stopped because the storage did not take
    /// a change (`error`). A dataset whose storage can reload it from what
    /// committed resumes the stream from there, and reports `Ready` only once
    /// it has stored what it missed; elsewhere it stays stopped until spiced
    /// restarts. The changes wait at the source meanwhile.
    async fn reload_to_store_again(&self, error: &DataFusionError) {
        // Before the request, so the reload cannot report `Ready` first.
        let attempt = self
            .runtime_status
            .mark_change_not_stored(&self.dataset_name);
        let pause = reload_pause(attempt);
        if crate::accelerated::write::dual_write::cayenne_reload_after_failed_change(
            &self.accelerator,
            error,
            pause,
        )
        .await
        {
            tracing::warn!(
                "Dataset {}: its acceleration location did not store a change, so the dataset reloads from the last change it stored and resumes from there (attempt {attempt}, in {} seconds). Queries are served meanwhile without the changes that follow.",
                self.dataset_name,
                pause.as_secs()
            );
        } else {
            self.runtime_status
                .clear_change_not_stored(&self.dataset_name);
        }
    }

    async fn source_error(&self, context: &ApplyContext<'_>, error: &DataFusionError) {
        self.set_refresh_status(
            context.refresh_sql,
            status::ComponentStatus::error_with_message(format_datafusion_error(error)),
        )
        .await;
        if !self.runtime_status.is_shutdown() {
            tracing::error!("Error writing change for {}: {error}", context.dataset_name);
        }
    }

    async fn consume_source_error(
        &self,
        context: &mut ApplyContext<'_>,
        pending: &mut VecDeque<PendingSource>,
        group: &mut SourceGroup,
        error: &cdc::StreamError,
    ) -> Result<bool> {
        // Preserve the error's source ordering without admitting control
        // metadata to the storage queue.
        while !pending.is_empty() {
            await_front(pending)
                .await
                .map_err(|error| context.change_not_stored(error))?;
            if !self.consume_published(context, pending, group).await? {
                return Ok(false);
            }
        }
        // A change the indexes could not take is not applied. Stop, as for a change the
        // sink could not build: the source position stays before it. Reading on would
        // commit a later position past it.
        if matches!(error, cdc::StreamError::Index(_)) {
            let reason = error.to_string();
            return Err(DataFusionError::Execution(format!(
                "Changes stream for {} stopped: {}. No later change is applied until the dataset reloads or spiced restarts. If an index or embedding model refused the change, fix that index or model, or remove it from the dataset.",
                context.dataset_name,
                reason.trim_end_matches('.')
            )));
        }
        // `DynamoDB` Streams advances its in-memory shard iterator when
        // `GetRecords` returns. A conversion failure is a connector error;
        // continuing would apply a later (even empty) batch and persist a
        // checkpoint past the failed record. Stop, as for `StreamError::Index`.
        // Other connectors keep the existing continue-on-error path.
        if is_unrecoverable_dynamodb_stream_error(error) {
            handle_stream_error(error, context.dataset_name);
            self.set_refresh_status(
                context.refresh_sql,
                status::ComponentStatus::error_with_message(format_datafusion_error(error)),
            )
            .await;
            return Ok(false);
        }
        if handle_stream_error(error, context.dataset_name) != StreamErrorType::Transient {
            self.set_refresh_status(
                context.refresh_sql,
                status::ComponentStatus::error_with_message(format_datafusion_error(error)),
            )
            .await;
        }
        Ok(true)
    }

    async fn consume_published(
        &self,
        context: &mut ApplyContext<'_>,
        pending: &mut VecDeque<PendingSource>,
        group: &mut SourceGroup,
    ) -> Result<bool> {
        let completed = pending
            .pop_front()
            .ok_or_else(|| DataFusionError::Internal("Missing CDC source completion".into()))?;
        let receipt = completed
            .receipt
            .ok_or_else(|| DataFusionError::Internal("Missing CDC source receipt".into()))?;
        group.committers.push(completed.committer);
        group.ready |= completed.ready;
        group.changed |= receipt.changed;
        group.source_timestamp = group.source_timestamp.max(completed.source_timestamp);
        if !receipt.batch_end {
            if pending.is_empty() {
                return Err(DataFusionError::Internal(
                    "CDC coalesced receipt is missing its final source observer".into(),
                ));
            }
            return Ok(true);
        }
        let group = std::mem::take(group);
        if group.changed {
            self.update_last_updated_at();
        }
        if let Some(callback) = &self.on_stream_batch_process_callback {
            let mut callback = callback.lock().await;
            callback().await;
        }
        if group.changed || group.ready {
            self.changes_are_stored(context, receipt.durability);
        }
        if group.ready {
            self.signal_dataset_ready(context).await;
        }
        if group.changed
            && let Some(cache) = context.caching.and_then(Weak::upgrade)
            && let Err(error) = cache
                .invalidate_for_refresh(context.dataset_name.clone())
                .await
            && !self.runtime_status.is_shutdown()
        {
            tracing::error!(
                "Failed to invalidate cached query plans and search results for dataset {} after a refresh, so they may reflect the previous data until they expire: {error}",
                context.dataset_name
            );
        }
        let acknowledged = self
            .acknowledge_published(
                context,
                fold_committers(group.committers),
                receipt.durability,
            )
            .await;
        if acknowledged && let Some(timestamp) = group.source_timestamp {
            metrics::CDC_APPLIED_COMMIT_UNIX_TIME_MS
                .record(timestamp, context.metric_labels.dataset());
            if let Some(now) = util::time::system_time_to_unix_ms(SystemTime::now()) {
                metrics::CDC_REPLICATION_LAG_MS.record(
                    now.saturating_sub(timestamp).max(0),
                    context.metric_labels.dataset(),
                );
            }
        }
        Ok(acknowledged)
    }

    async fn consume_rebuild(
        &self,
        context: &mut ApplyContext<'_>,
        envelope: cdc::ChangeEnvelope,
        ingress: &Arc<CdcIngress>,
    ) -> bool {
        if !self.prepare_rebuild(context).await {
            return false;
        }
        let no_op = envelope.is_no_op_heartbeat();
        let (committer, batch, ready, _, _) = match envelope.into_parts_offloaded().await {
            Ok(parts) => parts,
            Err(error) => {
                self.source_error(context, &DataFusionError::External(Box::new(error)))
                    .await;
                return false;
            }
        };
        if batch.rebuild_from_this_batch() {
            let data = batch.data_batch();
            let schema = data.schema();
            let rows = if data.num_rows() == 0 {
                Vec::new()
            } else {
                vec![data]
            };
            if !self.rebuild_from_batches(context, rows, schema).await {
                return false;
            }
            return self
                .run_finalize_side_effects(
                    context,
                    vec![committer],
                    ready,
                    StorageDurability::NotPromised,
                )
                .await;
        }
        if !self.rebuild_from_source(context).await {
            return false;
        }
        if no_op {
            if ready {
                self.changes_are_stored(context, StorageDurability::Durable);
                self.signal_dataset_ready(context).await;
            }
            return true;
        }
        let options = WriteOptions {
            recovery: if committer.supports_deferral() {
                Recovery::Replayable
            } else {
                Recovery::Durable
            },
            delete_batch_size: self.cdc_delete_subbatch_max(),
        };
        let sink = self.change_sink().await;
        let permit = match sink.reserve().await {
            Ok(permit) => permit,
            Err(error) => {
                let error = context.change_not_stored(error);
                self.source_error(context, &error).await;
                return false;
            }
        };
        let submission = match permit.submit_with_position(
            ChangeBatch::cdc_rows(cdc::LazyChangeBatch::ready(batch), Arc::clone(ingress)),
            options,
            position_write(committer.as_ref()),
        ) {
            Ok(submission) => submission,
            Err(error) => {
                let error = context.change_not_stored(error);
                self.source_error(context, &error).await;
                return false;
            }
        };
        let mut pending = VecDeque::from([PendingSource {
            submission,
            receipt: None,
            committer,
            ready,
            source_timestamp: None,
        }]);
        if let Err(error) = await_front(&mut pending).await {
            let error = context.change_not_stored(error);
            self.source_error(context, &error).await;
            return false;
        }
        match self
            .consume_published(context, &mut pending, &mut SourceGroup::default())
            .await
        {
            Ok(applied) => applied,
            Err(error) => {
                self.source_error(context, &error).await;
                false
            }
        }
    }
}

/// The committer's source position as the sink takes it, for a storage engine
/// that commits the position in the same record as the write.
fn position_write(
    committer: &(dyn cdc::CommitChange + Send + Sync),
) -> Option<runtime_acceleration::change_sink::PositionWrite> {
    let record = committer.record_position()?;
    Some(Box::pin(async move {
        record
            .await
            .map_err(|error| Box::new(error) as Box<dyn std::error::Error + Send + Sync>)
    }))
}
