// Copyright 2024-2026 The Spice.ai OSS Authors
// SPDX-License-Identifier: Apache-2.0

//! Follow a replicated copy without exposing a commit whose objects are still in transit.

use std::{
    collections::{HashSet, VecDeque},
    sync::{
        Arc, OnceLock,
        atomic::{AtomicBool, Ordering},
    },
};

use arc_swap::ArcSwap;
use cayenne_metastore_actions::{DatasetState, Record, state::SharedSet};
use futures::{StreamExt, TryStreamExt};
use object_store::{ObjectStore, ObjectStoreExt, path::Path};
use object_store_occ::headlog::{DEFAULT_READ_CONCURRENCY, Opened, Poll, Reader, RecordWithCommit};
use prost::Message;
use tokio::sync::{Mutex, RwLock};

use super::{Domain, ReplicatedLocation, invalid, read_failure, store_error};
use crate::{
    catalog::{CatalogError, CatalogResult, FollowedCommits},
    dataset_storage::object_key_of_url,
    metastore::state_reader::{DatasetStateReader, resolved_path},
};

const FOLLOW_PERIOD: std::time::Duration = std::time::Duration::from_secs(1);
const WAIT_WARNING_MS: u64 = 15 * 60 * 1000;
/// Maximum number of unserved commit states a follower keeps between polls.
const MAX_PENDING_COMMITS: usize = 256;
/// Age of the oldest unserved commit after which presence checks slow down.
const PRESENCE_BACKOFF_AFTER_MS: u64 = 60_000;
/// Minimum interval between presence check rounds during a long wait.
const PRESENCE_RETRY_INTERVAL_MS: u64 = 10_000;

pub(super) struct CopyDomain {
    location: ReplicatedLocation,
    ready: AtomicBool,
    follower: Mutex<Follower>,
    // Serializes publication with a provider's reload and scan capture.
    // The follower takes this only after all presence checks have returned.
    pub(super) publication: Arc<RwLock<()>>,
    confirmation: ArcSwap<Reader>,
    lag: parking_lot::Mutex<CopyLag>,
    warned_on_follow_failure: AtomicBool,
}

struct CopyLag {
    settled_ms: u64,
    waiting_ms: Option<u64>,
}

struct Follower {
    reader: Reader,
    served: u64,
    served_references: ReferenceKeys,
    pending: VecDeque<Commit>,
    oldest_unserved: Option<CommitTime>,
    // Skipping commits requires checking whole states until
    // one can be published, starting with the newest available state.
    resetting: bool,
    present: HashSet<Path>,
    warned_while_waiting: bool,
    absent: HashSet<Path>,
    last_presence_check_ms: Option<u64>,
    checked_presence_this_round: bool,
    presence_listing: PresenceListing,
}

enum PresenceListing {
    Idle,
    Pending,
}

struct Commit {
    number: u64,
    time: CommitTime,
    state: DatasetState,
    references: OnceLock<CommitReferences>,
}

// Adjacent states share the keys they keep, just as they share the file entries.
type ReferenceKeys = SharedSet<Arc<Path>>;

enum CommitReferences {
    Keys(ReferenceKeys),
    OutsideLocation { dataset: String, location: Arc<str> },
    Invalid(Arc<dyn std::error::Error + Send + Sync>),
}

#[derive(Clone, Copy)]
struct CommitTime {
    committed_ms: Option<u64>,
    waiting_since_ms: u64,
}

impl CommitTime {
    fn new(committed_ms: Option<u64>, published_ms: u64) -> Self {
        Self {
            committed_ms,
            waiting_since_ms: committed_ms.unwrap_or(published_ms),
        }
    }
}

impl Commit {
    fn apply(
        state: &DatasetState,
        entry: RecordWithCommit,
        published_ms: u64,
    ) -> CatalogResult<Self> {
        let mut state = state.clone();
        let records = super::domain::commit_records(entry.record.payload)?;
        let committed_ms = super::domain::commit_time(&records);
        for record in &records {
            state.apply(record).map_err(invalid)?;
        }
        if !state.unknown.is_empty() {
            return Err(invalid("unconverted actions in native catalog history"));
        }
        Ok(Self {
            number: entry.commit,
            time: CommitTime::new(committed_ms, published_ms),
            state,
            references: OnceLock::new(),
        })
    }

    fn reference_keys(
        &self,
        context: &DatasetStateReader,
        location: &ReplicatedLocation,
        previous: &ReferenceKeys,
    ) -> CatalogResult<&ReferenceKeys> {
        let cached = self.references.get_or_init(|| {
            #[cfg(test)]
            REFERENCE_COMPUTATIONS.with_borrow_mut(|counts| {
                if let Some(counts) = counts {
                    *counts.entry(self.number).or_default() += 1;
                }
            });
            match referenced_objects(context, location, &self.state) {
                Ok(mut keys) => {
                    let mut shared = previous.clone();
                    for key in previous {
                        if !keys.remove(key.as_ref()) {
                            shared.remove(key);
                        }
                    }
                    shared.extend(keys.into_iter().map(Arc::new));
                    CommitReferences::Keys(shared)
                }
                Err(CatalogError::CopyFilesOutsideLocation { dataset, location }) => {
                    CommitReferences::OutsideLocation { dataset, location }
                }
                Err(CatalogError::InvalidOperationCausedBy { source }) => {
                    CommitReferences::Invalid(source.into())
                }
                Err(error) => CommitReferences::Invalid(Arc::new(error)),
            }
        });
        match cached {
            CommitReferences::Keys(keys) => Ok(keys),
            CommitReferences::OutsideLocation { dataset, location } => {
                Err(CatalogError::CopyFilesOutsideLocation {
                    dataset: dataset.clone(),
                    location: Arc::clone(location),
                })
            }
            CommitReferences::Invalid(source) => Err(invalid(Arc::clone(source))),
        }
    }
}

impl CopyDomain {
    pub(super) async fn open(
        store: Arc<dyn ObjectStore>,
        prefix: Path,
        anchor: Option<Arc<str>>,
        dataset: &str,
        location: ReplicatedLocation,
    ) -> CatalogResult<(Self, DatasetState, usize)> {
        let (reader, opened) = Reader::open_copy(Arc::clone(&store), prefix.clone())
            .await
            .map_err(|error| match error {
                object_store_occ::headlog::Error::NotArrived { .. }
                | object_store_occ::headlog::Error::Storage {
                    source: object_store::Error::NotFound { .. },
                } => pending_open(dataset, &location),
                error => read_failure(error),
            })?;
        let replayed = opened.records.len();
        let history = history(opened, reader.published_ms())?;
        let mut context = DatasetStateReader::from_state(DatasetState::default(), store, prefix)
            .with_anchor(anchor);
        context.set_copy(dataset, Arc::new(location.clone()));
        let mut present = list_present(&context, &location, &history).await?;
        let mut pending = history;
        let empty = ReferenceKeys::new();
        let adopted = newest_complete(
            &pending,
            &context,
            &location,
            &empty,
            &present,
            dataset.is_empty(),
        )
        .await?
        .and_then(|index| pending.drain(..=index).next_back());
        let ready = adopted.is_some();
        let (number, state, served_references) = if let Some(commit) = adopted {
            let keys = commit.reference_keys(&context, &location, &empty)?.clone();
            (commit.number, commit.state, keys)
        } else {
            (0, DatasetState::default(), empty)
        };
        let oldest_unserved = oldest_waiting(&pending).map(|commit| commit.time);
        let skipped = trim_pending(&mut pending, MAX_PENDING_COMMITS);
        prune_presence(
            &mut present,
            &served_references,
            pending.iter(),
            &context,
            &location,
        );
        Ok((
            Self {
                location,
                ready: AtomicBool::new(ready),
                publication: Arc::new(RwLock::new(())),
                confirmation: ArcSwap::from_pointee(reader.clone()),
                lag: parking_lot::Mutex::new(CopyLag {
                    settled_ms: 0,
                    waiting_ms: oldest_unserved.map(|time| time.waiting_since_ms),
                }),
                warned_on_follow_failure: AtomicBool::new(false),
                follower: Mutex::new(Follower {
                    reader,
                    served: number,
                    served_references,
                    pending,
                    oldest_unserved,
                    resetting: !ready || skipped,
                    present,
                    warned_while_waiting: false,
                    absent: HashSet::new(),
                    last_presence_check_ms: None,
                    checked_presence_this_round: false,
                    presence_listing: PresenceListing::Idle,
                }),
            },
            state,
            replayed,
        ))
    }

    pub(super) fn location(&self) -> &ReplicatedLocation {
        &self.location
    }

    pub(super) fn ready(&self) -> bool {
        self.ready.load(Ordering::Acquire)
    }

    pub(super) fn not_ready(&self, dataset: &str) -> CatalogError {
        pending_open(dataset, &self.location)
    }

    pub(super) fn head(&self) -> Arc<Reader> {
        self.confirmation.load_full()
    }

    pub(super) fn lag(&self) -> std::time::Duration {
        self.lag_at(clock_ms())
    }

    fn lag_at(&self, now: u64) -> std::time::Duration {
        let lag = self.lag.lock();
        std::time::Duration::from_millis(
            lag.waiting_ms
                .map_or(lag.settled_ms, |ms| now.saturating_sub(ms)),
        )
    }

    pub(super) async fn advance(
        &self,
        domain: &Domain,
        served: u64,
        now: impl Fn() -> u64,
    ) -> CatalogResult<FollowedCommits> {
        let mut follower = self.follower.lock().await;
        follower.checked_presence_this_round = false;
        let context = Arc::clone(domain.inner.take().await.readers_state());
        self.poll_into_pending(&context, &mut follower).await?;
        self.lag.lock().waiting_ms = waiting_time(&follower);
        self.refresh_presence_listing(&context, &mut follower, now())
            .await?;
        self.serve_complete_commits(domain, &context, &mut follower, &now)
            .await?;
        let now = now();
        if !domain.is_registry() {
            self.warn_waiting(&context, &mut follower, domain.dataset_name(), now)
                .await?;
        }
        Ok(domain.inner.take().await.followed(served))
    }

    async fn poll_into_pending(
        &self,
        context: &DatasetStateReader,
        follower: &mut Follower,
    ) -> CatalogResult<()> {
        let mut reader = follower.reader.clone();
        let floor = reader.state().head.floor;
        let poll = match reader.poll_from(follower.served.max(floor)).await {
            Err(object_store_occ::headlog::Error::Storage {
                source: object_store::Error::NotFound { .. },
            }) => Poll::NotArrived,
            result => result.map_err(read_failure)?,
        };
        match poll {
            Poll::Records(entries) => {
                let mut base = follower
                    .pending
                    .back()
                    .map_or(&context.state, |commit| &commit.state)
                    .clone();
                let skip = entries.len().saturating_sub(MAX_PENDING_COMMITS);
                let mut commits = VecDeque::with_capacity(entries.len() - skip);
                let mut oldest_unserved = follower.oldest_unserved;
                for (i, entry) in entries.into_iter().enumerate() {
                    let commit = Commit::apply(&base, entry, reader.published_ms())?;
                    base = commit.state.clone();
                    oldest_unserved.get_or_insert(commit.time);
                    if i >= skip {
                        commits.push_back(commit);
                    }
                }
                let trimmed =
                    trim_pending(&mut follower.pending, MAX_PENDING_COMMITS - commits.len());
                follower.pending.append(&mut commits);
                follower.oldest_unserved = oldest_unserved;
                follower.reader = reader;
                if skip > 0 || trimmed {
                    follower.resetting = true;
                    prune_presence(
                        &mut follower.present,
                        &follower.served_references,
                        follower.pending.iter(),
                        context,
                        &self.location,
                    );
                }
            }
            Poll::Reopen => {
                match Reader::open_copy(Arc::clone(&context.store), context.prefix.clone()).await {
                    Ok((reader, opened)) => {
                        let old = &follower.reader.state().head;
                        let new = &reader.state().head;
                        if old.incarnation != new.incarnation {
                            return Err(invalid("reader observed a replaced or regressing log"));
                        }
                        if new.floor > follower.served
                            && new.commit >= old.commit
                            && new.floor >= old.floor
                        {
                            let mut pending = history(opened, reader.published_ms())?;
                            let oldest_unserved = follower
                                .oldest_unserved
                                .or_else(|| oldest_waiting(&pending).map(|commit| commit.time));
                            trim_pending(&mut pending, MAX_PENDING_COMMITS);
                            follower.present.clear();
                            follower.presence_listing = PresenceListing::Pending;
                            follower.pending = pending;
                            follower.oldest_unserved = oldest_unserved;
                            follower.reader = reader;
                            follower.resetting = true;
                        }
                    }
                    Err(object_store_occ::headlog::Error::NotArrived { .. }) => {}
                    Err(error) => return Err(read_failure(error)),
                }
            }
            Poll::Unchanged | Poll::NotArrived => {}
        }
        self.confirmation.store(Arc::new(follower.reader.clone()));
        Ok(())
    }

    async fn refresh_presence_listing(
        &self,
        context: &DatasetStateReader,
        follower: &mut Follower,
        check_at: u64,
    ) -> CatalogResult<()> {
        if matches!(follower.presence_listing, PresenceListing::Pending)
            && follower.presence_check_due(check_at)
        {
            follower.begin_presence_check(check_at);
            let mut present = list_present(context, &self.location, &follower.pending).await?;
            prune_presence(
                &mut present,
                &follower.served_references,
                follower.pending.iter(),
                context,
                &self.location,
            );
            follower.present = present;
            follower.presence_listing = PresenceListing::Idle;
        }
        Ok(())
    }

    async fn serve_complete_commits(
        &self,
        domain: &Domain,
        context: &DatasetStateReader,
        follower: &mut Follower,
        now: impl Fn() -> u64,
    ) -> CatalogResult<()> {
        let allow_empty = || self.ready() || domain.is_registry();
        if follower.resetting
            && let Some(index) = self
                .find_complete(context, follower, allow_empty(), now())
                .await?
        {
            self.publish(domain, context, follower, index, now())
                .await?;
            follower.resetting = false;
        }
        while !follower.resetting {
            let Some(commit) = follower.pending.front() else {
                break;
            };
            let keys = commit
                .reference_keys(context, &self.location, &follower.served_references)?
                .clone();
            let check_at = now();
            let index = if follower
                .check(context, keys.iter().map(AsRef::as_ref), check_at)
                .await?
                == 0
            {
                0
            } else if follower.pending.len() > 1
                && follower.presence_backed_off(check_at)
                && let Some(index) = self
                    .find_complete(context, follower, allow_empty(), check_at)
                    .await?
            {
                index
            } else {
                break;
            };
            self.publish(domain, context, follower, index, now())
                .await?;
        }
        Ok(())
    }

    async fn find_complete(
        &self,
        context: &DatasetStateReader,
        follower: &mut Follower,
        allow_empty: bool,
        now: u64,
    ) -> CatalogResult<Option<usize>> {
        let mut complete = newest_complete(
            &follower.pending,
            context,
            &self.location,
            &follower.served_references,
            &follower.present,
            allow_empty,
        )
        .await?;
        if complete.is_none() && follower.presence_check_due(now) {
            let mut keys = HashSet::new();
            let mut previous: Option<&ReferenceKeys> = None;
            for commit in &follower.pending {
                let base = previous.unwrap_or(&follower.served_references);
                match commit.reference_keys(context, &self.location, base) {
                    Ok(paths) => {
                        if previous.is_none_or(|keys| !paths.ptr_eq(keys)) {
                            keys.extend(
                                paths
                                    .iter()
                                    .filter(|key| !follower.present.contains(key.as_ref()))
                                    .cloned(),
                            );
                        }
                        previous = Some(paths);
                    }
                    Err(CatalogError::CopyFilesOutsideLocation { .. }) => {}
                    Err(error) => return Err(error),
                }
                tokio::task::yield_now().await;
            }
            follower
                .check(context, keys.iter().map(AsRef::as_ref), now)
                .await?;
            complete = newest_complete(
                &follower.pending,
                context,
                &self.location,
                &follower.served_references,
                &follower.present,
                allow_empty,
            )
            .await?;
        }
        Ok(complete)
    }

    async fn follow_in_background(&self, domain: &Domain, now: impl Fn() -> u64) {
        match self.advance(domain, 0, &now).await {
            Ok(_) | Err(CatalogError::CopyDatasetNotArrived { .. }) => {
                self.warned_on_follow_failure
                    .store(false, Ordering::Relaxed);
            }
            Err(error) => {
                if !self.warned_on_follow_failure.swap(true, Ordering::Relaxed) {
                    let message = follow_failure_warning(
                        domain.dataset_name(),
                        &self.location.configured_address,
                        error,
                    );
                    tracing::warn!("{message}");
                }
            }
        }
    }

    async fn warn_waiting(
        &self,
        context: &DatasetStateReader,
        follower: &mut Follower,
        dataset: &str,
        now: u64,
    ) -> CatalogResult<()> {
        if !follower.warned_while_waiting
            && let Some(commit) = oldest_waiting(&follower.pending)
            && let Some(time) = follower.oldest_unserved
            && now.saturating_sub(time.waiting_since_ms) >= WAIT_WARNING_MS
        {
            let keys = commit
                .reference_keys(context, &self.location, &follower.served_references)?
                .clone();
            let missing = if follower.presence_check_due(now) {
                follower
                    .check(context, keys.iter().map(AsRef::as_ref), now)
                    .await?
            } else {
                // Use the last observed misses while the next check is deferred.
                keys.iter()
                    .filter(|key| follower.absent.contains(key.as_ref()))
                    .count()
            };
            if let Some(message) = warning_message(
                dataset,
                &self.location.configured_address,
                time,
                now,
                missing,
            ) {
                follower.warned_while_waiting = true;
                tracing::warn!("{message}");
            }
        }
        Ok(())
    }

    async fn publish(
        &self,
        domain: &Domain,
        context: &DatasetStateReader,
        follower: &mut Follower,
        index: usize,
        now: u64,
    ) -> CatalogResult<()> {
        let commit = follower
            .pending
            .get(index)
            .ok_or_else(|| invalid("copy commit missing"))?;
        let referenced = commit
            .reference_keys(context, &self.location, &follower.served_references)?
            .clone();
        prune_presence(
            &mut follower.present,
            &referenced,
            follower.pending.iter().skip(index + 1),
            context,
            &self.location,
        );
        let _publish = self.publication.write().await;
        let mut inner = domain.inner.take().await;
        let commit = follower
            .pending
            .drain(..=index)
            .next_back()
            .ok_or_else(|| invalid("copy commit missing"))?;
        inner.adopt_copy(commit.state, commit.time.committed_ms);
        drop(inner);
        let was_ready = self.ready.swap(true, Ordering::Release);
        if !was_ready {
            domain
                .reopens
                .send_modify(|revision| *revision = revision.wrapping_add(1));
        }
        follower.served = commit.number;
        follower.served_references = referenced;
        follower.oldest_unserved = oldest_waiting(&follower.pending).map(|commit| commit.time);
        follower.warned_while_waiting = false;
        follower.presence_listing = PresenceListing::Idle;
        let mut lag = self.lag.lock();
        if was_ready && let Some(ms) = commit.time.committed_ms {
            lag.settled_ms = now.saturating_sub(ms);
        }
        lag.waiting_ms = waiting_time(follower);
        Ok(())
    }
}

fn oldest_waiting(pending: &VecDeque<Commit>) -> Option<&Commit> {
    // An empty log's synthetic root is not a commit.
    pending.iter().find(|commit| commit.number != 0)
}

fn waiting_time(follower: &Follower) -> Option<u64> {
    follower.oldest_unserved.map(|time| time.waiting_since_ms)
}

fn trim_pending(pending: &mut VecDeque<Commit>, limit: usize) -> bool {
    let drop_count = pending.len().saturating_sub(limit);
    pending.drain(..drop_count);
    pending.shrink_to(MAX_PENDING_COMMITS);
    drop_count > 0
}

fn clock_ms() -> u64 {
    u64::try_from(chrono::Utc::now().timestamp_millis()).unwrap_or_default()
}

fn follow_failure_warning(dataset: &str, location: &str, error: impl std::fmt::Display) -> String {
    format!(
        "Dataset '{dataset}' (cayenne) cannot follow the copy in '{location}', so queries keep the last version it served. Cause: {error}"
    )
}

fn warning_message(
    dataset: &str,
    location: &str,
    time: CommitTime,
    now: u64,
    missing: usize,
) -> Option<String> {
    if now.saturating_sub(time.waiting_since_ms) < WAIT_WARNING_MS || missing == 0 {
        return None;
    }
    let timestamp =
        chrono::DateTime::from_timestamp_millis(i64::try_from(time.waiting_since_ms).ok()?)?
            .to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
    let event = if time.committed_ms.is_some() {
        "committed"
    } else {
        "published"
    };
    let files = if missing == 1 { "file" } else { "files" };
    Some(format!(
        "Dataset '{dataset}' (cayenne) has waited 15 minutes for {missing} {files} of the version {event} at {timestamp} to arrive in '{location}'. Check bucket replication."
    ))
}

impl Follower {
    fn presence_backed_off(&self, now: u64) -> bool {
        waiting_time(self)
            .is_some_and(|waiting| now.saturating_sub(waiting) >= PRESENCE_BACKOFF_AFTER_MS)
    }

    fn presence_check_due(&self, now: u64) -> bool {
        self.checked_presence_this_round
            || !self.presence_backed_off(now)
            || self
                .last_presence_check_ms
                .is_none_or(|last| now.saturating_sub(last) >= PRESENCE_RETRY_INTERVAL_MS)
    }

    fn begin_presence_check(&mut self, now: u64) {
        if !self.checked_presence_this_round {
            self.absent.clear();
            self.checked_presence_this_round = true;
        }
        self.last_presence_check_ms = Some(now);
    }

    async fn check<'a>(
        &mut self,
        context: &DatasetStateReader,
        keys: impl IntoIterator<Item = &'a Path>,
        now: u64,
    ) -> CatalogResult<usize> {
        let keys = keys.into_iter();
        if !self.presence_check_due(now) {
            return Ok(keys.filter(|key| !self.present.contains(*key)).count());
        }
        let mut missing = 0;
        let candidates = keys
            .filter(|key| {
                if self.checked_presence_this_round && self.absent.contains(*key) {
                    missing += 1;
                    false
                } else {
                    !self.present.contains(*key)
                }
            })
            .cloned()
            .collect::<Vec<_>>();
        if candidates.is_empty() {
            return Ok(missing);
        }
        self.begin_presence_check(now);
        let mut reads = futures::stream::iter(candidates.into_iter().map(|key| async move {
            let result = context.store.head(&key).await;
            (key, result)
        }))
        .buffer_unordered(DEFAULT_READ_CONCURRENCY);
        let mut failure = None;
        while let Some((key, result)) = reads.next().await {
            match result {
                Ok(_) => {
                    self.present.insert(key);
                }
                Err(object_store::Error::NotFound { .. }) => {
                    self.absent.insert(key);
                    missing += 1;
                }
                Err(error) => {
                    failure.get_or_insert(error);
                }
            }
        }
        failure.map_or(Ok(missing), |error| Err(store_error(error)))
    }
}

impl Domain {
    pub(super) fn start_copy_following(self: &Arc<Self>) {
        if self.copy.is_none() || self.is_registry() {
            return;
        }
        let domain = Arc::downgrade(self);
        tokio::spawn(async move {
            loop {
                tokio::time::sleep(FOLLOW_PERIOD).await;
                let Some(domain) = domain.upgrade() else {
                    break;
                };
                if let Some(copy) = &domain.copy {
                    copy.follow_in_background(&domain, clock_ms).await;
                }
            }
        });
    }

    pub(super) async fn follow_copy(
        &self,
        copy: &CopyDomain,
        served: u64,
    ) -> CatalogResult<FollowedCommits> {
        if self.is_registry() {
            return copy.advance(self, served, clock_ms).await;
        }
        copy.head().confirm_head().await.map_err(read_failure)?;
        Ok(self.inner.take().await.followed(served))
    }
}

fn pending_open(dataset: &str, location: &ReplicatedLocation) -> CatalogError {
    if dataset.is_empty() {
        CatalogError::CopyCatalogNotArrived {
            location: Arc::clone(&location.configured_address),
        }
    } else {
        CatalogError::CopyDatasetNotArrived {
            dataset: dataset.to_string(),
            location: Arc::clone(&location.configured_address),
        }
    }
}

fn history(opened: Opened, published_ms: u64) -> CatalogResult<VecDeque<Commit>> {
    let mut state = DatasetState::default();
    if let Some(root) = opened.checkpoint_root {
        state
            .apply(&Record::decode(root).map_err(invalid)?)
            .map_err(invalid)?;
        if !state.unknown.is_empty() {
            return Err(invalid("unconverted actions in native catalog history"));
        }
    }
    let mut history = VecDeque::with_capacity(opened.records.len() + 1);
    history.push_back(Commit {
        number: opened.floor,
        time: CommitTime::new(None, published_ms),
        state,
        references: OnceLock::new(),
    });
    for entry in opened.records {
        let base = history
            .back()
            .ok_or_else(|| invalid("copy checkpoint missing"))?;
        history.push_back(Commit::apply(&base.state, entry, published_ms)?);
    }
    Ok(history)
}

async fn list_present(
    context: &DatasetStateReader,
    location: &ReplicatedLocation,
    history: &VecDeque<Commit>,
) -> CatalogResult<HashSet<Path>> {
    // The dataset's ordinary objects share its log prefix. A referenced cold
    // file can live in another prefix in the same replicated location.
    let mut prefixes = HashSet::new();
    if history.iter().any(|commit| !commit.state.tables.is_empty()) {
        prefixes.insert(context.prefix.clone());
    }
    for commit in history {
        for table in commit.state.tables.values() {
            for file in table.cold.values() {
                let url = match context.cold_file_url(&file.url) {
                    Err(CatalogError::CopyFilesOutsideLocation { .. })
                        if Some(commit.number) != history.back().map(|newest| newest.number) =>
                    {
                        continue;
                    }
                    result => result?,
                };
                let key = copy_key(context, location, &url, false)?;
                if !key.prefix_matches(&context.prefix) {
                    let mut parts = key.parts().collect::<Vec<_>>();
                    parts.pop();
                    prefixes.insert(Path::from_iter(parts));
                }
            }
        }
    }
    futures::stream::iter(prefixes)
        .map(|prefix| async move {
            context
                .store
                .list(Some(&prefix))
                .map_ok(|meta| meta.location)
                .try_collect::<Vec<_>>()
                .await
        })
        .buffer_unordered(DEFAULT_READ_CONCURRENCY)
        .try_fold(HashSet::new(), |mut present, paths| async move {
            present.extend(paths);
            Ok(present)
        })
        .await
        .map_err(store_error)
}

async fn newest_complete(
    history: &VecDeque<Commit>,
    context: &DatasetStateReader,
    location: &ReplicatedLocation,
    base: &ReferenceKeys,
    present: &HashSet<Path>,
    allow_empty: bool,
) -> CatalogResult<Option<usize>> {
    let mut previous = base;
    for (index, commit) in history.iter().enumerate().rev() {
        if allow_empty || !commit.state.tables.is_empty() {
            match commit.reference_keys(context, location, previous) {
                Ok(keys) => {
                    if keys.len() <= present.len()
                        && keys.iter().all(|key| present.contains(key.as_ref()))
                    {
                        return Ok(Some(index));
                    }
                    previous = keys;
                }
                Err(CatalogError::CopyFilesOutsideLocation { .. }) => {}
                Err(error) => return Err(error),
            }
            tokio::task::yield_now().await;
        }
    }
    Ok(None)
}

#[cfg(test)]
thread_local! {
    static REFERENCE_COMPUTATIONS: std::cell::RefCell<Option<std::collections::HashMap<u64, usize>>> =
        const { std::cell::RefCell::new(None) };
}

fn referenced_objects(
    context: &DatasetStateReader,
    location: &ReplicatedLocation,
    state: &DatasetState,
) -> CatalogResult<HashSet<Path>> {
    let mut paths = HashSet::new();
    for (id, table) in &state.tables {
        let data = copy_key(context, location, &table.path, table.path_is_relative)?;
        let root = data.join(id.as_str());
        paths.extend(
            table
                .live_files()
                .keys()
                .map(|key| crate::CayenneTableProvider::manifest_file_location(&root, key)),
        );
        for dv in table.delete_files.values().filter(|dv| dv.inline.is_none()) {
            paths.insert(copy_key(context, location, &dv.path, dv.relative)?);
        }
        for (key, name) in table.index_runs.keys() {
            let path = if crate::full_text_index::owns_index_key(key) {
                cayenne_text_search::object_path(&root, key, name)
            } else {
                root.clone()
                    .join(crate::provider::constants::LOOKUP_INDEX_DIR_NAME)
                    .join(key.as_str())
                    .join(name.as_str())
            };
            paths.insert(path);
        }
        for file in table.cold.values() {
            let url = context.cold_file_url(&file.url)?;
            paths.insert(copy_key(context, location, &url, false)?);
        }
        let blobs = table
            .schema
            .iter()
            .chain(
                table
                    .stats
                    .iter()
                    .flat_map(|stats| std::iter::once(&stats.blob).chain(stats.ndv.iter())),
            )
            .chain(table.pk_index.iter().map(|(_, blob)| blob))
            .chain(
                table
                    .cold
                    .values()
                    .flat_map(|file| file.stats.iter().chain(file.bloom.iter())),
            );
        for blob in blobs {
            if let Some(key) = context.blob_path(id, table, blob)? {
                paths.insert(key);
            }
        }
    }
    Ok(paths)
}

fn prune_presence<'a>(
    present: &mut HashSet<Path>,
    referenced: &ReferenceKeys,
    pending: impl Iterator<Item = &'a Commit>,
    context: &DatasetStateReader,
    location: &ReplicatedLocation,
) {
    let mut unreferenced: Vec<_> = present
        .iter()
        .filter(|key| !referenced.contains(*key))
        .collect();
    let mut previous = referenced;
    for commit in pending {
        if unreferenced.is_empty() {
            break;
        }
        // Invalid pending states cannot keep any keys or block a publication.
        if let Ok(keys) = commit.reference_keys(context, location, previous) {
            unreferenced.retain(|key| !keys.contains(*key));
            previous = keys;
        }
    }
    let unreferenced: Vec<_> = unreferenced.into_iter().cloned().collect();
    for key in unreferenced {
        present.remove(&key);
    }
    if present.capacity() > present.len().saturating_mul(4) {
        present.shrink_to_fit();
    }
}

fn copy_key(
    context: &DatasetStateReader,
    location: &ReplicatedLocation,
    path: &str,
    relative: bool,
) -> CatalogResult<Path> {
    let (path, _) = resolved_path(context.anchor.as_deref(), path, relative);
    let configured = location.configured_address.trim_end_matches('/');
    if !path
        .strip_prefix(configured)
        .is_some_and(|tail| tail.starts_with('/'))
    {
        return Err(invalid(format!(
            "object '{path}' is outside the replicated copy at '{configured}'"
        )));
    }
    let url = url::Url::parse(&path).map_err(invalid)?;
    object_key_of_url(&url).map_err(invalid)
}

#[cfg(test)]
mod tests {
    use super::{CommitTime, PRESENCE_RETRY_INTERVAL_MS, WAIT_WARNING_MS, warning_message};

    use super::{CopyDomain, Domain, Path, ReplicatedLocation, clock_ms};
    use crate::metastore::object_native::NativeCatalogConfig;
    use cayenne_metastore_actions::{Action, Kind, Record, proto};
    use object_store::{ObjectStore, ObjectStoreExt, memory::InMemory};
    use object_store_occ::headlog::{HeadLog, HeadLogConfig, Outcome, Writer};
    use prost::Message;
    use std::{sync::Arc, time::Duration};

    const TABLE_ID: &str = "orders";
    const DATA_PATH: &str = "s3://copy/state/datasets/orders/data";

    async fn new_log() -> (Arc<dyn ObjectStore>, Path, Writer) {
        let store = Arc::new(InMemory::new()) as Arc<dyn ObjectStore>;
        let prefix = Path::from("state/datasets/orders");
        let config = HeadLogConfig::default();
        HeadLog::create(Arc::clone(&store), prefix.clone(), config)
            .await
            .expect("create dataset log");
        let writer = Writer::take_over(Arc::clone(&store), prefix.clone(), config, 1)
            .await
            .expect("acquire dataset head");
        (store, prefix, writer)
    }

    async fn commit(writer: &mut Writer, committed_unix_ms: u64, actions: Vec<Action>) {
        let expected = writer.state().head.commit + 1;
        let record = Record {
            committed_unix_ms,
            actions,
        };
        let attempt = writer
            .prepare_group(vec![record.encode_to_vec().into()])
            .await
            .expect("prepare record");
        assert_eq!(
            writer.commit(&attempt).await.expect("commit record"),
            Outcome::Accepted { commit: expected }
        );
    }

    fn create_table() -> Action {
        Action::new(Kind::CreateTable(proto::CreateTable {
            table_id: TABLE_ID.to_string(),
            name: TABLE_ID.to_string(),
            path: DATA_PATH.to_string(),
            current_snapshot_id: "initial".to_string(),
            ..Default::default()
        }))
    }

    async fn open_domain(store: Arc<dyn ObjectStore>, prefix: Path) -> Domain {
        Domain::open_copy(
            store,
            prefix,
            NativeCatalogConfig::default(),
            None,
            TABLE_ID,
            ReplicatedLocation {
                recorded_address: Arc::from("s3://writer/state"),
                configured_address: Arc::from("s3://copy/state"),
            },
        )
        .await
        .expect("open copy dataset")
    }

    fn copy(domain: &Domain) -> &CopyDomain {
        domain.copy.as_deref().expect("copy follower")
    }

    #[tokio::test]
    async fn initial_version_has_zero_lag_and_the_next_adoption_records_its_delay() {
        let (store, prefix, mut writer) = new_log().await;
        let now = clock_ms();
        commit(
            &mut writer,
            now - 3 * 24 * 60 * 60 * 1_000,
            vec![create_table()],
        )
        .await;
        let domain = open_domain(store, prefix).await;
        let copy = copy(&domain);
        assert!(copy.ready());
        assert_eq!(copy.lag_at(now), Duration::ZERO);

        commit(
            &mut writer,
            now - 2_000,
            vec![Action::new(Kind::AdvanceSeq(proto::AdvanceSeq {
                table_id: TABLE_ID.to_string(),
                to: 5,
            }))],
        )
        .await;
        assert_eq!(
            copy.advance(&domain, 0, || now)
                .await
                .expect("follow commit")
                .revision,
            1
        );
        assert_eq!(copy.lag_at(now), Duration::from_secs(2));
        assert_eq!(copy.lag_at(now + 10_000), Duration::from_secs(2));
    }

    fn cold_file(name: &str) -> Action {
        Action::new(Kind::AddColdFiles(proto::AddColdFiles {
            table_id: TABLE_ID.to_string(),
            files: vec![proto::ColdEntry {
                url: format!("s3://writer/state/cold/{name}"),
                ..Default::default()
            }],
        }))
    }

    #[tokio::test]
    async fn waiting_for_an_untimed_commit_grows_lag_without_setting_a_settled_delay() {
        let (store, prefix, mut writer) = new_log().await;
        commit(&mut writer, clock_ms(), vec![create_table()]).await;
        let domain = open_domain(Arc::clone(&store), prefix.clone()).await;
        let copy = copy(&domain);
        commit(&mut writer, 0, vec![cold_file("legacy.vortex")]).await;
        let head = store
            .head(&prefix.join("head"))
            .await
            .expect("published head");
        let published =
            u64::try_from(head.last_modified.timestamp_millis()).expect("positive timestamp");
        let first = published + 1_000;
        assert_eq!(
            copy.advance(&domain, 0, || first)
                .await
                .expect("wait for file")
                .revision,
            0
        );
        assert_eq!(copy.lag_at(first), Duration::from_secs(1));
        assert_eq!(copy.lag_at(first + 1_000), Duration::from_secs(2));

        store
            .put(&Path::from("state/cold/legacy.vortex"), "file".into())
            .await
            .expect("deliver file");
        assert_eq!(
            copy.advance(&domain, 0, || first + 2_000)
                .await
                .expect("serve untimed commit")
                .revision,
            1
        );
        assert_eq!(copy.lag_at(first + 2_000), Duration::ZERO);
    }

    #[derive(Clone, Default)]
    struct WarningLog(Arc<parking_lot::Mutex<Vec<u8>>>);

    impl std::io::Write for WarningLog {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            self.0.lock().extend_from_slice(buf);
            Ok(buf.len())
        }

        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    impl WarningLog {
        fn subscriber(&self) -> impl tracing::Subscriber + use<> {
            let log = self.clone();
            tracing_subscriber::fmt()
                .without_time()
                .with_ansi(false)
                .with_target(false)
                .with_max_level(tracing::Level::WARN)
                .with_writer(move || log.clone())
                .finish()
        }

        fn lines(&self) -> Vec<String> {
            String::from_utf8(self.0.lock().clone())
                .expect("log is UTF-8")
                .lines()
                .map(str::to_string)
                .collect()
        }
    }

    #[tokio::test]
    async fn background_follower_warns_once_per_error_streak() {
        use object_store_sim::{Op, fault::FaultStore};
        use tracing::instrument::WithSubscriber;

        let (store, prefix, mut writer) = new_log().await;
        let now = clock_ms();
        commit(&mut writer, now - 10, vec![create_table()]).await;
        let faults = Arc::new(FaultStore::new(Arc::clone(&store)));
        let domain = open_domain(Arc::clone(&faults) as Arc<dyn ObjectStore>, prefix).await;
        let copy = copy(&domain);
        let log = WarningLog::default();
        async {
            copy.follow_in_background(&domain, || now).await;
            assert_eq!(log.lines(), Vec::<String>::new());

            for (i, first_failure, expected_lag_ms) in [(1, now + 100, 145), (2, now + 1_000, 1_045)] {
                let file = format!("{i}.vortex");
                let key = Path::from(format!("state/cold/{file}"));
                commit(&mut writer, now - 20, vec![cold_file(&file)]).await;
                let failed_key = key.clone();
                faults.fail_while(Op::Head, move |path| path == &failed_key);
                copy.follow_in_background(&domain, || first_failure).await;
                copy.follow_in_background(&domain, || first_failure + 25).await;
                assert_eq!(
                    copy.lag_at(first_failure + 25),
                    Duration::from_millis(expected_lag_ms)
                );
                assert_eq!(log.lines().len(), i);

                faults.clear_rules();
                store.put(&key, "file".into()).await.expect("deliver the file");
                copy.follow_in_background(&domain, || first_failure + 30).await;
                assert_eq!(log.lines().len(), i);
            }
            assert!(log.lines().iter().all(|line| line.contains(
                "Dataset 'orders' (cayenne) cannot follow the copy in 's3://copy/state', so queries keep the last version it served. Cause: "
            )));
        }.with_subscriber(log.subscriber()).await;
    }

    #[test]
    fn follow_failure_warning_text() {
        assert_eq!(
            super::follow_failure_warning("orders", "s3://copy/state", "storage unavailable"),
            "Dataset 'orders' (cayenne) cannot follow the copy in 's3://copy/state', so queries keep the last version it served. Cause: storage unavailable"
        );
    }

    #[tokio::test]
    async fn ten_waiting_commits_warn_only_for_the_oldest_until_the_copy_advances() {
        use tracing::instrument::WithSubscriber;

        let (store, prefix, mut writer) = new_log().await;
        let first = clock_ms();
        commit(&mut writer, first - 1_000, vec![create_table()]).await;
        let domain = open_domain(Arc::clone(&store), prefix).await;
        let copy = copy(&domain);
        let log = WarningLog::default();
        async {
            for i in 0..10 {
                let to = i64::try_from(i + 1).expect("sequence");
                commit(
                    &mut writer,
                    first + i,
                    vec![
                        cold_file("missing.vortex"),
                        Action::new(Kind::AdvanceSeq(proto::AdvanceSeq {
                            table_id: TABLE_ID.to_string(),
                            to,
                        })),
                    ],
                )
                .await;
            }
            let past_due = first + WAIT_WARNING_MS + 10;
            assert_eq!(
                copy.advance(&domain, 0, || past_due)
                    .await
                    .expect("wait for replication")
                    .revision,
                0
            );
            assert_eq!(
                copy.advance(&domain, 0, || past_due + 1)
                    .await
                    .expect("still waiting")
                    .revision,
                0
            );
            assert_eq!(
                log.lines()
                    .iter()
                    .map(|line| line.trim())
                    .collect::<Vec<_>>(),
                [format!(
                    "WARN {}",
                    warning_message(
                        TABLE_ID,
                        "s3://copy/state",
                        CommitTime::new(Some(first), first),
                        past_due,
                        1
                    )
                    .expect("oldest warning")
                )]
            );

            store
                .put(&Path::from("state/cold/missing.vortex"), "file".into())
                .await
                .expect("deliver the shared file");
            let retry_at = past_due + PRESENCE_RETRY_INTERVAL_MS;
            assert_eq!(
                copy.advance(&domain, 0, || retry_at)
                    .await
                    .expect("serve all ten commits")
                    .revision,
                10
            );
            let next = retry_at + 1;
            commit(&mut writer, next, vec![cold_file("next.vortex")]).await;
            assert_eq!(
                copy.advance(&domain, 10, || next + WAIT_WARNING_MS - 1)
                    .await
                    .expect("still below threshold")
                    .revision,
                10
            );
            assert_eq!(log.lines().len(), 1);
            assert_eq!(
                copy.advance(&domain, 10, || next + WAIT_WARNING_MS)
                    .await
                    .expect("new outage is due")
                    .revision,
                10
            );
            let lines = log.lines();
            assert_eq!(lines.len(), 2);
            assert_eq!(
                lines[1].trim(),
                format!(
                    "WARN {}",
                    warning_message(
                        TABLE_ID,
                        "s3://copy/state",
                        CommitTime::new(Some(next), next),
                        next + WAIT_WARNING_MS,
                        1
                    )
                    .expect("second warning")
                )
            );
        }
        .with_subscriber(log.subscriber())
        .await;
    }

    fn replace_cold_files(names: &[&str]) -> Vec<Action> {
        std::iter::once(Action::new(Kind::ClearColdFiles(proto::TableRef {
            table_id: TABLE_ID.to_string(),
        })))
        .chain(names.iter().map(|name| cold_file(name)))
        .collect()
    }

    fn add_files(snapshot: &str, files: Vec<proto::FileEntry>) -> Action {
        Action::new(Kind::AddFiles(proto::AddFiles {
            table_id: TABLE_ID.to_string(),
            snapshot_id: snapshot.to_string(),
            files,
            upsert: false,
        }))
    }

    fn data_file(name: &str) -> proto::FileEntry {
        proto::FileEntry {
            path: name.to_string(),
            rows: 1,
            size: 10,
            ..Default::default()
        }
    }

    #[tokio::test]
    async fn a_complete_version_can_supersede_a_missing_file_after_one_minute() {
        use tracing::instrument::WithSubscriber;

        let (store, prefix, mut writer) = new_log().await;
        let first = 1_800_000_000_000;
        for name in ["f1.vortex", "f3.vortex"] {
            let root = prefix.clone().join("data").join(TABLE_ID);
            let key = crate::CayenneTableProvider::manifest_file_location(&root, name);
            store.put(&key, "file".into()).await.expect("deliver file");
        }
        commit(
            &mut writer,
            first - 1_000,
            vec![
                create_table(),
                add_files("initial", vec![data_file("f1.vortex")]),
            ],
        )
        .await;
        let domain = open_domain(store, prefix).await;
        let copy = copy(&domain);
        assert!(copy.ready());
        commit(
            &mut writer,
            first,
            vec![add_files("initial", vec![data_file("f2.vortex")])],
        )
        .await;
        commit(
            &mut writer,
            first + 1_000,
            vec![
                add_files("replacement", vec![data_file("f3.vortex")]),
                Action::new(Kind::SetCurrentSnapshot(proto::SetCurrentSnapshot {
                    table_id: TABLE_ID.to_string(),
                    snapshot_id: "replacement".to_string(),
                    expected_previous: Some("initial".to_string()),
                })),
            ],
        )
        .await;
        let log = WarningLog::default();
        async {
            assert_eq!(
                copy.advance(&domain, 0, || first + 51_000)
                    .await
                    .expect("wait for the missing file before one minute")
                    .revision,
                0
            );
            assert_eq!(copy.lag_at(first + 51_000), Duration::from_secs(51));
            assert_eq!(copy.follower.lock().await.served, 1);

            assert_eq!(
                copy.advance(&domain, 0, || first + 61_000)
                    .await
                    .expect("serve the complete replacement")
                    .revision,
                1
            );
            assert_eq!(copy.follower.lock().await.served, 3);
            let inner = domain.inner.take().await;
            assert_eq!(
                inner.readers_state().state.tables[TABLE_ID]
                    .live_files()
                    .into_keys()
                    .collect::<Vec<_>>(),
                ["f3.vortex"]
            );
            assert_eq!(copy.lag_at(first + 61_000), Duration::from_secs(60));
        }
        .with_subscriber(log.subscriber())
        .await;
        assert_eq!(log.lines(), Vec::<String>::new());
    }

    #[tokio::test]
    async fn warns_once_when_a_checkpoint_file_has_waited_fifteen_minutes() {
        use tracing::instrument::WithSubscriber;

        let (store, prefix, mut writer) = new_log().await;
        let root = Record {
            committed_unix_ms: 0,
            actions: vec![
                create_table(),
                add_files("initial", vec![data_file("missing.vortex")]),
            ],
        };
        let first = clock_ms();
        commit(&mut writer, first, root.actions.clone()).await;
        let batch_size =
            u64::try_from(HeadLogConfig::default().batch_max_records).expect("batch size fits u64");
        for i in 1..=batch_size {
            commit(&mut writer, first + i, Vec::new()).await;
        }
        writer
            .publish_checkpoint(batch_size, root.encode_to_vec().into())
            .await
            .expect("upload the checkpoint at the sealed batch boundary");
        commit(&mut writer, first + batch_size + 1, Vec::new()).await;
        assert_eq!(writer.state().head.floor, batch_size);

        let head = store
            .head(&prefix.clone().join("head"))
            .await
            .expect("published head");
        let published =
            u64::try_from(head.last_modified.timestamp_millis()).expect("positive timestamp");
        let published_text = head
            .last_modified
            .to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
        let domain = open_domain(store, prefix).await;
        let copy = copy(&domain);
        assert!(!copy.ready());
        let log = WarningLog::default();
        let now = published + 16 * 60 * 1_000;
        async {
            for check_at in [now, now + PRESENCE_RETRY_INTERVAL_MS] {
                assert_eq!(
                    copy.advance(&domain, 0, || check_at)
                        .await
                        .expect("wait for the checkpoint file")
                        .revision,
                    0
                );
            }
        }
        .with_subscriber(log.subscriber())
        .await;
        assert_eq!(
            log.lines()
                .iter()
                .map(|line| line.trim())
                .collect::<Vec<_>>(),
            [format!(
                "WARN Dataset 'orders' (cayenne) has waited 15 minutes for 1 file of the version published at {published_text} to arrive in 's3://copy/state'. Check bucket replication."
            )]
        );
    }

    #[tokio::test]
    async fn pending_references_are_computed_once_across_ten_rounds() {
        use super::{Commit, MAX_PENDING_COMMITS, REFERENCE_COMPUTATIONS};

        const FILES: usize = 10_000;
        let (store, prefix, mut writer) = new_log().await;
        let first = 1_800_000_000_000;
        commit(&mut writer, first - 1_000, vec![create_table()]).await;
        let domain = open_domain(store, prefix).await;
        let copy = copy(&domain);
        let mut state = domain.inner.take().await.readers_state().state.clone();
        state
            .apply(&Record {
                committed_unix_ms: first,
                actions: vec![add_files(
                    "initial",
                    (0..FILES)
                        .map(|i| data_file(&format!("{i}.vortex")))
                        .collect(),
                )],
            })
            .expect("apply 10,000 data file references");
        assert_eq!(state.tables[TABLE_ID].live_files().len(), FILES);
        {
            let mut follower = copy.follower.lock().await;
            let time = CommitTime::new(Some(first), first);
            follower.oldest_unserved = Some(time);
            follower.resetting = true;
            for sequence in 1..=MAX_PENDING_COMMITS {
                state.tables.get_mut(TABLE_ID).expect("orders table").seq =
                    i64::try_from(sequence).expect("sequence fits i64");
                follower.pending.push_back(Commit {
                    number: u64::try_from(sequence + 1).expect("commit number fits u64"),
                    time,
                    state: state.clone(),
                    references: std::sync::OnceLock::new(),
                });
            }
        }

        REFERENCE_COMPUTATIONS
            .with_borrow_mut(|counts| *counts = Some(std::collections::HashMap::new()));
        for round in 0..10 {
            let now = first + 61_000 + round * PRESENCE_RETRY_INTERVAL_MS;
            let started = std::time::Instant::now();
            assert_eq!(
                copy.advance(&domain, 0, || now)
                    .await
                    .expect("check incomplete pending states")
                    .revision,
                0
            );
            if round == 0 || round == 9 {
                eprintln!(
                    "round {} with {MAX_PENDING_COMMITS} pending states of {FILES} files each: {:?}",
                    round + 1,
                    started.elapsed()
                );
            }
            REFERENCE_COMPUTATIONS.with_borrow(|counts| {
                let counts = counts.as_ref().expect("reference counting enabled");
                assert_eq!(
                    (
                        counts.len(),
                        counts.values().min().copied(),
                        counts.values().max().copied(),
                        counts.values().sum::<usize>()
                    ),
                    (MAX_PENDING_COMMITS, Some(1), Some(1), MAX_PENDING_COMMITS),
                    "distinct commits, minimum, maximum and total computations after round {}",
                    round + 1
                );
            });
        }
        REFERENCE_COMPUTATIONS.with_borrow_mut(|counts| *counts = None);
        let follower = copy.follower.lock().await;
        assert_eq!(follower.served, 1);
        assert_eq!(follower.pending.len(), MAX_PENDING_COMMITS);
    }

    #[tokio::test]
    async fn a_stuck_copy_bounds_pending_commits_and_keeps_the_oldest_wait_time() {
        let (store, prefix, mut writer) = new_log().await;
        let first = 1_800_000_000_000;
        commit(&mut writer, first - 1_000, vec![create_table()]).await;
        let domain = open_domain(Arc::clone(&store), prefix).await;
        let copy = copy(&domain);
        let now = first + 2_000;
        for i in 0..1_000 {
            let mut actions = vec![Action::new(Kind::AdvanceSeq(proto::AdvanceSeq {
                table_id: TABLE_ID.to_string(),
                to: i64::try_from(i + 1).expect("sequence"),
            }))];
            if i == 0 {
                actions.push(cold_file("missing.vortex"));
            }
            commit(&mut writer, first + i, actions).await;
            if i % 100 == 99 {
                assert_eq!(
                    copy.advance(&domain, 0, || now)
                        .await
                        .expect("read commits while the first file is missing")
                        .revision,
                    0,
                );
            }
        }
        {
            let follower = copy.follower.lock().await;
            assert_eq!(follower.pending.len(), 256);
            assert_eq!(
                follower.pending.front().map(|commit| commit.number),
                Some(746)
            );
        }
        assert_eq!(copy.lag_at(now), Duration::from_secs(2));

        store
            .put(&Path::from("state/cold/missing.vortex"), "file".into())
            .await
            .expect("deliver the missing file");
        let served_at = now + 1_000;
        assert_eq!(
            copy.advance(&domain, 0, || served_at)
                .await
                .expect("serve the newest complete commit")
                .revision,
            1,
        );
        assert_eq!(copy.follower.lock().await.served, 1_001);
        assert_eq!(copy.lag_at(served_at), Duration::from_millis(2_001));
    }

    #[tokio::test]
    async fn a_long_wait_backs_off_missing_object_checks() {
        use object_store_sim::{Op, fault::FaultStore};

        let (store, prefix, mut writer) = new_log().await;
        let first = 1_800_000_000_000;
        let cold = Path::from("state/cold");
        store
            .put(&cold.clone().join("present.vortex"), "file".into())
            .await
            .expect("deliver one file before opening the copy");
        commit(
            &mut writer,
            first - 1_000,
            vec![create_table(), cold_file("present.vortex")],
        )
        .await;
        let requests = Arc::new(FaultStore::new(store));
        let domain = open_domain(Arc::clone(&requests) as Arc<dyn ObjectStore>, prefix).await;
        let copy = copy(&domain);
        commit(
            &mut writer,
            first,
            (0..20)
                .map(|i| cold_file(&format!("missing-{i}.vortex")))
                .collect(),
        )
        .await;

        let heads = || {
            requests
                .log()
                .iter()
                .filter(|request| request.op == Op::Head && request.path.prefix_matches(&cold))
                .count()
        };
        let before = heads();
        let mut first_minute = 0;
        for second in 0..120 {
            assert_eq!(
                copy.advance(&domain, 0, || first + second * 1_000)
                    .await
                    .expect("poll with twenty missing objects")
                    .revision,
                0,
            );
            if second == 59 {
                first_minute = heads() - before;
            }
        }

        assert_eq!(
            (first_minute, heads() - before - first_minute),
            (1_200, 120)
        );

        // A newer complete state can supersede the stalled one without a HEAD.
        for i in 1..256 {
            commit(
                &mut writer,
                first + 119_001,
                vec![Action::new(Kind::AdvanceSeq(proto::AdvanceSeq {
                    table_id: TABLE_ID.to_string(),
                    to: i,
                }))],
            )
            .await;
        }
        commit(
            &mut writer,
            first + 119_002,
            replace_cold_files(&["present.vortex"]),
        )
        .await;
        assert_eq!(
            copy.advance(&domain, 0, || first + 119_003)
                .await
                .expect("publish from confirmed presence during the wait")
                .revision,
            1,
        );
        assert_eq!(copy.follower.lock().await.served, 258);
        assert_eq!(heads() - before, 1_320);
    }

    #[tokio::test]
    async fn presence_keeps_only_confirmed_keys_used_by_the_served_or_pending_states() {
        let (store, prefix, mut writer) = new_log().await;
        let now = clock_ms();
        commit(&mut writer, now, vec![create_table()]).await;
        let domain = open_domain(Arc::clone(&store), prefix).await;
        let copy = copy(&domain);
        for i in 1..=40 {
            let name = format!("{i}.vortex");
            store
                .put(&Path::from(format!("state/cold/{name}")), "file".into())
                .await
                .expect("deliver replacement");
            commit(&mut writer, now, replace_cold_files(&[&name])).await;
            assert_eq!(
                copy.advance(&domain, i - 1, || now)
                    .await
                    .expect("serve replacement")
                    .revision,
                i
            );
        }

        let live = Path::from("state/cold/live.vortex");
        store
            .put(&live, "file".into())
            .await
            .expect("deliver next live file");
        commit(&mut writer, now, replace_cold_files(&["live.vortex"])).await;
        let pending = Path::from("state/cold/pending.vortex");
        store
            .put(&pending, "file".into())
            .await
            .expect("deliver one of two pending files");
        commit(
            &mut writer,
            now,
            replace_cold_files(&["pending.vortex", "missing.vortex"]),
        )
        .await;
        assert_eq!(
            copy.advance(&domain, 40, || now)
                .await
                .expect("serve only complete version")
                .revision,
            41
        );
        let follower = copy.follower.lock().await;
        assert_eq!(follower.pending.len(), 1);
        assert_eq!(
            follower.present,
            std::collections::HashSet::from([live, pending])
        );
    }

    #[test]
    fn waiting_warning_has_the_exact_threshold_and_text() {
        let committed_ms = u64::try_from(
            chrono::DateTime::parse_from_rfc3339("2026-12-17T20:15:05Z")
                .expect("valid timestamp")
                .timestamp_millis(),
        )
        .expect("positive timestamp");
        let copy = "s3://replicated-bucket/spice";
        let timed = CommitTime::new(Some(committed_ms), committed_ms);
        let untimed = CommitTime::new(None, committed_ms);
        assert_eq!(
            warning_message(
                "orders",
                copy,
                timed,
                committed_ms + WAIT_WARNING_MS - 1_000,
                3
            ),
            None
        );
        assert_eq!(
            warning_message("orders", copy, timed, committed_ms + WAIT_WARNING_MS, 3).as_deref(),
            Some(
                "Dataset 'orders' (cayenne) has waited 15 minutes for 3 files of the version committed at 2026-12-17T20:15:05Z to arrive in 's3://replicated-bucket/spice'. Check bucket replication."
            )
        );
        assert_eq!(
            warning_message(
                "orders",
                copy,
                untimed,
                committed_ms + WAIT_WARNING_MS - 1,
                1
            ),
            None
        );
        assert_eq!(
            warning_message("orders", copy, untimed, committed_ms + WAIT_WARNING_MS, 1).as_deref(),
            Some(
                "Dataset 'orders' (cayenne) has waited 15 minutes for 1 file of the version published at 2026-12-17T20:15:05Z to arrive in 's3://replicated-bucket/spice'. Check bucket replication."
            )
        );
        assert_eq!(
            warning_message("orders", copy, timed, committed_ms + WAIT_WARNING_MS, 0),
            None
        );
    }
}
