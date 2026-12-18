// Copyright 2024-2026 The Spice.ai OSS Authors
// SPDX-License-Identifier: Apache-2.0

//! Follow a replicated copy without exposing a commit whose objects are still in transit.

use std::{
    collections::{HashSet, VecDeque},
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
};

use arc_swap::ArcSwap;
use cayenne_metastore_actions::{DatasetState, Record};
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

pub(super) struct CopyDomain {
    location: ReplicatedLocation,
    ready: AtomicBool,
    follower: Mutex<Follower>,
    // Serializes publication with a provider's reload and scan capture.
    // The follower takes this only after all presence checks have returned.
    pub(super) publication: Arc<RwLock<()>>,
    confirmation: ArcSwap<Reader>,
    lag: parking_lot::Mutex<CopyLag>,
}

struct CopyLag {
    settled_ms: u64,
    waiting_ms: Option<u64>,
}

struct Follower {
    reader: Reader,
    served: u64,
    pending: VecDeque<Commit>,
    // A checkpoint past the served commit requires checking whole states until
    // one can be published, starting with the newest available state.
    resetting: bool,
    present: HashSet<Path>,
    warned: HashSet<u64>,
    absent_this_round: HashSet<Path>,
}

struct Commit {
    number: u64,
    committed_ms: Option<u64>,
    state: DatasetState,
}

impl Commit {
    fn apply(state: &DatasetState, entry: RecordWithCommit) -> CatalogResult<Self> {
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
            committed_ms,
            state,
        })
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
        let history = history(opened)?;
        let context = DatasetStateReader::from_state(DatasetState::default(), store, prefix)
            .with_anchor(anchor);
        let present = list_present(&context, &location, &history).await?;
        let mut pending = history;
        let adopted = newest_complete(&pending, &context, &location, &present, dataset.is_empty())?
            .and_then(|index| pending.drain(..=index).next_back());
        let ready = adopted.is_some();
        let (number, state, committed_ms) = adopted.map_or_else(
            || (0, DatasetState::default(), None),
            |commit| (commit.number, commit.state, commit.committed_ms),
        );
        Ok((
            Self {
                location,
                ready: AtomicBool::new(ready),
                publication: Arc::new(RwLock::new(())),
                confirmation: ArcSwap::from_pointee(reader.clone()),
                lag: parking_lot::Mutex::new(CopyLag {
                    settled_ms: committed_ms.map_or(0, |ms| clock_ms().saturating_sub(ms)),
                    waiting_ms: pending.front().and_then(|commit| commit.committed_ms),
                }),
                follower: Mutex::new(Follower {
                    reader,
                    served: number,
                    pending,
                    resetting: !ready,
                    present,
                    warned: HashSet::new(),
                    absent_this_round: HashSet::new(),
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
        let lag = self.lag.lock();
        std::time::Duration::from_millis(
            lag.waiting_ms
                .map_or(lag.settled_ms, |ms| clock_ms().saturating_sub(ms)),
        )
    }

    pub(super) async fn advance(
        &self,
        domain: &Domain,
        served: u64,
        now: impl Fn() -> u64,
    ) -> CatalogResult<FollowedCommits> {
        let mut follower = self.follower.lock().await;
        follower.absent_this_round.clear();
        let context = Arc::clone(domain.inner.take().await.readers_state());
        let mut reader = follower.reader.clone();
        let floor = reader.state().head.floor;
        match reader
            .poll_from(follower.served.max(floor))
            .await
            .map_err(read_failure)?
        {
            Poll::Records(entries) => {
                let mut base = follower
                    .pending
                    .back()
                    .map_or(&context.state, |commit| &commit.state)
                    .clone();
                let mut commits = VecDeque::with_capacity(entries.len());
                for entry in entries {
                    let commit = Commit::apply(&base, entry)?;
                    base = commit.state.clone();
                    commits.push_back(commit);
                }
                follower.pending.extend(commits);
                follower.reader = reader;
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
                            let pending = history(opened)?;
                            let present = list_present(&context, &self.location, &pending).await?;
                            follower.present = present;
                            follower.pending = pending;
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
        self.lag.lock().waiting_ms = waiting_time(&follower);
        let index = if follower.resetting {
            let mut complete = newest_complete(
                &follower.pending,
                &context,
                &self.location,
                &follower.present,
                self.ready() || domain.dataset_name().is_empty(),
            )?;
            if complete.is_none() {
                let mut keys = HashSet::new();
                for commit in &follower.pending {
                    keys.extend(referenced_objects(&context, &self.location, &commit.state)?);
                }
                follower.check(&context, keys).await?;
                complete = newest_complete(
                    &follower.pending,
                    &context,
                    &self.location,
                    &follower.present,
                    self.ready() || domain.dataset_name().is_empty(),
                )?;
            }
            complete
        } else {
            None
        };
        if let Some(index) = index {
            self.publish(domain, &mut follower, index).await?;
            follower.resetting = false;
        }
        while !follower.resetting {
            let Some(commit) = follower.pending.front() else {
                break;
            };
            let keys = referenced_objects(&context, &self.location, &commit.state)?;
            if follower.check(&context, keys).await? != 0 {
                break;
            }
            self.publish(domain, &mut follower, 0).await?;
        }
        let now = now();
        if !domain.dataset_name().is_empty() {
            self.warn_waiting(&context, &mut follower, domain.dataset_name(), now)
                .await?;
        }
        Ok(domain.inner.take().await.followed(served))
    }

    async fn warn_waiting(
        &self,
        context: &DatasetStateReader,
        follower: &mut Follower,
        dataset: &str,
        now: u64,
    ) -> CatalogResult<()> {
        let mut due = Vec::new();
        for commit in &follower.pending {
            if let Some(ms) = commit.committed_ms
                && now.saturating_sub(ms) >= WAIT_WARNING_MS
                && !follower.warned.contains(&commit.number)
            {
                due.push((
                    commit.number,
                    ms,
                    referenced_objects(context, &self.location, &commit.state)?,
                ));
            }
        }
        for (number, committed_ms, keys) in due {
            let missing = follower.check(context, keys).await?;
            let message = warning_message(
                dataset,
                &self.location.configured_address,
                committed_ms,
                now,
                missing,
            );
            if let Some(message) = remember_warning(&mut follower.warned, number, message) {
                tracing::warn!("{message}");
            }
        }
        Ok(())
    }

    async fn publish(
        &self,
        domain: &Domain,
        follower: &mut Follower,
        index: usize,
    ) -> CatalogResult<()> {
        let _publish = self.publication.write().await;
        let mut inner = domain.inner.take().await;
        let commit = follower
            .pending
            .remove(index)
            .ok_or_else(|| invalid("copy commit missing"))?;
        follower.pending.drain(..index);
        inner.adopt_copy(commit.state, commit.committed_ms);
        drop(inner);
        if !self.ready.swap(true, Ordering::Release) {
            domain
                .reopens
                .send_modify(|revision| *revision = revision.wrapping_add(1));
        }
        follower.served = commit.number;
        follower.warned.retain(|number| *number > commit.number);
        let mut lag = self.lag.lock();
        if let Some(ms) = commit.committed_ms {
            lag.settled_ms = clock_ms().saturating_sub(ms);
        }
        lag.waiting_ms = waiting_time(follower);
        Ok(())
    }
}

fn waiting_time(follower: &Follower) -> Option<u64> {
    follower
        .pending
        .front()
        .and_then(|commit| commit.committed_ms)
}

fn clock_ms() -> u64 {
    u64::try_from(chrono::Utc::now().timestamp_millis()).unwrap_or_default()
}

fn warning_message(
    dataset: &str,
    location: &str,
    committed_ms: u64,
    now: u64,
    missing: usize,
) -> Option<String> {
    if now.saturating_sub(committed_ms) < WAIT_WARNING_MS || missing == 0 {
        return None;
    }
    let timestamp = chrono::DateTime::from_timestamp_millis(i64::try_from(committed_ms).ok()?)?
        .to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
    Some(format!(
        "Dataset '{dataset}' (cayenne) has waited 15 minutes for {missing} files of the version committed at {timestamp} to arrive in '{location}'. Check bucket replication."
    ))
}

fn remember_warning(
    warned: &mut HashSet<u64>,
    commit: u64,
    message: Option<String>,
) -> Option<String> {
    message.filter(|_| warned.insert(commit))
}

impl Follower {
    async fn check(
        &mut self,
        context: &DatasetStateReader,
        keys: HashSet<Path>,
    ) -> CatalogResult<usize> {
        let mut missing = 0;
        let candidates = keys
            .into_iter()
            .filter(|key| {
                if self.absent_this_round.contains(key) {
                    missing += 1;
                    false
                } else {
                    !self.present.contains(key)
                }
            })
            .collect::<Vec<_>>();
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
                    self.absent_this_round.insert(key);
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
        if self.copy.is_none() || self.dataset_name().is_empty() {
            return;
        }
        let domain = Arc::downgrade(self);
        tokio::spawn(async move {
            loop {
                tokio::time::sleep(FOLLOW_PERIOD).await;
                let Some(domain) = domain.upgrade() else {
                    break;
                };
                if let Some(copy) = &domain.copy
                    && let Err(error) = copy.advance(&domain, 0, clock_ms).await
                {
                    tracing::debug!(dataset = domain.dataset_name(), %error, "Could not follow the replicated copy");
                }
            }
        });
    }

    pub(super) async fn follow_copy(
        &self,
        copy: &CopyDomain,
        served: u64,
    ) -> CatalogResult<FollowedCommits> {
        if self.dataset_name().is_empty() {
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

fn history(opened: Opened) -> CatalogResult<VecDeque<Commit>> {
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
        committed_ms: None,
        state,
    });
    for entry in opened.records {
        let base = history
            .back()
            .ok_or_else(|| invalid("copy checkpoint missing"))?;
        history.push_back(Commit::apply(&base.state, entry)?);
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
                let key = copy_key(context, location, &file.url, false)?;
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

fn newest_complete(
    history: &VecDeque<Commit>,
    context: &DatasetStateReader,
    location: &ReplicatedLocation,
    present: &HashSet<Path>,
    allow_empty: bool,
) -> CatalogResult<Option<usize>> {
    for (index, commit) in history.iter().enumerate().rev() {
        if (allow_empty || !commit.state.tables.is_empty())
            && referenced_objects(context, location, &commit.state)?.is_subset(present)
        {
            return Ok(Some(index));
        }
    }
    Ok(None)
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
            paths.insert(copy_key(context, location, &file.url, false)?);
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
            .chain(
                table
                    .file_stats
                    .values()
                    .filter_map(|stat| stat.blob.as_ref()),
            )
            .chain(table.pk_index.iter().map(|(_, blob)| blob))
            .chain(
                table
                    .cold
                    .values()
                    .flat_map(|file| file.stats.iter().chain(file.bloom.iter())),
            );
        for blob in blobs {
            if let Some(key) = context.blob_path(blob)? {
                paths.insert(key);
            }
        }
    }
    Ok(paths)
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
    use super::{WAIT_WARNING_MS, remember_warning, warning_message};
    use std::collections::HashSet;

    #[test]
    fn waiting_warning_has_the_exact_threshold_and_text() {
        let committed_ms = u64::try_from(
            chrono::DateTime::parse_from_rfc3339("2026-12-17T20:15:05Z")
                .expect("valid timestamp")
                .timestamp_millis(),
        )
        .expect("positive timestamp");
        let copy = "s3://replicated-bucket/spice";
        assert_eq!(
            warning_message(
                "orders",
                copy,
                committed_ms,
                committed_ms + WAIT_WARNING_MS - 1_000,
                3
            ),
            None
        );
        assert_eq!(
            warning_message(
                "orders",
                copy,
                committed_ms,
                committed_ms + WAIT_WARNING_MS,
                3
            )
            .as_deref(),
            Some(
                "Dataset 'orders' (cayenne) has waited 15 minutes for 3 files of the version committed at 2026-12-17T20:15:05Z to arrive in 's3://replicated-bucket/spice'. Check bucket replication."
            )
        );
        assert_eq!(
            warning_message(
                "orders",
                copy,
                committed_ms,
                committed_ms + WAIT_WARNING_MS,
                0
            ),
            None
        );
    }
    #[test]
    fn warning_is_emitted_once_per_waiting_commit() {
        let mut warned = HashSet::new();
        let timestamp = 1_800_000_000_000;
        let warning = |committed_at, now, missing| {
            warning_message("orders", "s3://copy/state", committed_at, now, missing)
        };
        let due_at = timestamp + WAIT_WARNING_MS;
        assert_eq!(
            remember_warning(&mut warned, 8, warning(timestamp, due_at - 1_000, 3)),
            None
        );
        let first = warning(timestamp, due_at, 3).expect("first warning");
        assert_eq!(
            remember_warning(&mut warned, 8, Some(first.clone())),
            Some(first.clone())
        );
        assert_eq!(remember_warning(&mut warned, 8, Some(first)), None);
        let next = warning(timestamp + 1_000, due_at + 1_000, 1).expect("next warning");
        assert_eq!(
            remember_warning(&mut warned, 9, Some(next.clone())),
            Some(next)
        );
        assert_eq!(warned, HashSet::from([8, 9]));
    }
}
