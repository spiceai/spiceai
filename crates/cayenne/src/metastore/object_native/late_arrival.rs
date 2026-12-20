// Copyright 2024-2026 The Spice.ai OSS Authors
// SPDX-License-Identifier: Apache-2.0

//! Follow a replicated copy without exposing a commit whose objects are still in transit.

use std::{
    collections::HashSet,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
};

use cayenne_metastore_actions::{DatasetState, Record};
use futures::{StreamExt, TryStreamExt};
use object_store::{ObjectStore, ObjectStoreExt, path::Path};
use object_store_occ::headlog::{DEFAULT_READ_CONCURRENCY, Opened, Poll, Reader, RecordWithCommit};
use prost::Message;
use tokio::sync::{Mutex, RwLock};

use super::{Domain, OpenSummary, ReplicatedLocation, invalid, read_failure, store_error};
use crate::{
    catalog::{CatalogError, CatalogResult, FollowedCommits},
    dataset_storage::object_key_of_url,
    metastore::state_reader::{DatasetStateReader, resolved_path},
};

const FOLLOW_PERIOD: std::time::Duration = std::time::Duration::from_secs(1);
const WAIT_WARNING_MS: u64 = 15 * 60 * 1000;
/// Age of the oldest unserved commit after which presence checks slow down.
const PRESENCE_BACKOFF_AFTER_MS: u64 = 60_000;
/// Minimum interval between presence check rounds during a long wait.
const PRESENCE_RETRY_INTERVAL_MS: u64 = 10_000;

pub(super) struct LateArrivalFollower {
    location: ReplicatedLocation,
    ready: AtomicBool,
    follower: Mutex<Follower>,
    // Serializes publication with a provider's reload and scan capture.
    // The follower takes this only after all presence checks have returned.
    pub(super) publication: Arc<RwLock<()>>,
    lag: parking_lot::Mutex<LateArrivalLag>,
    warned_on_follow_failure: AtomicBool,
}

#[derive(Clone, Copy)]
pub(crate) struct LateArrivalLag {
    /// Commit-to-serve delay of the oldest commit served by the last round of switches.
    pub(crate) settled_ms: u64,
    /// Unix timestamp of the oldest waiting commit or the start of a failed read streak.
    pub(crate) waiting_ms: Option<u64>,
}

struct Follower {
    reader: Reader,
    served: u64,
    tip: Commit,
    target: Option<Target>,
    oldest_unserved: Option<CommitTime>,
    unread_head: Option<CommitTime>,
    read_failed_since: Option<u64>,
    present: HashSet<Path>,
    waiting_warning: Option<String>,
}

#[derive(Clone)]
struct Commit {
    number: u64,
    time: CommitTime,
    state: DatasetState,
}

struct Target {
    commit: Commit,
    keys: HashSet<Path>,
    first_after: Option<CommitTime>,
    last_check_ms: Option<u64>,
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
    fn apply(&mut self, entry: RecordWithCommit, published_ms: u64) -> CatalogResult<()> {
        let records = super::domain::commit_records(entry.record.payload)?;
        for record in &records {
            self.state.apply(record).map_err(invalid)?;
        }
        if !self.state.unknown.is_empty() {
            return Err(invalid("unconverted actions in native catalog history"));
        }
        self.number = entry.commit;
        self.time = CommitTime::new(super::domain::commit_time(&records), published_ms);
        Ok(())
    }
}

impl Target {
    fn new(
        commit: &Commit,
        context: &DatasetStateReader,
        location: &ReplicatedLocation,
    ) -> CatalogResult<Self> {
        Ok(Self {
            keys: referenced_objects(context, location, &commit.state)?,
            commit: commit.clone(),
            first_after: None,
            last_check_ms: None,
        })
    }

    async fn check(
        &mut self,
        context: &DatasetStateReader,
        present: &HashSet<Path>,
        waiting: CommitTime,
        now: u64,
    ) -> CatalogResult<(usize, Vec<Path>)> {
        let candidates = self.keys.iter().filter(|key| !present.contains(*key));
        if now.saturating_sub(waiting.waiting_since_ms) >= PRESENCE_BACKOFF_AFTER_MS
            && self
                .last_check_ms
                .is_some_and(|last| now.saturating_sub(last) < PRESENCE_RETRY_INTERVAL_MS)
        {
            return Ok((candidates.count(), Vec::new()));
        }
        let candidates: Vec<_> = candidates.cloned().collect();
        let count = candidates.len();
        if count == 0 {
            return Ok((0, Vec::new()));
        }
        self.last_check_ms = Some(now);
        let arrivals: Vec<_> =
            futures::stream::iter(candidates.into_iter().map(|key| async move {
                match context.store.head(&key).await {
                    Ok(_) => Ok(Some(key)),
                    Err(object_store::Error::NotFound { .. }) => Ok(None),
                    Err(error) => Err(store_error(error)),
                }
            }))
            .buffer_unordered(DEFAULT_READ_CONCURRENCY)
            .try_filter_map(|arrival| async { Ok(arrival) })
            .try_collect()
            .await?;
        Ok((count - arrivals.len(), arrivals))
    }
}

impl LateArrivalFollower {
    pub(super) async fn open(
        store: Arc<dyn ObjectStore>,
        prefix: Path,
        anchor: Option<Arc<str>>,
        dataset: &str,
        location: ReplicatedLocation,
    ) -> CatalogResult<(Self, DatasetState, OpenSummary)> {
        let (reader, opened) = Reader::open_with_late_arrival(Arc::clone(&store), prefix.clone())
            .await
            .map_err(|error| match error {
                object_store_occ::headlog::Error::NotArrived { .. }
                | object_store_occ::headlog::Error::Storage {
                    source: object_store::Error::NotFound { .. },
                } => pending_open(dataset, &location),
                error => read_failure(error),
            })?;
        let summary = OpenSummary {
            replayed: opened.records.len(),
            lease: reader.state().head.lease,
        };
        let (tip, _) = replay(opened, reader.published_ms(), 0)?;
        let context = DatasetStateReader::from_state(DatasetState::default(), store, prefix)
            .with_anchor(anchor);
        let mut present = HashSet::new();
        let mut target = None;
        let mut ready = false;
        if dataset.is_empty() || !tip.state.tables.is_empty() {
            let now = clock_ms();
            let mut candidate = Target::new(&tip, &context, &location)?;
            if candidate
                .keys
                .iter()
                .all(|key| key.prefix_matches(&context.prefix))
            {
                present = list_present(&context, &candidate.keys).await?;
            } else {
                let (_, arrivals) = candidate.check(&context, &present, tip.time, now).await?;
                present.extend(arrivals);
            }
            ready = present.len() == candidate.keys.len();
            if !ready {
                target = Some(candidate);
            }
        }
        let oldest_unserved = (!ready && tip.number > 0).then_some(tip.time);
        let served = if ready { tip.number } else { 0 };
        let state = if ready {
            tip.state.clone()
        } else {
            DatasetState::default()
        };
        Ok((
            Self {
                location,
                ready: AtomicBool::new(ready),
                publication: Arc::new(RwLock::new(())),
                lag: parking_lot::Mutex::new(LateArrivalLag {
                    settled_ms: 0,
                    waiting_ms: oldest_unserved.map(|time| time.waiting_since_ms),
                }),
                warned_on_follow_failure: AtomicBool::new(false),
                follower: Mutex::new(Follower {
                    reader,
                    served,
                    tip,
                    target,
                    oldest_unserved,
                    unread_head: None,
                    read_failed_since: None,
                    present,
                    waiting_warning: None,
                }),
            },
            state,
            summary,
        ))
    }

    pub(super) fn ready(&self) -> bool {
        self.ready.load(Ordering::Acquire)
    }

    pub(super) fn not_ready(&self, dataset: &str) -> CatalogError {
        pending_open(dataset, &self.location)
    }

    pub(super) fn lag(&self) -> LateArrivalLag {
        *self.lag.lock()
    }

    #[cfg(test)]
    fn lag_at(&self, now: u64) -> std::time::Duration {
        let lag = self.lag();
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
        let context = Arc::clone(domain.inner.take().await.readers_state());
        let read = Self::read_tip(&context, &mut follower, &now).await;
        if read.is_err() {
            follower.read_failed_since.get_or_insert_with(&now);
        } else {
            follower.read_failed_since = None;
        }
        self.lag.lock().waiting_ms = follower.waiting().map(|time| time.waiting_since_ms);
        read?;
        let missing = self
            .serve_targets(domain, &context, &mut follower, &now)
            .await?;
        if !domain.is_registry() {
            self.warn_waiting(&mut follower, domain.dataset_name(), now(), missing);
        }
        Ok(domain.inner.take().await.followed(served))
    }

    async fn read_tip(
        context: &DatasetStateReader,
        follower: &mut Follower,
        now: impl Fn() -> u64,
    ) -> CatalogResult<()> {
        let mut reader = follower.reader.clone();
        let floor = reader.state().head.floor;
        match reader.poll_from(follower.served.max(floor)).await {
            Ok(Poll::Records(entries)) => {
                let mut tip = follower.tip.clone();
                let mut first = None;
                for entry in entries {
                    tip.apply(entry, reader.published_ms())?;
                    first.get_or_insert(tip.time);
                }
                if let Some(time) = first {
                    follower.oldest_unserved.get_or_insert(time);
                    if let Some(target) = &mut follower.target {
                        target.first_after.get_or_insert(time);
                    }
                    follower.unread_head = None;
                }
                follower.tip = tip;
                follower.reader = reader;
            }
            Ok(Poll::Reopen) => {
                match Reader::open_with_late_arrival(
                    Arc::clone(&context.store),
                    context.prefix.clone(),
                )
                .await
                {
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
                            let after = follower
                                .target
                                .as_ref()
                                .map_or(follower.served, |target| target.commit.number);
                            let (tip, first) = replay(opened, reader.published_ms(), after)?;
                            follower.oldest_unserved = follower.oldest_unserved.or(first);
                            follower.unread_head = None;
                            if let Some(target) = &mut follower.target {
                                target.first_after = target.first_after.or(first);
                            }
                            follower.tip = tip;
                            follower.reader = reader;
                        }
                    }
                    Err(
                        object_store_occ::headlog::Error::NotArrived { .. }
                        | object_store_occ::headlog::Error::Storage {
                            source: object_store::Error::NotFound { .. },
                        },
                    ) => {
                        follower.note_unread_head(now());
                    }
                    Err(error) => return Err(read_failure(error)),
                }
            }
            Ok(Poll::NotArrived) => follower.note_unread_head(now()),
            // A missing head is not a version to wait for.
            Ok(Poll::Unchanged)
            | Err(object_store_occ::headlog::Error::Storage {
                source: object_store::Error::NotFound { .. },
            }) => {}
            Err(error) => return Err(read_failure(error)),
        }
        Ok(())
    }

    /// Serves each target whose objects are all present, and returns how many
    /// objects the target still waited for lacks.
    async fn serve_targets(
        &self,
        domain: &Domain,
        context: &DatasetStateReader,
        follower: &mut Follower,
        now: impl Fn() -> u64,
    ) -> CatalogResult<usize> {
        // Targets served in one round reach queries together.
        let mut round_delay = None;
        loop {
            let check_at = now();
            // A dataset's first served version has a table; the registry's may be empty.
            let newer = follower.tip.number > follower.served
                && (follower.served > 0
                    || domain.is_registry()
                    || !follower.tip.state.tables.is_empty());
            if newer && follower.target.is_none() {
                let target = Target::new(&follower.tip, context, &self.location)?;
                follower.present.retain(|key| target.keys.contains(key));
                follower.target = Some(target);
            }
            let Some(target) = &mut follower.target else {
                return Ok(0);
            };
            let waiting = follower.oldest_unserved.unwrap_or(target.commit.time);
            let (missing, arrivals) = target
                .check(context, &follower.present, waiting, check_at)
                .await?;
            follower.present.extend(arrivals);
            if missing > 0 {
                return Ok(missing);
            }
            self.publish(domain, follower, &now, &mut round_delay).await;
        }
    }

    async fn follow_in_background(&self, domain: &Domain, now: impl Fn() -> u64) {
        match self.advance(domain, 0, &now).await {
            Ok(_) | Err(CatalogError::DatasetNotArrived { .. }) => {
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

    fn warn_waiting(&self, follower: &mut Follower, dataset: &str, now: u64, missing: usize) {
        let (time, missing) = match &follower.target {
            Some(target) => (Some(target.commit.time), missing),
            None => (
                follower.waiting(),
                missing.max(usize::from(follower.unread_head.is_some())),
            ),
        };
        if follower.waiting_warning.is_none()
            && let Some(time) = time
            && let Some(message) = warning_message(
                dataset,
                &self.location.configured_address,
                time,
                now,
                missing,
            )
        {
            tracing::warn!("{message}");
            follower.waiting_warning = Some(message);
        }
    }

    /// Switches queries to the target, whose objects the caller found present.
    /// `round_delay` is the longest commit-to-serve delay settled in this round.
    async fn publish(
        &self,
        domain: &Domain,
        follower: &mut Follower,
        now: impl Fn() -> u64,
        round_delay: &mut Option<u64>,
    ) {
        let Some(target) = follower.target.take() else {
            return;
        };
        // A switch can serve several commits; its delay is the oldest one's.
        let committed_ms = follower
            .oldest_unserved
            .and_then(|time| time.committed_ms)
            .or(target.commit.time.committed_ms);
        let _publish = self.publication.write().await;
        let mut inner = domain.inner.take().await;
        let switched_at = now();
        inner.adopt_arrived_version(target.commit.state, committed_ms);
        drop(inner);
        let was_ready = self.ready.swap(true, Ordering::Release);
        if !was_ready {
            domain
                .reopens
                .send_modify(|revision| *revision = revision.wrapping_add(1));
        }
        follower.served = target.commit.number;
        follower.present = target.keys;
        follower.oldest_unserved = target.first_after;
        follower.waiting_warning = None;
        let mut lag = self.lag.lock();
        if was_ready && let Some(ms) = committed_ms {
            let delay = switched_at
                .saturating_sub(ms)
                .max(round_delay.unwrap_or_default());
            *round_delay = Some(delay);
            lag.settled_ms = delay;
        }
        lag.waiting_ms = follower.waiting().map(|time| time.waiting_since_ms);
    }
}

impl Follower {
    fn waiting(&self) -> Option<CommitTime> {
        self.oldest_unserved.or(self.unread_head).or_else(|| {
            self.read_failed_since
                .map(|since| CommitTime::new(None, since))
        })
    }

    fn note_unread_head(&mut self, now: u64) {
        // The reader leaves its cursor and timestamp at the last readable head.
        self.unread_head.get_or_insert(CommitTime::new(None, now));
    }
}

pub(super) fn clock_ms() -> u64 {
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

impl Domain {
    pub(super) fn start_late_arrival_following(self: &Arc<Self>) {
        if self.late_arrival_follower.is_none() || self.is_registry() {
            return;
        }
        let domain = Arc::downgrade(self);
        tokio::spawn(async move {
            loop {
                tokio::time::sleep(FOLLOW_PERIOD).await;
                let Some(domain) = domain.upgrade() else {
                    break;
                };
                if let Some(follower) = &domain.late_arrival_follower {
                    follower.follow_in_background(&domain, clock_ms).await;
                }
            }
        });
    }
}

fn pending_open(dataset: &str, location: &ReplicatedLocation) -> CatalogError {
    if dataset.is_empty() {
        CatalogError::CatalogNotArrived {
            location: Arc::clone(&location.configured_address),
        }
    } else {
        CatalogError::DatasetNotArrived {
            dataset: dataset.to_string(),
            location: Arc::clone(&location.configured_address),
        }
    }
}

fn replay(
    opened: Opened,
    published_ms: u64,
    after: u64,
) -> CatalogResult<(Commit, Option<CommitTime>)> {
    let mut tip = Commit {
        number: opened.floor,
        time: CommitTime::new(None, published_ms),
        state: DatasetState::default(),
    };
    if let Some(root) = opened.checkpoint_root {
        tip.state
            .apply(&Record::decode(root).map_err(invalid)?)
            .map_err(invalid)?;
        if !tip.state.unknown.is_empty() {
            return Err(invalid("unconverted actions in native catalog history"));
        }
    }
    let mut first = (tip.number > after).then_some(tip.time);
    for entry in opened.records {
        tip.apply(entry, published_ms)?;
        if tip.number > after {
            first.get_or_insert(tip.time);
        }
    }
    Ok((tip, first))
}

async fn list_present(
    context: &DatasetStateReader,
    keys: &HashSet<Path>,
) -> CatalogResult<HashSet<Path>> {
    if keys.is_empty() {
        return Ok(HashSet::new());
    }
    context
        .store
        .list(Some(&context.prefix))
        .try_filter_map(|meta| async { Ok(keys.contains(&meta.location).then_some(meta.location)) })
        .try_collect()
        .await
        .map_err(store_error)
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
                .live_data_keys()
                .map(|key| crate::CayenneTableProvider::manifest_file_location(&root, key)),
        );
        for dv in table.object_delete_files() {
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
        for blob in table.table_blobs() {
            if let Some(key) = context.blob_path(id, table, blob)? {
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
    use super::{CommitTime, PRESENCE_RETRY_INTERVAL_MS, WAIT_WARNING_MS, warning_message};

    use super::{Domain, LateArrivalFollower, Path, ReplicatedLocation, clock_ms};
    use crate::metastore::object_native::NativeCatalogConfig;
    use cayenne_metastore_actions::{Action, Kind, Record, proto};
    use object_store::{ObjectStore, ObjectStoreExt, memory::InMemory};
    use object_store_occ::headlog::{HeadLog, HeadLogConfig, Outcome, Writer};
    use prost::Message;
    use std::{sync::Arc, time::Duration};

    const TABLE_ID: &str = "orders";
    const DATA_PATH: &str = "s3://copy/state/datasets/orders/data";

    async fn new_log() -> (Arc<dyn ObjectStore>, Path, Writer) {
        new_log_with_config(HeadLogConfig::default()).await
    }

    async fn new_log_with_config(config: HeadLogConfig) -> (Arc<dyn ObjectStore>, Path, Writer) {
        let store = Arc::new(InMemory::new()) as Arc<dyn ObjectStore>;
        let prefix = Path::from("state/datasets/orders");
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
        Domain::open_read_replica(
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

    fn copy(domain: &Domain) -> &LateArrivalFollower {
        domain
            .late_arrival_follower
            .as_deref()
            .expect("copy follower")
    }

    #[tokio::test]
    async fn referenced_objects_are_exactly_the_objects_in_the_commit() {
        use super::{DatasetState, DatasetStateReader, Reader, referenced_objects, replay};
        use proto::{
            AddDeleteFiles, DvEntry, IndexRun, InlinedData, ObjRef, SetPkIndex, SetSchema,
        };

        let (store, prefix, mut writer) = new_log().await;
        let pk_index = b"primary key index";
        commit(
            &mut writer,
            1,
            vec![
                create_table(),
                add_files("initial", vec![data_file("part/data.vortex")]),
                Action::new(Kind::AddDeleteFiles(AddDeleteFiles {
                    table_id: TABLE_ID.into(),
                    files: vec![
                        DvEntry {
                            id: "object-delete".into(),
                            path: format!("{DATA_PATH}/initial/deletions/vector.arrow"),
                            ..Default::default()
                        },
                        DvEntry {
                            id: "relative-delete".into(),
                            path: "deletions/cross-snapshot.arrow".into(),
                            relative: true,
                            ..Default::default()
                        },
                    ],
                })),
                Action::new(Kind::AddIndexRun(IndexRun {
                    table_id: TABLE_ID.into(),
                    index_key: "OrderId".into(),
                    run_name: "run-1".into(),
                    ..Default::default()
                })),
                Action::new(Kind::AddIndexRun(IndexRun {
                    table_id: TABLE_ID.into(),
                    index_key: "fts-v1-1".into(),
                    run_name: "run-2".into(),
                    ..Default::default()
                })),
                Action::new(Kind::SetPkIndex(SetPkIndex {
                    table_id: TABLE_ID.into(),
                    snapshot_id: "initial".into(),
                    index: Some(ObjRef::of(pk_index)),
                })),
                Action::new(Kind::SetSchema(SetSchema {
                    table_id: TABLE_ID.into(),
                    schema: Some(ObjRef::named(b"schema", "blobs/schema.arrow".into())),
                })),
                Action::new(Kind::AddInlinedData(InlinedData {
                    table_id: TABLE_ID.into(),
                    id: "inline-row".into(),
                    payload: vec![1, 2, 3],
                    count: 1,
                    ..Default::default()
                })),
            ],
        )
        .await;
        let (reader, opened) = Reader::open_with_late_arrival(Arc::clone(&store), prefix.clone())
            .await
            .expect("read the committed actions");
        let (commit, _) = replay(opened, reader.published_ms(), 0).expect("replay the record");
        let context = DatasetStateReader::from_state(DatasetState::default(), store, prefix)
            .with_anchor(Some(Arc::from("s3://copy/state")));
        let location = ReplicatedLocation {
            recorded_address: Arc::from("s3://writer/state"),
            configured_address: Arc::from("s3://copy/state"),
        };
        let digest = blake3::hash(pk_index).to_hex();
        let expected = [
            "state/datasets/orders/data/orders/part/data.vortex",
            "state/datasets/orders/data/initial/deletions/vector.arrow",
            "state/deletions/cross-snapshot.arrow",
            "state/datasets/orders/data/orders/_lookup_index/OrderId/run-1",
            "state/datasets/orders/data/orders/_fts_index/fts-v1-1/run-2",
            "state/datasets/orders/data/orders/blobs/schema.arrow",
            &format!("state/datasets/orders/objects/blobs/{digest}"),
        ]
        .into_iter()
        .map(Path::from)
        .collect();
        assert_eq!(
            referenced_objects(&context, &location, &commit.state).expect("referenced objects"),
            expected
        );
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

    #[tokio::test]
    async fn settled_lag_uses_the_oldest_commit_served_by_one_switch() {
        let (store, prefix, mut writer) = new_log().await;
        let now = 1_800_000_000_000;
        commit(&mut writer, now - 14_000, vec![create_table()]).await;
        let domain = open_domain(Arc::clone(&store), prefix).await;
        let copy = copy(&domain);
        assert!(copy.ready());
        assert_eq!(copy.lag_at(now), Duration::ZERO);

        commit(
            &mut writer,
            now - 13_000,
            vec![add_data_file("oldest.vortex")],
        )
        .await;
        commit(
            &mut writer,
            now - 3_000,
            vec![add_data_file("newest.vortex")],
        )
        .await;
        store
            .put(&data_file_key("newest.vortex"), "file".into())
            .await
            .expect("deliver the newest commit's file");

        assert_eq!(
            copy.advance(&domain, 0, || now)
                .await
                .expect("read both commits and wait for the missing file")
                .revision,
            0
        );
        assert_eq!(copy.lag_at(now), Duration::from_secs(13));

        store
            .put(&data_file_key("oldest.vortex"), "file".into())
            .await
            .expect("deliver the oldest commit's file");
        let switched_at = now + 1_000;
        assert_eq!(
            copy.advance(&domain, 0, || switched_at)
                .await
                .expect("serve both commits in one switch")
                .revision,
            1
        );
        assert_eq!(
            served_files(&domain).await,
            ["newest.vortex", "oldest.vortex"]
        );
        assert_eq!(copy.lag().waiting_ms, None);
        assert_eq!(copy.lag_at(switched_at), Duration::from_secs(14));
        assert_eq!(copy.lag_at(switched_at + 10_000), Duration::from_secs(14));
        // A table that adopts the switch later measures from the same commit.
        let followed = domain.inner.take().await.followed(0);
        assert_eq!(followed.oldest_unserved_ms, Some(now - 13_000));
        assert_eq!(followed.timed_revision, Some((1, now - 13_000)));
    }

    #[tokio::test]
    async fn settled_lag_keeps_the_longest_delay_of_switches_in_one_round() {
        let (store, prefix, mut writer) = new_log().await;
        let now = 1_800_000_000_000;
        commit(&mut writer, now - 41_000, vec![create_table()]).await;
        let domain = open_domain(Arc::clone(&store), prefix).await;
        let copy = copy(&domain);

        commit(
            &mut writer,
            now - 40_000,
            vec![add_data_file("waiting.vortex")],
        )
        .await;
        assert_eq!(
            copy.advance(&domain, 0, || now - 30_000)
                .await
                .expect("wait for the target's file")
                .revision,
            0
        );
        // A later commit that adds no file arrives while the target waits.
        commit(
            &mut writer,
            now - 20_000,
            vec![Action::new(Kind::AdvanceSeq(proto::AdvanceSeq {
                table_id: TABLE_ID.to_string(),
                to: 5,
            }))],
        )
        .await;
        assert_eq!(
            copy.advance(&domain, 0, || now - 10_000)
                .await
                .expect("read the later commit and keep waiting")
                .revision,
            0
        );
        assert_eq!(copy.lag_at(now - 10_000), Duration::from_secs(30));

        store
            .put(&data_file_key("waiting.vortex"), "file".into())
            .await
            .expect("deliver the target's file");
        assert_eq!(
            copy.advance(&domain, 0, || now)
                .await
                .expect("serve the target and then the later commit")
                .revision,
            2
        );
        assert_eq!(copy.follower.lock().await.served, 3);
        assert_eq!(copy.lag().waiting_ms, None);
        assert_eq!(copy.lag_at(now), Duration::from_secs(40));
        assert_eq!(copy.lag_at(now + 10_000), Duration::from_secs(40));

        // The next round starts again from its own commit.
        commit(
            &mut writer,
            now + 58_000,
            vec![Action::new(Kind::AdvanceSeq(proto::AdvanceSeq {
                table_id: TABLE_ID.to_string(),
                to: 6,
            }))],
        )
        .await;
        assert_eq!(
            copy.advance(&domain, 0, || now + 60_000)
                .await
                .expect("serve the next commit")
                .revision,
            3
        );
        assert_eq!(copy.lag_at(now + 60_000), Duration::from_secs(2));
    }

    fn add_data_file(name: &str) -> Action {
        add_files("initial", vec![data_file(name)])
    }

    fn data_file_key(name: &str) -> Path {
        Path::from("state/datasets/orders/data")
            .join(TABLE_ID)
            .join(name)
    }

    #[tokio::test]
    async fn settled_lag_includes_waiting_for_the_publication_lock() {
        use std::cell::Cell;

        let (store, prefix, mut writer) = new_log().await;
        let committed = 1_767_225_600_000;
        commit(&mut writer, committed - 1_000, vec![create_table()]).await;
        let domain = open_domain(store, prefix).await;
        let copy = copy(&domain);
        assert!(copy.ready());
        commit(&mut writer, committed, Vec::new()).await;

        let now = Cell::new(committed + 1_000);
        let guard = copy.publication.read().await;
        drop(
            copy.publication
                .try_read()
                .expect("the initial guard allows a second reader"),
        );
        let (followed, ()) = tokio::time::timeout(Duration::from_secs(5), async {
            tokio::join!(copy.advance(&domain, 0, || now.get()), async {
                // A queued writer prevents new readers from acquiring the lock.
                while copy.publication.try_read().is_ok() {
                    tokio::task::yield_now().await;
                }
                now.set(committed + 5_000);
                drop(guard);
            })
        })
        .await
        .expect("follower queues for publication and completes after the guard is released");
        assert_eq!(followed.expect("publish commit").revision, 1);
        assert_eq!(copy.lag_at(now.get() + 10_000), Duration::from_secs(5));
    }

    #[tokio::test]
    async fn waiting_for_an_untimed_commit_grows_lag_without_setting_a_settled_delay() {
        let (store, prefix, mut writer) = new_log().await;
        commit(&mut writer, clock_ms(), vec![create_table()]).await;
        let domain = open_domain(Arc::clone(&store), prefix.clone()).await;
        let copy = copy(&domain);
        commit(&mut writer, 0, vec![add_data_file("legacy.vortex")]).await;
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
            .put(&data_file_key("legacy.vortex"), "file".into())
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

    #[tokio::test]
    async fn failed_head_reads_grow_lag_until_the_copy_recovers() {
        use crate::catalog::CatalogError;
        use object_store_sim::{Op, fault::FaultStore};

        let (store, prefix, mut writer) = new_log().await;
        let committed = 1_767_225_600_000;
        for file in ["old.vortex", "new.vortex"] {
            store
                .put(&data_file_key(file), "file".into())
                .await
                .expect("deliver data file");
        }
        commit(
            &mut writer,
            committed - 1_000,
            vec![create_table(), add_data_file("old.vortex")],
        )
        .await;
        let faults = Arc::new(FaultStore::new(Arc::clone(&store)));
        let head = prefix.clone().join("head");
        let domain = open_domain(Arc::clone(&faults) as Arc<dyn ObjectStore>, prefix).await;
        let copy = copy(&domain);
        assert_eq!(served_files(&domain).await, ["old.vortex"]);

        faults.fail_while(Op::GetConditional, move |path| path == &head);
        commit(&mut writer, committed, replace_data_files(&["new.vortex"])).await;
        let first = committed + 100;
        let second = first + WAIT_WARNING_MS;
        for now in [first, second] {
            let error = copy
                .advance(&domain, 0, || now)
                .await
                .expect_err("the head read should fail");
            let CatalogError::LocationUnreachable {
                source:
                    object_store::Error::Generic {
                        store: "FaultStore",
                        source,
                    },
                ..
            } = error
            else {
                panic!("expected the injected storage failure, got {error:?}");
            };
            assert_eq!(source.to_string(), "get failed before I/O");
            assert_eq!(served_files(&domain).await, ["old.vortex"]);
        }
        assert_eq!(
            copy.lag_at(second)
                .checked_sub(copy.lag_at(first))
                .expect("lag must not decrease during failed reads"),
            Duration::from_millis(second - first)
        );
        assert_eq!(copy.lag_at(first), Duration::ZERO);
        assert_eq!(copy.follower.lock().await.waiting_warning, None);

        faults.clear_rules();
        let recovered = second + 1;
        let followed = copy
            .advance(&domain, 0, || recovered)
            .await
            .expect("serve the new version after the head is readable");
        assert_eq!(followed.revision, 1);
        assert_eq!(served_files(&domain).await, ["new.vortex"]);
        assert_eq!(copy.lag().waiting_ms, None);
        let settled = Duration::from_millis(recovered - committed);
        assert_eq!(copy.lag_at(recovered), settled);
        assert_eq!(copy.lag_at(recovered + 1_000), settled);
        assert_eq!(copy.follower.lock().await.waiting_warning, None);
    }

    async fn replicate_object(source: &dyn ObjectStore, destination: &dyn ObjectStore, key: &Path) {
        let bytes = source
            .get(key)
            .await
            .expect("get source object")
            .bytes()
            .await
            .expect("read source object");
        destination
            .put(key, bytes.into())
            .await
            .expect("replicate object");
    }

    #[tokio::test]
    async fn head_before_log_record_grows_lag_and_warns_once() {
        use futures::TryStreamExt;

        let (writer_store, prefix, mut writer) = new_log_with_config(HeadLogConfig {
            spill_above_bytes: 1,
            ..HeadLogConfig::default()
        })
        .await;
        let replica_store = Arc::new(InMemory::new()) as Arc<dyn ObjectStore>;
        let head = prefix.clone().join("head");
        let committed = 1_767_225_600_000;
        let first_seen = committed + 2_000;
        commit(&mut writer, committed - 1_000, vec![create_table()]).await;
        let initial: std::collections::HashSet<_> = writer_store
            .list(Some(&prefix))
            .map_ok(|meta| meta.location)
            .try_collect()
            .await
            .expect("list initial objects");
        for key in &initial {
            replicate_object(writer_store.as_ref(), replica_store.as_ref(), key).await;
        }
        let domain = open_domain(Arc::clone(&replica_store), prefix.clone()).await;
        let copy = copy(&domain);
        assert!(copy.ready());
        assert_eq!(copy.lag_at(first_seen), Duration::ZERO);

        let file = "late.vortex";
        commit(&mut writer, committed, vec![add_data_file(file)]).await;
        let new_records: Vec<_> = writer_store
            .list(Some(&prefix))
            .map_ok(|meta| meta.location)
            .try_filter(|key| std::future::ready(!initial.contains(key)))
            .try_collect()
            .await
            .expect("list new log objects");
        let [record] = new_records.as_slice() else {
            panic!("expected one spilled record, got {new_records:?}");
        };
        assert!(record.prefix_matches(&prefix.join("records")));
        writer_store
            .put(&data_file_key(file), "file".into())
            .await
            .expect("write file");
        replicate_object(writer_store.as_ref(), replica_store.as_ref(), &head).await;

        let due = first_seen + WAIT_WARNING_MS;
        let expected_warning = "Dataset 'orders' (cayenne) has waited 15 minutes for 1 file of the version published at 2026-01-01T00:00:02Z to arrive in 's3://copy/state'. Check bucket replication.";
        let mut observed = Vec::new();
        for now in [first_seen, first_seen + 1_000, due - 1, due, due + 1] {
            let followed = copy.advance(&domain, 0, || now).await.expect("follow head");
            assert_eq!(followed.revision, 0);
            assert!(copy.ready());
            assert_eq!(served_files(&domain).await, Vec::<String>::new());
            assert_eq!(
                copy.follower.lock().await.waiting_warning.as_deref(),
                (now >= due).then_some(expected_warning)
            );
            observed.push(copy.lag_at(now).as_millis());
        }
        assert_eq!(
            observed,
            [
                0,
                1_000,
                u128::from(WAIT_WARNING_MS - 1),
                u128::from(WAIT_WARNING_MS),
                u128::from(WAIT_WARNING_MS + 1),
            ]
        );

        replicate_object(writer_store.as_ref(), replica_store.as_ref(), record).await;
        let followed = copy
            .advance(&domain, 0, || due + 2)
            .await
            .expect("read record");
        assert_eq!(followed.revision, 0);
        assert_eq!(
            copy.lag_at(due + 2),
            Duration::from_millis(due + 2 - committed)
        );
        assert_eq!(
            copy.follower.lock().await.waiting_warning.as_deref(),
            Some(expected_warning)
        );
        replicate_object(
            writer_store.as_ref(),
            replica_store.as_ref(),
            &data_file_key(file),
        )
        .await;
        let serve_at = due + 2 + PRESENCE_RETRY_INTERVAL_MS;
        let followed = copy
            .advance(&domain, 0, || serve_at)
            .await
            .expect("serve version");
        assert_eq!(followed.revision, 1);
        assert_eq!(
            copy.lag_at(serve_at + 1),
            Duration::from_millis(serve_at - committed)
        );
        assert_eq!(copy.follower.lock().await.waiting_warning, None);
    }

    #[tokio::test]
    async fn background_follower_warns_once_per_error_streak() {
        use object_store_sim::{Op, fault::FaultStore};
        use std::sync::atomic::Ordering;

        let (store, prefix, mut writer) = new_log().await;
        let now = clock_ms();
        commit(&mut writer, now - 10, vec![create_table()]).await;
        let faults = Arc::new(FaultStore::new(Arc::clone(&store)));
        let domain = open_domain(Arc::clone(&faults) as Arc<dyn ObjectStore>, prefix).await;
        let copy = copy(&domain);
        copy.follow_in_background(&domain, || now).await;
        assert!(!copy.warned_on_follow_failure.load(Ordering::Relaxed));

        for (i, first_failure, expected_lag_ms) in [(1, now + 100, 145), (2, now + 1_000, 1_045)] {
            let file = format!("{i}.vortex");
            let key = data_file_key(&file);
            commit(&mut writer, now - 20, vec![add_data_file(&file)]).await;
            let failed_key = key.clone();
            faults.fail_while(Op::Head, move |path| path == &failed_key);
            copy.follow_in_background(&domain, || first_failure).await;
            assert!(copy.warned_on_follow_failure.load(Ordering::Relaxed));
            copy.follow_in_background(&domain, || first_failure + 25)
                .await;
            assert_eq!(
                copy.lag_at(first_failure + 25),
                Duration::from_millis(expected_lag_ms)
            );
            assert!(copy.warned_on_follow_failure.load(Ordering::Relaxed));

            faults.clear_rules();
            store
                .put(&key, "file".into())
                .await
                .expect("deliver the file");
            copy.follow_in_background(&domain, || first_failure + 30)
                .await;
            assert!(!copy.warned_on_follow_failure.load(Ordering::Relaxed));
        }
    }

    #[test]
    fn follow_failure_warning_text() {
        assert_eq!(
            super::follow_failure_warning("orders", "s3://copy/state", "storage unavailable"),
            "Dataset 'orders' (cayenne) cannot follow the copy in 's3://copy/state', so queries keep the last version it served. Cause: storage unavailable"
        );
    }

    #[tokio::test]
    async fn ten_waiting_commits_warn_only_for_the_target_until_the_copy_advances() {
        let (store, prefix, mut writer) = new_log().await;
        let first = 1_767_225_600_000;
        commit(&mut writer, first - 1_000, vec![create_table()]).await;
        let domain = open_domain(Arc::clone(&store), prefix).await;
        let copy = copy(&domain);
        for i in 0..10 {
            let to = i64::try_from(i + 1).expect("sequence");
            let mut actions = vec![Action::new(Kind::AdvanceSeq(proto::AdvanceSeq {
                table_id: TABLE_ID.to_string(),
                to,
            }))];
            if i == 0 {
                actions.insert(0, add_data_file("missing.vortex"));
            }
            commit(&mut writer, first + i * 1_000, actions).await;
        }
        let due = first + 9_000 + WAIT_WARNING_MS;
        assert_eq!(
            copy.advance(&domain, 0, || due)
                .await
                .expect("wait for replication")
                .revision,
            0
        );
        assert_eq!(
            copy.advance(&domain, 0, || due + 1)
                .await
                .expect("still waiting")
                .revision,
            0
        );
        assert_eq!(
            copy.follower.lock().await.waiting_warning.as_deref(),
            Some(
                "Dataset 'orders' (cayenne) has waited 15 minutes for 1 file of the version committed at 2026-01-01T00:00:09Z to arrive in 's3://copy/state'. Check bucket replication."
            )
        );

        store
            .put(&data_file_key("missing.vortex"), "file".into())
            .await
            .expect("deliver the shared file");
        let retry_at = due + PRESENCE_RETRY_INTERVAL_MS;
        assert_eq!(
            copy.advance(&domain, 0, || retry_at)
                .await
                .expect("serve the latest commit")
                .revision,
            1
        );
        let next = 1_767_226_520_000;
        commit(&mut writer, next, vec![add_data_file("next.vortex")]).await;
        assert_eq!(
            copy.advance(&domain, 1, || next + WAIT_WARNING_MS - 1)
                .await
                .expect("still below threshold")
                .revision,
            1
        );
        assert_eq!(copy.follower.lock().await.waiting_warning, None);
        assert_eq!(
            copy.advance(&domain, 1, || next + WAIT_WARNING_MS)
                .await
                .expect("new outage is due")
                .revision,
            1
        );
        assert_eq!(
            copy.follower.lock().await.waiting_warning.as_deref(),
            Some(
                "Dataset 'orders' (cayenne) has waited 15 minutes for 1 file of the version committed at 2026-01-01T00:15:20Z to arrive in 's3://copy/state'. Check bucket replication."
            )
        );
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
    async fn warns_once_when_a_checkpoint_file_has_waited_fifteen_minutes() {
        let (store, prefix, mut writer) = new_log().await;
        let root = Record {
            committed_unix_ms: 0,
            actions: vec![
                create_table(),
                add_files("initial", vec![data_file("missing.vortex")]),
            ],
        };
        let newest = 1_767_225_600_000;
        let first = newest - 60_000;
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
        commit(&mut writer, newest, Vec::new()).await;
        assert_eq!(writer.state().head.floor, batch_size);

        let domain = open_domain(store, prefix).await;
        let copy = copy(&domain);
        assert!(!copy.ready());
        let now = newest + WAIT_WARNING_MS;
        for check_at in [now, now + PRESENCE_RETRY_INTERVAL_MS] {
            assert_eq!(
                copy.advance(&domain, 0, || check_at)
                    .await
                    .expect("wait for the checkpoint file")
                    .revision,
                0
            );
        }
        assert_eq!(
            copy.follower.lock().await.waiting_warning.as_deref(),
            Some(
                "Dataset 'orders' (cayenne) has waited 15 minutes for 1 file of the version committed at 2026-01-01T00:00:00Z to arrive in 's3://copy/state'. Check bucket replication."
            )
        );
    }

    #[tokio::test]
    async fn a_checkpoint_reopen_keeps_the_target_and_its_known_objects() {
        use object_store_sim::{Op, fault::FaultStore};

        let (store, prefix, mut writer) = new_log().await;
        let start = clock_ms();
        commit(&mut writer, start, vec![create_table()]).await;
        let requests = Arc::new(FaultStore::new(Arc::clone(&store)));
        let checkpoint_directory = prefix.clone().join("checkpoints");
        let domain = open_domain(Arc::clone(&requests) as Arc<dyn ObjectStore>, prefix).await;
        let copy = copy(&domain);
        let known = data_file_key("known.vortex");
        store
            .put(&known, "file".into())
            .await
            .expect("deliver one target file");
        commit(
            &mut writer,
            start + 1,
            replace_data_files(&["known.vortex", "withheld.vortex"]),
        )
        .await;
        assert_eq!(
            copy.advance(&domain, 0, || start + 1)
                .await
                .expect("choose the incomplete target")
                .revision,
            0
        );
        assert!(copy.follower.lock().await.present.contains(&known));

        let floor =
            u64::try_from(HeadLogConfig::default().batch_max_records).expect("batch size fits u64");
        commit(
            &mut writer,
            start + 2,
            replace_data_files(&["checkpoint.vortex"]),
        )
        .await;
        for number in 4..=floor + 1 {
            commit(&mut writer, start + number, Vec::new()).await;
        }
        let root = Record {
            committed_unix_ms: 0,
            actions: vec![
                create_table(),
                add_files("initial", vec![data_file("checkpoint.vortex")]),
            ],
        };
        writer
            .publish_checkpoint(floor, root.encode_to_vec().into())
            .await
            .expect("upload the checkpoint at the sealed batch boundary");
        commit(&mut writer, start + floor + 2, Vec::new()).await;
        assert_eq!(writer.state().head.floor, floor);
        assert!(floor > 2);

        let before = requests.log().len();
        assert_eq!(
            copy.advance(&domain, 0, || start + floor + 2)
                .await
                .expect("reopen above the served commit")
                .revision,
            0
        );
        assert_eq!(copy.follower.lock().await.reader.state().head.floor, floor);
        store
            .put(&data_file_key("withheld.vortex"), "file".into())
            .await
            .expect("deliver the rest of the original target");
        assert_eq!(
            copy.advance(&domain, 0, || start + floor + 3)
                .await
                .expect("serve the original target after the reopen")
                .revision,
            1
        );
        assert_eq!(copy.follower.lock().await.served, 2);
        assert_eq!(
            served_files(&domain).await,
            ["known.vortex", "withheld.vortex"]
        );
        {
            let follower = copy.follower.lock().await;
            assert_eq!(
                follower
                    .oldest_unserved
                    .map(|time| (time.committed_ms, time.waiting_since_ms)),
                Some((None, follower.reader.published_ms()))
            );
        }
        assert_eq!(
            requests.log()[before..]
                .iter()
                .filter(|request| request.op == Op::Head && request.path == known)
                .count(),
            0,
            "the reopen and the next round can reuse the known file"
        );

        // A changed head at the same floor must be readable even while serving below it.
        commit(
            &mut writer,
            start + floor + 4,
            replace_data_files(&["latest.vortex"]),
        )
        .await;
        assert_eq!(writer.state().head.floor, floor);
        store
            .put(&data_file_key("checkpoint.vortex"), "file".into())
            .await
            .expect("complete the reopened target");
        store
            .put(&data_file_key("latest.vortex"), "file".into())
            .await
            .expect("complete the newest commit");
        let before = requests.log().len();
        assert_eq!(
            copy.advance(&domain, 0, || start + floor + 5)
                .await
                .expect("follow the log from the reopened reader")
                .revision,
            3
        );
        assert_eq!(copy.follower.lock().await.served, floor + 3);
        assert_eq!(served_files(&domain).await, ["latest.vortex"]);
        assert!(
            requests.log()[before..]
                .iter()
                .all(|request| !request.path.prefix_matches(&checkpoint_directory)),
            "continue from the reopened reader without reading its checkpoint again"
        );
    }

    #[tokio::test]
    async fn a_checkpoint_reopen_uses_the_first_commit_after_the_target() {
        let config = HeadLogConfig {
            batch_max_records: 3,
            ..HeadLogConfig::default()
        };
        let (store, prefix, mut writer) = new_log_with_config(config).await;
        let start = 1_800_000_000_000;
        commit(&mut writer, start, vec![create_table()]).await;
        let domain = open_domain(Arc::clone(&store), prefix).await;
        let copy = copy(&domain);
        for elapsed in 1..=2 {
            commit(&mut writer, start + elapsed, Vec::new()).await;
        }
        commit(
            &mut writer,
            start + 3,
            replace_data_files(&["target.vortex"]),
        )
        .await;
        writer.wait_for_sealing().await;
        assert_eq!(
            copy.advance(&domain, 0, || start + 3)
                .await
                .expect("choose commit four as the target")
                .revision,
            0
        );
        let root = Record {
            committed_unix_ms: 0,
            actions: vec![create_table()],
        };
        writer
            .publish_checkpoint(3, root.encode_to_vec().into())
            .await
            .expect("checkpoint between the served commit and the target");
        commit(
            &mut writer,
            start + 4,
            replace_data_files(&["latest.vortex"]),
        )
        .await;
        assert_eq!(writer.state().head.floor, 3);

        store
            .put(&data_file_key("target.vortex"), "file".into())
            .await
            .expect("complete the target at commit four");
        let now = start + 5;
        assert_eq!(
            copy.advance(&domain, 0, || now)
                .await
                .expect("reopen at commit three and publish commit four")
                .revision,
            1
        );
        assert_eq!(copy.follower.lock().await.reader.state().head.floor, 3);
        assert_eq!(copy.follower.lock().await.served, 4);
        assert_eq!(served_files(&domain).await, ["target.vortex"]);
        assert_eq!(
            copy.follower
                .lock()
                .await
                .oldest_unserved
                .and_then(|time| time.committed_ms),
            Some(start + 4)
        );
        assert_eq!(copy.lag_at(now), Duration::from_millis(1));
    }

    #[tokio::test]
    async fn a_long_wait_backs_off_missing_object_checks() {
        use object_store_sim::{Op, fault::FaultStore};

        let (store, prefix, mut writer) = new_log().await;
        let first = 1_800_000_000_000;
        let data = Path::from("state/datasets/orders/data").join(TABLE_ID);
        store
            .put(&data_file_key("present.vortex"), "file".into())
            .await
            .expect("deliver one file before opening the copy");
        commit(
            &mut writer,
            first - 1_000,
            vec![create_table(), add_data_file("present.vortex")],
        )
        .await;
        let requests = Arc::new(FaultStore::new(store));
        let domain = open_domain(Arc::clone(&requests) as Arc<dyn ObjectStore>, prefix).await;
        let copy = copy(&domain);
        commit(
            &mut writer,
            first,
            (0..20)
                .map(|i| add_data_file(&format!("missing-{i}.vortex")))
                .collect(),
        )
        .await;

        let heads = || {
            requests
                .log()
                .iter()
                .filter(|request| request.op == Op::Head && request.path.prefix_matches(&data))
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
    }

    fn replace_data_files(names: &[&str]) -> Vec<Action> {
        vec![
            Action::new(Kind::RemoveFiles(proto::RemoveBySnapshot {
                table_id: TABLE_ID.to_string(),
                select: proto::Select::Listed as i32,
                snapshot_ids: vec!["initial".to_string()],
            })),
            add_files(
                "initial",
                names.iter().map(|name| data_file(name)).collect(),
            ),
        ]
    }

    async fn served_files(domain: &Domain) -> Vec<String> {
        let state = domain.read().await.expect("read the served version");
        let mut files: Vec<_> = state.state.tables[TABLE_ID]
            .live_files()
            .into_keys()
            .map(str::to_string)
            .collect();
        files.sort_unstable();
        files
    }

    #[tokio::test]
    async fn a_busy_writer_cannot_starve_the_copy() {
        use object_store_sim::{Op, fault::FaultStore};

        const DELAY: u64 = 5;
        let (store, prefix, mut writer) = new_log().await;
        let start = 1_800_000_000_000;
        commit(&mut writer, start, vec![create_table()]).await;
        let requests = Arc::new(FaultStore::new(Arc::clone(&store)));
        let domain = open_domain(Arc::clone(&requests) as Arc<dyn ObjectStore>, prefix).await;
        let copy = copy(&domain);

        // Always waiting for the newest head would leave the first version served forever.
        for round in 1..=30 {
            let now = start + round * 1_000;
            commit(
                &mut writer,
                now,
                replace_data_files(&[&format!("{round}.vortex")]),
            )
            .await;
            if round > DELAY {
                let delivered = format!("{}.vortex", round - DELAY);
                store
                    .put(&data_file_key(&delivered), "file".into())
                    .await
                    .expect("replicate the delayed file");
            }
            let followed = copy
                .advance(&domain, 0, || now)
                .await
                .expect("follow busy writer");
            let switches = (round - 1) / DELAY;
            let expected = if switches == 0 {
                0
            } else {
                1 + (switches - 1) * DELAY
            };
            let expected_files = if expected == 0 {
                vec![]
            } else {
                vec![format!("{expected}.vortex")]
            };
            assert_eq!(followed.revision, switches, "round {round}");
            assert_eq!(
                copy.follower.lock().await.served,
                expected + 1,
                "round {round}"
            );
            assert_eq!(served_files(&domain).await, expected_files, "round {round}");
            assert_eq!(
                copy.lag_at(now),
                Duration::from_secs(round - expected - 1),
                "lag starts at the first commit after the version served in round {round}"
            );
        }
        let mutations: Vec<_> = requests
            .log()
            .into_iter()
            .filter(|request| {
                !matches!(
                    request.op,
                    Op::Get | Op::GetConditional | Op::Head | Op::List
                )
            })
            .collect();
        assert_eq!(mutations.len(), 0, "replica issued mutating requests");
    }

    #[tokio::test]
    async fn a_long_delivery_delay_still_allows_repeated_switches() {
        const ROUNDS: u64 = 180;
        const COMMIT_INTERVAL: u64 = 5;
        const DELIVERY_DELAY: u64 = 20;
        const ROUND_MS: u64 = 60_000;

        let (store, prefix, mut writer) = new_log().await;
        let start = 1_800_000_000_000;
        commit(&mut writer, start, vec![create_table()]).await;
        let domain = open_domain(Arc::clone(&store), prefix).await;
        let copy = copy(&domain);
        let mut revision = 0;
        let mut max_trailing_rounds = 0;

        for round in 1..=ROUNDS {
            let now = start + round * ROUND_MS;
            if round.is_multiple_of(COMMIT_INTERVAL) {
                commit(
                    &mut writer,
                    now,
                    replace_data_files(&[&format!("{round}.vortex")]),
                )
                .await;
            }
            if round > DELIVERY_DELAY && (round - DELIVERY_DELAY).is_multiple_of(COMMIT_INTERVAL) {
                let delivered = format!("{}.vortex", round - DELIVERY_DELAY);
                store
                    .put(&data_file_key(&delivered), "file".into())
                    .await
                    .expect("replicate the delayed file");
            }
            revision = copy
                .advance(&domain, 0, || now)
                .await
                .expect("follow the writer with a twenty-minute delivery delay")
                .revision;
            let served_round = (copy.follower.lock().await.served - 1) * COMMIT_INTERVAL;
            max_trailing_rounds = max_trailing_rounds.max(round - served_round);
        }

        // The first switch is in minute 25, and then a switch happens every
        // 20 minutes. Just before each later switch the served commit is 39 minutes old.
        assert_eq!((revision, max_trailing_rounds), (8, 2 * DELIVERY_DELAY - 1));
        assert_eq!(copy.follower.lock().await.served, 30);
        assert_eq!(served_files(&domain).await, ["145.vortex"]);
    }

    #[tokio::test]
    async fn a_long_delivery_delay_warns_once_and_keeps_the_target() {
        let (store, prefix, mut writer) = new_log().await;
        let start = 1_800_000_000_000;
        commit(&mut writer, start - 1_000, vec![create_table()]).await;
        let domain = open_domain(Arc::clone(&store), prefix).await;
        let copy = copy(&domain);

        commit(&mut writer, start, replace_data_files(&["missing.vortex"])).await;
        assert_eq!(
            copy.advance(&domain, 0, || start)
                .await
                .expect("choose the incomplete target")
                .revision,
            0
        );
        store
            .put(&data_file_key("next.vortex"), "file".into())
            .await
            .expect("deliver the newer commit's file");
        let next = start + 1;
        commit(&mut writer, next, replace_data_files(&["next.vortex"])).await;

        let due = start + WAIT_WARNING_MS;
        let expected_warning = "Dataset 'orders' (cayenne) has waited 15 minutes for 1 file of the version committed at 2027-01-15T08:00:00Z to arrive in 's3://copy/state'. Check bucket replication.";
        for now in [due - 1, due, due + PRESENCE_RETRY_INTERVAL_MS] {
            let revision = copy
                .advance(&domain, 0, || now)
                .await
                .expect("keep waiting for the original target")
                .revision;
            assert_eq!(revision, 0, "at {} ms", now - start);
            let follower = copy.follower.lock().await;
            assert_eq!(
                follower.target.as_ref().map(|target| target.commit.number),
                Some(2)
            );
            assert_eq!(follower.tip.number, 3);
            assert_eq!(copy.lag_at(now), Duration::from_millis(now - start));
            assert_eq!(
                follower.waiting_warning.as_deref(),
                (now >= due).then_some(expected_warning)
            );
        }
        assert_eq!(served_files(&domain).await, Vec::<String>::new());

        store
            .put(&data_file_key("missing.vortex"), "file".into())
            .await
            .expect("deliver the original target's file");
        let delivered = start + 20 * 60_000;
        let followed = copy
            .advance(&domain, 0, || delivered)
            .await
            .expect("serve the original target and then the newer commit");
        assert_eq!(followed.revision, 2);
        assert_eq!(followed.oldest_unserved_ms, Some(start));
        assert_eq!(
            domain.inner.take().await.followed(1).oldest_unserved_ms,
            Some(next)
        );
        assert_eq!(copy.follower.lock().await.served, 3);
        assert_eq!(served_files(&domain).await, ["next.vortex"]);
        // Both switches reach queries in one round, which keeps the longer delay.
        assert_eq!(
            copy.lag_at(delivered),
            Duration::from_millis(delivered - start)
        );
    }

    #[tokio::test]
    async fn a_thousand_unserved_commits_leave_one_target_and_one_tip() {
        let (store, prefix, mut writer) = new_log().await;
        let first = 1_800_000_000_000;
        commit(&mut writer, first - 1_000, vec![create_table()]).await;
        let domain = open_domain(Arc::clone(&store), prefix).await;
        let copy = copy(&domain);

        for i in 0..1_000 {
            let mut actions = vec![Action::new(Kind::AdvanceSeq(proto::AdvanceSeq {
                table_id: TABLE_ID.to_string(),
                to: i64::try_from(i + 1).expect("sequence fits i64"),
            }))];
            if i == 0 {
                actions.push(add_data_file("missing.vortex"));
            }
            commit(&mut writer, first + i, actions).await;
            if i == 0 || i % 100 == 99 {
                let followed = copy
                    .advance(&domain, 0, || first + i)
                    .await
                    .expect("read unserved commits");
                assert_eq!(
                    followed.revision,
                    0,
                    "after reading {} unserved commits",
                    i + 1
                );
            }
        }
        {
            let follower = copy.follower.lock().await;
            let target = follower.target.as_ref().expect("one incomplete target");
            assert_eq!(target.commit.number, 2);
            assert_eq!(target.commit.state.tables[TABLE_ID].seq, 1);
            assert_eq!(
                target.first_after.and_then(|time| time.committed_ms),
                Some(first + 1)
            );
            assert_eq!(follower.tip.number, 1_001);
            assert_eq!(follower.tip.state.tables[TABLE_ID].seq, 1_000);
        }
        let served_at = first + 2_000;
        assert_eq!(copy.lag_at(served_at), Duration::from_secs(2));
        store
            .put(&data_file_key("missing.vortex"), "file".into())
            .await
            .expect("deliver the file shared by both commits");
        let publication = copy
            .advance(&domain, 0, || served_at)
            .await
            .expect("publish the target and tip in one round");
        assert_eq!(publication.revision, 2);
        let follower = copy.follower.lock().await;
        assert_eq!(follower.served, 1_001);
        assert_eq!(
            follower.target.as_ref().map(|target| target.commit.number),
            None
        );
        assert_eq!(copy.lag_at(served_at), Duration::from_secs(2));
    }

    #[tokio::test]
    async fn waiting_warning_uses_the_target_commit_time() {
        let (store, prefix, mut writer) = new_log().await;
        let older = 1_767_225_600_000;
        let target_time = older + 10 * 60_000;
        commit(&mut writer, older - 1_000, vec![create_table()]).await;
        let domain = open_domain(Arc::clone(&store), prefix).await;
        let copy = copy(&domain);
        assert_eq!(copy.follower.lock().await.served, 1);

        commit(&mut writer, older, Vec::new()).await;
        commit(
            &mut writer,
            target_time,
            vec![add_data_file("missing.vortex")],
        )
        .await;
        let due = target_time + 15 * 60_000;
        let expected_warning = "Dataset 'orders' (cayenne) has waited 15 minutes for 1 file of the version committed at 2026-01-01T00:10:00Z to arrive in 's3://copy/state'. Check bucket replication.";
        for now in [
            older + 15 * 60_000,
            due - 1,
            due,
            due + PRESENCE_RETRY_INTERVAL_MS,
        ] {
            let status = copy
                .advance(&domain, 0, || now)
                .await
                .expect("poll the copy");
            assert_eq!(status.revision, 0);
            let follower = copy.follower.lock().await;
            assert_eq!(
                follower.target.as_ref().map(|target| target.commit.number),
                Some(3)
            );
            assert_eq!(copy.lag_at(now), Duration::from_millis(now - older));
            assert_eq!(
                follower.waiting_warning.as_deref(),
                (now >= due).then_some(expected_warning),
                "warning at {now}"
            );
        }
    }

    #[tokio::test]
    async fn cold_open_lag_and_warning_use_the_newest_commit_time() {
        let (store, prefix, mut writer) = new_log().await;
        let newest = 1_767_225_600_000;
        commit(&mut writer, newest - 20 * 60_000, vec![create_table()]).await;
        commit(&mut writer, newest - 10 * 60_000, Vec::new()).await;
        commit(&mut writer, newest, vec![add_data_file("missing.vortex")]).await;
        let domain = open_domain(store, prefix).await;
        let copy = copy(&domain);
        assert!(!copy.ready());
        let opened_at = newest + 1_000;
        let initial_lag = copy.lag_at(opened_at);
        let due = newest + 15 * 60_000;
        let expected_warning = "Dataset 'orders' (cayenne) has waited 15 minutes for 1 file of the version committed at 2026-01-01T00:00:00Z to arrive in 's3://copy/state'. Check bucket replication.";
        for now in [opened_at, due - 1, due] {
            let followed = copy
                .advance(&domain, 0, || now)
                .await
                .expect("wait for file");
            assert_eq!(followed.revision, 0);
            assert_eq!(
                copy.follower.lock().await.waiting_warning.as_deref(),
                (now >= due).then_some(expected_warning)
            );
        }

        assert_eq!(initial_lag, Duration::from_secs(1));
    }

    #[tokio::test]
    async fn cold_open_waits_for_the_newest_commit_even_with_complete_history() {
        let (store, prefix, mut writer) = new_log().await;
        let now = clock_ms();
        store
            .put(&data_file_key("old.vortex"), "file".into())
            .await
            .expect("deliver the first file");
        commit(
            &mut writer,
            now,
            vec![create_table(), add_data_file("old.vortex")],
        )
        .await;
        let warm = open_domain(Arc::clone(&store), prefix.clone()).await;
        commit(&mut writer, now + 1, replace_data_files(&["new.vortex"])).await;
        let cold = open_domain(Arc::clone(&store), prefix).await;
        let follower = copy(&cold);

        assert!(
            !follower.ready(),
            "cold open cannot serve the older complete commit"
        );
        assert!(matches!(
            cold.read().await,
            Err(crate::CatalogError::DatasetNotArrived { dataset, location })
                if dataset == TABLE_ID && location.as_ref() == "s3://copy/state"
        ));
        assert_eq!(served_files(&warm).await, ["old.vortex"]);
        store
            .put(&data_file_key("new.vortex"), "file".into())
            .await
            .expect("deliver the newest file");
        let publication = follower
            .advance(&cold, 0, || now + 2)
            .await
            .expect("serve the cold copy");
        assert_eq!(publication.revision, 1);
        assert!(follower.ready());
        assert_eq!(follower.follower.lock().await.served, 2);
        assert_eq!(served_files(&cold).await, ["new.vortex"]);
    }

    #[tokio::test]
    async fn cold_open_checks_references_outside_the_dataset_log_prefix() {
        let (store, prefix, mut writer) = new_log().await;
        let now = clock_ms();
        let mut table = create_table();
        let Some(Kind::CreateTable(action)) = &mut table.kind else {
            panic!("expected create-table action");
        };
        action.path = "s3://copy/state/other-data".to_string();
        store
            .put(
                &Path::from("state/other-data/orders/external.vortex"),
                "file".into(),
            )
            .await
            .expect("deliver referenced object outside the log prefix");
        commit(
            &mut writer,
            now,
            vec![table, add_data_file("external.vortex")],
        )
        .await;
        let domain = open_domain(store, prefix).await;
        assert!(copy(&domain).ready());
        assert_eq!(served_files(&domain).await, ["external.vortex"]);
    }

    #[tokio::test]
    async fn publication_keeps_only_the_served_versions_objects_in_present() {
        let (store, prefix, mut writer) = new_log().await;
        let now = 1_800_000_000_000;
        let previous = data_file_key("previous.vortex");
        let current = data_file_key("current.vortex");
        for key in [&previous, &current] {
            store.put(key, "file".into()).await.expect("deliver file");
        }
        commit(
            &mut writer,
            now,
            vec![create_table(), add_data_file("previous.vortex")],
        )
        .await;
        let domain = open_domain(store, prefix).await;
        let copy = copy(&domain);
        assert_eq!(copy.follower.lock().await.present, [previous].into());
        commit(
            &mut writer,
            now + 1,
            replace_data_files(&["current.vortex"]),
        )
        .await;
        let followed = copy
            .advance(&domain, 0, || now + 1)
            .await
            .expect("publish replacement");
        assert_eq!(followed.revision, 1);
        assert_eq!(copy.follower.lock().await.present, [current].into());
        assert_eq!(served_files(&domain).await, ["current.vortex"]);
    }

    #[tokio::test]
    async fn a_presence_failure_on_the_next_target_keeps_the_complete_target_served() {
        use object_store_sim::{Op, fault::FaultStore};

        let (store, prefix, mut writer) = new_log().await;
        let now = 1_800_000_000_000;
        commit(&mut writer, now, vec![create_table()]).await;
        let faults = Arc::new(FaultStore::new(Arc::clone(&store)));
        let domain = open_domain(Arc::clone(&faults) as Arc<dyn ObjectStore>, prefix).await;
        let copy = copy(&domain);
        commit(&mut writer, now + 1, replace_data_files(&["target.vortex"])).await;
        let followed = copy
            .advance(&domain, 0, || now + 1)
            .await
            .expect("choose the target");
        assert_eq!(followed.revision, 0);
        commit(&mut writer, now + 2, replace_data_files(&["tip.vortex"])).await;
        let tip = data_file_key("tip.vortex");
        for key in [data_file_key("target.vortex"), tip.clone()] {
            store.put(&key, "file".into()).await.expect("deliver file");
        }
        faults.fail_while(Op::Head, move |path| path == &tip);
        let error = copy
            .advance(&domain, 0, || now + 2)
            .await
            .expect_err("the tip check fails");
        assert!(
            matches!(
                &error,
                crate::CatalogError::ObjectStore {
                    source: object_store::Error::Generic { store: "FaultStore", source },
                } if source.to_string() == "get failed before I/O"
            ),
            "{error}"
        );
        assert_eq!(domain.inner.take().await.followed(0).revision, 1);
        assert_eq!(served_files(&domain).await, ["target.vortex"]);
        assert_eq!(copy.follower.lock().await.served, 2);
        faults.clear_rules();
        let followed = copy
            .advance(&domain, 0, || now + 3)
            .await
            .expect("publish the tip");
        assert_eq!(followed.revision, 2);
        assert_eq!(copy.follower.lock().await.served, 3);
        assert_eq!(served_files(&domain).await, ["tip.vortex"]);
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
