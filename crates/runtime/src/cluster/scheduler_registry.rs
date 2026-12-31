/*
Copyright 2026 The Spice.ai OSS Authors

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

//! Scheduler-side registration loop, discovery, and reaper wiring.
//!
//! All non-job distributed state now lives in a single document
//! (`cluster.json`) and per-scheduler heartbeats live in
//! `heartbeats/{id}.json`. See
//! `plans/consolidate-cluster-state-into-cluster-json.md`.

use arc_swap::ArcSwapOption;
use object_store::UpdateVersion;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use app::spicepod::component::runtime::{StateLocation, StateSource};
use futures::FutureExt;
use futures::future::{Fuse, FusedFuture};
use object_store::ObjectStore;
use object_store_occ::lease::LapseClock;
use runtime_secrets::Secrets;
use snafu::prelude::*;
use tokio::runtime::Handle;
use tokio::sync::RwLock;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use crate::Runtime;
use crate::cluster::cluster_state::{
    self, ClusterStateStore, MutateError, MutateOk, MutationOutcome, SchedulerEntry,
    TableEntryChanges, UNREGISTERED_TABLE_RETENTION,
};
use crate::cluster::heartbeat::{self, SchedulerHeartbeatStore};
use crate::cluster::reaper::{self, Reaper};
use crate::datafusion::DataFusion;
use datafusion::common::TableReference;
use object_store_occ::cleanup;
use runtime_metrics::cluster as cluster_metrics;

const DEFAULT_TTL_MS: u64 = 30_000;

/// Upper bound on the deadline for the membership read that gates a heartbeat.
/// The effective deadline is derived from the scheduler's own heartbeat
/// interval by [`membership_check_timeout`] and capped here, because `ttl_ms`
/// is carried per entry: a fixed deadline could exceed the interval for a short
/// TTL and delay a beat far enough for peers to reap a healthy scheduler.
const MEMBERSHIP_CHECK_TIMEOUT_CAP: Duration = Duration::from_secs(2);

/// Deadline for a single conditional heartbeat write.
///
/// Object-store clients default to request timeouts around the same order as a
/// scheduler's TTL, so one stalled write would otherwise hold the registry task —
/// which also drives discovery, recovery and the reaper — for a whole TTL while
/// the last good beat ages out. Cancelling a write is safe here only because an
/// unknown outcome clears the retained version instead of being mistaken for
/// supersession: the next tick re-reads the beat rather than trusting a predicate
/// that may already have been superseded by this very write.
fn heartbeat_write_timeout(ttl_ms: u64) -> Duration {
    let interval = Duration::from_millis(ttl_ms.saturating_div(HEARTBEAT_DIVISOR).max(1));
    interval / 3
}

/// Deadline for the membership read that gates a heartbeat, as a fraction of
/// that scheduler's heartbeat interval so it always fits inside one beat.
fn membership_check_timeout(ttl_ms: u64) -> Duration {
    let interval = Duration::from_millis(ttl_ms.saturating_div(HEARTBEAT_DIVISOR).max(1));
    (interval / 6).min(MEMBERSHIP_CHECK_TIMEOUT_CAP)
}

/// Worst case wall time for one heartbeat tick, from the deadlines above:
/// `MAX_HEARTBEAT_CAS_ATTEMPTS` x (beat read + ownership read + write + the
/// ownership read after a write conflict). The fractions are chosen so this stays
/// below the TTL for *any* `ttl_ms`, because a tick that can outlast the TTL
/// starves the beats it exists to publish — and it also blocks discovery,
/// recovery and the reaper, which share the task.
#[cfg(test)]
fn worst_case_tick(ttl_ms: u64) -> Duration {
    let reads = membership_check_timeout(ttl_ms) * 3;
    let write = heartbeat_write_timeout(ttl_ms);
    (reads + write) * u32::try_from(MAX_HEARTBEAT_CAS_ATTEMPTS).unwrap_or(u32::MAX)
}

/// Where the list of query servers is, in the scheduler's folder.
const QUERY_SERVERS_FOLDER: &str = "query-servers";

const DISCOVERY_INTERVAL: Duration = Duration::from_secs(5);
const JOB_RECOVERY_INTERVAL: Duration = Duration::from_secs(10);
const HEARTBEAT_DIVISOR: u64 = 3;

/// Compare-and-set attempts for one heartbeat before skipping this beat.
/// Contention means another incarnation is writing the same key, which is
/// resolved by re-reading membership rather than by writing harder.
const MAX_HEARTBEAT_CAS_ATTEMPTS: usize = 2;

#[derive(Debug, Snafu)]
pub enum Error {
    #[snafu(display("Failed to initialize scheduler state object store: {source}"))]
    ObjectStoreState {
        source: Box<dyn std::error::Error + Send + Sync>,
    },

    /// The process holding the id was seen heartbeating after this one tried
    /// to register, so two running processes share the identity.
    #[snafu(display(
        "Scheduler registration record already exists for {scheduler_id} and is still active"
    ))]
    SchedulerIdConflict { scheduler_id: String },

    #[snafu(display("Missing scheduler advertise address for registration"))]
    MissingAdvertiseAddress,

    #[snafu(display("Failed to access cluster state: {source}"))]
    ClusterState { source: MutateError },

    #[snafu(display("Failed to access scheduler heartbeats: {source}"))]
    Heartbeat { source: heartbeat::Error },
}

pub type Result<T, E = Error> = std::result::Result<T, E>;

pub type SchedulerPeers = HashMap<String, SchedulerEntry>;

/// The advertise addresses of the peer schedulers other than `local`, each once.
/// During a rolling upgrade one scheduler can be registered under both its
/// previous `host:port` key and its instance identity until the older entry
/// expires; both entries carry the same address.
#[must_use]
pub fn remote_scheduler_addresses(peers: &SchedulerPeers, local: &str) -> Vec<String> {
    let local = local
        .split_once("://")
        .map_or(local, |(_, address)| address);
    let addresses: std::collections::BTreeSet<&str> = peers
        .values()
        .map(|peer| peer.advertise_address.as_str())
        .filter(|address| *address != local)
        .collect();
    addresses.into_iter().map(str::to_string).collect()
}

struct SchedulerRegistryRunner {
    cluster: Arc<ClusterStateStore>,
    heartbeats: Arc<SchedulerHeartbeatStore>,
    reaper: Reaper,
    scheduler_id: String,
    instance_id: Uuid,
    entry: SchedulerEntry,
    peers: Arc<RwLock<SchedulerPeers>>,
    /// The async query jobs a scheduler recovers and cleans up. `None` in the
    /// list of query servers.
    job_executor: Option<Arc<crate::jobs::JobExecutor>>,
    /// Set once this incarnation has been *definitively* observed as
    /// superseded. Sticky, so a later failed read cannot resume claiming the
    /// heartbeat key.
    superseded: Arc<AtomicBool>,
    /// Version of this incarnation's last successful heartbeat write. A read
    /// failure therefore does not force a choice between writing blind and
    /// skipping: the write stays conditional on what this process last wrote, so
    /// a successor that has written since is protected by the predicate rather
    /// than by a liveness guess.
    last_written_version: Arc<ArcSwapOption<UpdateVersion>>,
}

pub async fn start_scheduler_registry(
    rt: Arc<Runtime>,
    state: Option<&StateLocation>,
    cancel: CancellationToken,
    peers: Arc<RwLock<SchedulerPeers>>,
    cluster: Arc<ClusterStateStore>,
    heartbeats: Arc<SchedulerHeartbeatStore>,
) -> Result<()> {
    let datafusion = rt.datafusion();
    let advertise_host = datafusion
        .cluster_config
        .node_advertise_address()
        .ok_or(Error::MissingAdvertiseAddress)?
        .to_string();

    let scheduler_id = datafusion.cluster_config.instance_id().to_string();

    // A new id for each run, so two runs of one instance never share it.
    let instance_id = Uuid::now_v7();
    let now = now_ms()?;
    let entry = SchedulerEntry {
        scheduler_id: scheduler_id.clone(),
        instance_id,
        advertise_address: format!(
            "{advertise_host}:{}",
            datafusion.cluster_config.node_bind_address().port()
        ),
        grpc_address: format!(
            "{advertise_host}:{}",
            rt.config().flight_bind_address.port()
        ),
        http_address: format!("{advertise_host}:{}", rt.config().http_bind_address.port()),
        started_at_ms: now,
        ttl_ms: DEFAULT_TTL_MS,
        build_version: env!("CARGO_PKG_VERSION").to_string(),
        labels: HashMap::new(),
    };

    // Initialize job executor for async SQL queries. Reuses the raw
    // (store, base_prefix) pair behind ClusterStateStore.
    let state = state.ok_or_else(|| Error::ObjectStoreState {
        source: "scheduler state_location is not configured (set runtime.scheduler.state_location or runtime.state.location)"
            .into(),
    })?;
    let (store, base_prefix) = build_object_store(rt.as_ref(), state).await?;
    let job_store = crate::jobs::JobStore::new(
        Arc::clone(&store),
        base_prefix.clone(),
        instance_id.to_string(),
    );
    let job_executor = Arc::new(crate::jobs::JobExecutor::new(
        Arc::new(job_store),
        rt.datafusion(),
    ));
    rt.set_job_executor(Arc::clone(&job_executor)).await;
    tracing::info!(
        "Initialized async SQL jobs API with state location: {}",
        state.location
    );

    let reaper = Reaper::new(Arc::clone(&cluster), Arc::clone(&heartbeats));

    // The job-recovery sweep runs inside the runner's select loop (see `run`), so
    // it shares this already-tracked registry task's lifecycle and graceful
    // shutdown rather than a separate untracked tokio::spawn.
    let runner = SchedulerRegistryRunner {
        cluster,
        heartbeats,
        reaper,
        scheduler_id,
        instance_id,
        entry,
        peers,
        job_executor: Some(job_executor),
        superseded: Arc::new(AtomicBool::new(false)),
        last_written_version: Arc::new(ArcSwapOption::empty()),
    };

    let result = runner.run(cancel).await;
    if let Err(Error::SchedulerIdConflict { scheduler_id }) = &result {
        tracing::error!(
            "{}",
            util::instance_id::duplicate_instance_message(scheduler_id, &state.location)
        );
    }
    result
}

/// Keeps this server in the list of the servers that split queries over each
/// other, and `peers` at the live ones, until `cancel`. The list has the format
/// of the schedulers' and a folder of its own beside it, so neither is taken for
/// the other.
pub(crate) async fn start_query_server_registry(
    rt: Arc<Runtime>,
    state: &StateLocation,
    advertise_address: String,
    cancel: CancellationToken,
    peers: Arc<RwLock<SchedulerPeers>>,
) -> Result<()> {
    let (store, base_prefix) = build_object_store(rt.as_ref(), state).await?;
    let prefix = format!(
        "{}/{QUERY_SERVERS_FOLDER}",
        base_prefix.trim_end_matches('/')
    );
    let prefix = prefix.trim_start_matches('/');
    let cluster = Arc::new(ClusterStateStore::new(Arc::clone(&store), prefix));
    let heartbeats = Arc::new(SchedulerHeartbeatStore::new(store, prefix));
    let scheduler_id = rt.df.cluster_config.instance_id().to_string();
    let instance_id = Uuid::now_v7();
    let entry = SchedulerEntry {
        scheduler_id: scheduler_id.clone(),
        instance_id,
        grpc_address: advertise_address.clone(),
        http_address: advertise_address.clone(),
        advertise_address,
        started_at_ms: now_ms()?,
        ttl_ms: DEFAULT_TTL_MS,
        build_version: env!("CARGO_PKG_VERSION").to_string(),
        labels: HashMap::new(),
    };
    SchedulerRegistryRunner {
        reaper: Reaper::new(Arc::clone(&cluster), Arc::clone(&heartbeats)),
        cluster,
        heartbeats,
        scheduler_id,
        instance_id,
        entry,
        peers,
        job_executor: None,
        superseded: Arc::new(AtomicBool::new(false)),
        last_written_version: Arc::new(ArcSwapOption::empty()),
    }
    .run(cancel)
    .await
}

/// What one scheduler cleanup pass did.
struct CleanupPass {
    jobs: crate::jobs::Result<usize>,
    tables: std::result::Result<TableEntryChanges, MutateError>,
    heartbeats: reaper::Result<usize>,
}

impl CleanupPass {
    fn log(&self) {
        tracing::debug!(
            jobs_deleted = self.jobs.as_ref().ok(),
            tables_removed = self
                .tables
                .as_ref()
                .ok()
                .map(|changes| changes.removed.len()),
            heartbeat_files_deleted = self.heartbeats.as_ref().ok(),
            "State cleanup pass finished"
        );
        match &self.jobs {
            Ok(0) => {}
            Ok(deleted) => tracing::info!(
                "State cleanup deleted {deleted} async query jobs, with their results, that finished more than {} ago.",
                cleanup::describe(cleanup::age(crate::jobs::DEFAULT_RESULT_TTL))
            ),
            Err(err) => tracing::warn!(
                "Failed to delete finished async query jobs, so their results stay in the scheduler state location until the next attempt: {err}"
            ),
        }
        match &self.tables {
            Ok(changes) if changes.removed.is_empty() => {}
            Ok(changes) => tracing::info!(
                "State cleanup removed {} tables from the cluster state, as no scheduler has had them registered for {}: {}.",
                changes.removed.len(),
                cleanup::describe(cleanup::age(UNREGISTERED_TABLE_RETENTION)),
                changes
                    .removed
                    .iter()
                    .map(|table| format!("'{table}'"))
                    .collect::<Vec<_>>()
                    .join(", ")
            ),
            Err(err) => tracing::warn!(
                "Failed to remove unregistered tables from the cluster state, so they stay until the next attempt: {err}"
            ),
        }
        match &self.heartbeats {
            Ok(0) => {}
            Ok(deleted) => tracing::info!(
                "State cleanup deleted {deleted} heartbeat files of schedulers that left the cluster more than {} ago.",
                cleanup::describe(cleanup::age(reaper::HEARTBEAT_RETENTION))
            ),
            Err(err) => tracing::warn!(
                "Failed to delete the heartbeat files of schedulers that left the cluster, so they stay in the scheduler state location until the next attempt: {err}"
            ),
        }
    }
}

/// Records in the cluster document which of its tables this scheduler has
/// registered, which removes the entries of tables no scheduler has registered
/// for [`UNREGISTERED_TABLE_RETENTION`].
async fn reconcile_table_entries(
    cluster: &ClusterStateStore,
    df: &DataFusion,
) -> std::result::Result<TableEntryChanges, MutateError> {
    let state = cluster.read().await?;
    let mut registered = HashMap::new();
    for table in state.accelerations.keys().chain(state.catalog.keys()) {
        if !registered.contains_key(table) {
            registered.insert(table.clone(), is_registered(df, table).await);
        }
    }
    cluster.reconcile_table_entries(&registered).await
}

/// Whether `table`, a table entry's `catalog.schema.table` name, resolves to a
/// table this scheduler has registered. A name that does not split into exactly
/// three parts cannot be resolved without guessing where its dots belong, so it
/// counts as registered and its entry stays.
async fn is_registered(df: &DataFusion, table: &str) -> bool {
    let parts: Vec<&str> = table.split('.').collect();
    let [catalog, schema, name] = parts.as_slice() else {
        return true;
    };
    df.get_table(&TableReference::full(*catalog, *schema, *name))
        .await
        .is_some()
}

/// Resumes any running job whose recorded scheduler instance is not currently
/// live. Each driving scheduler records its own `instance_id` on the job, and
/// this scheduler's id is always treated as live so it never reclaims its own
/// in-flight jobs.
async fn recover_orphaned_jobs(
    job_executor: &crate::jobs::JobExecutor,
    peers: &RwLock<SchedulerPeers>,
    instance_id: Uuid,
) {
    let live: HashSet<String> = {
        let guard = peers.read().await;
        let mut live: HashSet<String> = guard.values().map(|e| e.instance_id.to_string()).collect();
        live.insert(instance_id.to_string());
        live
    };

    // One listing serves both the takeover of running jobs below and of queued ones after it.
    let jobs = match job_executor.list_all_jobs(None).await {
        Ok(jobs) => jobs,
        Err(err) => {
            tracing::warn!("Failed to list jobs during recovery sweep: {err}");
            return;
        }
    };

    for job in jobs
        .iter()
        .filter(|job| job.status == crate::jobs::JobStatus::Running)
    {
        let driven = job
            .scheduler_node
            .as_ref()
            .is_some_and(|node| live.contains(node));
        if !driven {
            tracing::info!(
                job_id = %job.job_id,
                scheduler_node = ?job.scheduler_node,
                "Recovering job orphaned by a lost scheduler"
            );
            job_executor.resume(job).await;
        }
    }

    job_executor.recover_queued(&jobs, &live).await;
}

impl SchedulerRegistryRunner {
    async fn run(self, cancel: CancellationToken) -> Result<()> {
        self.cluster.bootstrap().await.context(ClusterStateSnafu)?;
        self.register_self().await?;

        let heartbeat_interval =
            Duration::from_millis(self.entry.ttl_ms.saturating_div(HEARTBEAT_DIVISOR).max(1));
        let reaper_interval = Duration::from_millis(self.entry.ttl_ms);
        let reaper_jittered = heartbeat::jitter(reaper_interval, 0.2);
        let mut heartbeat_tick = tokio::time::interval(heartbeat_interval);
        let mut discovery_tick = tokio::time::interval(DISCOVERY_INTERVAL);
        let mut reaper_tick = tokio::time::interval(reaper_jittered);
        // `interval_at` starts the first recovery sweep one interval out, so the
        // initial discovery below has populated `peers` before we judge any job
        // orphaned — otherwise live schedulers look lost at startup.
        let mut recovery_tick = tokio::time::interval_at(
            tokio::time::Instant::now() + JOB_RECOVERY_INTERVAL,
            JOB_RECOVERY_INTERVAL,
        );
        let mut next_cleanup = std::pin::pin!(tokio::time::sleep(cleanup::next_pass_delay()));
        // A recovery sweep or cleanup pass issues requests for as long as there is work,
        // so each runs beside the other arms rather than inside one: a long pass must
        // not hold up the heartbeat that tells peers this scheduler is alive.
        let mut recovery = std::pin::pin!(Fuse::terminated());
        let mut cleanup = std::pin::pin!(Fuse::terminated());

        // Run an initial discovery so peers are populated promptly.
        if let Err(err) = self.refresh_peers().await {
            tracing::warn!("Initial {} discovery failed: {err}", self.member());
        }

        loop {
            tokio::select! {
                () = cancel.cancelled() => {
                    self.shutdown().await;
                    break;
                }
                _ = heartbeat_tick.tick() => {
                    if let Err(err) = self.send_heartbeat().await {
                        tracing::warn!("Heartbeat of this {} failed: {err}", self.member());
                    }
                }
                _ = discovery_tick.tick() => {
                    if let Err(err) = self.refresh_peers().await {
                        tracing::warn!("Discovery of each {} failed: {err}", self.member());
                    }
                }
                _ = reaper_tick.tick() => {
                    match self.reaper.tick().await {
                        Ok(out) if !out.evicted.is_empty() => {
                            tracing::info!(
                                evicted = ?out.evicted,
                                skipped = ?out.skipped,
                                "Reaper tick"
                            );
                        }
                        Ok(_) => {}
                        Err(err) => tracing::warn!("Reaper tick failed: {err}"),
                    }
                }
                _ = recovery_tick.tick(), if recovery.is_terminated() => {
                    if let Some(jobs) = &self.job_executor {
                        recovery.set(
                            recover_orphaned_jobs(jobs, &self.peers, self.instance_id).fuse(),
                        );
                    }
                }
                () = &mut recovery => {}
                () = &mut next_cleanup, if cleanup.is_terminated() => {
                    cleanup.set(self.cleanup_pass().fuse());
                }
                pass = &mut cleanup => {
                    pass.log();
                    next_cleanup
                        .as_mut()
                        .reset(tokio::time::Instant::now() + cleanup::next_pass_delay());
                }
            }
        }

        Ok(())
    }

    /// Deletes the async query jobs that finished long enough ago, removes the
    /// entries of tables no scheduler has had registered for
    /// [`UNREGISTERED_TABLE_RETENTION`], and deletes the heartbeat files of
    /// schedulers that left the cluster, once a file is
    /// [`reaper::HEARTBEAT_RETENTION`] old.
    async fn cleanup_pass(&self) -> CleanupPass {
        let (jobs, tables) = match &self.job_executor {
            Some(jobs) => (
                jobs.cleanup_expired_jobs().await,
                reconcile_table_entries(&self.cluster, jobs.datafusion()).await,
            ),
            None => (Ok(0), Ok(TableEntryChanges::default())),
        };
        let heartbeats = self
            .reaper
            .delete_departed_heartbeats(cleanup::age(reaper::HEARTBEAT_RETENTION))
            .await;
        CleanupPass {
            jobs,
            tables,
            heartbeats,
        }
    }

    async fn register_self(&self) -> Result<()> {
        let entry = self.entry.clone();
        let scheduler_id = self.scheduler_id.clone();
        let instance_id = self.instance_id;
        // How long this process has seen the id's heartbeat object, or its
        // absence, unchanged while one process held the registration, keyed by
        // that process. A process that has just started has seen nothing yet,
        // so it cannot judge the registered entry gone until it has watched the
        // heartbeat for a TTL; neither can it judge an entry registered since
        // it started watching, such as another restart's.
        let registration_lapse = LapseClock::default();

        let observed_version = loop {
            let read_at = tokio::time::Instant::now();
            let observed = self
                .heartbeats
                .read_versioned(&self.scheduler_id)
                .await
                .context(HeartbeatSnafu)?;
            let observed_version = observed.as_ref().map(|(_, version)| version.clone());
            let observed_beat = observed.and_then(|(beat, _)| beat);

            let res = self
                .cluster
                .mutate(|state| {
                    if let Some(existing) = state.schedulers.get(&scheduler_id) {
                        let unchanged_for = registration_lapse.observe(
                            &existing.instance_id.to_string(),
                            observed_version.as_ref(),
                            read_at,
                        );
                        // Judge the registered entry by *its own* heartbeat. The
                        // key is shared, so a beat left by another incarnation says
                        // nothing about this entry: if a successor commits its
                        // membership and dies before its first beat, the
                        // predecessor's beat is what remains, and treating that as
                        // a disqualifying mismatch would lock the id forever
                        // (registration refuses, and the reaper skips the same
                        // mismatch).
                        //
                        // A foreign beat is therefore not proof this entry is
                        // alive — but a beat that keeps changing is proof that
                        // something is actively writing the key, so the key must
                        // also have stopped changing for both TTLs. Otherwise a
                        // legacy writer that briefly overwrites a live successor's
                        // beat would let a third incarnation evict that live
                        // successor.
                        let lapse_ms = match observed_beat.as_ref() {
                            Some(beat) if beat.instance_id == existing.instance_id => beat.ttl_ms,
                            Some(foreign) => foreign.ttl_ms.max(existing.ttl_ms),
                            None => existing.ttl_ms,
                        };
                        if unchanged_for >= Duration::from_millis(lapse_ms) {
                            state.schedulers.insert(scheduler_id.clone(), entry.clone());
                            MutationOutcome::Apply
                        } else if existing.instance_id == instance_id {
                            // Re-register on top of our own (e.g. retry).
                            MutationOutcome::NoChange
                        } else {
                            MutationOutcome::Abort(MutateError::Conflict {
                                message: format!(
                                    "scheduler id {scheduler_id} is already registered"
                                ),
                            })
                        }
                    } else {
                        state.schedulers.insert(scheduler_id.clone(), entry.clone());
                        MutationOutcome::Apply
                    }
                })
                .await;

            match res {
                Ok(_) => break observed_version,
                Err(MutateError::Conflict { .. }) => {
                    if self.holder_keeps_beating(observed_version.as_ref()).await {
                        return Err(Error::SchedulerIdConflict {
                            scheduler_id: self.scheduler_id.clone(),
                        });
                    }
                    // The heartbeat did not move for another interval: look
                    // again, until it has stayed unchanged for the TTL.
                }
                Err(other) => return Err(Error::ClusterState { source: other }),
            }
        };

        // Write our first heartbeat so peers see liveness on next discovery. This
        // write is conditional on the beat observed above, like every other
        // heartbeat write: registration commits membership first, and if this
        // task stalls in between, a successor can register and publish its own
        // beat — an unconditional seed would replace it and recreate exactly the
        // false-orphan window this guards against.
        //
        // Its version is retained, because without one an incarnation whose reads
        // fail from birth would have nothing to condition on and would skip every
        // beat until it was reaped.
        match self.write_seed_beat(observed_version.as_ref()).await {
            Ok(version) => {
                self.last_written_version.store(version.map(Arc::new));
                Ok(())
            }
            // Someone wrote the key between the observation and this seed. Leave
            // it alone: membership already names this incarnation, so the first
            // heartbeat tick reclaims the key legitimately once it can read the
            // beat and re-confirm ownership. Liveness is delayed by at most one
            // interval, where overwriting could silence a live successor.
            Err(heartbeat::Error::HeartbeatSupersededDuringWrite { .. }) => {
                // The key moved between the observation and this write. Membership
                // was just committed under OCC, so this incarnation is provably the
                // registered owner *now* and may reclaim the key — but only against
                // a freshly read version, so a successor that registered after this
                // commit still wins. Leaving it unwritten instead would publish no
                // liveness at all, and if `cluster.json` then became unreadable
                // this incarnation could not reclaim later either.
                let observed = self
                    .heartbeats
                    .read_versioned(&self.scheduler_id)
                    .await
                    .context(HeartbeatSnafu)?;
                // A fresh *version* is not a fresh ownership proof. Between this
                // incarnation's membership commit and this point, a successor can
                // have committed membership and published its own beat; writing
                // against that beat's version would replace a live successor. So
                // ownership is re-confirmed here, exactly as the heartbeat path
                // does before touching a beat it does not hold.
                match self.read_membership().await {
                    Some(true) => {}
                    Some(false) => {
                        self.superseded.store(true, Ordering::Relaxed);
                        self.last_written_version.store(None);
                        tracing::warn!(
                            scheduler_id = %self.scheduler_id,
                            instance_id = %self.instance_id,
                            "Lost the registration to another incarnation while seeding; retiring"
                        );
                        return Ok(());
                    }
                    None => {
                        self.last_written_version.store(None);
                        tracing::warn!(
                            scheduler_id = %self.scheduler_id,
                            instance_id = %self.instance_id,
                            "Cannot re-confirm ownership while seeding; leaving the heartbeat alone"
                        );
                        return Ok(());
                    }
                }
                let expected = observed.as_ref().map(|(_, version)| version.clone());
                match self.write_seed_beat(expected.as_ref()).await {
                    Ok(version) => {
                        self.last_written_version.store(version.map(Arc::new));
                        Ok(())
                    }
                    Err(heartbeat::Error::HeartbeatSupersededDuringWrite { .. }) => {
                        self.last_written_version.store(None);
                        tracing::warn!(
                            scheduler_id = %self.scheduler_id,
                            instance_id = %self.instance_id,
                            "Heartbeat contended twice while registering; leaving it for the first beat"
                        );
                        Ok(())
                    }
                    Err(source) => Err(Error::Heartbeat { source }),
                }
            }
            Err(source) => Err(Error::Heartbeat { source }),
        }
    }

    /// Watches the id's heartbeat for one heartbeat interval after
    /// registration found the id held by another process. `true` when another
    /// process wrote it in that time, so that process is still running. A
    /// process that crashed leaves a heartbeat that no longer changes.
    async fn holder_keeps_beating(&self, observed: Option<&UpdateVersion>) -> bool {
        let interval =
            Duration::from_millis(self.entry.ttl_ms.saturating_div(HEARTBEAT_DIVISOR).max(1));
        tokio::time::sleep(interval).await;
        match self.heartbeats.read_versioned(&self.scheduler_id).await {
            Ok(Some((beat, version))) if Some(&version) != observed => {
                beat.is_none_or(|beat| beat.instance_id != self.instance_id)
            }
            Ok(_) | Err(_) => false,
        }
    }

    /// A registration heartbeat write, bounded like the loop's writes: an
    /// unbounded put here can outlast the grace period that lets another
    /// incarnation take the id over, which is worse than publishing late.
    async fn write_seed_beat(
        &self,
        expected: Option<&UpdateVersion>,
    ) -> std::result::Result<Option<UpdateVersion>, heartbeat::Error> {
        let write_timeout = heartbeat_write_timeout(self.entry.ttl_ms);
        match tokio::time::timeout(
            write_timeout,
            self.heartbeats.heartbeat_if_unchanged(
                &self.scheduler_id,
                self.instance_id,
                self.entry.ttl_ms,
                expected,
            ),
        )
        .await
        {
            Ok(result) => result,
            Err(_elapsed) => {
                tracing::warn!(
                    scheduler_id = %self.scheduler_id,
                    timeout_ms = write_timeout.as_millis(),
                    "Registration heartbeat write did not complete in time"
                );
                Ok(None)
            }
        }
    }

    async fn send_heartbeat(&self) -> Result<()> {
        // `scheduler_id` is the instance identity and so is stable across
        // restarts, while `instance_id` is new for each run. Two incarnations can
        // therefore share the heartbeat key, and registration deliberately
        // lets a new one take over once the old looks stale. An incarnation
        // that has been superseded must stop claiming the id: otherwise it
        // keeps overwriting the key with its own `instance_id`, `list_alive`
        // filters the *registered* incarnation out as an orphan, and peers
        // re-drive jobs it is still running.
        if self.superseded.load(Ordering::Relaxed) {
            return Ok(());
        }

        self.write_heartbeat().await
    }

    /// `Some(true)` when a successful, bounded read shows this incarnation
    /// registered, `Some(false)` when it shows someone else (or nobody), and
    /// `None` when membership could not be read at all.
    async fn read_membership(&self) -> Option<bool> {
        let read_timeout = membership_check_timeout(self.entry.ttl_ms);
        match tokio::time::timeout(read_timeout, self.cluster.read()).await {
            Ok(Ok(state)) => Some(
                state
                    .schedulers
                    .get(&self.scheduler_id)
                    .map(|entry| entry.instance_id)
                    == Some(self.instance_id),
            ),
            Ok(Err(err)) => {
                tracing::warn!(
                    scheduler_id = %self.scheduler_id,
                    error = %err,
                    "Could not confirm cluster membership; heartbeating anyway"
                );
                None
            }
            Err(_elapsed) => {
                tracing::warn!(
                    scheduler_id = %self.scheduler_id,
                    timeout_ms = read_timeout.as_millis(),
                    "Timed out confirming cluster membership; heartbeating anyway"
                );
                None
            }
        }
    }
    /// Writes the heartbeat without ever overwriting another incarnation's.
    ///
    /// A conditional write proves only "the object did not change since I read
    /// it" — it cannot prove "I am the registered incarnation". The two are
    /// therefore combined: the version predicate closes the window between
    /// checking membership and writing, while `membership` decides whether
    /// writing over a *foreign* beat is permitted at all.
    ///
    /// - Our own beat, or none yet: refresh it. Safe even when membership is
    ///   unreadable, and refusing would self-evict a healthy scheduler.
    /// - A foreign beat: overwrite only against a membership read taken *after*
    ///   that beat was observed, proving we are still registered. Without that
    ///   proof, skip the beat — a superseded incarnation must not refresh over
    ///   its successor merely because `cluster.json` was slow, and an
    ///   observation from earlier in the tick may predate a successor's
    ///   registration.
    async fn write_heartbeat(&self) -> Result<()> {
        for _ in 0..MAX_HEARTBEAT_CAS_ATTEMPTS {
            let read_timeout = membership_check_timeout(self.entry.ttl_ms);
            let (observed, from_cache) = match tokio::time::timeout(
                read_timeout,
                self.heartbeats.read_versioned(&self.scheduler_id),
            )
            .await
            {
                Ok(Ok(result)) => (result, false),
                // A read error and a read timeout are the same situation: the
                // current beat is unknown. Aborting the tick here would let
                // repeated transient errors suppress every beat until the TTL
                // lapses and this healthy scheduler is reaped.
                Ok(Err(err)) => match self.cached_predicate(&format!("{err}")) {
                    Some(version) => (Some((None, version)), true),
                    None => return Ok(()),
                },
                Err(_elapsed) => match self.cached_predicate("read timed out") {
                    Some(version) => (Some((None, version)), true),
                    None => return Ok(()),
                },
            };

            // Ownership is confirmed *after* the beat was read, for every write
            // rather than only for writes over a foreign beat. Refreshing a beat
            // that is already ours looks safe but is not: once membership has
            // moved to a successor, that refresh is exactly the zombie write this
            // guards against — it keeps the key naming a superseded incarnation,
            // so `list_alive` drops the live successor and its jobs are re-driven.
            //
            // A version predicate cannot substitute for this: it proves the beat
            // object has not changed since it was read, not that this incarnation
            // still owns the id, and ownership lives in a different object.
            //
            // An unparsable payload reads back as `None`, so the holder is
            // unknown, which is not evidence that it is ours.
            let holder = observed
                .as_ref()
                .and_then(|(beat, _)| beat.as_ref())
                .map(|beat| beat.instance_id);
            let ours = holder == Some(self.instance_id);
            // No object at all is different from an object whose holder cannot be
            // determined: the write is then a create, which fails outright if a
            // successor got there first, so it cannot displace anyone.
            let absent = observed.is_none();
            match self.read_membership().await {
                Some(true) => {}
                Some(false) => {
                    self.superseded.store(true, Ordering::Relaxed);
                    tracing::warn!(
                        scheduler_id = %self.scheduler_id,
                        instance_id = %self.instance_id,
                        holder = ?holder,
                        "The registered incarnation is someone else; retiring instead of writing"
                    );
                    return Ok(());
                }
                // Membership is unreadable. Refreshing a beat that is already
                // ours — or creating one where there is none — still fails open,
                // because suppressing beats on an unreadable `cluster.json` would
                // self-evict a healthy scheduler, and heartbeats deliberately do
                // not depend on that document. A beat that exists but is not
                // provably ours is left alone: claiming it would assert ownership
                // that cannot be shown.
                None if ours || from_cache || absent => {}
                None => {
                    tracing::warn!(
                        scheduler_id = %self.scheduler_id,
                        instance_id = %self.instance_id,
                        holder = ?holder,
                        "Another incarnation holds the heartbeat and membership is unreadable; skipping this beat"
                    );
                    return Ok(());
                }
            }

            let expected = observed.as_ref().map(|(_, version)| version.clone());
            let write_timeout = heartbeat_write_timeout(self.entry.ttl_ms);
            let written = tokio::time::timeout(
                write_timeout,
                self.heartbeats.heartbeat_if_unchanged(
                    &self.scheduler_id,
                    self.instance_id,
                    self.entry.ttl_ms,
                    expected.as_ref(),
                ),
            )
            .await;
            let Ok(written) = written else {
                // The write may or may not have landed, so the retained version
                // can no longer be trusted as a predicate.
                self.last_written_version.store(None);
                tracing::warn!(
                    scheduler_id = %self.scheduler_id,
                    timeout_ms = write_timeout.as_millis(),
                    "Heartbeat write did not complete in time; its outcome is unknown"
                );
                return Ok(());
            };
            match written {
                Ok(version) => {
                    self.last_written_version.store(version.map(Arc::new));
                    return Ok(());
                }
                Err(heartbeat::Error::HeartbeatSupersededDuringWrite { .. }) if from_cache => {
                    // The predicate came from this incarnation's own last write,
                    // not from a read of the current object. A failed precondition
                    // therefore does not prove someone else took the key: an
                    // earlier write of ours may have landed while its
                    // acknowledgement was lost, moving the version. Treat the
                    // retained version as unusable and wait for a readable beat
                    // rather than retrying against a predicate known to be wrong,
                    // or retiring on evidence that does not exist.
                    self.last_written_version.store(None);
                    tracing::warn!(
                        scheduler_id = %self.scheduler_id,
                        instance_id = %self.instance_id,
                        "Heartbeat version is stale and the beat is unreadable; skipping until it can be read"
                    );
                    return Ok(());
                }
                Err(heartbeat::Error::HeartbeatSupersededDuringWrite { .. }) => {
                    // Someone else wrote between the read and the write. Only a
                    // fresh membership read decides retry versus retire.
                    match self.read_membership().await {
                        // Still ours, so retry: the next attempt re-reads the
                        // beat and re-confirms ownership before writing.
                        Some(true) => {}
                        Some(false) => {
                            self.superseded.store(true, Ordering::Relaxed);
                            tracing::warn!(
                                scheduler_id = %self.scheduler_id,
                                instance_id = %self.instance_id,
                                "Lost the heartbeat to the registered incarnation; retiring"
                            );
                            return Ok(());
                        }
                        None => return Ok(()),
                    }
                }
                Err(source) => return Err(Error::Heartbeat { source }),
            }
        }
        tracing::warn!(
            scheduler_id = %self.scheduler_id,
            "Heartbeat contended by another incarnation; skipping this beat"
        );
        Ok(())
    }

    /// The current beat could not be read. Rather than choose between writing
    /// without a predicate (which cannot prove it is not overwriting a
    /// successor) and skipping until the TTL lapses (which gets a healthy
    /// scheduler reaped), fall back to the version this incarnation last wrote.
    ///
    /// The write therefore stays conditional through a read outage: if a
    /// successor has written since, the predicate fails and the caller
    /// reconciles against membership instead of clobbering it. Read-only
    /// outages, where writes still succeed, no longer force either bad choice.
    ///
    /// Returns `None` only when no write by this incarnation has ever reported a
    /// version — registration seeds one, so in practice this means the store does
    /// not report versions at all — in which case the beat is skipped.
    fn cached_predicate(&self, reason: &str) -> Option<UpdateVersion> {
        let Some(version) = self.last_written_version.load_full() else {
            tracing::warn!(
                scheduler_id = %self.scheduler_id,
                reason,
                "Cannot read the current heartbeat and no prior write to condition on; skipping this beat"
            );
            return None;
        };
        tracing::warn!(
            scheduler_id = %self.scheduler_id,
            reason,
            "Cannot read the current heartbeat; writing conditionally against the last version this process wrote"
        );
        Some(UpdateVersion::clone(&version))
    }

    /// What this process is in the list, for messages.
    fn member(&self) -> &'static str {
        if self.job_executor.is_some() {
            "scheduler"
        } else {
            "query server"
        }
    }

    async fn refresh_peers(&self) -> Result<()> {
        let snap = self.cluster.read().await.context(ClusterStateSnafu)?;
        let alive = self
            .heartbeats
            .list_alive(&snap)
            .await
            .context(HeartbeatSnafu)?;

        let mut next: HashMap<String, SchedulerEntry> = HashMap::new();
        for (id, entry) in &snap.schedulers {
            if alive.contains(id) || id == &self.scheduler_id {
                next.insert(id.clone(), entry.clone());
            }
        }

        let mut peers = self.peers.write().await;
        let previous: HashSet<String> = peers.keys().cloned().collect();
        let next_keys: HashSet<String> = next.keys().cloned().collect();
        let added: Vec<_> = next_keys.difference(&previous).cloned().collect();
        let removed: Vec<_> = previous.difference(&next_keys).cloned().collect();
        if !added.is_empty() || !removed.is_empty() {
            tracing::info!(
                "List of live members updated ({}); added={}, removed={}",
                self.member(),
                added.len(),
                removed.len()
            );
        }
        *peers = next;
        if self.job_executor.is_some() {
            cluster_metrics::set_scheduler_count(&self.entry.advertise_address, peers.len() as u64);
        }
        Ok(())
    }

    async fn shutdown(&self) {
        let scheduler_id = self.scheduler_id.clone();
        let instance_id = self.instance_id;
        let owned_the_entry = match self
            .cluster
            .mutate(|state| match state.schedulers.get(&scheduler_id) {
                Some(entry) if entry.instance_id == instance_id => {
                    state.schedulers.remove(&scheduler_id);
                    MutationOutcome::Apply
                }
                _ => MutationOutcome::NoChange,
            })
            .await
        {
            Ok(MutateOk::Committed) => true,
            // We were not the registered incarnation, so the id — and the
            // heartbeat object under it — belongs to someone else now.
            Ok(MutateOk::AlreadySatisfied) => false,
            Err(err) => {
                tracing::warn!(
                    "Failed to remove this {} from the list on shutdown: {err}",
                    self.member()
                );
                false
            }
        };

        // Deliberately do not delete the heartbeat object. It is keyed by
        // scheduler id alone, and there is no conditional delete, so any
        // delete races a successor: between the mutation above committing and
        // the delete landing, a successor can register and publish its
        // heartbeat, and this process would then erase the new incarnation's
        // liveness — the false-orphan window this change exists to close.
        //
        // Removing the membership entry is sufficient. `list_alive` only
        // reports a heartbeat that matches a registered entry, so with the
        // entry gone the object is inert, and whoever takes the id next
        // overwrites it.
        let _ = owned_the_entry;
    }
}

pub(super) async fn build_object_store(
    rt: &Runtime,
    state: &StateLocation,
) -> Result<(Arc<dyn ObjectStore>, String)> {
    build_object_store_internal(
        Arc::clone(&rt.secrets()),
        rt.tokio_io_runtime().clone(),
        state,
        rt.state_location_check(),
    )
    .await
}

/// Builds the scheduler's store at `state`. A store in `runtime.state` writes
/// only once `check` has passed.
pub async fn build_object_store_internal(
    secrets: Arc<RwLock<Secrets>>,
    io_runtime: Handle,
    state: &StateLocation,
    check: Option<&Arc<runtime_state_location::StateLocationCheck>>,
) -> Result<(Arc<dyn ObjectStore>, String)> {
    let (store, prefix) = runtime_state_location::build_object_store(
        secrets,
        io_runtime,
        state,
        runtime_state_location::StateFeature::Scheduler,
    )
    .await
    .map_err(|source| Error::ObjectStoreState {
        source: Box::new(source),
    })?;
    let store = match check {
        Some(check) if state.source == StateSource::RuntimeState => {
            check.guard(runtime_state_location::StateFeature::Scheduler, store)
        }
        _ => store,
    };
    Ok((store, prefix))
}

fn now_ms() -> Result<u64> {
    cluster_state::now_ms().map_err(|source| Error::ClusterState { source })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::dataaccelerator::AcceleratorEngineRegistry;
    use crate::datafusion::builder::DataFusionBuilder;
    use object_store::ObjectStoreExt;
    use object_store::memory::InMemory;
    use runtime_status as status;

    #[tokio::test]
    async fn registry_runner_basic_register_and_shutdown() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let cluster = Arc::new(ClusterStateStore::new(Arc::clone(&store), ""));
        let heartbeats = Arc::new(SchedulerHeartbeatStore::new(Arc::clone(&store), ""));
        cluster.bootstrap().await.expect("bootstrap");

        let instance_id = Uuid::new_v4();
        let entry = SchedulerEntry {
            scheduler_id: "test:50051".to_string(),
            instance_id,
            advertise_address: "test:50051".to_string(),
            grpc_address: "test:50051".to_string(),
            http_address: "test:8090".to_string(),
            started_at_ms: 0,
            ttl_ms: 30_000,
            build_version: "test".to_string(),
            labels: HashMap::new(),
        };
        let job_store = crate::jobs::JobStore::new(Arc::clone(&store), "", instance_id.to_string());
        let df = DataFusionBuilder::new(
            status::RuntimeStatus::new(),
            Arc::new(AcceleratorEngineRegistry::default()),
            Handle::current(),
        )
        .build();
        let job_executor = Arc::new(crate::jobs::JobExecutor::new(
            Arc::new(job_store),
            Arc::new(df),
        ));
        let runner = SchedulerRegistryRunner {
            cluster: Arc::clone(&cluster),
            heartbeats: Arc::clone(&heartbeats),
            reaper: Reaper::new(Arc::clone(&cluster), Arc::clone(&heartbeats)),
            scheduler_id: "test:50051".to_string(),
            instance_id,
            entry,
            peers: Arc::new(RwLock::new(HashMap::new())),
            job_executor: Some(job_executor),
            superseded: Arc::new(AtomicBool::new(false)),
            last_written_version: Arc::new(ArcSwapOption::empty()),
        };
        runner.register_self().await.expect("register");

        let snap = cluster.read().await.expect("read");
        assert!(snap.schedulers.contains_key("test:50051"));
        let beat = heartbeats.read("test:50051").await.expect("read hb");
        assert!(beat.is_some());

        runner.shutdown().await;
        let snap = cluster.read().await.expect("read");
        assert!(!snap.schedulers.contains_key("test:50051"));
        // Shutdown removes membership and deliberately leaves the heartbeat
        // object alone: deleting a key shared with a possible successor races
        // that successor. With no registered entry the object is inert.
        let alive = heartbeats.list_alive(&snap).await.expect("list alive");
        assert!(!alive.contains("test:50051"));
    }

    /// A superseded incarnation must stop claiming the shared heartbeat key.
    /// `scheduler_id` is stable across restarts, so without this an old
    /// process keeps overwriting the key with its own `instance_id`,
    /// `list_alive` filters the registered incarnation out as an orphan, and
    /// peers re-drive jobs it is still running.
    #[tokio::test]
    async fn a_superseded_incarnation_stops_heartbeating() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let cluster = Arc::new(ClusterStateStore::new(Arc::clone(&store), ""));
        let heartbeats = Arc::new(SchedulerHeartbeatStore::new(Arc::clone(&store), ""));
        cluster.bootstrap().await.expect("bootstrap");

        let instance_id = Uuid::new_v4();
        let successor = Uuid::new_v4();
        let entry = SchedulerEntry {
            scheduler_id: "test:50051".to_string(),
            instance_id,
            advertise_address: "test:50051".to_string(),
            grpc_address: "test:50051".to_string(),
            http_address: "test:8090".to_string(),
            started_at_ms: 0,
            ttl_ms: 30_000,
            build_version: "test".to_string(),
            labels: HashMap::new(),
        };
        let job_store = crate::jobs::JobStore::new(Arc::clone(&store), "", instance_id.to_string());
        let df = DataFusionBuilder::new(
            status::RuntimeStatus::new(),
            Arc::new(AcceleratorEngineRegistry::default()),
            Handle::current(),
        )
        .build();
        let job_executor = Arc::new(crate::jobs::JobExecutor::new(
            Arc::new(job_store),
            Arc::new(df),
        ));
        let runner = SchedulerRegistryRunner {
            cluster: Arc::clone(&cluster),
            heartbeats: Arc::clone(&heartbeats),
            reaper: Reaper::new(Arc::clone(&cluster), Arc::clone(&heartbeats)),
            scheduler_id: "test:50051".to_string(),
            instance_id,
            entry: entry.clone(),
            peers: Arc::new(RwLock::new(HashMap::new())),
            job_executor: Some(job_executor),
            superseded: Arc::new(AtomicBool::new(false)),
            last_written_version: Arc::new(ArcSwapOption::empty()),
        };
        runner.register_self().await.expect("register");

        // A successor takes the id over, as registration allows once the old
        // incarnation looks stale.
        let mut successor_entry = entry;
        successor_entry.instance_id = successor;
        cluster
            .mutate(|state| {
                state
                    .schedulers
                    .insert("test:50051".to_string(), successor_entry.clone());
                MutationOutcome::Apply
            })
            .await
            .expect("successor takes over");
        heartbeats
            .heartbeat("test:50051", successor, 10_000, 30_000)
            .await
            .expect("successor heartbeat");

        // The superseded runner must now decline to write.
        runner.send_heartbeat().await.expect("send_heartbeat");

        let beat = heartbeats
            .read("test:50051")
            .await
            .expect("read hb")
            .expect("heartbeat present");
        assert_eq!(
            beat.instance_id, successor,
            "a superseded incarnation must not overwrite the registered one's heartbeat"
        );
        assert_eq!(beat.last_heartbeat_ms, 10_000);

        // The decision is sticky. Make the next cluster read fail outright and
        // heartbeat again: fail-open would otherwise write, so this is what
        // actually proves the guard — asserting the flag alone would pass even
        // with the guard removed.
        store
            .delete(&object_store::path::Path::from("cluster.json"))
            .await
            .expect("remove cluster state so the next read fails");
        runner
            .send_heartbeat()
            .await
            .expect("send_heartbeat after supersession");

        let beat = heartbeats
            .read("test:50051")
            .await
            .expect("read hb")
            .expect("heartbeat present");
        assert_eq!(
            beat.instance_id, successor,
            "a later failed read must not let a superseded incarnation resume claiming the key"
        );
        assert_eq!(beat.last_heartbeat_ms, 10_000);
        assert!(runner.superseded.load(Ordering::Relaxed));
    }

    /// The membership read sits on the heartbeat path, so its deadline must
    /// stay inside one heartbeat interval for *any* `ttl_ms`, not just the
    /// default: `ttl_ms` is carried per entry, and a short one would otherwise
    /// leave a slow store able to delay beats until peers reap a healthy
    /// scheduler.
    #[test]
    fn membership_check_timeout_stays_within_the_heartbeat_interval() {
        for ttl_ms in [1, 10, 100, 1_000, DEFAULT_TTL_MS, 300_000] {
            let interval = Duration::from_millis(ttl_ms.saturating_div(HEARTBEAT_DIVISOR).max(1));
            let timeout = membership_check_timeout(ttl_ms);
            assert!(
                timeout < interval,
                "ttl_ms={ttl_ms}: deadline {timeout:?} does not fit inside a {interval:?} heartbeat interval"
            );
            assert!(timeout <= MEMBERSHIP_CHECK_TIMEOUT_CAP);
        }
    }

    /// Store that lets a successor complete its takeover *between* the membership
    /// read and the heartbeat read. That window is invisible to a version
    /// predicate: the predicate proves the beat object has not changed since it
    /// was read, while what went stale is the membership observation that
    /// authorised overwriting a foreign beat at all.
    #[derive(Debug)]
    struct TakeOverBetweenMembershipAndBeatRead {
        inner: Arc<dyn ObjectStore>,
        cluster: Arc<ClusterStateStore>,
        heartbeats: Arc<SchedulerHeartbeatStore>,
        successor: Uuid,
        armed: std::sync::atomic::AtomicBool,
    }

    impl std::fmt::Display for TakeOverBetweenMembershipAndBeatRead {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "TakeOverBetweenMembershipAndBeatRead")
        }
    }

    #[async_trait::async_trait]
    impl ObjectStore for TakeOverBetweenMembershipAndBeatRead {
        async fn get_opts(
            &self,
            location: &object_store::path::Path,
            options: object_store::GetOptions,
        ) -> object_store::Result<object_store::GetResult> {
            let result = self.inner.get_opts(location, options).await;
            // Fire once, after the membership read has been answered: the caller
            // now holds a `ConfirmedSelf` observation that is already obsolete.
            if location.as_ref().contains("cluster.json")
                && self.armed.swap(false, std::sync::atomic::Ordering::Relaxed)
            {
                self.cluster
                    .mutate(|state| {
                        if let Some(entry) = state.schedulers.get_mut("test:50051") {
                            entry.instance_id = self.successor;
                            entry.started_at_ms = 50_000;
                        }
                        MutationOutcome::Apply
                    })
                    .await
                    .expect("successor claims membership");
                self.heartbeats
                    .heartbeat("test:50051", self.successor, 60_000, 30_000)
                    .await
                    .expect("successor beat");
            }
            result
        }
        async fn put_opts(
            &self,
            location: &object_store::path::Path,
            payload: object_store::PutPayload,
            opts: object_store::PutOptions,
        ) -> object_store::Result<object_store::PutResult> {
            self.inner.put_opts(location, payload, opts).await
        }
        async fn put_multipart_opts(
            &self,
            location: &object_store::path::Path,
            opts: object_store::PutMultipartOptions,
        ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
            self.inner.put_multipart_opts(location, opts).await
        }
        fn list(
            &self,
            prefix: Option<&object_store::path::Path>,
        ) -> futures::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>>
        {
            self.inner.list(prefix)
        }
        fn delete_stream(
            &self,
            locations: futures::stream::BoxStream<
                'static,
                object_store::Result<object_store::path::Path>,
            >,
        ) -> futures::stream::BoxStream<'static, object_store::Result<object_store::path::Path>>
        {
            self.inner.delete_stream(locations)
        }
        async fn list_with_delimiter(
            &self,
            prefix: Option<&object_store::path::Path>,
        ) -> object_store::Result<object_store::ListResult> {
            self.inner.list_with_delimiter(prefix).await
        }
        async fn copy_opts(
            &self,
            from: &object_store::path::Path,
            to: &object_store::path::Path,
            options: object_store::CopyOptions,
        ) -> object_store::Result<()> {
            self.inner.copy_opts(from, to, options).await
        }
    }

    /// A membership observation authorising the overwrite of a foreign beat can be
    /// obsolete by the time the beat is read. A version predicate does not cover
    /// that window, so the overwrite must be re-authorised against a fresh read.
    #[tokio::test]
    async fn a_successor_registering_before_the_beat_read_is_not_clobbered() {
        let inner: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        // The takeover the wrapper performs must not re-enter the wrapper, so it
        // acts through stores bound directly to the un-wrapped object store.
        let inner_cluster = Arc::new(ClusterStateStore::new(Arc::clone(&inner), ""));
        let inner_heartbeats = Arc::new(SchedulerHeartbeatStore::new(Arc::clone(&inner), ""));
        let successor = Uuid::new_v4();
        let wrapper = Arc::new(TakeOverBetweenMembershipAndBeatRead {
            inner: Arc::clone(&inner),
            cluster: Arc::clone(&inner_cluster),
            heartbeats: Arc::clone(&inner_heartbeats),
            successor,
            armed: std::sync::atomic::AtomicBool::new(false),
        });
        let store: Arc<dyn ObjectStore> = Arc::clone(&wrapper) as Arc<dyn ObjectStore>;
        // The runner reads membership *through* the wrapper, which is what lets
        // the successor land between its membership read and its beat read.
        let cluster = Arc::new(ClusterStateStore::new(Arc::clone(&store), ""));
        let heartbeats = Arc::new(SchedulerHeartbeatStore::new(Arc::clone(&store), ""));
        inner_cluster.bootstrap().await.expect("bootstrap");

        let instance_id = Uuid::new_v4();
        let runner = runner_over(&cluster, &heartbeats, &inner, instance_id);
        runner.register_self().await.expect("register");

        wrapper
            .armed
            .store(true, std::sync::atomic::Ordering::Relaxed);
        runner
            .send_heartbeat()
            .await
            .expect("losing the id mid-tick must not fail the loop");

        let beat = inner_heartbeats
            .read("test:50051")
            .await
            .expect("read")
            .expect("present");
        assert_eq!(
            beat.instance_id, successor,
            "a successor that registered before the beat was read must not be clobbered"
        );
        assert!(
            runner.superseded.load(Ordering::Relaxed),
            "the fresh membership read proves supersession, which must be sticky"
        );
    }

    /// Reclaiming a contended seed is authorised by the membership commit that
    /// preceded it — but only until someone else commits membership. A fresh
    /// *version* is not an ownership proof, so a successor that took the id in
    /// that window must survive.
    #[tokio::test]
    async fn a_contended_seed_does_not_reclaim_from_a_registered_successor() {
        let inner: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let thief = Uuid::new_v4();
        let wrapper = Arc::new(StealKeyBeforeWrite {
            inner: Arc::clone(&inner),
            cluster: Arc::new(ClusterStateStore::new(Arc::clone(&inner), "")),
            thief,
            steal_membership: true,
            armed: std::sync::atomic::AtomicBool::new(true),
        });
        let store: Arc<dyn ObjectStore> = Arc::clone(&wrapper) as Arc<dyn ObjectStore>;
        let cluster = Arc::new(ClusterStateStore::new(Arc::clone(&store), ""));
        let heartbeats = Arc::new(SchedulerHeartbeatStore::new(Arc::clone(&store), ""));
        ClusterStateStore::new(Arc::clone(&inner), "")
            .bootstrap()
            .await
            .expect("bootstrap");
        let observer = Arc::new(SchedulerHeartbeatStore::new(Arc::clone(&inner), ""));

        let instance_id = Uuid::new_v4();
        let runner = runner_over(&cluster, &heartbeats, &inner, instance_id);
        runner.register_self().await.expect("register");

        let beat = observer
            .read("test:50051")
            .await
            .expect("read")
            .expect("present");
        assert_eq!(
            beat.instance_id, thief,
            "a successor that registered during the seed must not be reclaimed from"
        );
        assert!(
            runner.superseded.load(Ordering::Relaxed),
            "losing the registration while seeding must retire this incarnation"
        );
    }

    /// A tick that can outlast the TTL starves the beats it exists to publish, and
    /// blocks discovery, recovery and the reaper on the same task. The deadlines
    /// are fractions of the interval precisely so their worst-case sum stays under
    /// the TTL for *any* `ttl_ms`, not just the default.
    #[test]
    fn the_worst_case_tick_stays_within_the_ttl() {
        for ttl_ms in [
            1,
            10,
            100,
            1_000,
            6_000,
            15_000,
            18_000,
            DEFAULT_TTL_MS,
            300_000,
        ] {
            let worst = worst_case_tick(ttl_ms);
            let ttl = Duration::from_millis(ttl_ms);
            assert!(
                // A 1ms TTL is the one value the bound cannot hold for: every
                // deadline floors at 1ms, so their sum necessarily exceeds it.
                worst < ttl || ttl_ms == 1,
                "ttl_ms={ttl_ms}: worst-case tick {worst:?} does not fit inside a {ttl:?} TTL"
            );
        }
    }

    /// Store whose heartbeat writes hang once armed. Object-store clients default
    /// to request timeouts on the order of a scheduler TTL, so this is the shape
    /// that would otherwise hold the registry task for a whole TTL.
    #[derive(Debug)]
    struct StallingBeatWrites {
        inner: Arc<dyn ObjectStore>,
        armed: std::sync::atomic::AtomicBool,
    }

    impl std::fmt::Display for StallingBeatWrites {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "StallingBeatWrites")
        }
    }

    #[async_trait::async_trait]
    impl ObjectStore for StallingBeatWrites {
        async fn get_opts(
            &self,
            location: &object_store::path::Path,
            options: object_store::GetOptions,
        ) -> object_store::Result<object_store::GetResult> {
            self.inner.get_opts(location, options).await
        }
        async fn put_opts(
            &self,
            location: &object_store::path::Path,
            payload: object_store::PutPayload,
            opts: object_store::PutOptions,
        ) -> object_store::Result<object_store::PutResult> {
            if location.as_ref().contains("heartbeats/")
                && self.armed.load(std::sync::atomic::Ordering::Relaxed)
            {
                return std::future::pending().await;
            }
            self.inner.put_opts(location, payload, opts).await
        }
        async fn put_multipart_opts(
            &self,
            location: &object_store::path::Path,
            opts: object_store::PutMultipartOptions,
        ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
            self.inner.put_multipart_opts(location, opts).await
        }
        fn list(
            &self,
            prefix: Option<&object_store::path::Path>,
        ) -> futures::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>>
        {
            self.inner.list(prefix)
        }
        fn delete_stream(
            &self,
            locations: futures::stream::BoxStream<
                'static,
                object_store::Result<object_store::path::Path>,
            >,
        ) -> futures::stream::BoxStream<'static, object_store::Result<object_store::path::Path>>
        {
            self.inner.delete_stream(locations)
        }
        async fn list_with_delimiter(
            &self,
            prefix: Option<&object_store::path::Path>,
        ) -> object_store::Result<object_store::ListResult> {
            self.inner.list_with_delimiter(prefix).await
        }
        async fn copy_opts(
            &self,
            from: &object_store::path::Path,
            to: &object_store::path::Path,
            options: object_store::CopyOptions,
        ) -> object_store::Result<()> {
            self.inner.copy_opts(from, to, options).await
        }
    }

    /// A stalled write must not hold the registry task — which also drives
    /// discovery, recovery and the reaper — for anything like a TTL, and because
    /// its outcome is unknown it must not leave a predicate behind that the next
    /// tick would trust.
    #[tokio::test]
    async fn a_stalled_write_is_bounded_and_discards_its_predicate() {
        let inner: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let wrapper = Arc::new(StallingBeatWrites {
            inner: Arc::clone(&inner),
            armed: std::sync::atomic::AtomicBool::new(false),
        });
        let store: Arc<dyn ObjectStore> = Arc::clone(&wrapper) as Arc<dyn ObjectStore>;
        let cluster = Arc::new(ClusterStateStore::new(Arc::clone(&inner), ""));
        let heartbeats = Arc::new(SchedulerHeartbeatStore::new(Arc::clone(&store), ""));
        cluster.bootstrap().await.expect("bootstrap");

        let instance_id = Uuid::new_v4();
        let mut runner = runner_over(&cluster, &heartbeats, &inner, instance_id);
        // Short TTL: the write deadline scales with it, keeping the test quick.
        runner.entry.ttl_ms = 600;
        runner.register_self().await.expect("register");
        assert!(
            runner.last_written_version.load_full().is_some(),
            "registration must retain the version it wrote"
        );

        wrapper
            .armed
            .store(true, std::sync::atomic::Ordering::Relaxed);
        let deadline = heartbeat_write_timeout(runner.entry.ttl_ms);
        let started = tokio::time::Instant::now();
        runner
            .send_heartbeat()
            .await
            .expect("a stalled write must not fail the loop");
        let elapsed = started.elapsed();

        assert!(
            elapsed < deadline * 4,
            "a stalled write must be bounded near its {}ms deadline, took {}ms",
            deadline.as_millis(),
            elapsed.as_millis()
        );
        assert!(
            runner.last_written_version.load_full().is_none(),
            "a write whose outcome is unknown must not leave a predicate behind"
        );
    }

    /// Store that writes a foreign beat once, just before the caller's own write
    /// lands, so a conditional write finds the key changed under it.
    #[derive(Debug)]
    struct StealKeyBeforeWrite {
        inner: Arc<dyn ObjectStore>,
        cluster: Arc<ClusterStateStore>,
        thief: Uuid,
        /// When set, the thief also commits membership, so it is the registered
        /// owner rather than a writer with no claim.
        steal_membership: bool,
        armed: std::sync::atomic::AtomicBool,
    }

    impl std::fmt::Display for StealKeyBeforeWrite {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "StealKeyBeforeWrite")
        }
    }

    #[async_trait::async_trait]
    impl ObjectStore for StealKeyBeforeWrite {
        async fn get_opts(
            &self,
            location: &object_store::path::Path,
            options: object_store::GetOptions,
        ) -> object_store::Result<object_store::GetResult> {
            self.inner.get_opts(location, options).await
        }
        async fn put_opts(
            &self,
            location: &object_store::path::Path,
            payload: object_store::PutPayload,
            opts: object_store::PutOptions,
        ) -> object_store::Result<object_store::PutResult> {
            if location.as_ref().contains("heartbeats/")
                && self.armed.swap(false, std::sync::atomic::Ordering::Relaxed)
            {
                let beat = crate::cluster::heartbeat::SchedulerHeartbeat {
                    scheduler_id: "test:50051".to_string(),
                    instance_id: self.thief,
                    last_heartbeat_ms: 5_000,
                    ttl_ms: 30_000,
                };
                self.inner
                    .put_opts(
                        location,
                        serde_json::to_vec(&beat).expect("serialize").into(),
                        object_store::PutOptions::from(object_store::PutMode::Overwrite),
                    )
                    .await?;
                if self.steal_membership {
                    self.cluster
                        .mutate(|state| {
                            if let Some(entry) = state.schedulers.get_mut("test:50051") {
                                entry.instance_id = self.thief;
                                entry.started_at_ms = 50_000;
                            }
                            MutationOutcome::Apply
                        })
                        .await
                        .expect("thief claims membership");
                }
            }
            self.inner.put_opts(location, payload, opts).await
        }
        async fn put_multipart_opts(
            &self,
            location: &object_store::path::Path,
            opts: object_store::PutMultipartOptions,
        ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
            self.inner.put_multipart_opts(location, opts).await
        }
        fn list(
            &self,
            prefix: Option<&object_store::path::Path>,
        ) -> futures::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>>
        {
            self.inner.list(prefix)
        }
        fn delete_stream(
            &self,
            locations: futures::stream::BoxStream<
                'static,
                object_store::Result<object_store::path::Path>,
            >,
        ) -> futures::stream::BoxStream<'static, object_store::Result<object_store::path::Path>>
        {
            self.inner.delete_stream(locations)
        }
        async fn list_with_delimiter(
            &self,
            prefix: Option<&object_store::path::Path>,
        ) -> object_store::Result<object_store::ListResult> {
            self.inner.list_with_delimiter(prefix).await
        }
        async fn copy_opts(
            &self,
            from: &object_store::path::Path,
            to: &object_store::path::Path,
            options: object_store::CopyOptions,
        ) -> object_store::Result<()> {
            self.inner.copy_opts(from, to, options).await
        }
    }

    /// A seed write that loses its race must not leave the registered incarnation
    /// with no liveness at all: membership was just committed under OCC, so it may
    /// reclaim the key against a freshly read version. Leaving it unwritten would
    /// also strand it if `cluster.json` became unreadable afterwards.
    #[tokio::test]
    async fn a_contended_seed_write_still_publishes_liveness() {
        let inner: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let thief = Uuid::new_v4();
        let wrapper = Arc::new(StealKeyBeforeWrite {
            inner: Arc::clone(&inner),
            cluster: Arc::new(ClusterStateStore::new(Arc::clone(&inner), "")),
            thief,
            steal_membership: false,
            armed: std::sync::atomic::AtomicBool::new(true),
        });
        let store: Arc<dyn ObjectStore> = Arc::clone(&wrapper) as Arc<dyn ObjectStore>;
        let cluster = Arc::new(ClusterStateStore::new(Arc::clone(&inner), ""));
        let heartbeats = Arc::new(SchedulerHeartbeatStore::new(Arc::clone(&store), ""));
        cluster.bootstrap().await.expect("bootstrap");
        let observer = Arc::new(SchedulerHeartbeatStore::new(Arc::clone(&inner), ""));

        let instance_id = Uuid::new_v4();
        let runner = runner_over(&cluster, &heartbeats, &inner, instance_id);
        runner.register_self().await.expect("register");

        let beat = observer
            .read("test:50051")
            .await
            .expect("read")
            .expect("a registered incarnation must publish a heartbeat");
        assert_eq!(
            beat.instance_id, instance_id,
            "the registered incarnation must reclaim the key it just won"
        );
    }

    /// Store whose heartbeat *reads* fail on demand while writes keep working —
    /// the asymmetric outage that decides between clobbering a successor and
    /// letting a healthy scheduler's TTL lapse.
    #[derive(Debug)]
    struct FailingBeatReads {
        inner: Arc<dyn ObjectStore>,
        failing: std::sync::atomic::AtomicBool,
        beat_writes: std::sync::atomic::AtomicUsize,
    }

    impl std::fmt::Display for FailingBeatReads {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "FailingBeatReads")
        }
    }

    #[async_trait::async_trait]
    impl ObjectStore for FailingBeatReads {
        async fn get_opts(
            &self,
            location: &object_store::path::Path,
            options: object_store::GetOptions,
        ) -> object_store::Result<object_store::GetResult> {
            if location.as_ref().contains("heartbeats/")
                && self.failing.load(std::sync::atomic::Ordering::Relaxed)
            {
                return Err(object_store::Error::Generic {
                    store: "FailingBeatReads",
                    source: "injected heartbeat read failure".into(),
                });
            }
            self.inner.get_opts(location, options).await
        }
        async fn put_opts(
            &self,
            location: &object_store::path::Path,
            payload: object_store::PutPayload,
            opts: object_store::PutOptions,
        ) -> object_store::Result<object_store::PutResult> {
            let result = self.inner.put_opts(location, payload, opts).await;
            if result.is_ok() && location.as_ref().contains("heartbeats/") {
                self.beat_writes
                    .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            }
            result
        }
        async fn put_multipart_opts(
            &self,
            location: &object_store::path::Path,
            opts: object_store::PutMultipartOptions,
        ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
            self.inner.put_multipart_opts(location, opts).await
        }
        fn list(
            &self,
            prefix: Option<&object_store::path::Path>,
        ) -> futures::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>>
        {
            self.inner.list(prefix)
        }
        fn delete_stream(
            &self,
            locations: futures::stream::BoxStream<
                'static,
                object_store::Result<object_store::path::Path>,
            >,
        ) -> futures::stream::BoxStream<'static, object_store::Result<object_store::path::Path>>
        {
            self.inner.delete_stream(locations)
        }
        async fn list_with_delimiter(
            &self,
            prefix: Option<&object_store::path::Path>,
        ) -> object_store::Result<object_store::ListResult> {
            self.inner.list_with_delimiter(prefix).await
        }
        async fn copy_opts(
            &self,
            from: &object_store::path::Path,
            to: &object_store::path::Path,
            options: object_store::CopyOptions,
        ) -> object_store::Result<()> {
            self.inner.copy_opts(from, to, options).await
        }
    }

    /// Builds a runner over the given stores. `inner` is the un-wrapped store, so
    /// a test can observe and seed state the runner sees through its wrapper.
    fn runner_over(
        cluster: &Arc<ClusterStateStore>,
        heartbeats: &Arc<SchedulerHeartbeatStore>,
        inner: &Arc<dyn ObjectStore>,
        instance_id: Uuid,
    ) -> SchedulerRegistryRunner {
        let entry = SchedulerEntry {
            scheduler_id: "test:50051".to_string(),
            instance_id,
            advertise_address: "test:50051".to_string(),
            grpc_address: "test:50051".to_string(),
            http_address: "test:8090".to_string(),
            started_at_ms: 0,
            ttl_ms: 30_000,
            build_version: "test".to_string(),
            labels: HashMap::new(),
        };
        let job_store = crate::jobs::JobStore::new(Arc::clone(inner), "", instance_id.to_string());
        let df = DataFusionBuilder::new(
            status::RuntimeStatus::new(),
            Arc::new(AcceleratorEngineRegistry::default()),
            Handle::current(),
        )
        .build();
        let job_executor = Arc::new(crate::jobs::JobExecutor::new(
            Arc::new(job_store),
            Arc::new(df),
        ));
        SchedulerRegistryRunner {
            cluster: Arc::clone(cluster),
            heartbeats: Arc::clone(heartbeats),
            reaper: Reaper::new(Arc::clone(cluster), Arc::clone(heartbeats)),
            scheduler_id: "test:50051".to_string(),
            instance_id,
            entry,
            peers: Arc::new(RwLock::new(HashMap::new())),
            job_executor: Some(job_executor),
            superseded: Arc::new(AtomicBool::new(false)),
            last_written_version: Arc::new(ArcSwapOption::empty()),
        }
    }

    /// A read-only outage must not cost this scheduler its liveness. Writes still
    /// work, so the beat is written conditionally against the version this
    /// process last wrote rather than skipped until the TTL lapses.
    #[tokio::test]
    async fn a_heartbeat_read_outage_still_refreshes_the_heartbeat() {
        let inner: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let wrapper = Arc::new(FailingBeatReads {
            inner: Arc::clone(&inner),
            failing: std::sync::atomic::AtomicBool::new(false),
            beat_writes: std::sync::atomic::AtomicUsize::new(0),
        });
        let store: Arc<dyn ObjectStore> = Arc::clone(&wrapper) as Arc<dyn ObjectStore>;
        let cluster = Arc::new(ClusterStateStore::new(Arc::clone(&inner), ""));
        let heartbeats = Arc::new(SchedulerHeartbeatStore::new(Arc::clone(&store), ""));
        cluster.bootstrap().await.expect("bootstrap");
        let observer = Arc::new(SchedulerHeartbeatStore::new(Arc::clone(&inner), ""));

        let instance_id = Uuid::new_v4();
        let runner = runner_over(&cluster, &heartbeats, &inner, instance_id);
        runner.register_self().await.expect("register");
        // One good tick, so there is a version to condition on.
        runner.send_heartbeat().await.expect("first beat");
        let before = observer
            .read("test:50051")
            .await
            .expect("read")
            .expect("present");

        wrapper
            .failing
            .store(true, std::sync::atomic::Ordering::Relaxed);
        let writes_before = wrapper
            .beat_writes
            .load(std::sync::atomic::Ordering::Relaxed);
        runner
            .send_heartbeat()
            .await
            .expect("a read outage must not fail the loop");
        assert_eq!(
            wrapper
                .beat_writes
                .load(std::sync::atomic::Ordering::Relaxed),
            writes_before + 1,
            "the beat must actually be written during a read outage, not merely left alone"
        );

        let after = observer
            .read("test:50051")
            .await
            .expect("read")
            .expect("present");
        assert_eq!(
            after.instance_id, instance_id,
            "the beat must still belong to this incarnation"
        );
        assert!(
            after.last_heartbeat_ms >= before.last_heartbeat_ms,
            "the refreshed beat must not move backwards: {} < {}",
            after.last_heartbeat_ms,
            before.last_heartbeat_ms
        );
        assert!(
            !runner.superseded.load(Ordering::Relaxed),
            "a read outage is not evidence of supersession"
        );
    }

    /// When membership has already moved to the successor, a read outage must not
    /// stop this incarnation from noticing: it retires on the membership read
    /// alone, without attempting any write.
    #[tokio::test]
    async fn a_read_outage_retires_when_membership_has_moved_on() {
        let inner: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let wrapper = Arc::new(FailingBeatReads {
            inner: Arc::clone(&inner),
            failing: std::sync::atomic::AtomicBool::new(false),
            beat_writes: std::sync::atomic::AtomicUsize::new(0),
        });
        let store: Arc<dyn ObjectStore> = Arc::clone(&wrapper) as Arc<dyn ObjectStore>;
        let cluster = Arc::new(ClusterStateStore::new(Arc::clone(&inner), ""));
        let heartbeats = Arc::new(SchedulerHeartbeatStore::new(Arc::clone(&store), ""));
        cluster.bootstrap().await.expect("bootstrap");
        let observer = Arc::new(SchedulerHeartbeatStore::new(Arc::clone(&inner), ""));

        let instance_id = Uuid::new_v4();
        let successor = Uuid::new_v4();
        let runner = runner_over(&cluster, &heartbeats, &inner, instance_id);
        runner.register_self().await.expect("register");
        runner.send_heartbeat().await.expect("first beat");

        // A real takeover: membership *and* the heartbeat move to the successor.
        cluster
            .mutate(|state| {
                if let Some(entry) = state.schedulers.get_mut("test:50051") {
                    entry.instance_id = successor;
                    entry.started_at_ms = 50_000;
                }
                MutationOutcome::Apply
            })
            .await
            .expect("successor claims membership");
        heartbeats
            .heartbeat("test:50051", successor, 60_000, 30_000)
            .await
            .expect("successor beat");

        wrapper
            .failing
            .store(true, std::sync::atomic::Ordering::Relaxed);
        runner
            .send_heartbeat()
            .await
            .expect("losing the key must not fail the loop");

        let beat = observer
            .read("test:50051")
            .await
            .expect("read")
            .expect("present");
        assert_eq!(
            beat.instance_id, successor,
            "a successor must not be clobbered by a write made during a read outage"
        );
        assert!(
            runner.superseded.load(Ordering::Relaxed),
            "losing the conditional write to the registered incarnation retires this one"
        );
    }

    /// The clobber this change exists to prevent, in the form that actually
    /// reaches the conditional write: the beat has been written by someone else,
    /// but membership still names this incarnation, so it does not retire. Its
    /// beat cannot be read, so ownership of the *object* cannot be re-observed —
    /// only the version it last wrote is available. That predicate no longer
    /// matches, so the write must fail rather than overwrite the other beat.
    #[tokio::test]
    async fn a_read_outage_does_not_clobber_a_beat_written_since_the_last_write() {
        let inner: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let wrapper = Arc::new(FailingBeatReads {
            inner: Arc::clone(&inner),
            failing: std::sync::atomic::AtomicBool::new(false),
            beat_writes: std::sync::atomic::AtomicUsize::new(0),
        });
        let store: Arc<dyn ObjectStore> = Arc::clone(&wrapper) as Arc<dyn ObjectStore>;
        let cluster = Arc::new(ClusterStateStore::new(Arc::clone(&inner), ""));
        let heartbeats = Arc::new(SchedulerHeartbeatStore::new(Arc::clone(&store), ""));
        cluster.bootstrap().await.expect("bootstrap");
        let observer = Arc::new(SchedulerHeartbeatStore::new(Arc::clone(&inner), ""));

        let instance_id = Uuid::new_v4();
        let other = Uuid::new_v4();
        let runner = runner_over(&cluster, &heartbeats, &inner, instance_id);
        runner.register_self().await.expect("register");
        // A good tick, so there is a version to condition on.
        runner.send_heartbeat().await.expect("first beat");

        // Someone else writes the key. Membership is untouched, so this
        // incarnation still believes — correctly — that it is registered.
        heartbeats
            .heartbeat("test:50051", other, 60_000, 30_000)
            .await
            .expect("other beat");

        wrapper
            .failing
            .store(true, std::sync::atomic::Ordering::Relaxed);
        runner
            .send_heartbeat()
            .await
            .expect("a contended beat during a read outage must not fail the loop");

        let beat = observer
            .read("test:50051")
            .await
            .expect("read")
            .expect("present");
        assert_eq!(
            beat.instance_id, other,
            "a write during a read outage must stay conditional and lose to the newer beat"
        );
        assert_eq!(
            beat.last_heartbeat_ms, 60_000,
            "the other beat must be left exactly as written"
        );
    }

    /// Reads failing from the moment the process registers must not cost it its
    /// liveness. The unconditional first write seeds a predicate, so the beat can
    /// still be refreshed conditionally without ever having read the object.
    #[tokio::test]
    async fn a_read_outage_from_birth_still_refreshes_the_heartbeat() {
        let inner: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let wrapper = Arc::new(FailingBeatReads {
            inner: Arc::clone(&inner),
            failing: std::sync::atomic::AtomicBool::new(false),
            beat_writes: std::sync::atomic::AtomicUsize::new(0),
        });
        let store: Arc<dyn ObjectStore> = Arc::clone(&wrapper) as Arc<dyn ObjectStore>;
        let cluster = Arc::new(ClusterStateStore::new(Arc::clone(&inner), ""));
        let heartbeats = Arc::new(SchedulerHeartbeatStore::new(Arc::clone(&store), ""));
        cluster.bootstrap().await.expect("bootstrap");
        let observer = Arc::new(SchedulerHeartbeatStore::new(Arc::clone(&inner), ""));

        let instance_id = Uuid::new_v4();
        let runner = runner_over(&cluster, &heartbeats, &inner, instance_id);
        runner.register_self().await.expect("register");

        // Reads fail from here on, and this incarnation has never completed a
        // conditional write — only the unconditional registration one.
        wrapper
            .failing
            .store(true, std::sync::atomic::Ordering::Relaxed);
        let writes_before = wrapper
            .beat_writes
            .load(std::sync::atomic::Ordering::Relaxed);
        runner
            .send_heartbeat()
            .await
            .expect("a read outage from birth must not fail the loop");

        assert_eq!(
            wrapper
                .beat_writes
                .load(std::sync::atomic::Ordering::Relaxed),
            writes_before + 1,
            "the beat must be refreshed from the version the registration write reported"
        );
        let beat = observer
            .read("test:50051")
            .await
            .expect("read")
            .expect("present");
        assert_eq!(
            beat.instance_id, instance_id,
            "the refreshed beat must belong to this incarnation"
        );
    }

    /// A retained predicate that no longer matches must not be escalated into an
    /// unconditional write: the beat has moved on, this incarnation cannot read
    /// it, and so it skips rather than displacing whatever is there.
    #[tokio::test]
    async fn a_stale_predicate_does_not_displace_a_newer_beat() {
        let inner: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let wrapper = Arc::new(FailingBeatReads {
            inner: Arc::clone(&inner),
            failing: std::sync::atomic::AtomicBool::new(false),
            beat_writes: std::sync::atomic::AtomicUsize::new(0),
        });
        let store: Arc<dyn ObjectStore> = Arc::clone(&wrapper) as Arc<dyn ObjectStore>;
        let cluster = Arc::new(ClusterStateStore::new(Arc::clone(&inner), ""));
        let heartbeats = Arc::new(SchedulerHeartbeatStore::new(Arc::clone(&store), ""));
        cluster.bootstrap().await.expect("bootstrap");
        let observer = Arc::new(SchedulerHeartbeatStore::new(Arc::clone(&inner), ""));

        let instance_id = Uuid::new_v4();
        let foreign = Uuid::new_v4();
        let runner = runner_over(&cluster, &heartbeats, &inner, instance_id);
        runner.register_self().await.expect("register");
        // Someone else's beat replaces the one registration wrote, so the version
        // this incarnation retained is now stale.
        heartbeats
            .heartbeat("test:50051", foreign, 40_000, 30_000)
            .await
            .expect("foreign beat");

        wrapper
            .failing
            .store(true, std::sync::atomic::Ordering::Relaxed);
        runner.send_heartbeat().await.expect("skip must not fail");

        let beat = observer
            .read("test:50051")
            .await
            .expect("read")
            .expect("present");
        assert_eq!(
            beat.instance_id, foreign,
            "a predicate that no longer matches must not be escalated to a blind write"
        );
    }

    /// Store that lets a successor take over *between* the heartbeat read and
    /// the conditional write, which is the only way to reach the CAS-conflict
    /// branch: installing the successor beforehand makes the initial membership
    /// check retire first, so the conditional write is never attempted.
    ///
    /// The successor claims membership as well as the heartbeat, because that is
    /// what a real takeover does — `register_self` mutates `cluster.json` before
    /// it beats. A heartbeat-only writer has no ownership claim, and reclaiming
    /// the key from one is correct rather than a clobber.
    #[derive(Debug)]
    struct PublishBetweenReadAndWrite {
        inner: Arc<dyn ObjectStore>,
        cluster: Arc<ClusterStateStore>,
        successor: Uuid,
        armed: std::sync::atomic::AtomicBool,
    }

    impl std::fmt::Display for PublishBetweenReadAndWrite {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "PublishBetweenReadAndWrite")
        }
    }

    #[async_trait::async_trait]
    impl ObjectStore for PublishBetweenReadAndWrite {
        async fn get_opts(
            &self,
            location: &object_store::path::Path,
            options: object_store::GetOptions,
        ) -> object_store::Result<object_store::GetResult> {
            let result = self.inner.get_opts(location, options).await;
            // After the heartbeat has been read once, let the successor take the
            // key. The pending conditional write then finds a changed object.
            if location.as_ref().contains("heartbeats/")
                && self.armed.swap(false, std::sync::atomic::Ordering::Relaxed)
            {
                self.cluster
                    .mutate(|state| {
                        if let Some(entry) = state.schedulers.get_mut("test:50051") {
                            entry.instance_id = self.successor;
                            entry.started_at_ms = 50_000;
                        }
                        MutationOutcome::Apply
                    })
                    .await
                    .expect("successor claims membership");
                let beat = crate::cluster::heartbeat::SchedulerHeartbeat {
                    scheduler_id: "test:50051".to_string(),
                    instance_id: self.successor,
                    last_heartbeat_ms: 50_000,
                    ttl_ms: 30_000,
                };
                self.inner
                    .put_opts(
                        location,
                        serde_json::to_vec(&beat).expect("serialize").into(),
                        object_store::PutOptions::from(object_store::PutMode::Overwrite),
                    )
                    .await?;
            }
            result
        }
        async fn put_opts(
            &self,
            location: &object_store::path::Path,
            payload: object_store::PutPayload,
            opts: object_store::PutOptions,
        ) -> object_store::Result<object_store::PutResult> {
            self.inner.put_opts(location, payload, opts).await
        }
        async fn put_multipart_opts(
            &self,
            location: &object_store::path::Path,
            opts: object_store::PutMultipartOptions,
        ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
            self.inner.put_multipart_opts(location, opts).await
        }
        fn list(
            &self,
            prefix: Option<&object_store::path::Path>,
        ) -> futures::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>>
        {
            self.inner.list(prefix)
        }
        fn delete_stream(
            &self,
            locations: futures::stream::BoxStream<
                'static,
                object_store::Result<object_store::path::Path>,
            >,
        ) -> futures::stream::BoxStream<'static, object_store::Result<object_store::path::Path>>
        {
            self.inner.delete_stream(locations)
        }
        async fn list_with_delimiter(
            &self,
            prefix: Option<&object_store::path::Path>,
        ) -> object_store::Result<object_store::ListResult> {
            self.inner.list_with_delimiter(prefix).await
        }
        async fn copy_opts(
            &self,
            from: &object_store::path::Path,
            to: &object_store::path::Path,
            options: object_store::CopyOptions,
        ) -> object_store::Result<()> {
            self.inner.copy_opts(from, to, options).await
        }
    }

    /// The interleaving the conditional write exists for: membership still names
    /// this incarnation when it checks, and the successor publishes after the
    /// heartbeat read but before the write lands. The write must lose its
    /// precondition and leave the successor's beat intact.
    #[tokio::test]
    async fn a_successor_publishing_mid_write_is_not_clobbered() {
        let inner: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let successor = Uuid::new_v4();
        let cluster = Arc::new(ClusterStateStore::new(Arc::clone(&inner), ""));
        let wrapper = Arc::new(PublishBetweenReadAndWrite {
            inner: Arc::clone(&inner),
            cluster: Arc::clone(&cluster),
            successor,
            armed: std::sync::atomic::AtomicBool::new(false),
        });
        let store: Arc<dyn ObjectStore> = Arc::clone(&wrapper) as Arc<dyn ObjectStore>;
        let heartbeats = Arc::new(SchedulerHeartbeatStore::new(Arc::clone(&store), ""));
        cluster.bootstrap().await.expect("bootstrap");

        let instance_id = Uuid::new_v4();
        let entry = SchedulerEntry {
            scheduler_id: "test:50051".to_string(),
            instance_id,
            advertise_address: "test:50051".to_string(),
            grpc_address: "test:50051".to_string(),
            http_address: "test:8090".to_string(),
            started_at_ms: 0,
            ttl_ms: 30_000,
            build_version: "test".to_string(),
            labels: HashMap::new(),
        };
        let job_store = crate::jobs::JobStore::new(Arc::clone(&inner), "", instance_id.to_string());
        let df = DataFusionBuilder::new(
            status::RuntimeStatus::new(),
            Arc::new(AcceleratorEngineRegistry::default()),
            Handle::current(),
        )
        .build();
        let job_executor = Arc::new(crate::jobs::JobExecutor::new(
            Arc::new(job_store),
            Arc::new(df),
        ));
        let runner = SchedulerRegistryRunner {
            cluster: Arc::clone(&cluster),
            heartbeats: Arc::clone(&heartbeats),
            reaper: Reaper::new(Arc::clone(&cluster), Arc::clone(&heartbeats)),
            scheduler_id: "test:50051".to_string(),
            instance_id,
            entry,
            peers: Arc::new(RwLock::new(HashMap::new())),
            job_executor: Some(job_executor),
            superseded: Arc::new(AtomicBool::new(false)),
            last_written_version: Arc::new(ArcSwapOption::empty()),
        };
        // Registered and heartbeating normally, so the membership check passes
        // and the conditional write is actually attempted.
        runner.register_self().await.expect("register");

        // Arm the interleaving for the next heartbeat read.
        wrapper
            .armed
            .store(true, std::sync::atomic::Ordering::Relaxed);

        runner
            .send_heartbeat()
            .await
            .expect("a contended heartbeat must not fail the loop");

        let beat = heartbeats
            .read("test:50051")
            .await
            .expect("read hb")
            .expect("heartbeat present");
        assert_eq!(
            beat.instance_id, successor,
            "a successor that took over mid-write must not be clobbered"
        );
    }

    /// Object store whose `get` never returns, standing in for a hung backend.
    /// Everything else delegates to an in-memory store so the heartbeat write
    /// under test still works.
    #[derive(Debug)]
    struct HangingReads(Arc<dyn ObjectStore>);

    impl std::fmt::Display for HangingReads {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "HangingReads")
        }
    }

    #[async_trait::async_trait]
    impl ObjectStore for HangingReads {
        async fn get_opts(
            &self,
            location: &object_store::path::Path,
            options: object_store::GetOptions,
        ) -> object_store::Result<object_store::GetResult> {
            // Hang only on the cluster document. The heartbeat path reads its
            // own object to write conditionally, and hanging that too would
            // test a different failure than the one under examination.
            if location.as_ref().contains("cluster.json") {
                return std::future::pending().await;
            }
            self.0.get_opts(location, options).await
        }
        async fn put_opts(
            &self,
            location: &object_store::path::Path,
            payload: object_store::PutPayload,
            opts: object_store::PutOptions,
        ) -> object_store::Result<object_store::PutResult> {
            self.0.put_opts(location, payload, opts).await
        }
        async fn put_multipart_opts(
            &self,
            location: &object_store::path::Path,
            opts: object_store::PutMultipartOptions,
        ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
            self.0.put_multipart_opts(location, opts).await
        }
        fn list(
            &self,
            prefix: Option<&object_store::path::Path>,
        ) -> futures::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>>
        {
            self.0.list(prefix)
        }
        fn delete_stream(
            &self,
            locations: futures::stream::BoxStream<
                'static,
                object_store::Result<object_store::path::Path>,
            >,
        ) -> futures::stream::BoxStream<'static, object_store::Result<object_store::path::Path>>
        {
            self.0.delete_stream(locations)
        }
        async fn list_with_delimiter(
            &self,
            prefix: Option<&object_store::path::Path>,
        ) -> object_store::Result<object_store::ListResult> {
            self.0.list_with_delimiter(prefix).await
        }
        async fn copy_opts(
            &self,
            from: &object_store::path::Path,
            to: &object_store::path::Path,
            options: object_store::CopyOptions,
        ) -> object_store::Result<()> {
            self.0.copy_opts(from, to, options).await
        }
    }

    /// A hung membership read must not suppress the heartbeat. This is the
    /// branch that keeps a healthy scheduler from being reaped when the store
    /// stalls rather than errors, so it is exercised directly.
    #[tokio::test(start_paused = true)]
    async fn a_hung_cluster_read_does_not_suppress_the_heartbeat() {
        let inner: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let store: Arc<dyn ObjectStore> = Arc::new(HangingReads(Arc::clone(&inner)));
        let cluster = Arc::new(ClusterStateStore::new(Arc::clone(&store), ""));
        let heartbeats = Arc::new(SchedulerHeartbeatStore::new(Arc::clone(&store), ""));

        let instance_id = Uuid::new_v4();
        let entry = SchedulerEntry {
            scheduler_id: "test:50051".to_string(),
            instance_id,
            advertise_address: "test:50051".to_string(),
            grpc_address: "test:50051".to_string(),
            http_address: "test:8090".to_string(),
            started_at_ms: 0,
            ttl_ms: 30_000,
            build_version: "test".to_string(),
            labels: HashMap::new(),
        };
        let job_store = crate::jobs::JobStore::new(Arc::clone(&store), "", instance_id.to_string());
        let df = DataFusionBuilder::new(
            status::RuntimeStatus::new(),
            Arc::new(AcceleratorEngineRegistry::default()),
            Handle::current(),
        )
        .build();
        let job_executor = Arc::new(crate::jobs::JobExecutor::new(
            Arc::new(job_store),
            Arc::new(df),
        ));
        let runner = SchedulerRegistryRunner {
            cluster,
            heartbeats: Arc::clone(&heartbeats),
            reaper: Reaper::new(
                Arc::new(ClusterStateStore::new(Arc::clone(&store), "")),
                Arc::clone(&heartbeats),
            ),
            scheduler_id: "test:50051".to_string(),
            instance_id,
            entry,
            peers: Arc::new(RwLock::new(HashMap::new())),
            job_executor: Some(job_executor),
            superseded: Arc::new(AtomicBool::new(false)),
            last_written_version: Arc::new(ArcSwapOption::empty()),
        };

        // Paused time auto-advances once the read is the only pending work, so
        // the deadline fires without a real wait.
        runner
            .send_heartbeat()
            .await
            .expect("a hung membership read must not fail the heartbeat");

        let beat = inner
            .get(&heartbeats.path_for("test:50051"))
            .await
            .expect("the heartbeat must still have been written");
        let bytes = beat.bytes().await.expect("bytes");
        let beat: crate::cluster::heartbeat::SchedulerHeartbeat =
            serde_json::from_slice(&bytes).expect("parse");
        assert_eq!(beat.instance_id, instance_id);
    }

    /// A conditional write proves only that the object did not change — not
    /// that the writer owns the id. So when membership is unreadable and the
    /// heartbeat belongs to a *successor*, the beat must be skipped: otherwise a
    /// superseded incarnation refreshes over the live one every tick for as
    /// long as `cluster.json` stays slow.
    #[tokio::test]
    async fn an_unconfirmed_incarnation_does_not_overwrite_a_successors_heartbeat() {
        let inner: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let store: Arc<dyn ObjectStore> = Arc::new(HangingReads(Arc::clone(&inner)));
        // Seed membership and the successor's heartbeat through the inner store,
        // so the wrapper only affects later cluster reads.
        let seed_cluster = Arc::new(ClusterStateStore::new(Arc::clone(&inner), ""));
        let heartbeats = Arc::new(SchedulerHeartbeatStore::new(Arc::clone(&store), ""));
        seed_cluster.bootstrap().await.expect("bootstrap");

        let instance_id = Uuid::new_v4();
        let successor = Uuid::new_v4();
        heartbeats
            .heartbeat("test:50051", successor, 20_000, 30_000)
            .await
            .expect("successor heartbeat");

        let entry = SchedulerEntry {
            scheduler_id: "test:50051".to_string(),
            instance_id,
            advertise_address: "test:50051".to_string(),
            grpc_address: "test:50051".to_string(),
            http_address: "test:8090".to_string(),
            started_at_ms: 0,
            ttl_ms: 30_000,
            build_version: "test".to_string(),
            labels: HashMap::new(),
        };
        let job_store = crate::jobs::JobStore::new(Arc::clone(&inner), "", instance_id.to_string());
        let df = DataFusionBuilder::new(
            status::RuntimeStatus::new(),
            Arc::new(AcceleratorEngineRegistry::default()),
            Handle::current(),
        )
        .build();
        let job_executor = Arc::new(crate::jobs::JobExecutor::new(
            Arc::new(job_store),
            Arc::new(df),
        ));
        let runner = SchedulerRegistryRunner {
            // Cluster reads go through the hanging wrapper: membership unknown.
            cluster: Arc::new(ClusterStateStore::new(Arc::clone(&store), "")),
            heartbeats: Arc::clone(&heartbeats),
            reaper: Reaper::new(
                Arc::new(ClusterStateStore::new(Arc::clone(&store), "")),
                Arc::clone(&heartbeats),
            ),
            scheduler_id: "test:50051".to_string(),
            instance_id,
            entry,
            peers: Arc::new(RwLock::new(HashMap::new())),
            job_executor: Some(job_executor),
            superseded: Arc::new(AtomicBool::new(false)),
            last_written_version: Arc::new(ArcSwapOption::empty()),
        };

        runner
            .send_heartbeat()
            .await
            .expect("an unconfirmed beat must not fail the loop");

        let beat = heartbeats
            .read("test:50051")
            .await
            .expect("read hb")
            .expect("heartbeat present");
        assert_eq!(
            beat.instance_id, successor,
            "an incarnation that cannot prove membership must not overwrite a successor's heartbeat"
        );
        assert_eq!(beat.last_heartbeat_ms, 20_000);
    }

    /// The mirror case: our *own* beat with membership unreadable must still be
    /// refreshed. Skipping here would let the TTL lapse and get a healthy
    /// scheduler reaped — the failure this whole change exists to prevent.
    #[tokio::test]
    async fn an_unconfirmed_incarnation_still_refreshes_its_own_heartbeat() {
        let inner: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let store: Arc<dyn ObjectStore> = Arc::new(HangingReads(Arc::clone(&inner)));
        let heartbeats = Arc::new(SchedulerHeartbeatStore::new(Arc::clone(&store), ""));

        let instance_id = Uuid::new_v4();
        heartbeats
            .heartbeat("test:50051", instance_id, 1_000, 30_000)
            .await
            .expect("own heartbeat");

        let entry = SchedulerEntry {
            scheduler_id: "test:50051".to_string(),
            instance_id,
            advertise_address: "test:50051".to_string(),
            grpc_address: "test:50051".to_string(),
            http_address: "test:8090".to_string(),
            started_at_ms: 0,
            ttl_ms: 30_000,
            build_version: "test".to_string(),
            labels: HashMap::new(),
        };
        let job_store = crate::jobs::JobStore::new(Arc::clone(&inner), "", instance_id.to_string());
        let df = DataFusionBuilder::new(
            status::RuntimeStatus::new(),
            Arc::new(AcceleratorEngineRegistry::default()),
            Handle::current(),
        )
        .build();
        let job_executor = Arc::new(crate::jobs::JobExecutor::new(
            Arc::new(job_store),
            Arc::new(df),
        ));
        let runner = SchedulerRegistryRunner {
            cluster: Arc::new(ClusterStateStore::new(Arc::clone(&store), "")),
            heartbeats: Arc::clone(&heartbeats),
            reaper: Reaper::new(
                Arc::new(ClusterStateStore::new(Arc::clone(&store), "")),
                Arc::clone(&heartbeats),
            ),
            scheduler_id: "test:50051".to_string(),
            instance_id,
            entry,
            peers: Arc::new(RwLock::new(HashMap::new())),
            job_executor: Some(job_executor),
            superseded: Arc::new(AtomicBool::new(false)),
            last_written_version: Arc::new(ArcSwapOption::empty()),
        };

        runner
            .send_heartbeat()
            .await
            .expect("refreshing our own beat must succeed");

        let beat = heartbeats
            .read("test:50051")
            .await
            .expect("read hb")
            .expect("heartbeat present");
        assert_eq!(beat.instance_id, instance_id);
        assert!(
            beat.last_heartbeat_ms > 1_000,
            "our own heartbeat must be refreshed even when membership is unreadable"
        );
    }

    /// A successor that commits its membership entry and dies before its first
    /// heartbeat leaves the *predecessor's* beat under a shared key. That must
    /// not lock the id: registration has to judge the entry by its own beat,
    /// treat an unrelated one as absent, and take over once the key has
    /// stayed unchanged for the entry's TTL.
    #[tokio::test(start_paused = true)]
    async fn a_successor_that_died_before_its_first_heartbeat_does_not_lock_the_id() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let cluster = Arc::new(ClusterStateStore::new(Arc::clone(&store), ""));
        let heartbeats = Arc::new(SchedulerHeartbeatStore::new(Arc::clone(&store), ""));
        cluster.bootstrap().await.expect("bootstrap");

        let predecessor = Uuid::new_v4();
        let dead_successor = Uuid::new_v4();
        let newcomer = Uuid::new_v4();

        // Membership names a successor that never published a beat, while the
        // shared key still holds the predecessor's.
        let mut dead_entry = SchedulerEntry {
            scheduler_id: "test:50051".to_string(),
            instance_id: dead_successor,
            advertise_address: "test:50051".to_string(),
            grpc_address: "test:50051".to_string(),
            http_address: "test:8090".to_string(),
            started_at_ms: 0,
            ttl_ms: 30_000,
            build_version: "test".to_string(),
            labels: HashMap::new(),
        };
        cluster
            .mutate(|state| {
                state
                    .schedulers
                    .insert("test:50051".to_string(), dead_entry.clone());
                MutationOutcome::Apply
            })
            .await
            .expect("seed the crashed successor");
        // A foreign beat that keeps changing deliberately still blocks
        // takeover, because something is actively writing the key; this one
        // never changes again.
        heartbeats
            .heartbeat("test:50051", predecessor, 1, 1)
            .await
            .expect("predecessor heartbeat");

        // A fresh process starts.
        dead_entry.instance_id = newcomer;
        let entry = dead_entry;
        let job_store = crate::jobs::JobStore::new(Arc::clone(&store), "", newcomer.to_string());
        let df = DataFusionBuilder::new(
            status::RuntimeStatus::new(),
            Arc::new(AcceleratorEngineRegistry::default()),
            Handle::current(),
        )
        .build();
        let job_executor = Arc::new(crate::jobs::JobExecutor::new(
            Arc::new(job_store),
            Arc::new(df),
        ));
        let runner = SchedulerRegistryRunner {
            cluster: Arc::clone(&cluster),
            heartbeats: Arc::clone(&heartbeats),
            reaper: Reaper::new(Arc::clone(&cluster), Arc::clone(&heartbeats)),
            scheduler_id: "test:50051".to_string(),
            instance_id: newcomer,
            entry,
            peers: Arc::new(RwLock::new(HashMap::new())),
            job_executor: Some(job_executor),
            superseded: Arc::new(AtomicBool::new(false)),
            last_written_version: Arc::new(ArcSwapOption::empty()),
        };

        runner
            .register_self()
            .await
            .expect("an unrelated heartbeat must not block takeover");

        let snap = cluster.read().await.expect("read");
        assert_eq!(
            snap.schedulers
                .get("test:50051")
                .map(|entry| entry.instance_id),
            Some(newcomer),
            "the id must be recoverable, not locked by a stale unrelated heartbeat"
        );
    }

    /// A superseded incarnation must not delete the heartbeat key on the way
    /// out: the key is shared, so deleting it removes the *successor's*
    /// liveness and makes it look orphaned until its next tick.
    #[tokio::test]
    async fn a_superseded_incarnation_does_not_delete_the_successors_heartbeat() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let cluster = Arc::new(ClusterStateStore::new(Arc::clone(&store), ""));
        let heartbeats = Arc::new(SchedulerHeartbeatStore::new(Arc::clone(&store), ""));
        cluster.bootstrap().await.expect("bootstrap");

        let instance_id = Uuid::new_v4();
        let successor = Uuid::new_v4();
        let entry = SchedulerEntry {
            scheduler_id: "test:50051".to_string(),
            instance_id,
            advertise_address: "test:50051".to_string(),
            grpc_address: "test:50051".to_string(),
            http_address: "test:8090".to_string(),
            started_at_ms: 0,
            ttl_ms: 30_000,
            build_version: "test".to_string(),
            labels: HashMap::new(),
        };
        let job_store = crate::jobs::JobStore::new(Arc::clone(&store), "", instance_id.to_string());
        let df = DataFusionBuilder::new(
            status::RuntimeStatus::new(),
            Arc::new(AcceleratorEngineRegistry::default()),
            Handle::current(),
        )
        .build();
        let job_executor = Arc::new(crate::jobs::JobExecutor::new(
            Arc::new(job_store),
            Arc::new(df),
        ));
        let runner = SchedulerRegistryRunner {
            cluster: Arc::clone(&cluster),
            heartbeats: Arc::clone(&heartbeats),
            reaper: Reaper::new(Arc::clone(&cluster), Arc::clone(&heartbeats)),
            scheduler_id: "test:50051".to_string(),
            instance_id,
            entry: entry.clone(),
            peers: Arc::new(RwLock::new(HashMap::new())),
            job_executor: Some(job_executor),
            superseded: Arc::new(AtomicBool::new(false)),
            last_written_version: Arc::new(ArcSwapOption::empty()),
        };
        runner.register_self().await.expect("register");

        // A successor takes the id over and publishes its own liveness.
        let mut successor_entry = entry;
        successor_entry.instance_id = successor;
        cluster
            .mutate(|state| {
                state
                    .schedulers
                    .insert("test:50051".to_string(), successor_entry.clone());
                MutationOutcome::Apply
            })
            .await
            .expect("successor takes over");
        heartbeats
            .heartbeat("test:50051", successor, 10_000, 30_000)
            .await
            .expect("successor heartbeat");

        runner.shutdown().await;

        let beat = heartbeats
            .read("test:50051")
            .await
            .expect("read hb")
            .expect("the successor's heartbeat must survive the old incarnation's shutdown");
        assert_eq!(beat.instance_id, successor);
        let snap = cluster.read().await.expect("read");
        assert_eq!(
            snap.schedulers.get("test:50051").map(|e| e.instance_id),
            Some(successor),
            "shutdown must not remove the successor's membership entry"
        );
    }

    /// Heartbeats deliberately live outside `cluster.json`. Gating them on a
    /// read of that document must fail OPEN: a slow or failing GET is not
    /// evidence of supersession, and suppressing the beat would let peers reap
    /// a healthy scheduler and re-drive its jobs.
    #[tokio::test]
    async fn a_failed_cluster_read_does_not_suppress_the_heartbeat() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let cluster = Arc::new(ClusterStateStore::new(Arc::clone(&store), ""));
        let heartbeats = Arc::new(SchedulerHeartbeatStore::new(Arc::clone(&store), ""));
        // Deliberately NOT bootstrapped: `cluster.read()` fails, standing in
        // for a timed-out or erroring GET of the cluster document.

        let instance_id = Uuid::new_v4();
        let entry = SchedulerEntry {
            scheduler_id: "test:50051".to_string(),
            instance_id,
            advertise_address: "test:50051".to_string(),
            grpc_address: "test:50051".to_string(),
            http_address: "test:8090".to_string(),
            started_at_ms: 0,
            ttl_ms: 30_000,
            build_version: "test".to_string(),
            labels: HashMap::new(),
        };
        let job_store = crate::jobs::JobStore::new(Arc::clone(&store), "", instance_id.to_string());
        let df = DataFusionBuilder::new(
            status::RuntimeStatus::new(),
            Arc::new(AcceleratorEngineRegistry::default()),
            Handle::current(),
        )
        .build();
        let job_executor = Arc::new(crate::jobs::JobExecutor::new(
            Arc::new(job_store),
            Arc::new(df),
        ));
        let runner = SchedulerRegistryRunner {
            cluster: Arc::clone(&cluster),
            heartbeats: Arc::clone(&heartbeats),
            reaper: Reaper::new(Arc::clone(&cluster), Arc::clone(&heartbeats)),
            scheduler_id: "test:50051".to_string(),
            instance_id,
            entry,
            peers: Arc::new(RwLock::new(HashMap::new())),
            job_executor: Some(job_executor),
            superseded: Arc::new(AtomicBool::new(false)),
            last_written_version: Arc::new(ArcSwapOption::empty()),
        };

        runner
            .send_heartbeat()
            .await
            .expect("a failed cluster read must not fail the heartbeat");

        let beat = heartbeats
            .read("test:50051")
            .await
            .expect("read hb")
            .expect("heartbeat must still have been written");
        assert_eq!(beat.instance_id, instance_id);
        assert!(
            !runner.superseded.load(Ordering::Relaxed),
            "a read failure is not evidence of supersession"
        );
    }

    /// Registers a holder under the shared test id and returns a runner for a
    /// second process with the same identity.
    async fn second_process_under_one_identity(
        store: &Arc<dyn ObjectStore>,
    ) -> (
        Arc<SchedulerHeartbeatStore>,
        Uuid,
        SchedulerRegistryRunner,
        Arc<ClusterStateStore>,
    ) {
        let cluster = Arc::new(ClusterStateStore::new(Arc::clone(store), ""));
        let heartbeats = Arc::new(SchedulerHeartbeatStore::new(Arc::clone(store), ""));
        cluster.bootstrap().await.expect("bootstrap");
        let holder = Uuid::new_v4();
        runner_over(&cluster, &heartbeats, store, holder)
            .register_self()
            .await
            .expect("the holder registers");
        let second = runner_over(&cluster, &heartbeats, store, Uuid::new_v4());
        (heartbeats, holder, second, cluster)
    }

    /// A second running process under one identity is refused, and is reported
    /// as a duplicate because the holder keeps heartbeating.
    #[tokio::test(start_paused = true)]
    async fn a_second_running_process_under_one_identity_is_a_duplicate() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let (heartbeats, holder, second, cluster) = second_process_under_one_identity(&store).await;
        let beater = tokio::spawn({
            let heartbeats = Arc::clone(&heartbeats);
            async move {
                for beat in 1..=20 {
                    tokio::time::sleep(Duration::from_secs(5)).await;
                    heartbeats
                        .heartbeat("test:50051", holder, beat * 5_000, 30_000)
                        .await
                        .expect("the holder heartbeats");
                }
            }
        });

        let err = second
            .register_self()
            .await
            .expect_err("a second running process must be refused");
        beater.abort();

        assert!(
            matches!(err, Error::SchedulerIdConflict { .. }),
            "the holder kept heartbeating, so this is a duplicate: {err:?}"
        );
        let snap = cluster.read().await.expect("read");
        assert_eq!(
            snap.schedulers
                .get("test:50051")
                .map(|entry| entry.instance_id),
            Some(holder),
            "the holder keeps its registration"
        );
    }

    /// A process whose predecessor crashed moments ago waits until the
    /// predecessor's heartbeat has stayed unchanged for its TTL, then takes the
    /// id over. It cannot tell sooner: it has no earlier observation, and it
    /// compares no clock with the predecessor's.
    #[tokio::test(start_paused = true)]
    async fn a_restart_after_a_crash_takes_over_once_the_heartbeat_lapses() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let (_heartbeats, holder, second, cluster) =
            second_process_under_one_identity(&store).await;

        let started = tokio::time::Instant::now();
        second
            .register_self()
            .await
            .expect("the crashed predecessor's heartbeat lapses");
        let waited = started.elapsed();
        assert!(
            waited >= Duration::from_secs(30),
            "took over after {waited:?}, before the heartbeat was unchanged for its TTL"
        );
        assert!(
            waited < Duration::from_secs(45),
            "took over after {waited:?}, well after the heartbeat lapsed"
        );
        let snap = cluster.read().await.expect("read");
        let registered = snap
            .schedulers
            .get("test:50051")
            .map(|entry| entry.instance_id);
        assert_ne!(registered, Some(holder));
        assert_eq!(registered, Some(second.instance_id));
    }

    /// Object store whose heartbeat writes land a second after they are sent.
    #[derive(Debug)]
    struct SlowHeartbeatWrites {
        inner: Arc<dyn ObjectStore>,
    }

    impl std::fmt::Display for SlowHeartbeatWrites {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "SlowHeartbeatWrites")
        }
    }

    #[async_trait::async_trait]
    impl ObjectStore for SlowHeartbeatWrites {
        async fn get_opts(
            &self,
            location: &object_store::path::Path,
            options: object_store::GetOptions,
        ) -> object_store::Result<object_store::GetResult> {
            self.inner.get_opts(location, options).await
        }
        async fn put_opts(
            &self,
            location: &object_store::path::Path,
            payload: object_store::PutPayload,
            opts: object_store::PutOptions,
        ) -> object_store::Result<object_store::PutResult> {
            if location.as_ref().starts_with("heartbeats") {
                tokio::time::sleep(Duration::from_secs(1)).await;
            }
            self.inner.put_opts(location, payload, opts).await
        }
        async fn put_multipart_opts(
            &self,
            location: &object_store::path::Path,
            opts: object_store::PutMultipartOptions,
        ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
            self.inner.put_multipart_opts(location, opts).await
        }
        fn list(
            &self,
            prefix: Option<&object_store::path::Path>,
        ) -> futures::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>>
        {
            self.inner.list(prefix)
        }
        fn delete_stream(
            &self,
            locations: futures::stream::BoxStream<
                'static,
                object_store::Result<object_store::path::Path>,
            >,
        ) -> futures::stream::BoxStream<'static, object_store::Result<object_store::path::Path>>
        {
            self.inner.delete_stream(locations)
        }
        async fn list_with_delimiter(
            &self,
            prefix: Option<&object_store::path::Path>,
        ) -> object_store::Result<object_store::ListResult> {
            self.inner.list_with_delimiter(prefix).await
        }
        async fn copy_opts(
            &self,
            from: &object_store::path::Path,
            to: &object_store::path::Path,
            options: object_store::CopyOptions,
        ) -> object_store::Result<()> {
            self.inner.copy_opts(from, to, options).await
        }
    }

    /// Two processes that restart under one identity after a crash both wait
    /// out the crashed holder's heartbeat. One registers; the other, whose
    /// membership write then conflicts while the first beat is still in
    /// flight, is refused as a duplicate instead of replacing it.
    #[tokio::test(start_paused = true)]
    async fn two_restarts_under_one_identity_register_once() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let (heartbeats, _holder, _, _) = second_process_under_one_identity(&store).await;
        let slow: Arc<dyn ObjectStore> = Arc::new(SlowHeartbeatWrites {
            inner: Arc::clone(&store),
        });
        let restart = || {
            let cluster = Arc::new(ClusterStateStore::new(Arc::clone(&slow), ""));
            let heartbeats = Arc::new(SchedulerHeartbeatStore::new(Arc::clone(&slow), ""));
            runner_over(&cluster, &heartbeats, &slow, Uuid::new_v4())
        };
        let (first, second) = (restart(), restart());

        let results = tokio::join!(first.register_self(), second.register_self());

        let registered = match results {
            (Ok(()), Err(Error::SchedulerIdConflict { .. })) => first.instance_id,
            (Err(Error::SchedulerIdConflict { .. }), Ok(())) => second.instance_id,
            other => panic!("one restart registers and the other is a duplicate: {other:?}"),
        };
        let snap = ClusterStateStore::new(Arc::clone(&store), "")
            .read()
            .await
            .expect("read");
        assert_eq!(
            snap.schedulers
                .get("test:50051")
                .map(|entry| entry.instance_id),
            Some(registered)
        );
        let beat = heartbeats
            .read("test:50051")
            .await
            .expect("read")
            .expect("heartbeat");
        assert_eq!(beat.instance_id, registered);
    }

    /// A scheduler that restarts under its name while another scheduler's
    /// heartbeat cleanup runs keeps a live heartbeat and its `cluster.json`
    /// entry, even when the cleanup chose its old file before the restart and
    /// deletes the file after the restarted scheduler wrote it.
    #[tokio::test(start_paused = true)]
    async fn a_scheduler_restarting_during_the_heartbeat_cleanup_stays_live() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let cluster = Arc::new(ClusterStateStore::new(Arc::clone(&store), ""));
        let heartbeats = Arc::new(SchedulerHeartbeatStore::new(Arc::clone(&store), ""));
        cluster.bootstrap().await.expect("bootstrap");
        let first = runner_over(&cluster, &heartbeats, &store, Uuid::new_v4());
        first.register_self().await.expect("register");
        first.shutdown().await;

        // A peer's cleanup chooses the departed scheduler's file; the test
        // shortens the retention to nothing.
        let peer_cluster = Arc::new(ClusterStateStore::new(Arc::clone(&store), ""));
        let peer_heartbeats = Arc::new(SchedulerHeartbeatStore::new(Arc::clone(&store), ""));
        let peer_reaper = Reaper::new(Arc::clone(&peer_cluster), Arc::clone(&peer_heartbeats));
        let departed = peer_reaper
            .departed_heartbeats(Duration::ZERO)
            .await
            .expect("departed");
        assert_eq!(departed, vec!["test:50051".to_string()]);

        // The scheduler restarts under its name; then the delete lands on the
        // file it just wrote.
        let restarted = runner_over(&cluster, &heartbeats, &store, Uuid::new_v4());
        restarted.register_self().await.expect("register");
        assert_eq!(
            peer_reaper
                .delete_heartbeats(&departed)
                .await
                .expect("delete"),
            1
        );
        assert!(heartbeats.read("test:50051").await.expect("read").is_none());

        // Peers still count it alive and keep its entry while the file is
        // missing for less than its TTL.
        let snap = peer_cluster.read().await.expect("read");
        assert!(
            peer_heartbeats
                .list_alive(&snap)
                .await
                .expect("list alive")
                .contains("test:50051")
        );
        assert_eq!(
            peer_reaper.tick().await.expect("tick").evicted,
            [] as [String; 0]
        );

        // Its next beat writes the file again.
        tokio::time::advance(Duration::from_secs(10)).await;
        restarted.send_heartbeat().await.expect("heartbeat");
        let beat = heartbeats
            .read("test:50051")
            .await
            .expect("read")
            .expect("the heartbeat is written again");
        assert_eq!(beat.instance_id, restarted.instance_id);
        let snap = peer_cluster.read().await.expect("read");
        assert!(
            peer_heartbeats
                .list_alive(&snap)
                .await
                .expect("list alive")
                .contains("test:50051")
        );
        assert_eq!(
            peer_reaper.tick().await.expect("tick").evicted,
            [] as [String; 0]
        );
        assert_eq!(
            snap.schedulers
                .get("test:50051")
                .map(|entry| entry.instance_id),
            Some(restarted.instance_id)
        );
    }

    /// Object store whose deletes never finish and whose listings date every
    /// object to the Unix epoch, so a heartbeat cleanup pass finds a departed
    /// scheduler's file and then stalls deleting it.
    #[derive(Debug)]
    struct StalledDeletes {
        inner: Arc<dyn ObjectStore>,
        deletes: std::sync::atomic::AtomicUsize,
    }

    impl std::fmt::Display for StalledDeletes {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "StalledDeletes")
        }
    }

    #[async_trait::async_trait]
    impl ObjectStore for StalledDeletes {
        async fn get_opts(
            &self,
            location: &object_store::path::Path,
            options: object_store::GetOptions,
        ) -> object_store::Result<object_store::GetResult> {
            self.inner.get_opts(location, options).await
        }
        async fn put_opts(
            &self,
            location: &object_store::path::Path,
            payload: object_store::PutPayload,
            opts: object_store::PutOptions,
        ) -> object_store::Result<object_store::PutResult> {
            self.inner.put_opts(location, payload, opts).await
        }
        async fn put_multipart_opts(
            &self,
            location: &object_store::path::Path,
            opts: object_store::PutMultipartOptions,
        ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
            self.inner.put_multipart_opts(location, opts).await
        }
        fn list(
            &self,
            prefix: Option<&object_store::path::Path>,
        ) -> futures::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>>
        {
            futures::StreamExt::boxed(futures::StreamExt::map(self.inner.list(prefix), |meta| {
                meta.map(|meta| object_store::ObjectMeta {
                    last_modified: chrono::DateTime::<chrono::Utc>::UNIX_EPOCH,
                    ..meta
                })
            }))
        }
        fn delete_stream(
            &self,
            _locations: futures::stream::BoxStream<
                'static,
                object_store::Result<object_store::path::Path>,
            >,
        ) -> futures::stream::BoxStream<'static, object_store::Result<object_store::path::Path>>
        {
            self.deletes.fetch_add(1, Ordering::SeqCst);
            futures::StreamExt::boxed(futures::stream::pending())
        }
        async fn list_with_delimiter(
            &self,
            prefix: Option<&object_store::path::Path>,
        ) -> object_store::Result<object_store::ListResult> {
            self.inner.list_with_delimiter(prefix).await
        }
        async fn copy_opts(
            &self,
            from: &object_store::path::Path,
            to: &object_store::path::Path,
            options: object_store::CopyOptions,
        ) -> object_store::Result<()> {
            self.inner.copy_opts(from, to, options).await
        }
    }

    /// A state cleanup pass that stalls deleting a departed scheduler's heartbeat
    /// file must not hold up the heartbeat that tells peers this scheduler is alive.
    #[tokio::test(start_paused = true)]
    async fn a_stalled_heartbeat_cleanup_does_not_hold_up_the_heartbeat() {
        let inner: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let wrapper = Arc::new(StalledDeletes {
            inner: Arc::clone(&inner),
            deletes: std::sync::atomic::AtomicUsize::new(0),
        });
        let store: Arc<dyn ObjectStore> = Arc::clone(&wrapper) as Arc<dyn ObjectStore>;
        let cluster = Arc::new(ClusterStateStore::new(Arc::clone(&store), ""));
        let heartbeats = Arc::new(SchedulerHeartbeatStore::new(Arc::clone(&store), ""));
        heartbeats
            .heartbeat("departed", Uuid::new_v4(), 0, 30_000)
            .await
            .expect("a departed scheduler's heartbeat");
        let runner = runner_over(&cluster, &heartbeats, &store, Uuid::new_v4());
        let run = tokio::spawn(runner.run(CancellationToken::new()));

        // Past the longest delay before the first cleanup: the pass has started
        // and stalled on its delete.
        tokio::time::sleep(cleanup::PASS_INTERVAL * 2).await;
        assert_eq!(wrapper.deletes.load(Ordering::SeqCst), 1);

        let path = heartbeats.path_for("test:50051");
        let before = inner.head(&path).await.expect("heartbeat").e_tag;
        tokio::time::sleep(Duration::from_secs(30)).await;
        let after = inner.head(&path).await.expect("heartbeat").e_tag;
        assert_ne!(
            after, before,
            "the heartbeat keeps changing during the cleanup"
        );
        run.abort();
    }

    /// Object store whose async-query job writes never finish, counting them.
    #[derive(Debug)]
    struct StalledJobWrites {
        inner: Arc<dyn ObjectStore>,
        writes: std::sync::atomic::AtomicUsize,
    }

    impl std::fmt::Display for StalledJobWrites {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "StalledJobWrites")
        }
    }

    #[async_trait::async_trait]
    impl ObjectStore for StalledJobWrites {
        async fn get_opts(
            &self,
            location: &object_store::path::Path,
            options: object_store::GetOptions,
        ) -> object_store::Result<object_store::GetResult> {
            self.inner.get_opts(location, options).await
        }
        async fn put_opts(
            &self,
            location: &object_store::path::Path,
            payload: object_store::PutPayload,
            opts: object_store::PutOptions,
        ) -> object_store::Result<object_store::PutResult> {
            if location.as_ref().starts_with("jobs/") {
                self.writes.fetch_add(1, Ordering::SeqCst);
                return futures::future::pending().await;
            }
            self.inner.put_opts(location, payload, opts).await
        }
        async fn put_multipart_opts(
            &self,
            location: &object_store::path::Path,
            opts: object_store::PutMultipartOptions,
        ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
            self.inner.put_multipart_opts(location, opts).await
        }
        fn list(
            &self,
            prefix: Option<&object_store::path::Path>,
        ) -> futures::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>>
        {
            self.inner.list(prefix)
        }
        fn delete_stream(
            &self,
            locations: futures::stream::BoxStream<
                'static,
                object_store::Result<object_store::path::Path>,
            >,
        ) -> futures::stream::BoxStream<'static, object_store::Result<object_store::path::Path>>
        {
            self.inner.delete_stream(locations)
        }
        async fn list_with_delimiter(
            &self,
            prefix: Option<&object_store::path::Path>,
        ) -> object_store::Result<object_store::ListResult> {
            self.inner.list_with_delimiter(prefix).await
        }
        async fn copy_opts(
            &self,
            from: &object_store::path::Path,
            to: &object_store::path::Path,
            options: object_store::CopyOptions,
        ) -> object_store::Result<()> {
            self.inner.copy_opts(from, to, options).await
        }
    }

    /// A recovery sweep whose takeover of an orphaned job stalls must not hold
    /// up the heartbeat that tells peers this scheduler is alive.
    #[tokio::test(start_paused = true)]
    async fn a_stalled_job_recovery_does_not_hold_up_the_heartbeat() {
        let inner: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let lost = crate::jobs::JobStore::new(Arc::clone(&inner), "", "lost-scheduler");
        let job_id = lost
            .create_job(
                crate::jobs::SubmitQueryRequest {
                    sql: "SELECT 1".to_string(),
                    parameters: None,
                    timeout_seconds: None,
                    maximum_size: None,
                },
                true,
                crate::jobs::PUBLIC_JOB_OWNER.to_string(),
            )
            .await
            .expect("create the job")
            .job_id;
        lost.set_job_running(&job_id)
            .await
            .expect("the lost scheduler started the job");

        let jobs = Arc::new(StalledJobWrites {
            inner: Arc::clone(&inner),
            writes: std::sync::atomic::AtomicUsize::new(0),
        });
        let jobs_store: Arc<dyn ObjectStore> = Arc::clone(&jobs) as Arc<dyn ObjectStore>;
        let cluster = Arc::new(ClusterStateStore::new(Arc::clone(&inner), ""));
        let heartbeats = Arc::new(SchedulerHeartbeatStore::new(Arc::clone(&inner), ""));
        let runner = runner_over(&cluster, &heartbeats, &jobs_store, Uuid::new_v4());
        let run = tokio::spawn(runner.run(CancellationToken::new()));

        // Past the first recovery sweep: its takeover write has stalled.
        tokio::time::sleep(JOB_RECOVERY_INTERVAL + Duration::from_secs(5)).await;
        assert_eq!(jobs.writes.load(Ordering::SeqCst), 1);

        let path = heartbeats.path_for("test:50051");
        let before = inner.head(&path).await.expect("heartbeat").e_tag;
        tokio::time::sleep(Duration::from_secs(30)).await;
        let after = inner.head(&path).await.expect("heartbeat").e_tag;
        assert_ne!(
            after, before,
            "the heartbeat keeps changing during the recovery"
        );
        run.abort();
    }

    /// A scheduler registered under both its previous `host:port` key and its
    /// instance identity is reached once, and this scheduler not at all.
    #[test]
    fn remote_scheduler_addresses_are_listed_once() {
        let entry = |id: &str, address: &str| SchedulerEntry {
            scheduler_id: id.to_string(),
            instance_id: Uuid::new_v4(),
            advertise_address: address.to_string(),
            grpc_address: address.to_string(),
            http_address: address.to_string(),
            started_at_ms: 0,
            ttl_ms: 30_000,
            build_version: "test".to_string(),
            labels: HashMap::new(),
        };
        let peers = SchedulerPeers::from([
            (
                "10.0.0.2:50052".to_string(),
                entry("10.0.0.2:50052", "10.0.0.2:50052"),
            ),
            ("sched-b".to_string(), entry("sched-b", "10.0.0.2:50052")),
            ("sched-a".to_string(), entry("sched-a", "10.0.0.1:50052")),
            ("sched-c".to_string(), entry("sched-c", "10.0.0.1:50053")),
        ]);
        for local in [
            "10.0.0.1:50052",
            "https://10.0.0.1:50052",
            "http://10.0.0.1:50052",
        ] {
            assert_eq!(
                remote_scheduler_addresses(&peers, local),
                ["10.0.0.1:50053", "10.0.0.2:50052"],
                "{local}"
            );
        }
    }
}
