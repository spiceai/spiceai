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

//! Writer leases on write units.
//!
//! A write unit is what one writer holds a lease on: a dataset, or a change
//! source's consumer that several datasets share (one PostgreSQL replication
//! slot named by each of them). Every log of a unit's member datasets is taken
//! over under the unit lease's generation, and its data writes open only once
//! every member is taken over, so a shared consumer is never split between
//! instances, nor started for some of its datasets only.
//!
//! - **One generation.** A takeover first gets a fresh lease generation (a
//!   lease created or taken over gets one; otherwise the holder advances its
//!   own record), then takes every member's head over at exactly that number.
//!   The lease's next generation always exceeds every member head's, so the
//!   head refuses a writer the lease has moved past at its next publication.
//!   The floor counts every member head this process has opened, as a writer
//!   or as a replica.
//! - **A dataset's own lease too.** The holder of a shared consumer's unit
//!   also holds each member's own lease (`<log>/leases/writer.json`, the lease
//!   an instance that does not share the consumer writes the dataset under),
//!   and takes a member over only while it holds both. Instances that disagree
//!   on which datasets share a consumer, as during a rollout of a Spicepod
//!   edit, then never both write one dataset: the one that finds the
//!   dataset's own lease held elsewhere stands by for the whole unit.
//! - **An incomplete unit waits.** A unit whose members have not all opened
//!   keeps its data writes closed, but neither takes its members over again on
//!   each renewal nor stops checking for handoff requests.
//! - **Handoff.** An instance that writes fewer units than its share asks the
//!   instance writing the most for one, by writing a request object beside
//!   that unit's lease that names that instance. On its first successful check
//!   in each generation the holder ignores any request already there. For a
//!   new request naming it, the holder stops the unit's data writes, commits
//!   what it accepted, and hands the lease to the
//!   requester, which takes it over at once. Any other holder ignores it, so
//!   a unit that moved after the requester last read its holder stays where
//!   it is. Each instance asks at most once per lease duration, and a holder
//!   hands each unit over at most once per lease duration.
//! - **Shutdown.** A graceful shutdown hands every unit it writes back the
//!   same way before anything else stops, so another instance takes over
//!   without waiting for the leases to lapse.

use super::{
    Domain, LeaseSettings, invalid, shutdown_release_failed_message, shutdown_release_message,
    subject,
};
use crate::catalog::{CatalogError, CatalogResult};
use object_store::{ObjectStore, ObjectStoreExt, PutPayload, UpdateVersion, path::Path};
use object_store_occ::ConditionalWriteError;
use object_store_occ::lease::{Acquired, Holder, Lease, LeaseError, Role};
use parking_lot::Mutex;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Weak};
use std::time::Instant;

#[derive(Clone, Copy)]
pub(super) enum Handoff<'a> {
    Transfer(Option<&'a str>),
    Shutdown,
}

impl<'a> Handoff<'a> {
    pub(super) fn recipient(self) -> Option<&'a str> {
        match self {
            Self::Transfer(to) => to,
            Self::Shutdown => None,
        }
    }
}

/// Which datasets share a change source's consumer, so one writer holds them
/// together: each dataset name, to its consumer's identity. Derived from the
/// Spicepod, so every instance running it computes the same groups, and from
/// the tables a catalog finds, which it declares before any of them opens
/// ([`super::ObjectNativeCatalog::declare_consumer`]).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct WriteUnits {
    consumers: BTreeMap<String, Arc<str>>,
    /// Datasets that will not open in this process ([`Units::refuse`]): they
    /// stay grouped with their consumer, but its unit does not wait for them.
    refused: BTreeSet<String>,
}

impl WriteUnits {
    /// Datasets `datasets` share the consumer `consumer`.
    #[must_use]
    pub fn with_consumer(mut self, consumer: &str, datasets: &[&str]) -> Self {
        let consumer: Arc<str> = Arc::from(consumer);
        for dataset in datasets {
            self.consumers
                .insert((*dataset).to_string(), Arc::clone(&consumer));
        }
        self
    }

    /// Dataset `dataset` reads from the consumer `consumer`, which other
    /// datasets may share.
    pub fn insert(&mut self, dataset: impl Into<String>, consumer: impl Into<Arc<str>>) {
        self.consumers.insert(dataset.into(), consumer.into());
    }

    fn consumer_of(&self, dataset: &str) -> Option<&Arc<str>> {
        self.consumers.get(dataset)
    }

    /// The datasets the unit of consumer `consumer` waits for: every one
    /// grouped with it, except those that will not open in this process.
    fn members_of(&self, consumer: &str) -> BTreeSet<String> {
        self.consumers
            .iter()
            .filter(|(dataset, of)| {
                of.as_ref() == consumer && !self.refused.contains(dataset.as_str())
            })
            .map(|(dataset, _)| dataset.clone())
            .collect()
    }
}

/// The change source consumer a dataset's log is written with, recorded in
/// the log's folder so an instance opening it finds its group before anything
/// declares it (a catalog declares its tables only once it has discovered
/// them, after the location's persisted logs are open).
#[derive(serde::Serialize, serde::Deserialize, PartialEq, Eq)]
#[serde(rename_all = "kebab-case")]
struct ConsumerRecord {
    consumer: String,
}

fn consumer_record_path(prefix: &Path) -> Path {
    prefix.clone().join("consumer.json")
}

/// A handoff request, as stored beside a unit's lease.
#[derive(serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "kebab-case")]
struct HandoffRequest {
    requester: String,
    /// The instance the requester read holding the unit, and asks: only it
    /// answers the request.
    holder: String,
    /// Unique to each request, so a repeated request is a new version of the
    /// object, even on a store whose version is a hash of the content: the
    /// holder answers each version once.
    #[serde(default)]
    request_id: String,
}

impl HandoffRequest {
    fn new(requester: &str, holder: &str) -> Self {
        Self {
            requester: requester.to_string(),
            holder: holder.to_string(),
            request_id: uuid::Uuid::now_v7().to_string(),
        }
    }
}

/// Every write unit of one catalog: their leases, and the balancing that
/// spreads them over the instances on the location.
pub(super) struct Units {
    store: Arc<dyn ObjectStore>,
    /// `leases/` beside the registry: the leases of consumer units.
    leases: Path,
    settings: LeaseSettings,
    identity: Arc<str>,
    /// The process this instance's leases name: once per OS process, matching
    /// snapshot writer leases, so a sequential reopen in this process renews a
    /// live lease this process still holds, while another process under the
    /// same identity (for example a restarted pod) does not.
    process: Arc<str>,
    /// The state location, as the duplicate-identity error names it.
    location: Arc<str>,
    /// Set once this process has logged that another running process uses its
    /// identity at this location.
    logged_duplicate: AtomicBool,
    /// Set by the Spicepod, and by each catalog declaring the tables it finds.
    /// A declaration replaces the members it discovered and keeps those the
    /// Spicepod configures; a dataset's open log keeps the unit it opened
    /// under until it is reopened.
    groups: parking_lot::RwLock<WriteUnits>,
    /// The datasets the Spicepod groups with a consumer, which a catalog's
    /// declaration never releases.
    configured: BTreeSet<String>,
    by_key: Mutex<HashMap<String, Weak<UnitLease>>>,
    /// Set by a graceful shutdown: no unit is acquired or renewed again.
    closing: AtomicBool,
    /// The handoff request this instance last wrote, while it waits for it.
    requested: Mutex<Option<Path>>,
}

impl Units {
    /// The state location the duplicate-identity error names.
    #[cfg(test)]
    pub(super) fn location(&self) -> &str {
        &self.location
    }

    pub(super) fn new(
        store: Arc<dyn ObjectStore>,
        leases: Path,
        settings: LeaseSettings,
        groups: WriteUnits,
        location: Arc<str>,
    ) -> Arc<Self> {
        let identity: Arc<str> = Arc::from(
            settings
                .identity
                .unwrap_or_else(util::instance_id::instance_id),
        );
        let process: Arc<str> = settings.process.map_or_else(
            || Arc::from(util::instance_id::process_id().to_string()),
            Arc::from,
        );
        Arc::new(Self {
            store,
            leases,
            settings,
            identity,
            process,
            location,
            logged_duplicate: AtomicBool::new(false),
            configured: groups.consumers.keys().cloned().collect(),
            groups: parking_lot::RwLock::new(groups),
            by_key: Mutex::new(HashMap::new()),
            closing: AtomicBool::new(false),
            requested: Mutex::new(None),
        })
    }

    /// The unit dataset `dataset`'s log at `prefix` is written under: its
    /// consumer's, when it shares one, or else its own. The registry (`""`)
    /// is a unit of its own that is never balanced.
    pub(super) fn unit_for(self: &Arc<Self>, dataset: &str, prefix: &Path) -> Arc<UnitLease> {
        // A dataset refused earlier that opens now, as after a Spicepod edit,
        // is waited for again.
        if self.groups.read().refused.contains(dataset) {
            let mut groups = self.groups.write();
            if groups.refused.remove(dataset)
                && let Some(consumer) = groups.consumer_of(dataset).cloned()
            {
                let members = groups.members_of(&consumer);
                self.set_expected(&consumer, members, &groups);
            }
        }
        let groups = self.groups.read();
        let shared = groups.consumer_of(dataset).is_some();
        let (key, path, expected, label, balanced) = match groups.consumer_of(dataset) {
            Some(consumer) => {
                let file = consumer_file(consumer);
                (
                    consumer_key(consumer),
                    self.leases.clone().join(format!("{file}.json")),
                    groups.members_of(consumer),
                    Arc::<str>::from(consumer.as_ref()),
                    true,
                )
            }
            None => (
                format!("log:{prefix}"),
                prefix.clone().join("leases").join("writer.json"),
                BTreeSet::from([dataset.to_string()]),
                Arc::<str>::from(dataset),
                !dataset.is_empty(),
            ),
        };
        // `groups` stays held until the unit is registered, so a declaration
        // changing its members either precedes `expected` or finds the unit.
        let mut by_key = self.by_key.lock();
        if let Some(unit) = by_key.get(&key).and_then(Weak::upgrade) {
            return unit;
        }
        // Every lease this instance takes names where other instances reach
        // it, so they can send it what only the writer commits.
        let holder = Holder::new(Arc::clone(&self.identity), self.process.to_string())
            .with_endpoint(util::instance_id::instance_endpoint().map(Arc::from));
        let request = request_path(&path);
        let unit = Arc::new(UnitLease {
            units: Arc::downgrade(self),
            // The head's generation fences every commit of a previous holder,
            // so a lease a previous run of this instance left is taken over at
            // once rather than waited out (#17298).
            lease: Lease::new(holder, self.settings.duration)
                .taking_over_at_restart(Arc::clone(&self.location)),
            store: Arc::clone(&self.store),
            path,
            request,
            label,
            expected: Mutex::new(expected),
            balanced,
            prefixes: Mutex::new(BTreeSet::new()),
            member_leases: Mutex::new(BTreeMap::new()),
            shared,
            member_held_elsewhere: AtomicBool::new(false),
            lease_unavailable: AtomicBool::new(false),
            members: Mutex::new(Vec::new()),
            held: tokio::sync::Mutex::new(Held::default()),
            holder: Mutex::new(None),
            last_checked_generation: Mutex::new(None),
            handled_request: Mutex::new(None),
            own_requests: Mutex::new(BTreeSet::new()),
            last_handoff: Mutex::new(None),
            keeper: AtomicBool::new(false),
            retake: AtomicBool::new(false),
            deadline: Mutex::new(None),
            renewal_started_boot_ns: Mutex::new(None),
            lapsed_at_boot_ns: Mutex::new(None),
        });
        by_key.retain(|_, unit| unit.strong_count() > 0);
        by_key.insert(key, Arc::downgrade(&unit));
        drop(by_key);
        drop(groups);
        unit
    }

    /// Group dataset `dataset` with the consumer recorded for its log at
    /// `prefix`, unless it is already grouped. Called for every persisted log
    /// before any opens, so each opens under its consumer's unit and the unit
    /// expects all of them.
    /// # Errors
    /// Returns an error when the record cannot be read.
    pub(super) async fn adopt_recorded_consumer(
        &self,
        dataset: &str,
        prefix: &Path,
    ) -> CatalogResult<()> {
        let path = consumer_record_path(prefix);
        let bytes = match self.store.get(&path).await {
            Ok(found) => found.bytes().await,
            Err(object_store::Error::NotFound { .. }) => return Ok(()),
            Err(error) => Err(error),
        }
        .map_err(|error| {
            invalid(format!(
                "{} could not read the change source consumer recorded at {path}: {error}",
                subject(dataset)
            ))
        })?;
        let record: ConsumerRecord = serde_json::from_slice(&bytes).map_err(|error| {
            invalid(format!(
                "{} has an unreadable change source consumer record at {path}: {error}",
                subject(dataset)
            ))
        })?;
        self.declare_consumer(&record.consumer, &[dataset.to_string()]);
        Ok(())
    }

    /// Record the consumer dataset `dataset` is grouped with beside its log at
    /// `prefix`, when it is grouped and the record does not already name it.
    /// # Errors
    /// Returns an error when the record cannot be read or written.
    pub(super) async fn record_consumer(&self, dataset: &str, prefix: &Path) -> CatalogResult<()> {
        let Some(consumer) = self.groups.read().consumer_of(dataset).cloned() else {
            return Ok(());
        };
        let record = ConsumerRecord {
            consumer: consumer.to_string(),
        };
        let path = consumer_record_path(prefix);
        let failed = |error: &dyn std::fmt::Display| {
            invalid(format!(
                "{} could not record its change source consumer at {path}: {error}",
                subject(dataset)
            ))
        };
        match self.store.get(&path).await {
            Ok(found) => {
                let bytes = found.bytes().await.map_err(|e| failed(&e))?;
                if serde_json::from_slice::<ConsumerRecord>(&bytes)
                    .ok()
                    .as_ref()
                    == Some(&record)
                {
                    return Ok(());
                }
            }
            Err(object_store::Error::NotFound { .. }) => {}
            Err(error) => return Err(failed(&error)),
        }
        let body = serde_json::to_vec(&record).map_err(|e| failed(&e))?;
        self.store
            .put(&path, PutPayload::from(body))
            .await
            .map_err(|e| failed(&e))?;
        Ok(())
    }

    /// Datasets `datasets` read from the consumer `consumer` too, and are
    /// written with the datasets already reading from it. Called before any
    /// of them opens, so each opens under the consumer's unit; the consumer's
    /// writes open only once every one of them is written. A dataset already
    /// in another consumer's group stays there.
    pub(super) fn declare_consumer(&self, consumer: &str, datasets: &[String]) {
        let mut groups = self.groups.write();
        let members = {
            let shared: Arc<str> = groups
                .consumers
                .values()
                .find(|of| of.as_ref() == consumer)
                .cloned()
                .unwrap_or_else(|| Arc::from(consumer));
            for dataset in datasets {
                groups
                    .consumers
                    .entry(dataset.clone())
                    .or_insert_with(|| Arc::clone(&shared));
            }
            groups.members_of(consumer)
        };
        self.set_expected(consumer, members, &groups);
    }

    /// The datasets reading from the consumer `consumer` are now exactly
    /// `datasets`: each is grouped with it unless already in another
    /// consumer's group, and a dataset no longer among them is released from
    /// it, so its writes stop waiting for one that will not open. A dataset
    /// the Spicepod groups with it stays. A released dataset already open
    /// stays written with the others.
    pub(super) fn set_consumer_members(&self, consumer: &str, datasets: &[String]) {
        let mut groups = self.groups.write();
        let members = {
            let configured = &self.configured;
            groups.consumers.retain(|dataset, of| {
                of.as_ref() != consumer
                    || datasets.contains(dataset)
                    || configured.contains(dataset)
            });
            let shared: Arc<str> = groups
                .consumers
                .values()
                .find(|of| of.as_ref() == consumer)
                .cloned()
                .unwrap_or_else(|| Arc::from(consumer));
            for dataset in datasets {
                groups
                    .consumers
                    .entry(dataset.clone())
                    .or_insert_with(|| Arc::clone(&shared));
            }
            groups.members_of(consumer)
        };
        self.set_expected(consumer, members, &groups);
    }

    /// Dataset `dataset` will not open in this process: the runtime refused
    /// it, or stopped retrying its load. The unit of the consumer it shares
    /// stops waiting for it, so the datasets sharing that consumer are written
    /// without it. It stays grouped with the consumer, so if it opens later it
    /// opens under the same unit, and is waited for again.
    pub(super) fn refuse(&self, dataset: &str) {
        let mut groups = self.groups.write();
        if !groups.refused.insert(dataset.to_string()) {
            return;
        }
        if let Some(consumer) = groups.consumer_of(dataset).cloned() {
            let members = groups.members_of(&consumer);
            self.set_expected(&consumer, members, &groups);
        }
    }

    /// The live unit of the consumer `consumer` now expects `members`. Takes
    /// `groups` held, so membership and `expected` change together: a
    /// declaration racing another publishes its `expected` in the same order
    /// as its membership.
    fn set_expected(
        &self,
        consumer: &str,
        members: BTreeSet<String>,
        _groups: &parking_lot::RwLockWriteGuard<'_, WriteUnits>,
    ) {
        let unit = self
            .by_key
            .lock()
            .get(&consumer_key(consumer))
            .and_then(Weak::upgrade);
        if let Some(unit) = unit {
            *unit.expected.lock() = members;
        }
    }

    fn live_units(&self) -> Vec<Arc<UnitLease>> {
        self.by_key
            .lock()
            .values()
            .filter_map(Weak::upgrade)
            .collect()
    }

    pub(super) fn closing(&self) -> bool {
        self.closing.load(Ordering::Acquire)
    }

    /// Hand back every unit this instance writes, before anything else of a
    /// graceful shutdown stops: each stops its data writes, commits what it
    /// accepted and releases its lease, so another instance takes over at its
    /// next renewal. No unit is acquired or renewed afterwards.
    pub(super) async fn release_all(&self) {
        self.closing.store(true, Ordering::Release);
        let units = self.live_units();
        let mut released: Vec<_> =
            futures::future::join_all(units.iter().map(|unit| unit.hand_over(Handoff::Shutdown)))
                .await
                .into_iter()
                .flatten()
                .collect();
        if !released.is_empty() {
            released.sort_unstable();
            tracing::info!("{}", shutdown_release_message(&released));
        }
        futures::future::join_all(units.iter().map(|unit| unit.withdraw_own_requests())).await;
        let requested = self.requested.lock().take();
        if let Some(request) = requested
            && let Err(error) = self.store.delete(&request).await
        {
            tracing::debug!("Failed to withdraw handoff request {request}: {error}");
        }
    }

    /// Ask for one unit when this instance writes fewer than its share, at
    /// most once per lease duration, for as long as the catalog is open.
    pub(super) fn balance_while_open(self: &Arc<Self>) {
        let units = Arc::downgrade(self);
        let every = self.settings.duration;
        tokio::spawn(async move {
            loop {
                tokio::time::sleep(every).await;
                let Some(units) = units.upgrade() else {
                    break;
                };
                if units.closing() {
                    break;
                }
                units.balance().await;
            }
        });
    }

    /// One balancing step: when this instance writes fewer units than its
    /// share, ask the instance that writes the most for one of them. Its share
    /// is the units divided by the instances that hold any, itself included.
    async fn balance(&self) {
        let units: Vec<Arc<UnitLease>> = self
            .live_units()
            .into_iter()
            .filter(|unit| unit.balanced && !unit.declined())
            .collect();
        let held: Vec<(Arc<UnitLease>, String)> = units
            .iter()
            .filter_map(|unit| unit.holder.lock().clone().map(|h| (Arc::clone(unit), h)))
            .collect();
        let mut counts: BTreeMap<&str, usize> = BTreeMap::new();
        counts.insert(self.identity.as_ref(), 0);
        for (_, holder) in &held {
            *counts.entry(holder.as_str()).or_default() += 1;
        }
        let share = held.len() / counts.len();
        let mine = counts.get(self.identity.as_ref()).copied().unwrap_or(0);
        if mine >= share {
            let withdrawn = self.requested.lock().take();
            if let Some(request) = withdrawn
                && let Err(error) = self.store.delete(&request).await
            {
                tracing::debug!("Failed to withdraw handoff request {request}: {error}");
            }
            return;
        }
        // The instance writing the most; the first by name on a tie, so
        // every instance that asks picks the same one.
        let Some((busiest, most)) = counts
            .iter()
            .filter(|(holder, _)| **holder != self.identity.as_ref())
            .max_by(|(a, x), (b, y)| x.cmp(y).then_with(|| b.cmp(a)))
            .map(|(holder, count)| ((*holder).to_string(), *count))
        else {
            return;
        };
        // Moving one unit must narrow the gap, or leases would bounce.
        if most <= mine + 1 {
            return;
        }
        let Some(unit) = held
            .iter()
            .filter(|(_, holder)| *holder == busiest)
            .map(|(unit, _)| unit)
            .min_by(|a, b| a.label.cmp(&b.label))
        else {
            return;
        };
        let body = match serde_json::to_vec(&HandoffRequest::new(&self.identity, &busiest)) {
            Ok(body) => body,
            Err(error) => {
                tracing::debug!("Failed to serialize a handoff request: {error}");
                return;
            }
        };
        match self.store.put(&unit.request, PutPayload::from(body)).await {
            Ok(_) => {
                tracing::debug!(
                    "{} asked instance '{busiest}' to hand it over: this instance writes {mine} of {} units, below its share of {share}",
                    unit.subject(),
                    held.len(),
                );
                // Keep only one request open so two holders do not both answer.
                let previous = self.requested.lock().replace(unit.request.clone());
                if let Some(previous) = previous.filter(|previous| *previous != unit.request)
                    && let Err(error) = self.store.delete(&previous).await
                {
                    tracing::debug!("Failed to withdraw handoff request {previous}: {error}");
                }
            }
            Err(error) => tracing::debug!(
                "Failed to ask instance '{busiest}' to hand over {}: {error}",
                unit.subject()
            ),
        }
    }
}

/// A file name for a consumer's lease: readable, and unique to the consumer.
/// The key of a consumer's unit among this instance's units.
fn consumer_key(consumer: &str) -> String {
    format!("consumer:{consumer}")
}

fn consumer_file(consumer: &str) -> String {
    let slug: String = consumer
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() {
                c.to_ascii_lowercase()
            } else {
                '-'
            }
        })
        .take(40)
        .collect();
    // A digest whose output is specified (BLAKE3), so every instance names the
    // same object whatever build it runs; `DefaultHasher`'s output may change
    // between Rust releases.
    let digest = blake3::hash(consumer.as_bytes()).to_hex();
    format!("consumer-{slug}-{}", &digest[..16])
}

/// The log prefix `prefix` was recorded from: a `Path`'s own string, parsed
/// back as it is rather than encoded again, which would name another object
/// for a part holding an encoded character.
fn stored_prefix(prefix: &str) -> Path {
    Path::parse(prefix).unwrap_or_else(|_| Path::from(prefix))
}

/// The handoff request beside the lease at `lease`.
fn request_path(lease: &Path) -> Path {
    let mut parts: Vec<_> = lease.parts().collect();
    let file = parts
        .pop()
        .map_or_default(|part| part.as_ref().trim_end_matches(".json").to_string());
    Path::from_iter(parts).join(format!("{file}-request.json"))
}

/// The handoff requests one wait writes ([`UnitLease::request_handoff`]):
/// dropping it withdraws every one of them that may still be stored, also when
/// the wait is cancelled, even mid-write. A graceful shutdown withdraws them
/// too, and retries a withdrawal that failed ([`Units::release_all`]).
pub(super) struct HandoffRequested {
    unit: Arc<UnitLease>,
    ids: Vec<String>,
}

impl HandoffRequested {
    pub(super) fn new(unit: Arc<UnitLease>) -> Self {
        Self {
            unit,
            ids: Vec::new(),
        }
    }

    /// Ask for the lease again, as a new request.
    pub(super) async fn request(&mut self) {
        // Recorded before the write, which a cancellation may interrupt.
        let id = uuid::Uuid::now_v7().to_string();
        self.ids.push(id.clone());
        self.unit.request_handoff(&id).await;
    }
}

impl Drop for HandoffRequested {
    fn drop(&mut self) {
        let ids = std::mem::take(&mut self.ids);
        if ids.is_empty() {
            return;
        }
        let Ok(runtime) = tokio::runtime::Handle::try_current() else {
            return;
        };
        let unit = Arc::clone(&self.unit);
        runtime.spawn(async move { unit.withdraw_requests(&ids).await });
    }
}

/// The lease this process holds on a unit.
#[derive(Default)]
struct Held {
    /// The generation every member's head is taken over at; `0` when this
    /// process does not hold the lease.
    generation: u64,
    /// When the members' data writes close unless the lease is renewed, on
    /// the boot clock ([`holder_deadline_boot_ns`]): the deadline of the last
    /// renewal that renewed the unit's lease and every member's own lease.
    valid_until_boot_ns: Option<u64>,
    /// When the next renewal is due: a renewal period after the last one
    /// started, however long that one took, or at once.
    renew_at: Option<tokio::time::Instant>,
    /// Whether a task renews the lease while member logs load
    /// ([`UnitLease::renew_while_opening`]).
    renewing: bool,
}

impl Held {
    /// Whether the lease's deadline has passed, or there is none.
    fn lapsed(&self) -> bool {
        self.valid_until_boot_ns
            .is_none_or(|until| crate::boot_clock::now_ns().is_none_or(|now| now >= until))
    }
}

/// What a member's log opens as.
pub(super) enum OpenAs {
    /// The writer, taking its head over at this generation, with writes held
    /// until `valid_until_boot_ns` on the boot clock.
    Writer {
        generation: u64,
        valid_until_boot_ns: u64,
    },
    /// A replica of the instance `holder`, when the lease names one.
    Replica { holder: Option<Arc<str>> },
}

/// A writer lease on one write unit, shared by its member datasets' logs.
pub(super) struct UnitLease {
    units: Weak<Units>,
    lease: Lease,
    store: Arc<dyn ObjectStore>,
    path: Path,
    request: Path,
    /// The dataset of a dataset unit, or the consumer of a shared one.
    label: Arc<str>,
    /// Every dataset the unit holds, by name: those the Spicepod names, and
    /// each one a prefix names once it opens.
    expected: Mutex<BTreeSet<String>>,
    /// Counted when spreading units over instances.
    balanced: bool,
    /// The log prefix of every member opened, for the generation's floor.
    prefixes: Mutex<BTreeSet<String>>,
    /// Each member's own lease, by log prefix, held beside a shared
    /// consumer's unit lease; empty for a dataset's own unit, whose lease
    /// is that one.
    member_leases: Mutex<BTreeMap<String, Lease>>,
    /// Whether the unit is a shared consumer's, whose members' own leases it
    /// holds too.
    shared: bool,
    /// Whether another instance writes a member under its own lease, as last
    /// found, so the change is logged once.
    member_held_elsewhere: AtomicBool,
    /// Whether a renewal failed to read or write the lease since the lease
    /// last read, so a replica logs a failure once until it reads again.
    lease_unavailable: AtomicBool,
    members: Mutex<Vec<Weak<Domain>>>,
    held: tokio::sync::Mutex<Held>,
    /// The instance that held the lease when it was last read.
    holder: Mutex<Option<String>>,
    /// The last lease generation in which a check for a handoff request succeeded.
    last_checked_generation: Mutex<Option<u64>>,
    /// The version of the last handoff request this process read, whether it
    /// answered it or ignored it.
    handled_request: Mutex<Option<UpdateVersion>>,
    /// The ids of the requests for this lease that this instance wrote and
    /// may still have stored ([`HandoffRequested`]).
    own_requests: Mutex<BTreeSet<String>>,
    /// When this process last handed the unit over.
    last_handoff: Mutex<Option<Instant>>,
    keeper: AtomicBool,
    /// The next renewal takes every member over again, although each is
    /// written here ([`Self::inherits_an_outcome`]).
    retake: AtomicBool,
    /// When the members' data writes close unless the lease this process
    /// holds is renewed, on the boot clock, read without waiting for a
    /// renewal in flight.
    deadline: Mutex<Option<u64>>,
    /// When the renewal in flight started, on the boot clock.
    renewal_started_boot_ns: Mutex<Option<u64>>,
    /// The deadline at which the members' writes were last suspended, on the
    /// boot clock, so a resumption can say how late its renewal was.
    lapsed_at_boot_ns: Mutex<Option<u64>>,
}

/// What to check when the writer lease cannot be reached.
const CHECK_THE_STATE_LOCATION: &str = "Check that `runtime.state.location` is reachable with the credentials in `runtime.state.params`. See: https://spiceai.org/docs/reference/spicepod/runtime#runtimestate";

/// Why `subject` could not open: it could not read or write its writer lease.
fn writer_lease_unavailable_on_open_message(
    subject: &str,
    cause: &dyn std::fmt::Display,
) -> String {
    format!(
        "{subject} could not read or write its writer lease in the state location, so it cannot load. {CHECK_THE_STATE_LOCATION} Cause: {cause}"
    )
}

/// Why `subject` could not renew or read its writer lease in the background, by what that
/// stops: `holds` when this instance holds the lease.
fn writer_lease_unavailable_message(
    subject: &str,
    holds: bool,
    cause: &dyn std::fmt::Display,
) -> String {
    if holds {
        format!(
            "{subject} could not renew its writer lease in the state location, so this instance stops writing once the lease lapses, and another instance may take over. {CHECK_THE_STATE_LOCATION} Cause: {cause}"
        )
    } else {
        format!(
            "{subject} could not read its writer lease in the state location, so this instance cannot take over writing if the instance that writes stops. {CHECK_THE_STATE_LOCATION} Cause: {cause}"
        )
    }
}

/// Why `subject` stops writing at its lease's deadline: the renewal in flight
/// for `in_flight`, if any, has not landed.
fn late_renewal_message(subject: &str, in_flight: Option<std::time::Duration>) -> String {
    let waited = in_flight.map_or_else(String::new, |in_flight| {
        format!(" after the renewal waited {in_flight:.1?} on the state location")
    });
    format!(
        "{subject} could not renew its writer lease before it could lapse{waited}, so this instance stops writing until a renewal lands. {CHECK_THE_STATE_LOCATION}"
    )
}

/// Why `subject` writes again: its lease renewed `late` past the deadline
/// still naming this instance.
fn resumed_after_late_renewal_message(subject: &str, late: Option<std::time::Duration>) -> String {
    let late = late.map_or_else(String::new, |late| format!(" {late:.1?}"));
    format!(
        "{subject} writes again: its writer lease renewed{late} after it could have lapsed, and no other instance took the lease meanwhile."
    )
}

/// What reading the lease found.
enum Found {
    /// This process holds the lease under `generation`; `fresh` when no member
    /// has been taken over at it yet.
    Holder {
        generation: u64,
        fresh: bool,
        valid_until_boot_ns: u64,
    },
    Standby {
        holder: Option<String>,
    },
}

/// What one renewal ([`UnitLease::renew`]) found.
enum Renewal {
    /// This process holds the unit's lease and every member's own lease, as
    /// [`Found::Holder`].
    Holder {
        generation: u64,
        fresh: bool,
        valid_until_boot_ns: u64,
    },
    /// This process holds the unit's lease, but another instance writes the
    /// member at `prefix` under that dataset's own lease, which names
    /// `holder` when known.
    MemberElsewhere {
        prefix: String,
        holder: Option<String>,
    },
    Standby {
        holder: Option<String>,
    },
    /// A lease could not be read or written; logged.
    Failed,
}

impl UnitLease {
    fn subject(&self) -> String {
        let expected = self.expected.lock();
        if expected.len() == 1
            && let Some(dataset) = expected.first()
        {
            return subject(dataset);
        }
        format!(
            "The change source consumer '{}' of datasets {} (cayenne)",
            self.label,
            expected
                .iter()
                .map(|dataset| format!("'{dataset}'"))
                .collect::<Vec<_>>()
                .join(", ")
        )
    }

    /// The identity this instance's lease names when it holds it.
    pub(super) fn identity(&self) -> &str {
        self.lease.holder().identity()
    }

    /// The instance that held the lease when it was last read, unless that is
    /// this one.
    fn other_holder(&self) -> Option<Arc<str>> {
        self.holder
            .lock()
            .as_deref()
            .filter(|holder| *holder != self.identity())
            .map(Arc::from)
    }

    /// How often the keeper runs.
    fn renew_every(&self) -> std::time::Duration {
        self.lease.duration() / 3
    }

    /// Whether the lease `held` lapses within a renewal period, as after a
    /// renewal that landed late.
    fn lapses_soon(&self, held: &Held) -> bool {
        let every_ns = u64::try_from(self.renew_every().as_nanos()).unwrap_or(u64::MAX);
        held.generation != 0
            && held
                .valid_until_boot_ns
                .zip(crate::boot_clock::now_ns())
                .is_some_and(|(until, now)| until.saturating_sub(now) < every_ns)
    }

    /// When the last renewal of the lease `held` set the next one due, or a
    /// period from now.
    fn renewal_due(&self, held: &Held) -> tokio::time::Instant {
        held.renew_at
            .unwrap_or_else(|| tokio::time::Instant::now() + self.renew_every())
    }

    /// The generation after `previous` and after every member head's, so a
    /// takeover at it fences every writer before it, whichever lease it held.
    async fn next_generation(&self, previous: u64, also: Option<&Path>) -> CatalogResult<u64> {
        let mut prefixes: Vec<Path> = self
            .prefixes
            .lock()
            .iter()
            .map(|prefix| stored_prefix(prefix.as_str()))
            .collect();
        prefixes.extend(also.cloned());
        let mut floor = previous;
        for prefix in prefixes {
            if let Some(generation) =
                object_store_occ::headlog::head_generation(self.store.as_ref(), &prefix)
                    .await
                    .map_err(invalid)?
            {
                floor = floor.max(generation);
            }
        }
        floor
            .checked_add(1)
            .ok_or_else(|| invalid("writer lease generations exhausted"))
    }

    /// Create, renew or take over the lease, and give a holder a generation
    /// no member has been taken over at when it needs one. A holder's writes
    /// are held to the new deadline only once every member's own lease is
    /// renewed too ([`Self::hold_until`]).
    async fn find(&self, held: &mut Held, also: Option<&Path>) -> CatalogResult<Found> {
        // Another instance judges the lease lapsed only once the version this
        // call writes has stayed unchanged for the lease's duration since it
        // received it, which is after this call started. The holder closes its
        // writes early on a suspend-inclusive clock to cover clock rate
        // differences; a failed clock read closes them until the next renewal.
        let started_boot_ns = crate::boot_clock::now_ns();
        held.renew_at = Some(tokio::time::Instant::now() + self.renew_every());
        let previous_version = self.lease.last_seen_version();
        let role = self
            .lease
            .acquire(
                self.store.as_ref(),
                &self.path,
                &object_store_occ::ConflictRetry::default(),
                |previous| self.next_generation(previous, also),
            )
            .await
            .map_err(|error| CatalogError::WriterLeaseUnavailable {
                message: writer_lease_unavailable_on_open_message(&self.subject(), &error),
                source: Box::new(error),
            })?;
        self.lease_unavailable.store(false, Ordering::Release);
        self.log_duplicate_identity(&role, previous_version.as_ref());
        let valid_until_boot_ns = started_boot_ns.map_or(0, |started| {
            holder_deadline_boot_ns(started, self.lease.duration())
        });
        let (generation, fresh) = match role {
            Role::Holder {
                generation,
                acquired: Acquired::Created | Acquired::TookOver { .. },
            } => (generation, true),
            Role::Holder {
                generation,
                acquired: Acquired::Renewed { by_other_process },
            } if !by_other_process && held.generation == generation => (generation, false),
            // This instance's previous run took the members over at this
            // generation, or this process lost track of it: move on to a
            // generation of its own.
            Role::Holder { .. } => {
                let advanced = self
                    .lease
                    .advance(self.store.as_ref(), &self.path, |previous| {
                        self.next_generation(previous, also)
                    })
                    .await
                    .map_err(|error| {
                        invalid(format!(
                            "{} could not write its writer lease: {error}",
                            self.subject()
                        ))
                    })?;
                let Some(generation) = advanced else {
                    held.generation = 0;
                    *self.deadline.lock() = None;
                    return Ok(Found::Standby { holder: None });
                };
                (generation, true)
            }
            Role::Standby {
                holder,
                holder_endpoint,
                ..
            } => {
                note_holder_endpoint(holder.as_deref(), holder_endpoint.as_deref());
                held.generation = 0;
                *self.deadline.lock() = None;
                return Ok(Found::Standby { holder });
            }
            Role::Unsupported => {
                return Err(invalid(format!(
                    "{} cannot hold a writer lease, because its location does not support conditional writes",
                    self.subject()
                )));
            }
        };
        held.generation = generation;
        Ok(Found::Holder {
            generation,
            fresh,
            valid_until_boot_ns,
        })
    }

    /// Record `valid_until_boot_ns`, the deadline of a renewal that renewed the
    /// unit's lease and every member's own lease, as the lease's deadline,
    /// which [`Self::close_writes_at_deadline`] watches. The members' write
    /// gates move to it only as [`Self::open_writes`] opens them.
    fn hold_until(&self, held: &mut Held, valid_until_boot_ns: u64) {
        held.valid_until_boot_ns = Some(valid_until_boot_ns);
        *self.deadline.lock() = Some(valid_until_boot_ns);
    }

    /// Log, once, that another running process uses this instance's identity:
    /// a live lease under our identity that another process renewed since we
    /// last read it. A restart (for example a restarted pod, whose new process
    /// has a new process ID) takes its previous run's lease over at its first
    /// sight of it and logs nothing; the previous run, if it still runs, is
    /// the process that finds the lease changed under it and logs.
    fn log_duplicate_identity(&self, role: &Role, previous: Option<&UpdateVersion>) {
        if let Role::Standby { holder, .. } = role
            && holder.as_deref() == Some(self.lease.holder().identity())
            && previous.is_some()
            && previous != self.lease.last_seen_version().as_ref()
            && let Some(units) = self.units.upgrade()
            && !units.logged_duplicate.swap(true, Ordering::AcqRel)
        {
            tracing::error!(
                "{}",
                util::instance_id::duplicate_instance_message(
                    self.lease.holder().identity(),
                    units.location.as_ref(),
                )
            );
        }
    }

    /// Move the lease this process holds to a generation above every member
    /// head's, including the head at `also`.
    async fn advance(&self, held: &mut Held, also: Option<&Path>) -> CatalogResult<Option<u64>> {
        let advanced = self
            .lease
            .advance(self.store.as_ref(), &self.path, |previous| {
                self.next_generation(previous, also)
            })
            .await
            .map_err(|error| {
                invalid(format!(
                    "{} could not write its writer lease: {error}",
                    self.subject()
                ))
            })?;
        held.generation = advanced.unwrap_or(0);
        Ok(advanced)
    }

    /// How the member log at `prefix` opens: as the writer when this process
    /// holds the unit, at a generation above its head's.
    pub(super) async fn open_as(self: &Arc<Self>, prefix: &Path) -> CatalogResult<OpenAs> {
        if self.units.upgrade().is_none_or(|units| units.closing()) || self.declined() {
            return Ok(OpenAs::Replica {
                holder: self.other_holder(),
            });
        }
        let mut held = self.held.lock().await;
        // Every member head counts toward the next generation, a replica's
        // too: it may take the member over later.
        self.prefixes.lock().insert(prefix.to_string());
        // Opens queue on the lease one after another: one that finds a
        // renewal due makes it first, so the queue never holds it back.
        let mut renewed = false;
        if held.generation != 0 && self.renewal_due(&held) <= tokio::time::Instant::now() {
            match self.renew(&mut held).await {
                Renewal::Holder { .. } => renewed = true,
                Renewal::Failed => {}
                Renewal::MemberElsewhere {
                    prefix: member,
                    holder,
                } => {
                    held.renew_at = Some(tokio::time::Instant::now());
                    return Ok(OpenAs::Replica {
                        holder: holder
                            .filter(|_| prefix.as_ref() == member.as_str())
                            .map(Arc::from),
                    });
                }
                Renewal::Standby { holder } => {
                    let named = holder.as_deref().map(Arc::from);
                    *self.holder.lock() = holder;
                    held.renew_at = Some(tokio::time::Instant::now());
                    return Ok(OpenAs::Replica { holder: named });
                }
            }
        }
        let usable = held.generation != 0
            && held
                .valid_until_boot_ns
                .is_some_and(|until| crate::boot_clock::now_ns().is_some_and(|now| now < until));
        let (generation, renewed_until) = if usable {
            let head_generation =
                object_store_occ::headlog::head_generation(self.store.as_ref(), prefix)
                    .await
                    .map_err(invalid)?;
            if head_generation.is_some_and(|head| head >= held.generation) {
                match self.advance(&mut held, Some(prefix)).await? {
                    Some(generation) => (generation, None),
                    None => return Ok(OpenAs::Replica { holder: None }),
                }
            } else {
                (held.generation, None)
            }
        } else {
            match self.find(&mut held, Some(prefix)).await? {
                Found::Holder {
                    generation,
                    valid_until_boot_ns,
                    ..
                } => (generation, Some(valid_until_boot_ns)),
                Found::Standby { holder } => {
                    let named = holder.as_deref().map(Arc::from);
                    *self.holder.lock() = holder;
                    return Ok(OpenAs::Replica { holder: named });
                }
            }
        };
        *self.holder.lock() = Some(self.identity().to_string());
        // A renewal just made whose deadline still holds took every member's
        // lease, this one's too.
        if !(renewed && usable)
            && let Some((member, holder)) = self.take_member_leases().await?
        {
            // The observed holder writes this member, not necessarily the
            // other datasets whose consumer this instance groups with it.
            return Ok(OpenAs::Replica {
                holder: holder
                    .filter(|_| prefix.as_ref() == member.as_str())
                    .map(Arc::from),
            });
        }
        if let Some(until) = renewed_until {
            self.hold_until(&mut held, until);
        }
        self.renew_while_opening(&mut held);
        Ok(OpenAs::Writer {
            generation,
            valid_until_boot_ns: held.valid_until_boot_ns.unwrap_or(0),
        })
    }

    /// Renew the lease `held` while member logs taken over under it load,
    /// which can take longer than the lease lasts, until the keeper starts as
    /// they join, or every log of the unit is dropped (as when its catalog
    /// fails to open), which drops the unit. The renewal takes no member over:
    /// each log keeps the generation it was opened at, and the keeper takes
    /// the members over again if the lease moved on meanwhile.
    fn renew_while_opening(self: &Arc<Self>, held: &mut Held) {
        if held.renewing || self.keeper.load(Ordering::Acquire) {
            return;
        }
        held.renewing = true;
        let unit = Arc::downgrade(self);
        let mut at = self.renewal_due(held);
        tokio::spawn(async move {
            loop {
                tokio::time::sleep_until(at).await;
                let Some(unit) = unit.upgrade() else {
                    break;
                };
                match unit.renew_opening().await {
                    Some(next) => at = next,
                    None => break,
                }
            }
        });
    }

    /// One renewal of [`Self::renew_while_opening`]. Returns when the next is
    /// due, or `None` to stop: once the keeper runs, or this process no
    /// longer holds the lease, which the keeper then acts on at once as the
    /// logs join. A later takeover starts the renewal again.
    async fn renew_opening(&self) -> Option<tokio::time::Instant> {
        let mut held = self.held.lock().await;
        if self.keeper.load(Ordering::Acquire)
            || held.generation == 0
            || self.units.upgrade().is_none_or(|units| units.closing())
            || self.declined()
        {
            held.renewing = false;
            return None;
        }
        // An open that found the renewal due made it meanwhile.
        if let Some(due) = held
            .renew_at
            .filter(|due| *due > tokio::time::Instant::now())
        {
            return Some(due);
        }
        let lost = match self.renew(&mut held).await {
            Renewal::Holder { .. } | Renewal::Failed => false,
            Renewal::MemberElsewhere { .. } => true,
            Renewal::Standby { holder } => {
                self.holder.lock().clone_from(&holder);
                true
            }
        };
        if lost {
            held.renewing = false;
            held.renew_at = Some(tokio::time::Instant::now());
            return None;
        }
        Some(self.renewal_due(&held))
    }

    /// One renewal: renew or take over the unit's lease, then every member's
    /// own lease. Only once all are renewed are the members' writes held to
    /// the renewal's deadline. A renewal that landed late leaves less than a
    /// period, or nothing, before its own deadline, so the next is due at once
    /// rather than let the lease lapse a second time.
    async fn renew(&self, held: &mut Held) -> Renewal {
        let holds = held.generation != 0;
        *self.renewal_started_boot_ns.lock() = crate::boot_clock::now_ns();
        let found = self.find(held, None).await;
        *self.renewal_started_boot_ns.lock() = None;
        let (generation, fresh, valid_until_boot_ns) = match found {
            Ok(Found::Holder {
                generation,
                fresh,
                valid_until_boot_ns,
            }) => (generation, fresh, valid_until_boot_ns),
            Ok(Found::Standby { holder }) => return Renewal::Standby { holder },
            Err(error) => {
                // Each member's writes close at the lease's deadline by
                // themselves, so a writer that cannot renew sends no data
                // write once another instance could take over; its commits
                // are fenced by the head. A replica's failure stops nothing
                // it does now, so it is logged once until the lease reads
                // again; a holder's every failure brings the lapse closer.
                let message = match &error {
                    CatalogError::WriterLeaseUnavailable { source, .. } => {
                        writer_lease_unavailable_message(&self.subject(), holds, source)
                    }
                    other => other.to_string(),
                };
                let repeated = !holds && self.lease_unavailable.swap(true, Ordering::AcqRel);
                if repeated {
                    tracing::debug!("{message}");
                } else {
                    tracing::warn!("{message}");
                }
                return Renewal::Failed;
            }
        };
        *self.holder.lock() = Some(self.identity().to_string());
        match self.take_member_leases().await {
            Ok(None) => {}
            Ok(Some((prefix, holder))) => return Renewal::MemberElsewhere { prefix, holder },
            Err(error) => {
                tracing::warn!("{error}");
                return Renewal::Failed;
            }
        }
        self.hold_until(held, valid_until_boot_ns);
        if self.lapses_soon(held) {
            held.renew_at = Some(tokio::time::Instant::now());
        }
        Renewal::Holder {
            generation,
            fresh,
            valid_until_boot_ns,
        }
    }

    /// The own lease of the member log at `prefix`, held beside a shared
    /// consumer's unit lease.
    fn member_lease(&self, prefix: &str) -> Lease {
        self.member_leases
            .lock()
            .entry(prefix.to_string())
            .or_insert_with(|| self.lease.new_like())
            .clone()
    }

    /// Create, renew or take over the own lease of the member log at
    /// `prefix`. Returns `None` when this process holds it, or `Some` with
    /// the other holder's identity when it must stand by. The identity is
    /// unknown when the lease names none or conditional writes are unsupported.
    async fn take_member_lease(&self, prefix: &str) -> CatalogResult<Option<Option<String>>> {
        if !self.shared {
            return Ok(None);
        }
        let path = stored_prefix(prefix).join("leases").join("writer.json");
        let role = self
            .member_lease(prefix)
            .acquire(
                self.store.as_ref(),
                &path,
                &object_store_occ::ConflictRetry::default(),
                |previous| async move {
                    Ok::<_, std::convert::Infallible>(object_store_occ::lease::next_generation(
                        previous,
                    ))
                },
            )
            .await
            .map_err(|error| {
                invalid(format!(
                    "{} could not read or write the writer lease of its member at '{prefix}': {error}",
                    self.subject()
                ))
            })?;
        Ok(match role {
            Role::Holder { .. } => None,
            Role::Standby {
                holder,
                holder_endpoint,
                ..
            } => {
                note_holder_endpoint(holder.as_deref(), holder_endpoint.as_deref());
                Some(holder)
            }
            Role::Unsupported => Some(None),
        })
    }

    /// Take the member `domain`, the log at `prefix`, over alone under its own
    /// lease, for one operation on that dataset while another member keeps the
    /// unit declined here ([`Domain::write_alone`]). Returns whether it did:
    /// `false` when the unit is not a shared one declined by a member, or
    /// another instance holds that lease.
    ///
    /// The lease state stays locked until the log is written, so no decline
    /// hands the lease back between the two and leaves a writer without one.
    pub(super) async fn take_alone(&self, domain: &Domain, prefix: &Path) -> CatalogResult<bool> {
        let _held = self.held.lock().await;
        if !self.shared || !self.declined() {
            return Ok(false);
        }
        let Some(generation) = self.take_member_lease_alone(prefix).await? else {
            return Ok(false);
        };
        if let Err(error) = domain.take_over_at(generation, false).await {
            if self.declined() {
                domain.hand_over(Handoff::Transfer(None)).await;
                self.release_member_lease(prefix.as_ref()).await;
            }
            return Err(error);
        }
        // Named although the unit is declined: the instance writes this member.
        domain.name_writer(Some(Arc::from(self.identity())));
        Ok(true)
    }

    /// Take the own lease of the member log at `prefix`, at a generation above
    /// every member head. Returns the generation, or `None` when another
    /// instance holds that lease.
    async fn take_member_lease_alone(&self, prefix: &Path) -> CatalogResult<Option<u64>> {
        let key = prefix.to_string();
        self.prefixes.lock().insert(key.clone());
        let path = stored_prefix(&key).join("leases").join("writer.json");
        let role = self
            .member_lease(&key)
            .acquire(
                self.store.as_ref(),
                &path,
                &object_store_occ::ConflictRetry::default(),
                |previous| self.next_generation(previous, Some(prefix)),
            )
            .await
            .map_err(|error| {
                invalid(format!(
                    "{} could not read or write the writer lease of its member at '{key}': {error}",
                    self.subject()
                ))
            })?;
        match role {
            Role::Holder {
                generation,
                acquired: Acquired::Created | Acquired::TookOver { .. },
            } => Ok(Some(generation)),
            // A lease this process renewed keeps its generation, which the
            // log's head may have passed under the unit's lease: move on to
            // one above every member head.
            Role::Holder { .. } => {
                let advanced = self
                    .member_lease(&key)
                    .advance(self.store.as_ref(), &path, |previous| {
                        self.next_generation(previous, Some(prefix))
                    })
                    .await;
                if advanced.is_err() {
                    self.release_member_lease(&key).await;
                }
                advanced.map_err(|error| {
                    invalid(format!(
                        "{} could not write the writer lease of its member at '{key}': {error}",
                        self.subject()
                    ))
                })
            }
            Role::Standby { .. } | Role::Unsupported => Ok(None),
        }
    }

    /// End [`Self::take_alone`] for the member `domain` at `prefix`: follow
    /// its log as a replica, and hand the dataset's own lease back. Nothing is released once the unit is no longer declined: its
    /// renewal took the members over under that same lease meanwhile.
    pub(super) async fn end_alone(&self, domain: &Domain, prefix: &Path) {
        let _held = self.held.lock().await;
        if !self.declined() {
            return;
        }
        domain.hand_over(Handoff::Transfer(None)).await;
        self.release_member_lease(prefix.as_ref()).await;
    }

    /// Stop counting `domain`, the log at `prefix`, as a member: a create that
    /// did not register its dataset leaves that log unnamed. Its lease is
    /// handed back, the unit's own for a dataset's own unit, and the member's
    /// own for a shared consumer's, and no renewal writes it again, so the
    /// folder ages and a later open reclaims it.
    pub(super) async fn forget_member(&self, domain: &Arc<Domain>, prefix: &Path) {
        let mut held = self.held.lock().await;
        let key = prefix.to_string();
        self.prefixes.lock().remove(&key);
        if self.shared {
            self.release_member_lease(&key).await;
            self.member_leases.lock().remove(&key);
        } else {
            // A dataset's own unit has no other member.
            self.hand_over_held(&mut held, Handoff::Transfer(None))
                .await;
        }
        self.members.lock().retain(|member| {
            member
                .upgrade()
                .is_some_and(|member| !Arc::ptr_eq(&member, domain))
        });
    }

    /// Hand back the own lease of the member log at `prefix`.
    async fn release_member_lease(&self, prefix: &str) {
        let path = stored_prefix(prefix).join("leases").join("writer.json");
        if let Err(error) = self
            .member_lease(prefix)
            .release_to(self.store.as_ref(), &path, None)
            .await
        {
            tracing::debug!("Failed to hand back writer lease {path}: {error}");
        }
    }

    /// Take the own lease of every member log opened, all or none. When
    /// another instance holds any of them, this process takes none and
    /// releases those it holds, so that instance can write every dataset it
    /// writes on its own rather than wait for this one. Returns `None` when
    /// this process holds them all, or the blocking member's prefix and the
    /// holder its lease names (when known).
    async fn take_member_leases(&self) -> CatalogResult<Option<(String, Option<String>)>> {
        if !self.shared {
            return Ok(None);
        }
        let prefixes: Vec<String> = self.prefixes.lock().iter().cloned().collect();
        // Read every lease before taking any, so an instance writing one of
        // the datasets on its own is never left waiting for another.
        if let Some((prefix, holder)) = self.member_held_elsewhere(&prefixes).await? {
            self.release_member_leases(None).await;
            return Ok(Some((prefix, holder)));
        }
        for prefix in &prefixes {
            if let Some(holder) = self.take_member_lease(prefix).await? {
                // Taken by another instance since the read.
                self.release_member_leases(None).await;
                return Ok(Some((prefix.clone(), holder)));
            }
        }
        Ok(None)
    }

    /// The first of `prefixes` whose own lease another instance holds, with
    /// that holder. Reads every member's lease, not only up to the first held
    /// elsewhere, so each lease's lapse is timed from the same read: members
    /// whose holder stopped together lapse together, rather than one lease
    /// after another.
    async fn member_held_elsewhere(
        &self,
        prefixes: &[String],
    ) -> CatalogResult<Option<(String, Option<String>)>> {
        let mut first = None;
        for prefix in prefixes {
            let path = stored_prefix(prefix).join("leases").join("writer.json");
            let elsewhere = self
                .member_lease(prefix)
                .held_elsewhere(self.store.as_ref(), &path)
                .await
                .map_err(|error| {
                    invalid(format!(
                        "{} could not read the writer lease of its member at '{prefix}': {error}",
                        self.subject()
                    ))
                })?;
            if let Some(holder) = elsewhere
                && first.is_none()
            {
                first = Some((prefix.clone(), holder));
            }
        }
        Ok(first)
    }

    /// Release, or hand to `to`, every member's own lease this process wrote.
    async fn release_member_leases(&self, to: Option<&str>) {
        let leases: Vec<(String, Lease)> = self
            .member_leases
            .lock()
            .iter()
            .map(|(prefix, lease)| (prefix.clone(), lease.clone()))
            .collect();
        for (prefix, lease) in leases {
            let path = stored_prefix(&prefix).join("leases").join("writer.json");
            if let Err(error) = lease.release_to(self.store.as_ref(), &path, to).await {
                tracing::debug!("Failed to hand back writer lease {path}: {error}");
            }
        }
    }

    /// Wait, at most one lease duration, for member `domain`'s data writes to
    /// open, when this process took it over as the writer of a unit that
    /// waits only for its other members to open (a dataset loading beside
    /// it). A table opened before then is served as a replica and replaced
    /// once the unit completes, so the dataset would be loaded twice although
    /// its writer never changed. Returns at once for a member another
    /// instance writes, or whose writes are open.
    pub(super) async fn settle(&self, domain: &Domain) {
        let alone = self.expected.lock().len() < 2;
        if alone
            || *domain.data_writes.watch().borrow()
            || domain.writer_generation().await.is_none()
        {
            return;
        }
        let mut writes = domain.data_writes.watch();
        if tokio::time::timeout(self.lease.duration(), writes.wait_for(|open| *open))
            .await
            .is_err()
        {
            tracing::debug!(
                "{} has not opened every dataset it holds yet, so {} opens as a replica and is replaced once they open",
                self.subject(),
                super::subject(&domain.name)
            );
        }
    }

    /// Record member `domain`, just opened, and open every member's data
    /// writes once all are written by this process.
    pub(super) async fn join(self: &Arc<Self>, domain: &Arc<Domain>) {
        {
            let mut members = self.members.lock();
            members.retain(|member| member.strong_count() > 0);
            members.push(Arc::downgrade(domain));
        }
        let first_renewal = {
            let mut held = self.held.lock().await;
            // A deadline that passed while the logs loaded opens no writes:
            // the keeper's renewal opens them.
            if !held.lapsed() && self.complete(held.generation) {
                self.open_writes(held.valid_until_boot_ns);
            }
            // The keeper renews when the renewals while opening set it due, or
            // at once when the lease lapses within a period.
            if self.lapses_soon(&held) {
                held.renew_at = Some(tokio::time::Instant::now());
            }
            (!self.keeper.swap(true, Ordering::AcqRel)).then(|| self.renewal_due(&held))
        };
        if let Some(first_renewal) = first_renewal {
            self.keep_while_open(first_renewal);
            self.close_writes_at_deadline();
        }
    }

    /// Suspend every member's data writes the moment the lease could lapse
    /// unless it was renewed before, however long a renewal in flight takes
    /// (the location may not answer at all). Each member's writes already
    /// refuse past that deadline by themselves. Only a suspension that lasts
    /// another lease duration tells the runtime, which stops the members'
    /// change streams so the instance taking over finds the source's consumer
    /// free: a renewal that lands before then proves no other instance wrote.
    fn close_writes_at_deadline(self: &Arc<Self>) {
        let weak = Arc::downgrade(self);
        let every = self.renew_every();
        let grace_ns = u64::try_from(self.lease.duration().as_nanos()).unwrap_or(u64::MAX);
        tokio::spawn(async move {
            loop {
                let deadline = {
                    let Some(unit) = weak.upgrade() else {
                        break;
                    };
                    if !unit.keeper.load(Ordering::Acquire) {
                        break;
                    }
                    *unit.deadline.lock()
                };
                let Some(deadline) = deadline else {
                    tokio::time::sleep(every).await;
                    continue;
                };
                // The deadline is on the boot clock, which counts host suspend
                // and a timer may not: wake at least once per renewal period to
                // read it again. A clock that cannot be read counts as past it.
                if let Some(now) = crate::boot_clock::now_ns()
                    && now < deadline
                {
                    let remaining = std::time::Duration::from_nanos(deadline - now);
                    tokio::time::sleep(remaining.min(every)).await;
                    continue;
                }
                let Some(unit) = weak.upgrade() else {
                    break;
                };
                // Renewed meanwhile: the deadline moved on.
                {
                    let mut current = unit.deadline.lock();
                    if *current != Some(deadline) {
                        continue;
                    }
                    *current = None;
                }
                // Suspended, not closed: a renewal that lands shows no other
                // instance took the lease meanwhile, so the writes resume
                // under the same generation. One that finds another holder
                // steps every member down.
                let mut suspended = false;
                for member in unit.members() {
                    suspended |= member.data_writes.suspend();
                }
                // Already suspended, or closed by a step-down: this lapse is
                // logged and timed by the suspension that began it.
                if !suspended {
                    continue;
                }
                *unit.lapsed_at_boot_ns.lock() = Some(deadline);
                let in_flight = (*unit.renewal_started_boot_ns.lock())
                    .zip(crate::boot_clock::now_ns())
                    .map(|(started, now)| {
                        std::time::Duration::from_nanos(now.saturating_sub(started))
                    });
                tracing::warn!("{}", late_renewal_message(&unit.subject(), in_flight));
                drop(unit);
                let publish_at = deadline.saturating_add(grace_ns);
                loop {
                    let Some(unit) = weak.upgrade() else {
                        return;
                    };
                    let members = unit.members();
                    // Resumed by a renewal, or closed by a step-down, which
                    // tells the runtime by itself.
                    if !members
                        .iter()
                        .any(|member| member.data_writes.is_suspended())
                    {
                        break;
                    }
                    // A clock that cannot be read counts as past it.
                    let remaining =
                        crate::boot_clock::now_ns().map_or(0, |now| publish_at.saturating_sub(now));
                    if remaining == 0 {
                        for member in &members {
                            member.data_writes.publish_suspension();
                        }
                        break;
                    }
                    drop(members);
                    drop(unit);
                    tokio::time::sleep(std::time::Duration::from_nanos(remaining).min(every)).await;
                }
            }
        });
    }

    fn members(&self) -> Vec<Arc<Domain>> {
        self.members
            .lock()
            .iter()
            .filter_map(Weak::upgrade)
            .collect()
    }

    /// Whether every member opened so far is written by this process at
    /// `generation`: nothing to take over again, though the unit may still
    /// lack members ([`Self::complete`]). Neither check waits for a commit in
    /// flight ([`Domain::published_writer_generation`]).
    fn written_at(&self, generation: u64) -> bool {
        generation != 0
            && self
                .members()
                .iter()
                .all(|member| member.published_writer_generation() == Some(generation))
    }

    /// Whether every member is written by this process at `generation`.
    fn complete(&self, generation: u64) -> bool {
        if generation == 0 {
            return false;
        }
        let members = self.members();
        self.expected.lock().iter().all(|dataset| {
            members.iter().any(|member| {
                member.dataset_name() == dataset
                    && member.published_writer_generation() == Some(generation)
            })
        })
    }

    /// Open every member's data writes, held until `valid_until_boot_ns` on
    /// the boot clock. Called only once all members are written at the
    /// generation this process holds: a consumer is never started for some of
    /// its datasets only.
    fn open_writes(&self, valid_until_boot_ns: Option<u64>) {
        if self.declined() {
            return;
        }
        for member in self.members() {
            if let Some(until) = valid_until_boot_ns {
                member.data_writes.hold_until_boot_ns(until);
            }
            member.data_writes.set(true);
            #[cfg(test)]
            if let Some(hook) = member.inner.after_writer_gate_open.lock().take() {
                hook(&member.inner);
            }
        }
    }

    fn close_writes(&self) {
        for member in self.members() {
            member.data_writes.set(false);
        }
    }

    /// Keep the lease while any member is open, renewing first at `first`:
    /// renew it, take every member over once it lapses or is handed to this
    /// instance, step down when another instance took it, and answer handoff
    /// requests.
    fn keep_while_open(self: &Arc<Self>, first: tokio::time::Instant) {
        let unit = Arc::downgrade(self);
        tokio::spawn(async move {
            let mut at = first;
            loop {
                tokio::time::sleep_until(at).await;
                let Some(unit) = unit.upgrade() else {
                    break;
                };
                if unit.units.upgrade().is_none_or(|units| units.closing()) {
                    break;
                }
                if unit.stops_keeping() {
                    break;
                }
                at = unit.keep().await;
            }
        });
    }

    /// Whether no member is open, which ends the keeper. The next member to join
    /// starts another: it is recorded under the lock this holds before it looks for
    /// a keeper.
    fn stops_keeping(&self) -> bool {
        let members = self.members.lock();
        let empty = members.iter().all(|member| member.strong_count() == 0);
        if empty {
            self.keeper.store(false, Ordering::Release);
        }
        empty
    }

    /// One renewal: see [`Self::keep_while_open`]. Returns when the next is
    /// due: a renewal period after this one started, however long the pass
    /// took, or at once.
    pub(super) async fn keep(self: &Arc<Self>) -> tokio::time::Instant {
        let mut held = self.held.lock().await;
        if self.units.upgrade().is_none_or(|units| units.closing()) || self.declined() {
            return tokio::time::Instant::now() + self.renew_every();
        }
        let renewal = self.renew(&mut held).await;
        let mut next = self.renewal_due(&held);
        // Declined while the request was in flight: hand back what it acquired
        // rather than become the writer of a copy this instance does not serve.
        if self.declined() {
            if matches!(
                renewal,
                Renewal::Holder { .. } | Renewal::MemberElsewhere { .. }
            ) {
                self.decline_held(&mut held).await;
            }
            return next;
        }
        match renewal {
            Renewal::Failed => next,
            Renewal::Standby { holder } => {
                self.holder.lock().clone_from(&holder);
                for member in self.members() {
                    member.step_down(holder.as_deref()).await;
                }
                self.release_member_leases(None).await;
                // Time the members' own leases while standing by, so they
                // lapse with the unit's lease when its holder stops, rather
                // than one lease after this instance takes the unit's lease.
                if self.shared {
                    let prefixes: Vec<String> = self.prefixes.lock().iter().cloned().collect();
                    if let Err(error) = self.member_held_elsewhere(&prefixes).await {
                        tracing::debug!("{error}");
                    }
                }
                next
            }
            Renewal::MemberElsewhere { prefix, holder } => {
                // Another instance writes a member under that dataset's own
                // lease: it does not share this unit's consumer. This
                // instance writes none of the unit until that lease is
                // released or lapses.
                self.close_writes();
                for member in self.members() {
                    let observed = member.inner.take().await.reader.prefix.as_ref() == prefix;
                    member
                        .step_down(holder.as_deref().filter(|_| observed))
                        .await;
                }
                let generation = held.generation;
                drop(held);
                if !self.member_held_elsewhere.swap(true, Ordering::AcqRel) {
                    tracing::warn!(
                        "{} is not written by this instance, so none of its datasets ingests here: another instance writes one of them under that dataset's own writer lease, as an instance whose Spicepod does not name the same `pg_replication_slot` for it does. Run the same Spicepod on every instance on this location",
                        self.subject()
                    );
                }
                self.answer_handoff_request(generation).await;
                next
            }
            Renewal::Holder {
                generation,
                fresh,
                valid_until_boot_ns,
            } => {
                if self.member_held_elsewhere.swap(false, Ordering::AcqRel) {
                    tracing::info!(
                        "{} now holds the writer lease of each of its datasets, so this instance takes them over",
                        self.subject()
                    );
                }
                let retake = self.retake.swap(false, Ordering::AcqRel);
                if !fresh && !retake && self.written_at(generation) {
                    // Every member is written here: name this instance their
                    // writer again, in case a decline that was taken back
                    // before it handed anything over stopped naming it.
                    for member in self.members() {
                        member.name_unit_writer();
                    }
                    // A unit that still lacks members keeps its writes closed,
                    // and still answers handoff requests.
                    if self.complete(generation) {
                        let suspended = self
                            .members()
                            .iter()
                            .any(|member| member.data_writes.is_suspended());
                        // Read again: the store requests since the renewal
                        // landed may have taken it past its deadline.
                        let lapsed = crate::boot_clock::now_ns()
                            .is_none_or(|now| now >= valid_until_boot_ns);
                        if suspended && lapsed {
                            // Writes stay suspended until the renewal made at
                            // once lands.
                            *self.deadline.lock() = None;
                            if crate::boot_clock::now_ns().is_some() {
                                next = tokio::time::Instant::now();
                            }
                        } else {
                            self.open_writes(Some(valid_until_boot_ns));
                            if suspended {
                                let late = (*self.lapsed_at_boot_ns.lock())
                                    .zip(crate::boot_clock::now_ns())
                                    .map(|(lapsed, now)| {
                                        std::time::Duration::from_nanos(now.saturating_sub(lapsed))
                                    });
                                tracing::info!(
                                    "{}",
                                    resumed_after_late_renewal_message(&self.subject(), late)
                                );
                            }
                        }
                    }
                    drop(held);
                    // Given up when the next renewal is due, which it must
                    // not hold up; the renewal after looks again.
                    if tokio::time::timeout_at(next, self.inherits_an_outcome())
                        .await
                        .unwrap_or(false)
                    {
                        // Taking the unit over again applies it, and has the
                        // open tables read their state again.
                        self.retake.store(true, Ordering::Release);
                        return tokio::time::Instant::now();
                    }
                    self.answer_handoff_request(generation).await;
                    return next;
                }
                // Some member is not written at this generation (a failed
                // takeover, a member that opened as a replica, a commit whose
                // outcome is unknown): every member is taken over again, at a
                // generation none has been at.
                let generation = if fresh {
                    generation
                } else {
                    match self.advance(&mut held, None).await {
                        Ok(Some(generation)) => generation,
                        Ok(None) => return next,
                        Err(error) => {
                            tracing::warn!("{error}");
                            return next;
                        }
                    }
                };
                // Taken over in part before, when no member's writes were open.
                let members = self.members();
                let mut generations = members
                    .iter()
                    .map(|member| member.published_writer_generation());
                let first = generations.next().flatten();
                let partial = members.iter().all(|member| !member.data_writes.allows())
                    && (first.is_none() || generations.any(|generation| generation != first));
                self.close_writes();
                self.take_members_over(&mut held, generation, partial).await
            }
        }
    }

    /// Whether a member holds a decided transaction across datasets that no
    /// coordinator of this process will apply.
    async fn inherits_an_outcome(&self) -> bool {
        for member in self.members() {
            match member.inherited_outcome().await {
                Ok(false) => {}
                Ok(true) => return true,
                Err(error) => tracing::debug!(
                    "{} could not read the outcome of a transaction across datasets yet, and retries at its next lease renewal: {error}",
                    subject(member.dataset_name())
                ),
            }
        }
        false
    }

    /// Take every member over at `generation`. Each log loads again, which
    /// can take longer than the lease lasts, so the lease is renewed meanwhile,
    /// beside the loads rather than between their reads. A renewal in flight
    /// is never cut short: the takeover ends once it lands. The writes open
    /// once every member is taken over, if the lease is still held at
    /// `generation`, its deadline has not passed, and no member declined it.
    /// Returns when the next renewal is due.
    /// `partial` as in [`Domain::take_over_at`].
    async fn take_members_over(
        &self,
        held: &mut Held,
        generation: u64,
        partial: bool,
    ) -> tokio::time::Instant {
        let members = self.members();
        let (loaded, mut loading) = tokio::sync::oneshot::channel::<()>();
        let takeover = async move {
            for member in &members {
                match member.take_over_at(generation, partial).await {
                    Ok(true) => tracing::info!(
                        "{}",
                        super::took_over_message(member.dataset_name(), &member.location().await)
                    ),
                    Ok(false) => {}
                    Err(error) => tracing::warn!(
                        "{} holds its writer lease but could not take the dataset over, so it keeps serving queries as a replica and retries. Cause: {error}",
                        subject(member.dataset_name())
                    ),
                }
            }
            drop(loaded);
        };
        let renewals = async {
            loop {
                tokio::select! {
                    biased;
                    _ = &mut loading => return,
                    () = tokio::time::sleep_until(self.renewal_due(held)) => {}
                }
                if self.units.upgrade().is_none_or(|units| units.closing()) || self.declined() {
                    return;
                }
                match self.renew(held).await {
                    Renewal::Holder {
                        generation: renewed,
                        ..
                    } if renewed == generation => {}
                    Renewal::Failed => {}
                    _ => {
                        held.renew_at = Some(tokio::time::Instant::now());
                        return;
                    }
                }
            }
        };
        tokio::join!(takeover, renewals);
        if held.generation == generation
            && !held.lapsed()
            && !self.declined()
            && self.complete(generation)
        {
            self.open_writes(held.valid_until_boot_ns);
        }
        if self.lapses_soon(held) {
            held.renew_at = Some(tokio::time::Instant::now());
        }
        self.renewal_due(held)
    }

    /// Answer new requests at most once per lease duration. A request present
    /// at the first check may predate this generation. A live requester asks again.
    async fn answer_handoff_request(&self, generation: u64) {
        let request = match self.store.get(&self.request).await {
            Ok(request) => request,
            Err(object_store::Error::NotFound { .. }) => {
                *self.last_checked_generation.lock() = Some(generation);
                return;
            }
            Err(error) => {
                tracing::debug!("Failed to read handoff request {}: {error}", self.request);
                return;
            }
        };
        let version = UpdateVersion {
            e_tag: request.meta.e_tag.clone(),
            version: request.meta.version.clone(),
        };
        if self.last_checked_generation.lock().replace(generation) != Some(generation) {
            *self.handled_request.lock() = Some(version);
            return;
        }
        if self.handled_request.lock().as_ref() == Some(&version) {
            return;
        }
        if self
            .last_handoff
            .lock()
            .is_some_and(|at| at.elapsed() < self.lease.duration())
        {
            return;
        }
        let Ok(bytes) = request.bytes().await else {
            return;
        };
        *self.handled_request.lock() = Some(version);
        let Ok(HandoffRequest {
            requester, holder, ..
        }) = serde_json::from_slice(&bytes)
        else {
            return;
        };
        if requester == self.identity() || holder != self.identity() {
            return;
        }
        self.hand_over(Handoff::Transfer(Some(&requester))).await;
    }

    /// Stop every member's data writes, commit what each accepted, follow the
    /// committed state as a replica, and release the lease to the recipient
    /// or to whichever instance renews first. Returns the names of the datasets
    /// whose writing was released.
    pub(super) async fn hand_over(&self, handoff: Handoff<'_>) -> Vec<String> {
        let mut held = self.held.lock().await;
        self.hand_over_held(&mut held, handoff).await
    }

    /// The instance that holds the lease as last read, unless that is this one.
    pub(super) fn holder_elsewhere(&self) -> Option<Arc<str>> {
        self.other_holder()
    }

    /// Request `id` asks the holder to hand over the lease at a commit boundary
    /// on renewal ([`Self::keep`]). The id is recorded before the write, and
    /// kept until a withdrawal finds the request gone or deletes it
    /// ([`Self::withdraw_requests`]), so a request whose write failed, was
    /// cancelled, or has an unknown outcome is still withdrawn.
    ///
    /// The request names the holder as last read, and only that holder answers
    /// it. When the lease names no other instance, nothing is asked: a vacant
    /// lease is taken at this instance's next renewal.
    pub(super) async fn request_handoff(&self, id: &str) {
        let Some(holder) = self.other_holder() else {
            return;
        };
        let request = HandoffRequest {
            requester: self.identity().to_string(),
            holder: holder.to_string(),
            request_id: id.to_string(),
        };
        self.own_requests.lock().insert(id.to_string());
        match serde_json::to_vec(&request) {
            Ok(body) => {
                if let Err(error) = self.store.put(&self.request, PutPayload::from(body)).await {
                    tracing::debug!(
                        "Failed to ask for the writer lease at {}: {error}",
                        self.path
                    );
                }
            }
            Err(error) => tracing::debug!("Failed to serialize a handoff request: {error}"),
        }
    }

    /// Withdraw whichever of the requests `ids` is stored, and leave any other
    /// request, another instance's or a later one of this instance's: a request
    /// left behind can still move the lease on the holder's next renewal.
    /// The ids stay recorded until the read finds none of them
    /// stored or the delete lands, so a graceful shutdown retries a withdrawal
    /// that failed ([`Units::release_all`]).
    ///
    /// The read and the delete are two requests, so another request written
    /// between them is deleted too, and its requester asks again a lease
    /// duration later. A request of `ids` whose write lands after the read is
    /// left. The holder can then hand the lease to this instance once, and if
    /// this instance does not take it, the lease lapses a lease duration
    /// later, as when an instance stops without withdrawing its request.
    pub(super) async fn withdraw_requests(&self, ids: &[String]) {
        if ids.is_empty() {
            return;
        }
        let stored = match self.store.get(&self.request).await {
            Ok(found) => match found.bytes().await {
                Ok(bytes) => serde_json::from_slice::<HandoffRequest>(&bytes).ok(),
                Err(error) => {
                    tracing::debug!("Failed to read handoff request {}: {error}", self.request);
                    return;
                }
            },
            Err(object_store::Error::NotFound { .. }) => None,
            Err(error) => {
                tracing::debug!("Failed to read handoff request {}: {error}", self.request);
                return;
            }
        };
        let ours = stored.is_some_and(|request| {
            request.requester == self.identity() && ids.contains(&request.request_id)
        });
        if ours && let Err(error) = self.store.delete(&self.request).await {
            tracing::debug!(
                "Failed to withdraw handoff request {}: {error}",
                self.request
            );
            return;
        }
        let mut own = self.own_requests.lock();
        for id in ids {
            own.remove(id);
        }
    }

    /// Withdraw every request this instance may still have stored: at a
    /// graceful shutdown, so no holder hands the lease to a stopped instance.
    async fn withdraw_own_requests(&self) {
        let ids: Vec<String> = self.own_requests.lock().iter().cloned().collect();
        self.withdraw_requests(&ids).await;
    }

    /// Whether a member's copy was refused this instance
    /// ([`Domain::decline_lease`]): it then writes no member of the unit.
    pub(super) fn declined(&self) -> bool {
        self.members().iter().any(|member| member.declined())
    }

    /// Stop writing the unit, because a member declined its lease, and hand
    /// the lease back if this process holds it. A renewal in flight hands back
    /// what it acquires itself ([`Self::keep`]), so this waits for none.
    pub(super) async fn decline(self: &Arc<Self>) {
        self.close_writes();
        // No renewal reads the lease while the unit is declined, so nothing
        // else would stop the members naming this instance as their writer.
        for member in self.members() {
            member.forget_own_writer();
        }
        if self.shared {
            tracing::warn!(
                "{} is not written by this instance while one of its datasets is refused its copy, so none of its datasets ingests here; the instance whose Spicepod matches every copy writes them",
                self.subject()
            );
        }
        // A handoff this instance asked for would hand it a lease it no longer
        // takes, and every other instance would wait for that lease to lapse.
        let requested = self.units.upgrade().and_then(|units| {
            let mut requested = units.requested.lock();
            (requested.as_ref() == Some(&self.request))
                .then(|| requested.take())
                .flatten()
        });
        if let Some(request) = requested
            && let Err(error) = self.store.delete(&request).await
        {
            tracing::debug!("Failed to withdraw handoff request {request}: {error}");
        }
        if let Ok(mut held) = self.held.try_lock() {
            self.decline_held(&mut held).await;
            return;
        }
        // Whatever holds the lease state now may have opened writes before
        // the decline was set: close them, and hand back, once it is done.
        let unit = Arc::clone(self);
        tokio::spawn(async move {
            let mut held = unit.held.lock().await;
            if unit.declined() {
                unit.decline_held(&mut held).await;
            }
        });
    }

    /// Hand back the unit's lease, every member's own lease, and every member
    /// this process writes, whatever generation the lease state is at: a
    /// renewal that wrote members' own leases may have lost the unit lease.
    async fn decline_held(&self, held: &mut Held) {
        self.hand_over_held(held, Handoff::Transfer(None)).await;
        for member in self.members() {
            member.hand_over(Handoff::Transfer(None)).await;
        }
        self.release_member_leases(None).await;
    }

    /// [`Self::hand_over`], with the lease state already locked.
    async fn hand_over_held(&self, held: &mut Held, handoff: Handoff<'_>) -> Vec<String> {
        if held.generation == 0 {
            return Vec::new();
        }
        let to = handoff.recipient();
        self.close_writes();
        let mut datasets = Vec::new();
        for member in self.members() {
            if member.hand_over(handoff).await && !member.dataset_name().is_empty() {
                datasets.push(member.dataset_name().to_owned());
            }
        }
        held.generation = 0;
        held.valid_until_boot_ns = None;
        *self.deadline.lock() = None;
        *self.last_handoff.lock() = Some(Instant::now());
        self.release_member_leases(to).await;
        let released = match self
            .lease
            .release_to(self.store.as_ref(), &self.path, to)
            .await
        {
            Ok(released) => {
                *self.holder.lock() = to.map(str::to_string);
                released
            }
            Err(error) => {
                // A conflict means the lease changed, so waiting for this lease to expire is unnecessary.
                if matches!(handoff, Handoff::Shutdown)
                    && !datasets.is_empty()
                    && !matches!(
                        error,
                        LeaseError::Generation(ConditionalWriteError::Conflict { .. })
                    )
                {
                    tracing::warn!(
                        "{}",
                        shutdown_release_failed_message(&datasets, &error.to_string())
                    );
                } else {
                    tracing::debug!("Failed to hand back writer lease {}: {error}", self.path);
                }
                false
            }
        };
        if to.is_some()
            && let Err(error) = self.store.delete(&self.request).await
        {
            tracing::debug!("Failed to remove handoff request {}: {error}", self.request);
        }
        if released { datasets } else { Vec::new() }
    }
}

/// Close a twelfth of the lease early to cover a clock rate difference of up to
/// a twelfth between this instance and a standby over one lease. This is the
/// rule in `standby-reads-boot-clock`; `-suspend-monotonic` and `-no-rate-margin`
/// model runs demonstrate why both suspend-inclusive time and the margin matter.
fn holder_deadline_boot_ns(started_boot_ns: u64, duration: std::time::Duration) -> u64 {
    let duration_ns = duration.as_nanos();
    let held_ns = u64::try_from(duration_ns - duration_ns / 12).unwrap_or(u64::MAX);
    started_boot_ns.saturating_add(held_ns).min(u64::MAX - 1)
}

/// Remember where the instance `holder` holding a lease is reached, for
/// sending it what only it may commit. A lease that names no endpoint for its
/// holder forgets the one recorded: the holder restarted without one, and the
/// address it named before may reach another instance or none.
fn note_holder_endpoint(holder: Option<&str>, endpoint: Option<&str>) {
    match (holder, endpoint) {
        (Some(holder), Some(endpoint)) => {
            util::instance_id::record_instance_endpoint(holder, endpoint);
        }
        (Some(holder), None) => util::instance_id::forget_instance_endpoint(holder),
        (None, _) => {}
    }
}

#[cfg(test)]
mod tests {
    use super::HandoffRequest;

    /// A writer that restarts without an internal endpoint is not sent
    /// batches at the endpoint its earlier lease named.
    #[test]
    fn a_lease_naming_no_endpoint_forgets_its_holders_earlier_one() {
        let holder = "note-holder-endpoint-test-instance";
        super::note_holder_endpoint(Some(holder), Some("http://10.0.0.7:50052"));
        assert_eq!(
            util::instance_id::endpoint_of(holder).as_deref(),
            Some("http://10.0.0.7:50052")
        );
        super::note_holder_endpoint(Some(holder), None);
        assert_eq!(util::instance_id::endpoint_of(holder), None);
    }

    /// A failure to reach the writer lease says what this instance cannot do meanwhile, by
    /// whether it holds the lease, without calling it an invalid operation.
    #[test]
    fn writer_lease_unavailable_message_says_what_stops() {
        let cause = "Failed to read the lease at writer.json: Generic S3 error: connection refused";
        let check = "Check that `runtime.state.location` is reachable with the credentials in `runtime.state.params`. See: https://spiceai.org/docs/reference/spicepod/runtime#runtimestate";
        assert_eq!(
            super::writer_lease_unavailable_message("Dataset 'orders' (cayenne)", true, &cause),
            format!(
                "Dataset 'orders' (cayenne) could not renew its writer lease in the state location, so this instance stops writing once the lease lapses, and another instance may take over. {check} Cause: {cause}"
            )
        );
        assert_eq!(
            super::writer_lease_unavailable_message("Dataset 'orders' (cayenne)", false, &cause),
            format!(
                "Dataset 'orders' (cayenne) could not read its writer lease in the state location, so this instance cannot take over writing if the instance that writes stops. {check} Cause: {cause}"
            )
        );
        assert_eq!(
            super::writer_lease_unavailable_on_open_message("Dataset 'orders' (cayenne)", &cause),
            format!(
                "Dataset 'orders' (cayenne) could not read or write its writer lease in the state location, so it cannot load. {check} Cause: {cause}"
            )
        );
    }

    #[test]
    fn lease_holder_deadline_includes_rate_margin() {
        assert_eq!(
            super::holder_deadline_boot_ns(123, std::time::Duration::from_secs(30)),
            123 + 27_500_000_000,
        );
        assert_eq!(
            super::holder_deadline_boot_ns(u64::MAX - 2, std::time::Duration::from_secs(30)),
            u64::MAX - 1,
        );
    }

    /// Instances running different builds name one consumer's lease the same
    /// object, so its name is pinned.
    #[test]
    fn a_consumer_lease_name_is_the_same_in_every_build() {
        assert_eq!(
            super::consumer_file("postgres slot orders_slot"),
            "consumer-postgres-slot-orders-slot-9fdd25a64dea6427"
        );
    }

    /// A recorded prefix names the same object it was recorded from, even when
    /// a part of it holds a character the path encodes.
    #[test]
    fn a_recorded_prefix_names_the_log_it_was_recorded_from() {
        let prefix = object_store::path::Path::from("cayenne/v1")
            .join("datasets")
            .join("orders%2025-0193");
        assert_eq!(super::stored_prefix(prefix.as_ref()), prefix);
        assert_ne!(object_store::path::Path::from(prefix.as_ref()), prefix);
    }

    /// A store whose version is a hash of the content would give a repeated
    /// request the version of the one the holder already answered, and the
    /// holder would never answer it.
    #[test]
    fn each_handoff_request_is_new_content() {
        let first = serde_json::to_vec(&HandoffRequest::new("b", "a")).expect("serialize");
        let second = serde_json::to_vec(&HandoffRequest::new("b", "a")).expect("serialize");
        assert_ne!(first, second);
        let read: HandoffRequest = serde_json::from_slice(&first).expect("parse");
        assert_eq!(read.requester, "b");
    }

    mod instances {
        use super::super::super::{Access, Domain, LeaseSettings, NativeCatalogConfig, WriteUnits};
        use super::super::{Handoff, HandoffRequest, Units, request_path};
        use super::{Captured, capture_logs};
        use object_store::{ObjectStore, ObjectStoreExt, PutPayload, memory::InMemory, path::Path};
        use std::sync::Arc;

        const LEASE: std::time::Duration = std::time::Duration::from_secs(60);

        fn config(identity: &'static str) -> NativeCatalogConfig {
            NativeCatalogConfig {
                access: Access::Leased(LeaseSettings {
                    duration: LEASE,
                    identity: Some(identity),
                    process: None,
                }),
                ..NativeCatalogConfig::default()
            }
        }

        fn units(
            store: &Arc<dyn ObjectStore>,
            identity: &'static str,
            groups: WriteUnits,
        ) -> Arc<Units> {
            Units::new(
                Arc::clone(store),
                Path::from("leases"),
                LeaseSettings {
                    duration: LEASE,
                    identity: Some(identity),
                    process: None,
                },
                groups,
                Arc::from("s3://bucket/state"),
            )
        }

        /// Dataset `dataset`'s log at its own prefix, opened (created when
        /// `create`) by the instance `units` belongs to, and joined to its unit.
        async fn open(
            store: &Arc<dyn ObjectStore>,
            units: &Arc<Units>,
            identity: &'static str,
            dataset: &str,
            create: bool,
        ) -> Arc<Domain> {
            let prefix = Path::from(dataset);
            let store = Arc::clone(store);
            let opened = if create {
                Domain::create_with_config(
                    store,
                    prefix,
                    config(identity),
                    true,
                    None,
                    dataset,
                    Some(units),
                )
                .await
            } else {
                Domain::open_with_config(
                    store,
                    prefix,
                    config(identity),
                    true,
                    None,
                    dataset,
                    Some(units),
                )
                .await
            };
            let domain = Arc::new(opened.expect("open the dataset log"));
            domain.join_unit().await;
            domain
        }

        async fn head(store: &Arc<dyn ObjectStore>, dataset: &str) -> Option<u64> {
            object_store_occ::headlog::head_generation(store.as_ref(), &Path::from(dataset))
                .await
                .expect("read the head")
        }

        async fn keep(domain: &Domain) {
            domain
                .unit
                .as_ref()
                .expect("a leased log has a unit")
                .keep()
                .await;
        }

        /// A unit one of whose members never opens keeps its writes closed,
        /// but does not take its open member over again on every renewal.
        #[tokio::test]
        async fn a_unit_missing_a_member_keeps_its_generation_and_its_writes_closed() {
            let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
            let units = units(
                &store,
                "w",
                WriteUnits::default().with_consumer("s", &["a", "b"]),
            );
            let a = open(&store, &units, "w", "a", true).await;
            let opened_at = a.writer_generation().await;
            assert_eq!(opened_at, Some(1));
            for tick in 1..=5 {
                keep(&a).await;
                assert_eq!(
                    (
                        a.data_writes.allows(),
                        a.writer_generation().await,
                        head(&store, "a").await
                    ),
                    (false, Some(1), Some(1)),
                    "renewal {tick}"
                );
            }
        }

        /// A unit one of whose members never opens still hands itself to an
        /// instance that asks for it.
        #[tokio::test]
        async fn a_unit_missing_a_member_answers_a_handoff_request() {
            let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
            let groups = WriteUnits::default().with_consumer("s", &["a", "b"]);
            let holder_units = units(&store, "w", groups.clone());
            let asker_units = units(&store, "r", groups);
            let held = open(&store, &holder_units, "w", "a", true).await;
            let asker = open(&store, &asker_units, "r", "a", false).await;
            assert_eq!(asker.writer_generation().await, None);
            keep(&held).await;
            let unit = held.unit.as_ref().expect("a leased log has a unit");
            store
                .put(
                    &request_path(&unit.path),
                    PutPayload::from(
                        serde_json::to_vec(&HandoffRequest::new("r", "w")).expect("serialize"),
                    ),
                )
                .await
                .expect("write the handoff request");
            keep(&held).await;
            keep(&asker).await;
            assert_eq!(
                (
                    held.writer_generation().await,
                    asker.writer_generation().await
                ),
                (None, Some(2)),
                "the unit was not handed to the instance that asked for it"
            );
            let _ = (holder_units, asker_units);
        }

        /// The object's version, or `None` when it does not exist.
        async fn version(store: &Arc<dyn ObjectStore>, path: &Path) -> Option<String> {
            match store.head(path).await {
                Ok(meta) => Some(meta.e_tag.expect("the store tags each version")),
                Err(object_store::Error::NotFound { .. }) => None,
                Err(error) => panic!("read {path}: {error}"),
            }
        }

        /// A log a create left unnamed, after losing the race to register its
        /// dataset, is forgotten by its shared unit: its own lease is handed
        /// back once and never renewed again, so its folder ages and a later
        /// open reclaims it, while the unit's members are still renewed.
        #[tokio::test]
        async fn a_forgotten_member_is_no_longer_renewed() {
            let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
            let units = units(
                &store,
                "w",
                WriteUnits::default().with_consumer("s", &["a", "b"]),
            );
            let a = open(&store, &units, "w", "a", true).await;
            let _b = open(&store, &units, "w", "b", true).await;
            let orphan = Arc::new(
                Domain::create_with_config(
                    Arc::clone(&store),
                    Path::from("b-unnamed"),
                    config("w"),
                    true,
                    None,
                    "b",
                    Some(&units),
                )
                .await
                .expect("create the unnamed log"),
            );
            orphan.join_unit().await;
            keep(&a).await;
            let unnamed = Path::from("b-unnamed").join("leases").join("writer.json");
            let member = Path::from("b").join("leases").join("writer.json");
            let held = version(&store, &unnamed).await;
            assert!(held.is_some(), "the unit holds the unnamed log's own lease");

            let unit = a.unit.as_ref().expect("a leased log has a unit");
            unit.forget_member(&orphan, &Path::from("b-unnamed")).await;
            drop(orphan);
            let released = version(&store, &unnamed).await;
            assert_ne!(released, held, "the unnamed log's lease is handed back");
            let renewed = version(&store, &member).await;
            for _ in 0..3 {
                keep(&a).await;
            }
            assert_eq!(
                version(&store, &unnamed).await,
                released,
                "no renewal writes the unnamed log's lease"
            );
            assert_ne!(
                version(&store, &member).await,
                renewed,
                "the unit still renews its members' leases"
            );
        }

        /// A log a create left unnamed whose dataset has a unit of its own:
        /// forgetting it hands that unit's lease back, and the unit no longer
        /// counts it as a member.
        #[tokio::test]
        async fn a_forgotten_log_of_its_own_unit_hands_its_lease_back() {
            let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
            let units = units(&store, "w", WriteUnits::default());
            let orphan = Arc::new(
                Domain::create_with_config(
                    Arc::clone(&store),
                    Path::from("c-unnamed"),
                    config("w"),
                    true,
                    None,
                    "c",
                    Some(&units),
                )
                .await
                .expect("create the unnamed log"),
            );
            orphan.join_unit().await;
            let lease = Path::from("c-unnamed").join("leases").join("writer.json");
            let record = |bytes: &[u8]| {
                object_store_occ::lease::LeaseRecord::parse(bytes).expect("a lease record")
            };
            let held = record(
                &store
                    .get(&lease)
                    .await
                    .expect("the lease is stored")
                    .bytes()
                    .await
                    .expect("read the lease"),
            );
            assert_eq!(held.holder_identity, "w");
            assert_ne!(held.lease_duration_ms, 0);
            let unit =
                std::sync::Arc::clone(orphan.unit.as_ref().expect("a leased log has a unit"));
            unit.forget_member(&orphan, &Path::from("c-unnamed")).await;
            let released = record(
                &store
                    .get(&lease)
                    .await
                    .expect("the lease is stored")
                    .bytes()
                    .await
                    .expect("read the lease"),
            );
            assert_eq!(released.lease_duration_ms, 0, "the lease is handed back");
            assert!(unit.members().is_empty(), "the unit counts no member");
        }

        /// Dataset `a`, opened by instance `r` as a replica of instance `w`,
        /// which took its lease and stopped without handing it back: `r`'s
        /// requests name `w`, and nothing answers them.
        async fn standby_of_a_stopped_writer(
            store: &Arc<dyn ObjectStore>,
            r_units: &Arc<Units>,
        ) -> Arc<Domain> {
            let w_units = units(store, "w", WriteUnits::default());
            let w = open(store, &w_units, "w", "a", true).await;
            let a = open(store, r_units, "r", "a", false).await;
            let unit = a.unit.as_ref().expect("a leased log has a unit");
            assert_eq!(
                unit.holder_elsewhere().as_deref(),
                Some("w"),
                "r reads w holding the lease"
            );
            drop((w, w_units));
            a
        }

        /// The stored request of `unit`, or `None` when there is none.
        async fn stored_request(
            store: &Arc<dyn ObjectStore>,
            unit: &super::super::UnitLease,
        ) -> Option<HandoffRequest> {
            match store.get(&unit.request).await {
                Ok(found) => Some(
                    serde_json::from_slice(&found.bytes().await.expect("read the request"))
                        .expect("parse the request"),
                ),
                Err(object_store::Error::NotFound { .. }) => None,
                Err(error) => panic!("read the request: {error}"),
            }
        }

        /// Withdrawing a request removes only that request: a later request
        /// of the same instance, which a delayed withdrawal finds in its place,
        /// stays.
        #[tokio::test]
        async fn a_withdrawal_removes_only_its_own_request() {
            let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
            let units = units(&store, "r", WriteUnits::default());
            let a = standby_of_a_stopped_writer(&store, &units).await;
            let unit = a.unit.as_ref().expect("a leased log has a unit");
            unit.request_handoff("first").await;
            unit.request_handoff("second").await;
            unit.withdraw_requests(&["first".to_string()]).await;
            assert_eq!(
                stored_request(&store, unit)
                    .await
                    .map(|request| request.request_id),
                Some("second".to_string())
            );
            unit.withdraw_requests(&["second".to_string()]).await;
            assert_eq!(
                stored_request(&store, unit)
                    .await
                    .map(|request| request.request_id),
                None
            );
        }

        /// A graceful shutdown withdraws the request the instance still waits
        /// on, so no holder hands its lease to the stopped instance.
        #[tokio::test]
        async fn a_graceful_shutdown_withdraws_a_pending_request() {
            let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
            let units = units(&store, "r", WriteUnits::default());
            let a = standby_of_a_stopped_writer(&store, &units).await;
            let unit = a.unit.as_ref().expect("a leased log has a unit");
            unit.request_handoff("pending").await;
            assert!(stored_request(&store, unit).await.is_some());
            units.release_all().await;
            assert_eq!(
                stored_request(&store, unit)
                    .await
                    .map(|request| request.request_id),
                None
            );
        }

        /// A wait whose later request failed to be written still withdraws the
        /// earlier request it left stored.
        #[tokio::test]
        async fn a_wait_whose_refresh_failed_withdraws_its_earlier_request() {
            use object_store_sim::Op;
            use object_store_sim::fault::{Fault, FaultStore};
            let objects: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
            let faults = Arc::new(FaultStore::new(Arc::clone(&objects)));
            let store: Arc<dyn ObjectStore> = Arc::clone(&faults) as Arc<dyn ObjectStore>;
            let units = units(&store, "r", WriteUnits::default());
            let a = standby_of_a_stopped_writer(&store, &units).await;
            let unit = Arc::clone(a.unit.as_ref().expect("a leased log has a unit"));
            let mut requested = super::super::HandoffRequested::new(Arc::clone(&unit));
            requested.request().await;
            let first = stored_request(&objects, &unit)
                .await
                .expect("the first request is stored")
                .request_id;
            let request = unit.request.clone();
            faults.arm(Op::Put, move |path| path == &request, Fault::Fail);
            requested.request().await;
            faults.clear_rules();
            assert_eq!(
                stored_request(&objects, &unit)
                    .await
                    .map(|request| request.request_id),
                Some(first),
                "the failed request left the first one stored"
            );
            drop(requested);
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
            while stored_request(&objects, &unit).await.is_some() {
                assert!(
                    std::time::Instant::now() < deadline,
                    "the first request is withdrawn"
                );
                tokio::time::sleep(std::time::Duration::from_millis(20)).await;
            }
        }

        /// A withdrawal that could not read the request is retried by a
        /// graceful shutdown.
        #[tokio::test]
        async fn a_graceful_shutdown_retries_a_withdrawal_that_failed() {
            use object_store_sim::Op;
            use object_store_sim::fault::{Fault, FaultStore};
            let objects: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
            let faults = Arc::new(FaultStore::new(Arc::clone(&objects)));
            let store: Arc<dyn ObjectStore> = Arc::clone(&faults) as Arc<dyn ObjectStore>;
            let units = units(&store, "r", WriteUnits::default());
            let a = standby_of_a_stopped_writer(&store, &units).await;
            let unit = a.unit.as_ref().expect("a leased log has a unit");
            unit.request_handoff("pending").await;
            let request = unit.request.clone();
            faults.arm(Op::Get, move |path| path == &request, Fault::Fail);
            unit.withdraw_requests(&["pending".to_string()]).await;
            faults.clear_rules();
            assert!(
                stored_request(&objects, unit).await.is_some(),
                "the failed withdrawal left the request"
            );
            units.release_all().await;
            assert_eq!(
                stored_request(&objects, unit)
                    .await
                    .map(|request| request.request_id),
                None
            );
        }

        /// A wait cancelled while its request's write is in flight, after the
        /// request reached storage, still withdraws it.
        #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
        async fn a_wait_cancelled_mid_request_withdraws_it() {
            use object_store_sim::Op;
            use object_store_sim::fault::{Fault, FaultStore};
            let objects: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
            let faults = Arc::new(FaultStore::new(Arc::clone(&objects)));
            let store: Arc<dyn ObjectStore> = Arc::clone(&faults) as Arc<dyn ObjectStore>;
            let units = units(&store, "r", WriteUnits::default());
            let a = standby_of_a_stopped_writer(&store, &units).await;
            let unit = Arc::clone(a.unit.as_ref().expect("a leased log has a unit"));
            let request = unit.request.clone();
            faults.arm(Op::Put, move |path| path == &request, Fault::Hold);
            let wait = tokio::spawn({
                let unit = Arc::clone(&unit);
                async move {
                    let mut requested = super::super::HandoffRequested::new(unit);
                    requested.request().await;
                    std::future::pending::<()>().await;
                }
            });
            let held = tokio::time::timeout(LEASE, faults.wait_held(None))
                .await
                .expect("the request is written");
            faults.clear_rules();
            faults
                .deliver(held)
                .await
                .expect("the request reaches storage");
            assert!(stored_request(&objects, &unit).await.is_some());
            wait.abort();
            let _ = wait.await;
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
            while stored_request(&objects, &unit).await.is_some() {
                assert!(
                    std::time::Instant::now() < deadline,
                    "the cancelled wait's request is withdrawn"
                );
                tokio::time::sleep(std::time::Duration::from_millis(20)).await;
            }
        }

        /// An instance that asks for a unit from a holder it read before
        /// another instance took the unit over leaves the unit with its new
        /// holder: moving it again would not narrow the gap.
        #[tokio::test]
        async fn a_request_made_before_a_unit_moved_leaves_it_with_its_new_holder() {
            let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
            let a_units = units(&store, "a", WriteUnits::default());
            let b_units = units(&store, "b", WriteUnits::default());
            let c_units = units(&store, "c", WriteUnits::default());
            let a_x = open(&store, &a_units, "a", "x", true).await;
            let a_y = open(&store, &a_units, "a", "y", true).await;
            let b_x = open(&store, &b_units, "b", "x", false).await;
            let b_y = open(&store, &b_units, "b", "y", false).await;
            let c_x = open(&store, &c_units, "c", "x", false).await;
            let c_y = open(&store, &c_units, "c", "y", false).await;
            for standby in [&b_x, &b_y, &c_x, &c_y] {
                keep(standby).await;
            }
            keep(&a_x).await;
            b_units.balance().await;
            keep(&a_x).await;
            keep(&b_x).await;
            assert!(
                b_x.writer_generation().await.is_some(),
                "b, which wrote no unit, did not take x over from a"
            );
            keep(&b_x).await;
            // c last read a writing both units, so it asks a for x too.
            c_units.balance().await;
            assert_eq!(
                request(&store, "x").await,
                Some(("c".to_string(), "a".to_string()))
            );
            keep(&b_x).await;
            keep(&c_x).await;
            assert_eq!(
                (
                    b_x.writer_generation().await.is_some(),
                    c_x.writer_generation().await
                ),
                (true, None),
                "x moved again, from b to c"
            );
            let _ = (a_y, a_units, b_units, c_units);
        }

        /// The requester and the holder named by the handoff request waiting
        /// beside dataset `dataset`'s lease, if one is.
        async fn request(store: &Arc<dyn ObjectStore>, dataset: &str) -> Option<(String, String)> {
            let path = request_path(&Path::from(dataset).join("leases").join("writer.json"));
            let bytes = match store.get(&path).await {
                Ok(found) => found.bytes().await.expect("read the handoff request"),
                Err(object_store::Error::NotFound { .. }) => return None,
                Err(error) => panic!("read the handoff request: {error}"),
            };
            let request: HandoffRequest =
                serde_json::from_slice(&bytes).expect("parse the handoff request");
            Some((request.requester, request.holder))
        }

        #[tokio::test]
        async fn a_restarted_holder_ignores_a_request_left_from_before() {
            let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
            let a = units_of_process(&store, "a", "stale-request-first");
            let c = units(&store, "c", WriteUnits::default());
            let a_x = open(&store, &a, "a", "x", true).await;
            let a_y = open(&store, &a, "a", "y", true).await;
            let c_x = open(&store, &c, "c", "x", false).await;
            let c_y = open(&store, &c, "c", "y", false).await;
            assert_eq!(a_x.writer_generation().await, Some(1));
            c.balance().await;
            let pending = Some(("c".to_string(), "a".to_string()));
            assert_eq!(request(&store, "x").await, pending);
            drop((c_x, c_y, c, a_x, a_y, a));

            let restarted = units_of_process(&store, "a", "stale-request-restarted");
            let x = open(&store, &restarted, "a", "x", false).await;
            assert_eq!(x.writer_generation().await, Some(2));
            keep(&x).await;
            keep(&x).await;
            assert_eq!(x.writer_generation().await, Some(2), "a handed x to dead c");
            assert_eq!(request(&store, "x").await, pending);

            let b = units(&store, "b", WriteUnits::default());
            let b_x = open(&store, &b, "b", "x", false).await;
            let unit = b_x.unit.as_ref().expect("a leased log has a unit");
            unit.request_handoff("fresh").await;
            keep(&x).await;
            keep(&b_x).await;
            assert_eq!(
                (x.writer_generation().await, b_x.writer_generation().await),
                (None, Some(3))
            );
        }

        #[tokio::test]
        async fn a_failed_get_does_not_count_as_the_first_look_for_a_handoff_request() {
            use object_store_sim::Op;
            use object_store_sim::fault::{Fault, FaultStore};
            let objects: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
            let faults = Arc::new(FaultStore::new(Arc::clone(&objects)));
            let store: Arc<dyn ObjectStore> = Arc::clone(&faults) as Arc<dyn ObjectStore>;
            let a = units(&store, "a", WriteUnits::default());
            let b = units(&store, "b", WriteUnits::default());
            // Reopen x at a new generation while keeping the same unit.
            let first = open(&store, &a, "a", "x", true).await;
            keep(&first).await;
            let lease = Arc::clone(first.unit.as_ref().expect("a leased log has a unit"));
            drop(first);
            let held = open(&store, &a, "a", "x", false).await;
            assert!(Arc::ptr_eq(&lease, held.unit.as_ref().expect("same unit")));
            let reader = open(&store, &b, "b", "x", false).await;
            let unit = reader.unit.as_ref().expect("a leased log has a unit");
            let mut requested = super::super::HandoffRequested::new(Arc::clone(unit));
            faults.arm(Op::Get, move |path| path == &lease.request, Fault::Fail);
            keep(&held).await;
            faults.clear_rules();
            requested.request().await;
            keep(&held).await;
            keep(&held).await;
            assert_eq!(held.writer_generation().await, Some(2));
            assert_eq!(request(&objects, "x").await, Some(("b".into(), "a".into())));

            requested.request().await;
            keep(&held).await;
            keep(&reader).await;
            assert_eq!(
                (
                    held.writer_generation().await,
                    reader.writer_generation().await
                ),
                (None, Some(3))
            );
        }

        /// An instance that asks for another unit withdraws the request it
        /// made before so it asks for only one unit at a time.
        #[tokio::test]
        async fn a_request_for_another_unit_withdraws_the_one_before() {
            let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
            let a_units = units(&store, "a", WriteUnits::default());
            let b_units = units(&store, "b", WriteUnits::default());
            let c_units = units(&store, "c", WriteUnits::default());
            let mut held = Vec::new();
            for dataset in ["x", "y", "z"] {
                held.push(open(&store, &a_units, "a", dataset, true).await);
            }
            let mut standbys = Vec::new();
            for (units, identity) in [(&b_units, "b"), (&c_units, "c")] {
                for dataset in ["x", "y", "z"] {
                    standbys.push(open(&store, units, identity, dataset, false).await);
                }
            }
            for standby in &standbys {
                keep(standby).await;
            }
            let (b_x, c_x) = (&standbys[0], &standbys[3]);
            keep(&held[0]).await;
            b_units.balance().await;
            keep(&held[0]).await;
            keep(b_x).await;
            keep(b_x).await;
            c_units.balance().await;
            keep(b_x).await;
            assert_eq!(
                (
                    b_x.writer_generation().await.is_some(),
                    request(&store, "x").await
                ),
                (true, Some(("c".to_string(), "a".to_string()))),
                "b, which took x over from a, answered c's request addressed to a"
            );
            // c now reads b writing x, and asks a for y instead.
            keep(c_x).await;
            c_units.balance().await;
            assert_eq!(
                (request(&store, "x").await, request(&store, "y").await),
                (None, Some(("c".to_string(), "a".to_string()))),
                "c's request for x still waits beside x's lease"
            );
            let _ = (held, a_units, b_units, c_units);
        }

        /// Datasets declared on a consumer after the instance opened (a
        /// catalog's tables) share one unit: none is written until all are,
        /// and they move to another instance together, never one alone.
        #[tokio::test]
        async fn declared_datasets_share_one_unit_and_move_together() {
            let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
            let holder_units = units(&store, "w", WriteUnits::default());
            let asker_units = units(&store, "r", WriteUnits::default());
            let tables = ["cat_a".to_string(), "cat_b".to_string()];
            holder_units.declare_consumer("s", &tables);
            asker_units.declare_consumer("s", &tables);
            let held_a = open(&store, &holder_units, "w", "cat_a", true).await;
            let unit = held_a.unit.as_ref().expect("a leased log has a unit");
            assert_eq!(
                (unit.expected.lock().clone(), held_a.data_writes.allows()),
                (std::collections::BTreeSet::from(tables.clone()), false),
                "a declared dataset that has not opened keeps the others' writes closed"
            );
            let held_b = open(&store, &holder_units, "w", "cat_b", true).await;
            assert!(
                Arc::ptr_eq(unit, held_b.unit.as_ref().expect("a leased log has a unit")),
                "the declared datasets are written under one lease"
            );
            keep(&held_a).await;
            assert_eq!(
                (held_a.data_writes.allows(), held_b.data_writes.allows()),
                (true, true),
                "once every declared dataset is open, all are written"
            );
            let asker_a = open(&store, &asker_units, "r", "cat_a", false).await;
            let asker_b = open(&store, &asker_units, "r", "cat_b", false).await;
            store
                .put(
                    &request_path(&unit.path),
                    PutPayload::from(
                        serde_json::to_vec(&HandoffRequest::new("r", "w")).expect("serialize"),
                    ),
                )
                .await
                .expect("write the handoff request");
            keep(&held_a).await;
            keep(&asker_a).await;
            assert_eq!(
                (
                    held_a.writer_generation().await,
                    held_b.writer_generation().await,
                    asker_a.writer_generation().await,
                    asker_b.writer_generation().await,
                ),
                (None, None, Some(2), Some(2)),
                "the datasets did not move to the instance that asked, together"
            );
            let _ = (holder_units, asker_units);
        }

        /// An instance that opens a group's logs before anything declares the
        /// group, as a restart opens a location's persisted logs before a
        /// catalog discovers its tables, finds the group recorded beside each
        /// log and writes them together.
        #[tokio::test]
        async fn a_recorded_group_is_found_before_it_is_declared() {
            let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
            let tables = ["cat_a".to_string(), "cat_b".to_string()];
            let first = units(&store, "w", WriteUnits::default());
            first.set_consumer_members("s", &tables);
            let a = open(&store, &first, "w", "cat_a", true).await;
            let b = open(&store, &first, "w", "cat_b", true).await;
            keep(&a).await;
            first.release_all().await;
            drop((a, b, first));

            let restarted = units(&store, "r", WriteUnits::default());
            for table in &tables {
                restarted
                    .adopt_recorded_consumer(table, &Path::from(table.as_str()))
                    .await
                    .expect("read the record");
            }
            let a = open(&store, &restarted, "r", "cat_a", false).await;
            let b = open(&store, &restarted, "r", "cat_b", false).await;
            let unit = a.unit.as_ref().expect("a leased log has a unit");
            assert!(
                Arc::ptr_eq(unit, b.unit.as_ref().expect("a leased log has a unit")),
                "the recorded group is written under one lease"
            );
            assert_eq!(
                (unit.label.as_ref(), unit.expected.lock().clone()),
                ("s", std::collections::BTreeSet::from(tables.clone())),
            );
            // A log with no record opens on its own.
            let lone = open(&store, &restarted, "r", "lone", true).await;
            assert!(!Arc::ptr_eq(
                unit,
                lone.unit.as_ref().expect("a leased log has a unit")
            ));
        }

        /// A declared dataset that never opens stops holding the others'
        /// writes once a later declaration leaves it out.
        #[tokio::test]
        async fn a_dataset_left_out_of_a_declaration_is_no_longer_waited_for() {
            let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
            let units = units(&store, "w", WriteUnits::default());
            units.set_consumer_members("s", &["cat_a".to_string(), "cat_gone".to_string()]);
            let a = open(&store, &units, "w", "cat_a", true).await;
            keep(&a).await;
            assert!(
                !a.data_writes.allows(),
                "a declared dataset that has not opened keeps the others' writes closed"
            );
            units.set_consumer_members("s", &["cat_a".to_string()]);
            keep(&a).await;
            assert!(
                a.data_writes.allows(),
                "the dataset left out no longer holds the others' writes"
            );
        }

        /// A declaration that leaves out a dataset the Spicepod groups with
        /// the consumer keeps waiting for it: only declared datasets are
        /// released.
        #[tokio::test]
        async fn a_declaration_keeps_a_configured_slot_mate() {
            let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
            let units = units(
                &store,
                "w",
                WriteUnits::default().with_consumer("s", &["configured"]),
            );
            units.set_consumer_members("s", &["cat_a".to_string()]);
            let a = open(&store, &units, "w", "cat_a", true).await;
            keep(&a).await;
            assert_eq!(
                (
                    a.unit
                        .as_ref()
                        .expect("a leased log has a unit")
                        .expected
                        .lock()
                        .clone(),
                    a.data_writes.allows()
                ),
                (
                    std::collections::BTreeSet::from([
                        "cat_a".to_string(),
                        "configured".to_string()
                    ]),
                    false
                ),
                "the configured slot mate is still waited for"
            );
        }

        /// A slot mate the runtime refuses is not waited for: the unit opens
        /// the writes of the members that did open at its next renewal,
        /// without a new generation. The refused dataset stays grouped, so
        /// when it opens after all it joins the same unit and is waited for
        /// again (regression test for #17191).
        #[tokio::test]
        async fn a_refused_slot_mate_does_not_hold_back_the_others() {
            let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
            let units = units(
                &store,
                "w",
                WriteUnits::default().with_consumer("s", &["ctl", "refused"]),
            );
            let ctl = open(&store, &units, "w", "ctl", true).await;
            keep(&ctl).await;
            let unit = ctl.unit.as_ref().expect("a leased log has a unit");
            assert_eq!(
                (unit.expected.lock().clone(), ctl.data_writes.allows()),
                (
                    std::collections::BTreeSet::from(["ctl".to_string(), "refused".to_string()]),
                    false
                ),
                "before the refusal the unit waits for its slot mate"
            );
            let generation = ctl.writer_generation().await;

            units.refuse("refused");
            keep(&ctl).await;
            let after = ctl.writer_generation().await;
            assert_eq!(
                (
                    unit.expected.lock().clone(),
                    ctl.data_writes.allows(),
                    after
                ),
                (
                    std::collections::BTreeSet::from(["ctl".to_string()]),
                    true,
                    generation
                ),
                "once refused, the slot mate is no longer waited for"
            );

            let refused = open(&store, &units, "w", "refused", true).await;
            assert!(
                Arc::ptr_eq(
                    unit,
                    refused.unit.as_ref().expect("a leased log has a unit")
                ),
                "a refused dataset that opens joins its consumer's unit"
            );
            assert_eq!(
                unit.expected.lock().clone(),
                std::collections::BTreeSet::from(["ctl".to_string(), "refused".to_string()]),
                "and is waited for again"
            );
        }

        /// Two instances that disagree on whether a dataset shares a consumer
        /// never both write it, whichever opens it first, and stop retaking
        /// it from each other.
        #[tokio::test]
        async fn instances_that_group_a_dataset_differently_never_both_write_it() {
            for grouped_first in [false, true] {
                let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
                let own = units(&store, "own", WriteUnits::default());
                let shared = units(
                    &store,
                    "shared",
                    WriteUnits::default().with_consumer("s", &["a"]),
                );
                let (first, second) = if grouped_first {
                    let s = open(&store, &shared, "shared", "a", true).await;
                    (s, open(&store, &own, "own", "a", false).await)
                } else {
                    let o = open(&store, &own, "own", "a", true).await;
                    (o, open(&store, &shared, "shared", "a", false).await)
                };
                let first_generation = first.writer_generation().await;
                assert!(first_generation.is_some(), "grouped first: {grouped_first}");
                for tick in 1..=4 {
                    keep(&first).await;
                    keep(&second).await;
                    assert_eq!(
                        (
                            first.data_writes.allows(),
                            first.writer_generation().await,
                            second.data_writes.allows(),
                            second.writer_generation().await,
                            head(&store, "a").await,
                        ),
                        (true, first_generation, false, None, first_generation),
                        "grouped first: {grouped_first}, renewal {tick}"
                    );
                }
                first
                    .set_sidecar_value("k", Some(b"v".to_vec()))
                    .await
                    .expect("the only writer commits");
                let _ = (own, shared);
            }
        }

        /// A renewal paused after its decline check cannot restore this
        /// instance's writer identity, either while renewing existing members
        /// or taking their heads over.
        #[tokio::test]
        async fn a_decline_during_unit_takeover_never_restores_its_writer_name() {
            use object_store_sim::{
                Op,
                fault::{Fault, FaultStore},
            };

            let mut observed = Vec::new();
            for take_over in [false, true] {
                let objects: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
                let requests = Arc::new(FaultStore::new(objects));
                let store: Arc<dyn ObjectStore> = Arc::clone(&requests) as Arc<dyn ObjectStore>;
                let units = units(
                    &store,
                    "w",
                    WriteUnits::default().with_consumer("s", &["a"]),
                );
                let a = open(&store, &units, "w", "a", true).await;
                let writer = a
                    .writer_identity()
                    .expect("a leased log reports its writer");
                assert_eq!(writer.borrow().as_deref(), Some("w"));
                if take_over {
                    a.step_down(None).await;
                    assert_eq!(a.writer_generation().await, None);
                }
                requests.arm(
                    Op::Cas,
                    |path| path.as_ref() == "a/leases/writer.json",
                    Fault::Hold,
                );
                let renewal = keep(&a);
                tokio::pin!(renewal);
                let held = tokio::time::timeout(std::time::Duration::from_secs(5), async {
                    tokio::select! {
                        biased;
                        () = &mut renewal => panic!("renewal did not reach the member lease"),
                        held = requests.wait_held(None) => held,
                    }
                })
                .await
                .expect("renewal reaches the member lease");
                a.decline_lease().await;
                assert_eq!(writer.borrow().as_deref(), None);
                requests
                    .deliver(held)
                    .await
                    .expect("the member lease renewal lands");
                requests
                    .respond(held)
                    .expect("the renewal receives its answer");
                // Poll without yielding to the queued decline cleanup: the
                // renewal itself must leave the writer identity cleared.
                assert!(futures::poll!(&mut renewal).is_ready(), "renewal completes");
                observed.push((take_over, writer.borrow().clone()));
            }
            assert_eq!(observed, vec![(false, None), (true, None)]);
        }

        /// A shared consumer standing by for a dataset's own writer reports
        /// that writer on opening and after repeated renewals.
        #[tokio::test]
        async fn mixed_grouping_preserves_the_member_writer_identity() {
            let mut observed = Vec::new();
            for renewals in [0, 4] {
                let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
                let own = units(&store, "own", WriteUnits::default());
                let shared = units(
                    &store,
                    "shared",
                    WriteUnits::default().with_consumer("s", &["a", "b"]),
                );
                let a = open(&store, &own, "own", "a", true).await;
                let b = open(&store, &shared, "shared", "a", false).await;
                let other = open(&store, &shared, "shared", "b", true).await;
                for _ in 0..renewals {
                    keep(&a).await;
                    keep(&b).await;
                }
                assert_eq!(
                    (a.data_writes.allows(), b.data_writes.allows()),
                    (true, false),
                );
                observed.push((
                    renewals,
                    b.writer_identity().expect("leased log").borrow().clone(),
                    other
                        .writer_identity()
                        .expect("leased log")
                        .borrow()
                        .clone(),
                ));
            }
            assert_eq!(
                observed,
                vec![
                    (0, Some(Arc::from("own")), None),
                    (4, Some(Arc::from("own")), None)
                ],
            );
        }

        /// An instance that writes one dataset of a shared consumer on its own
        /// (its Spicepod does not share it) is handed the dataset's slot-mates
        /// the other instance had taken, rather than both waiting on each other.
        #[tokio::test]
        async fn an_instance_writing_a_dataset_on_its_own_is_left_its_slot_mates() {
            let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
            let own = units(&store, "own", WriteUnits::default());
            let shared = units(
                &store,
                "shared",
                WriteUnits::default().with_consumer("s", &["a", "b"]),
            );
            let shared_a = open(&store, &shared, "shared", "a", true).await;
            let own_b = open(&store, &own, "own", "b", true).await;
            let own_a = open(&store, &own, "own", "a", false).await;
            let shared_b = open(&store, &shared, "shared", "b", false).await;
            for tick in 1..=3 {
                keep(&shared_a).await;
                keep(&own_a).await;
                keep(&own_b).await;
                assert_eq!(
                    (
                        own_a.data_writes.allows(),
                        own_b.data_writes.allows(),
                        shared_a.data_writes.allows(),
                        shared_b.data_writes.allows(),
                        shared_a.writer_generation().await,
                        shared_b.writer_generation().await,
                    ),
                    (true, true, false, false, None, None),
                    "renewal {tick}"
                );
            }
            let _ = (own, shared);
        }

        /// While a shared unit's takeover waits for the store on one of its
        /// datasets, every dataset of the unit answers reads.
        #[tokio::test]
        async fn a_unit_serves_reads_of_every_member_while_one_waits_for_the_store() {
            use object_store_sim::Op;
            use object_store_sim::fault::{Fault, FaultStore};

            let faults = Arc::new(FaultStore::new(Arc::new(InMemory::new())));
            let store: Arc<dyn ObjectStore> = Arc::clone(&faults) as Arc<dyn ObjectStore>;
            let groups = WriteUnits::default().with_consumer("s", &["a", "b"]);
            let writer_units = units(&store, "w", groups.clone());
            let standby_units = units(&store, "r", groups);
            let writer_a = open(&store, &writer_units, "w", "a", true).await;
            let writer_b = open(&store, &writer_units, "w", "b", true).await;
            let a = open(&store, &standby_units, "r", "a", false).await;
            let b = open(&store, &standby_units, "r", "b", false).await;
            // Committed after the standby opened, so a read has to follow it.
            for (writer, value) in [(&writer_a, 1), (&writer_b, 2)] {
                writer
                    .set_sidecar_value("k", Some(vec![value]))
                    .await
                    .expect("commit to a member");
            }
            writer_a
                .unit
                .as_ref()
                .expect("a leased log has a unit")
                .hand_over(Handoff::Transfer(None))
                .await;

            for path in ["a/head", "b/head"] {
                faults.arm(Op::Cas, move |p| p.as_ref() == path, Fault::Hold);
            }
            let taking = tokio::spawn({
                let a = Arc::clone(&a);
                async move { keep(&a).await }
            });
            let mut held = None;
            for _ in 0..2 {
                let write = faults.wait_held(held).await;
                for (name, member, value) in [("a", &a, 1), ("b", &b, 2)] {
                    let read = tokio::time::timeout(
                        std::time::Duration::from_secs(5),
                        member.sidecar_value("k"),
                    )
                    .await
                    .unwrap_or_else(|_| panic!("a read of {name} waited for write {write}"));
                    assert_eq!(
                        read.expect("read a member"),
                        Some(vec![value]),
                        "a read of {name}"
                    );
                }
                assert!(!taking.is_finished(), "precondition: the takeover waits");
                faults.deliver(write).await.expect("apply the head write");
                faults.answer(write).expect("answer the head write");
                held = Some(write);
            }
            taking.await.expect("the takeover ends");
            assert_eq!(
                (a.data_writes.allows(), b.data_writes.allows()),
                (true, true),
                "the unit writes both datasets"
            );
        }

        /// A member that declines while another is being taken over alone hands
        /// back no lease that takeover then writes under.
        #[tokio::test]
        async fn a_dataset_is_never_written_alone_after_its_lease_was_handed_back() {
            use object_store_sim::Op;
            use object_store_sim::fault::{Fault, FaultStore};

            let faults = Arc::new(FaultStore::new(Arc::new(InMemory::new())));
            let store: Arc<dyn ObjectStore> = Arc::clone(&faults) as Arc<dyn ObjectStore>;
            let units = units(
                &store,
                "w",
                WriteUnits::default().with_consumer("s", &["a", "b", "c"]),
            );
            let a = open(&store, &units, "w", "a", true).await;
            let b = open(&store, &units, "w", "b", true).await;
            let c = open(&store, &units, "w", "c", true).await;
            b.decline_lease().await;
            assert_eq!(a.writer_generation().await, None, "precondition");

            faults.arm(Op::Cas, |p| p.as_ref() == "a/head", Fault::Hold);
            let alone = tokio::spawn({
                let a = Arc::clone(&a);
                async move { a.write_alone().await }
            });
            let write = faults.wait_held(None).await;
            let lease = || async {
                let read = store.get(&Path::from("a/leases/writer.json")).await;
                String::from_utf8(read.expect("lease").bytes().await.expect("body").to_vec())
                    .expect("utf-8")
            };
            let declining = tokio::spawn({
                let c = Arc::clone(&c);
                async move { c.decline_lease().await }
            });
            let handed_back = || async {
                let lease: serde_json::Value = serde_json::from_str(&lease().await).expect("json");
                lease["lease-duration-ms"].as_u64().expect("duration") == 0
            };
            let within = |limit: u64| {
                let handed_back = &handed_back;
                tokio::time::timeout(std::time::Duration::from_millis(limit), async move {
                    while !handed_back().await {
                        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
                    }
                })
            };
            assert!(
                within(500).await.is_err(),
                "handed back while a takeover under it was in progress"
            );
            faults.deliver(write).await.expect("apply the head write");
            faults.answer(write).expect("answer the head write");
            assert!(alone.await.expect("join").expect("write alone"));
            declining.await.expect("join");
            within(10_000)
                .await
                .expect("handed back after the takeover");
            assert_eq!(a.writer_generation().await, None);
            a.set_sidecar_value("k", Some(vec![1]))
                .await
                .expect_err("a dataset whose lease was handed back takes no change");
        }

        /// A member already taken over answers queries while the unit's retry
        /// takes it over again, as one still a replica does.
        #[tokio::test]
        async fn a_unit_serves_reads_while_a_partial_takeover_is_retried() {
            use object_store_sim::Op;
            use object_store_sim::fault::{Fault, FaultStore};

            // Whether each member was taken over once, at its own generation.
            for each_once in [false, true] {
                let faults = Arc::new(FaultStore::new(Arc::new(InMemory::new())));
                let store: Arc<dyn ObjectStore> = Arc::clone(&faults) as Arc<dyn ObjectStore>;
                let groups = WriteUnits::default().with_consumer("s", &["a", "b"]);
                let writer_units = units(&store, "w", groups.clone());
                let standby_units = units(&store, "r", groups);
                let writer_a = open(&store, &writer_units, "w", "a", true).await;
                let writer_b = open(&store, &writer_units, "w", "b", true).await;
                let a = open(&store, &standby_units, "r", "a", false).await;
                let b = open(&store, &standby_units, "r", "b", false).await;
                for (writer, value) in [(&writer_a, 1), (&writer_b, 2)] {
                    writer
                        .set_sidecar_value("k", Some(vec![value]))
                        .await
                        .expect("commit");
                }
                writer_a
                    .unit
                    .as_ref()
                    .expect("a leased log has a unit")
                    .hand_over(Handoff::Transfer(None))
                    .await;
                faults.fail_while(Op::Cas, |p| p.as_ref() == "b/head");
                keep(&a).await;
                faults.clear_rules();
                if each_once {
                    faults.fail_while(Op::Cas, |p| p.as_ref() == "a/head");
                    keep(&a).await;
                    faults.clear_rules();
                }
                let taken = (a.writer_generation().await, b.writer_generation().await);
                assert!(taken.0.is_some(), "premise: a is taken over");
                assert_eq!(taken.1.is_some(), each_once, "premise: b");
                assert_ne!(taken.0, taken.1, "premise: not at one generation");

                faults.arm(Op::Cas, |p| p.as_ref() == "a/head", Fault::Hold);
                let taking = tokio::spawn({
                    let a = Arc::clone(&a);
                    async move { keep(&a).await }
                });
                let write = faults.wait_held(None).await;
                for (member, value) in [(&a, 1), (&b, 2)] {
                    let view = tokio::time::timeout(
                        std::time::Duration::from_secs(3),
                        member.follow_replica_view(0),
                    )
                    .await
                    .expect("a query does not wait for the takeover")
                    .expect("read");
                    assert_eq!(
                        view.reader
                            .state
                            .positions
                            .get(&("k".to_string(), String::new())),
                        Some(&vec![value])
                    );
                }
                faults.deliver(write).await.expect("apply the head write");
                faults.answer(write).expect("answer the head write");
                taking.await.expect("the takeover ends");
                assert!(
                    a.data_writes.allows() && b.data_writes.allows(),
                    "the retry takes the whole unit over"
                );
            }
        }

        /// A writer that reads back a commit whose response was lost, and finds
        /// a later writer's head, serves that writer's commits too.
        #[tokio::test]
        async fn a_resolved_commit_does_not_hide_a_later_writers_commit() {
            use super::super::super::ValueChange;
            use super::super::super::group_commit::Flush;
            use object_store_sim::Op;
            use object_store_sim::fault::{Fault, FaultStore};

            // Whether its unit takes the log over again before a query reads it.
            for retaken in [false, true] {
                let objects: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
                let faults = Arc::new(FaultStore::new(Arc::clone(&objects)));
                let store: Arc<dyn ObjectStore> = Arc::clone(&faults) as Arc<dyn ObjectStore>;
                let units = units(&store, "w", WriteUnits::default());
                let a = open(&store, &units, "w", "a", true).await;
                keep(&a).await;
                a.inner.take().await.immediate = false;
                faults.arm(Op::Cas, |p| p.as_ref() == "a/head", Fault::DropResponse);
                faults.gate_reads(|p| p.as_ref() == "a/head");
                let mut committing = tokio::spawn({
                    let a = Arc::clone(&a);
                    crate::catalog::with_deferred_commits(async move {
                        a.set_sidecar_value("k1", Some(vec![1])).await?;
                        a.group_flush(Some("t"), Flush::All).await
                    })
                });
                tokio::time::timeout(std::time::Duration::from_secs(10), faults.wait_gated(1))
                    .await
                    .expect("the commit reads the head back");
                a.data_writes.set(false);
                let later = Domain::open_with_config(
                    Arc::clone(&objects),
                    Path::from("a"),
                    NativeCatalogConfig::default(),
                    true,
                    None,
                    "a",
                    None,
                )
                .await
                .expect("another instance takes the log over");
                assert_eq!(
                    later.sidecar_value("k1").await.expect("read"),
                    Some(vec![1]),
                    "premise: the first commit landed"
                );
                later
                    .set_sidecar_value("k2", Some(vec![2]))
                    .await
                    .expect("the later writer commits");
                later
                    .set_sidecar_value("k1", Some(vec![3]))
                    .await
                    .expect("the later writer commits");
                later
                    .set_sidecar_value_and_counters(
                        "k1",
                        ValueChange::Keep,
                        &[("c".to_string(), 1)],
                    )
                    .await
                    .expect("the later writer commits");
                let returned = Arc::new(tokio::sync::Notify::new());
                let resume = Arc::new(tokio::sync::Notify::new());
                *a.inner.after_commit_return.lock() = Some({
                    let (returned, resume) = (Arc::clone(&returned), Arc::clone(&resume));
                    Box::pin(async move {
                        returned.notify_one();
                        resume.notified().await;
                    })
                });
                faults.open_reads();
                tokio::time::timeout(std::time::Duration::from_secs(30), returned.notified())
                    .await
                    .expect("the commit is read back");
                a.set_sidecar_value("k1", Some(vec![1]))
                    .await
                    .expect_err("a value the later writer replaced is not unchanged");
                a.clear_sidecar_counters("k1", &["c".to_string()])
                    .await
                    .expect_err("a counter the later writer added is not absent");
                let mut resume = Some(resume);
                let mut taking = None;
                if retaken {
                    resume.take().expect("paused").notify_one();
                    (&mut committing)
                        .await
                        .expect("join")
                        .expect("a commit that landed is acknowledged");
                    {
                        let inner = a.inner.take().await;
                        assert!(inner.overtaken(), "premise: still a writer's state");
                    }
                    faults.arm(Op::Cas, |p| p.as_ref() == "a/head", Fault::Hold);
                    let member = Arc::clone(&a);
                    let takeover = tokio::spawn(async move { keep(&member).await });
                    let held = faults.wait_held(None);
                    let write = tokio::time::timeout(std::time::Duration::from_secs(10), held)
                        .await
                        .expect("the takeover writes the head");
                    taking = Some((takeover, write));
                }
                let view = tokio::time::timeout(
                    std::time::Duration::from_secs(3),
                    a.follow_replica_view(0),
                )
                .await
                .expect("a query does not wait for the takeover");
                let seen = view.map(|view| {
                    let position = |key: &str| {
                        let key = (key.to_string(), String::new());
                        view.reader.state.positions.get(&key).cloned()
                    };
                    (position("k1"), position("k2"))
                });
                let seen = seen.map_err(|e| e.to_string());
                if let Some(resume) = resume {
                    resume.notify_one();
                    let committed = committing.await.expect("join").map_err(|e| e.to_string());
                    assert_eq!(committed, Ok(()), "a commit that landed is acknowledged");
                }
                assert_eq!(
                    seen,
                    Ok((Some(vec![3]), Some(vec![2]))),
                    "a query sees every commit acknowledged before it started"
                );
                if let Some((takeover, write)) = taking {
                    faults.deliver(write).await.expect("apply the head write");
                    faults.answer(write).expect("answer the head write");
                    takeover.await.expect("the takeover ends");
                    assert!(a.data_writes.allows(), "the unit is taken over again");
                }
            }
        }

        /// A member a shared unit's instance opened as a replica (another
        /// instance held the unit) counts toward its next generation, so its
        /// first takeover exceeds a head another lease raised meanwhile.
        #[tokio::test]
        async fn a_takeover_exceeds_the_head_of_a_member_opened_as_a_replica() {
            let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
            let groups = WriteUnits::default().with_consumer("s", &["a"]);
            let own = units(&store, "own", WriteUnits::default());
            let first_shared = units(&store, "z", groups.clone());
            let second_shared = units(&store, "y", groups);
            let alone = open(&store, &own, "own", "a", true).await;
            let holder = open(&store, &first_shared, "z", "a", false).await;
            let standby = open(&store, &second_shared, "y", "a", false).await;
            assert_eq!(
                (
                    holder.writer_generation().await,
                    standby.writer_generation().await
                ),
                (None, None)
            );
            alone.take_over_at(50, false).await.expect("raise the head");
            alone
                .unit
                .as_ref()
                .expect("a leased log has a unit")
                .hand_over(Handoff::Transfer(None))
                .await;
            holder
                .unit
                .as_ref()
                .expect("a leased log has a unit")
                .hand_over(Handoff::Transfer(None))
                .await;
            keep(&standby).await;
            assert_eq!(
                (
                    standby.writer_generation().await,
                    standby.data_writes.allows(),
                    head(&store, "a").await
                ),
                (Some(51), true, Some(51))
            );
            let _ = (own, first_shared, second_shared);
        }

        /// A standby takes a shared unit over within one lease of its holder's
        /// last renewal, members included: it times the members' own leases
        /// while it stands by, not only once it holds the unit's lease.
        #[tokio::test]
        async fn a_standby_takes_a_lapsed_shared_unit_over_within_one_lease() {
            const SHORT: std::time::Duration = std::time::Duration::from_millis(600);
            let leased = |identity: &'static str| NativeCatalogConfig {
                access: Access::Leased(LeaseSettings {
                    duration: SHORT,
                    identity: Some(identity),
                    process: None,
                }),
                ..NativeCatalogConfig::default()
            };
            let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
            let groups = WriteUnits::default().with_consumer("s", &["a", "b"]);
            let instance = |identity: &'static str| {
                Units::new(
                    Arc::clone(&store),
                    Path::from("leases"),
                    LeaseSettings {
                        duration: SHORT,
                        identity: Some(identity),
                        process: None,
                    },
                    groups.clone(),
                    Arc::from("s3://bucket/state"),
                )
            };
            let open_as =
                |units: Arc<Units>, identity: &'static str, dataset: &'static str, create: bool| {
                    let store = Arc::clone(&store);
                    async move {
                        let opened = if create {
                            Domain::create_with_config(
                                store,
                                Path::from(dataset),
                                leased(identity),
                                true,
                                None,
                                dataset,
                                Some(&units),
                            )
                            .await
                        } else {
                            Domain::open_with_config(
                                store,
                                Path::from(dataset),
                                leased(identity),
                                true,
                                None,
                                dataset,
                                Some(&units),
                            )
                            .await
                        };
                        let domain = Arc::new(opened.expect("open the dataset log"));
                        domain.join_unit().await;
                        domain
                    }
                };
            let x = instance("x");
            let y = instance("y");
            let x_a = open_as(Arc::clone(&x), "x", "a", true).await;
            let x_b = open_as(Arc::clone(&x), "x", "b", true).await;
            keep(&x_a).await;
            assert!(
                x_a.data_writes.allows() && x_b.data_writes.allows(),
                "x writes the unit"
            );
            let y_a = open_as(Arc::clone(&y), "y", "a", false).await;
            let y_b = open_as(Arc::clone(&y), "y", "b", false).await;
            keep(&y_a).await;
            assert!(!y_a.data_writes.allows(), "y stands by while x renews");
            // X renews once more, then stops for good, as an instance that
            // lost the location does.
            keep(&x_a).await;
            let stopped = std::time::Instant::now();
            drop((x_a, x_b, x));
            let taken = loop {
                tokio::time::sleep(SHORT / 6).await;
                keep(&y_a).await;
                if y_a.data_writes.allows() && y_b.data_writes.allows() {
                    break stopped.elapsed();
                }
                assert!(stopped.elapsed() < SHORT * 6, "y never took the unit over");
            };
            assert!(
                taken < SHORT + SHORT / 2,
                "y took the unit over {taken:?} after x stopped, with a lease of {SHORT:?}"
            );
            let _ = y;
        }

        /// The error lines `logs` holds that name a duplicate identity.
        fn duplicate_errors(logs: &Captured) -> Vec<String> {
            logs.text()
                .lines()
                .filter(|line| line.contains("Another running instance uses SPICE_INSTANCE_ID"))
                .map(str::to_string)
                .collect()
        }

        /// The leases of one instance identity, as seen by the OS process `process`.
        fn units_of_process(
            store: &Arc<dyn ObjectStore>,
            identity: &'static str,
            process: &'static str,
        ) -> Arc<Units> {
            Units::new(
                Arc::clone(store),
                Path::from("leases"),
                LeaseSettings {
                    duration: LEASE,
                    identity: Some(identity),
                    process: Some(process),
                },
                WriteUnits::default(),
                Arc::from("s3://bucket/state"),
            )
        }

        /// A second live process of one identity takes the unit over once, at
        /// its first sight of the lease, under a new generation that fences
        /// the first; the first then stands by and logs one error, however
        /// many times either renews after, and neither takes it back.
        /// Process names are unique in the test binary, as first sights are
        /// per process.
        #[tokio::test]
        async fn another_process_renewing_our_identity_logs_exactly_one_error() {
            let (logs, _guard) = capture_logs();
            let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
            let first = units_of_process(&store, "x", "duplicate-test-p1");
            let second = units_of_process(&store, "x", "duplicate-test-p2");
            let holder = open(&store, &first, "x", "a", true).await;
            keep(&holder).await;
            let first_generation = holder.writer_generation().await;
            assert!(first_generation.is_some(), "the first process writes");
            let newcomer = open(&store, &second, "x", "a", false).await;
            assert!(
                newcomer.data_writes.allows(),
                "the second process takes the unit over at its first sight"
            );
            let taken_at = newcomer.writer_generation().await;
            assert!(
                taken_at > first_generation,
                "the takeover raises the generation: {taken_at:?} after {first_generation:?}"
            );
            assert_eq!(
                head(&store, "a").await,
                taken_at,
                "the head is taken over at the new generation, which fences the first process"
            );
            for _ in 0..3 {
                keep(&holder).await;
                keep(&newcomer).await;
                assert!(!holder.data_writes.allows(), "the first process stands by");
                assert_eq!(holder.writer_generation().await, None);
                assert_eq!(newcomer.writer_generation().await, taken_at);
            }
            let errors = duplicate_errors(&logs);
            assert_eq!(errors.len(), 1, "one error per process, got {errors:?}");
            assert!(
                errors[0].contains("'x'") && errors[0].contains("'s3://bucket/state'"),
                "{}",
                errors[0]
            );
            assert!(
                errors[0].contains("ERROR"),
                "a duplicate identity is an error: {}",
                errors[0]
            );
        }

        /// A restart takes the unit its previous run left over at once,
        /// without waiting for the lease to lapse, keeps it, and logs no
        /// error: the previous run is no duplicate (#17298). Process names are
        /// unique in the test binary, as first sights are per process.
        #[tokio::test]
        async fn a_restart_takes_its_previous_runs_unit_over_at_once_and_logs_no_error() {
            let (logs, _guard) = capture_logs();
            let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
            let previous = units_of_process(&store, "x", "restart-test-p1");
            let holder = open(&store, &previous, "x", "a", true).await;
            keep(&holder).await;
            let previous_generation = holder.writer_generation().await;
            // The previous run stops renewing: its units go away with it.
            let restarted = units_of_process(&store, "x", "restart-test-p2");
            let writer = open(&store, &restarted, "x", "a", false).await;
            assert!(writer.data_writes.allows(), "the restart writes at once");
            let taken_at = writer.writer_generation().await;
            assert!(
                taken_at > previous_generation,
                "the takeover raises the generation: {taken_at:?} after {previous_generation:?}"
            );
            for tick in 1..=5 {
                keep(&writer).await;
                assert_eq!(writer.writer_generation().await, taken_at, "renewal {tick}");
            }
            assert_eq!(
                duplicate_errors(&logs),
                Vec::<String>::new(),
                "a lease nobody renews is a previous run, not a duplicate"
            );
            let _ = holder;
        }

        /// Units of the instance `identity` whose leases last `duration`.
        fn units_lasting(
            store: &Arc<dyn ObjectStore>,
            identity: &'static str,
            duration: std::time::Duration,
        ) -> Arc<Units> {
            units_grouped(store, identity, duration, WriteUnits::default())
        }

        /// [`units_lasting`], with datasets grouped as `groups` declares.
        fn units_grouped(
            store: &Arc<dyn ObjectStore>,
            identity: &'static str,
            duration: std::time::Duration,
            groups: WriteUnits,
        ) -> Arc<Units> {
            Units::new(
                Arc::clone(store),
                Path::from("leases"),
                LeaseSettings {
                    duration,
                    identity: Some(identity),
                    process: None,
                },
                groups,
                Arc::from("s3://bucket/state"),
            )
        }

        /// Dataset `dataset`'s log, opened by `units` and not joined to its
        /// unit.
        async fn open_unjoined(
            store: &Arc<dyn ObjectStore>,
            units: &Arc<Units>,
            identity: &'static str,
            duration: std::time::Duration,
            dataset: &str,
        ) -> Arc<Domain> {
            let config = NativeCatalogConfig {
                access: Access::Leased(LeaseSettings {
                    duration,
                    identity: Some(identity),
                    process: None,
                }),
                ..NativeCatalogConfig::default()
            };
            Arc::new(
                Domain::open_with_config(
                    Arc::clone(store),
                    Path::from(dataset),
                    config,
                    true,
                    None,
                    dataset,
                    Some(units),
                )
                .await
                .expect("open the dataset log"),
            )
        }

        async fn create_log(store: &Arc<dyn ObjectStore>, dataset: &str) {
            object_store_occ::headlog::HeadLog::create(
                Arc::clone(store),
                Path::from(dataset),
                NativeCatalogConfig::default().log,
            )
            .await
            .expect("create the dataset log");
        }

        /// The version of the lease object at `path`.
        async fn lease_version(store: &Arc<dyn ObjectStore>, path: &Path) -> Option<String> {
            store.head(path).await.expect("read the lease").e_tag
        }

        /// A log that loads for longer than its lease lasts opens with its
        /// writes open, and its lease never lapses meanwhile: it is renewed
        /// while the log loads.
        #[tokio::test]
        async fn a_log_that_loads_for_longer_than_its_lease_opens_with_its_writes_open() {
            const LEASE: std::time::Duration = std::time::Duration::from_millis(1500);
            let (logs, _guard) = capture_logs();
            let memory: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
            create_log(&memory, "a").await;
            let slow = Arc::new(SlowLoad::new(
                Arc::clone(&memory),
                std::time::Duration::from_secs(2),
            ));
            let store: Arc<dyn ObjectStore> = Arc::clone(&slow) as Arc<dyn ObjectStore>;
            let units = units_lasting(&store, "w", LEASE);
            slow.slow_next_load();
            let started = std::time::Instant::now();
            let domain = open_unjoined(&store, &units, "w", LEASE, "a").await;
            assert!(
                started.elapsed() > LEASE,
                "precondition: the log loaded for longer than its lease lasts"
            );
            domain.join_unit().await;
            assert!(
                domain.data_writes.allows(),
                "the writes open when the log joins its unit"
            );
            tokio::time::sleep(LEASE).await;
            assert!(
                domain.data_writes.allows() && !domain.data_writes.is_suspended(),
                "the writes stay open"
            );
            let text = logs.text();
            assert!(
                !text.contains("could not renew its writer lease"),
                "the lease lapsed: {text}"
            );
        }

        /// A log dropped before it joins its unit (its catalog failed to open)
        /// stops renewing the lease it was taken over under, so the lease
        /// lapses and another instance can take the dataset over.
        #[tokio::test]
        async fn a_log_dropped_before_it_joins_stops_renewing_its_lease() {
            const LEASE: std::time::Duration = std::time::Duration::from_millis(1500);
            let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
            create_log(&store, "a").await;
            let units = units_lasting(&store, "w", LEASE);
            let domain = open_unjoined(&store, &units, "w", LEASE, "a").await;
            let lease = domain
                .unit
                .as_ref()
                .expect("a leased log has a unit")
                .path
                .clone();
            let taken = lease_version(&store, &lease).await;
            let renewed = tokio::time::timeout(LEASE, async {
                while lease_version(&store, &lease).await == taken {
                    tokio::time::sleep(std::time::Duration::from_millis(20)).await;
                }
            })
            .await;
            assert!(renewed.is_ok(), "the lease is renewed while the log loads");
            drop(domain);
            // A renewal already asleep may still land once.
            tokio::time::sleep(LEASE / 2).await;
            let before = lease_version(&store, &lease).await;
            tokio::time::sleep(LEASE).await;
            assert_eq!(
                lease_version(&store, &lease).await,
                before,
                "the lease was renewed after the log was dropped"
            );
        }

        /// A log that joins its unit with less than one renewal period of its
        /// lease left renews it at once, rather than after a period.
        #[tokio::test]
        async fn a_log_that_joins_late_in_its_lease_renews_it_at_once() {
            const LEASE: std::time::Duration = std::time::Duration::from_secs(6);
            let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
            create_log(&store, "a").await;
            let units = units_lasting(&store, "w", LEASE);
            let domain = open_unjoined(&store, &units, "w", LEASE, "a").await;
            let unit = Arc::clone(domain.unit.as_ref().expect("a leased log has a unit"));
            // The last renewal before the join left less than a period.
            let soon = crate::boot_clock::now_ns().expect("read the boot clock") + 500_000_000;
            unit.held.lock().await.valid_until_boot_ns = Some(soon);
            *unit.deadline.lock() = Some(soon);
            let before = lease_version(&store, &unit.path).await;
            domain.join_unit().await;
            let renewed = tokio::time::timeout(std::time::Duration::from_secs(1), async {
                while lease_version(&store, &unit.path).await == before {
                    tokio::time::sleep(std::time::Duration::from_millis(20)).await;
                }
            })
            .await;
            assert!(
                renewed.is_ok(),
                "the lease was not renewed within a second of the join"
            );
            let now = crate::boot_clock::now_ns().expect("read the boot clock");
            tokio::time::sleep(
                std::time::Duration::from_nanos(soon.saturating_sub(now))
                    + std::time::Duration::from_millis(200),
            )
            .await;
            assert!(
                domain.data_writes.allows(),
                "the writes closed at the old deadline"
            );
        }

        /// Logs of a shared consumer that load for longer than its lease renew
        /// each member's own lease meanwhile too: an instance whose Spicepod
        /// names another consumer for one of the datasets, so that it writes
        /// it under the dataset's own lease, stands by throughout, and the
        /// writes open when the logs join.
        #[tokio::test]
        async fn a_shared_unit_that_loads_for_longer_than_its_lease_keeps_each_members_lease() {
            const LEASE: std::time::Duration = std::time::Duration::from_millis(1500);
            let memory: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
            create_log(&memory, "a").await;
            create_log(&memory, "b").await;
            let slow = Arc::new(SlowLoad::new(
                Arc::clone(&memory),
                std::time::Duration::from_secs(3),
            ));
            let store: Arc<dyn ObjectStore> = Arc::clone(&slow) as Arc<dyn ObjectStore>;
            let units = units_grouped(
                &store,
                "w",
                LEASE,
                WriteUnits::default().with_consumer("slot", &["a", "b"]),
            );
            let a = open_unjoined(&store, &units, "w", LEASE, "a").await;
            let alone = units_lasting(&memory, "u", LEASE);
            let other = open_unjoined(&memory, &alone, "u", LEASE, "a").await;
            other.join_unit().await;
            slow.slow_next_load();
            let b = open_unjoined(&store, &units, "w", LEASE, "b").await;
            a.join_unit().await;
            b.join_unit().await;
            assert!(
                a.data_writes.allows() && b.data_writes.allows(),
                "the writes open when the logs join"
            );
            tokio::time::sleep(LEASE).await;
            assert_eq!(
                (
                    a.data_writes.allows(),
                    b.data_writes.allows(),
                    *other.data_writes.watch().borrow(),
                ),
                (true, true, false),
                "the other instance stands by"
            );
        }

        /// A shared consumer's logs whose members' own leases cannot be renewed
        /// while they load open no writes when they join, though the unit's
        /// lease renewed: the writes open once every lease renews.
        #[tokio::test]
        async fn a_unit_whose_member_leases_fail_to_renew_while_loading_opens_no_writes() {
            use object_store_sim::{Op, fault::FaultStore};

            const LEASE: std::time::Duration = std::time::Duration::from_millis(1500);
            let memory: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
            create_log(&memory, "a").await;
            create_log(&memory, "b").await;
            let faults = Arc::new(FaultStore::new(Arc::clone(&memory)));
            let slow = Arc::new(SlowLoad::new(
                Arc::clone(&faults) as Arc<dyn ObjectStore>,
                std::time::Duration::from_secs(3),
            ));
            let store: Arc<dyn ObjectStore> = Arc::clone(&slow) as Arc<dyn ObjectStore>;
            let units = units_grouped(
                &store,
                "w",
                LEASE,
                WriteUnits::default().with_consumer("slot", &["a", "b"]),
            );
            let a = open_unjoined(&store, &units, "w", LEASE, "a").await;
            slow.slow_next_load();
            let opening = tokio::spawn({
                let (store, units) = (Arc::clone(&store), Arc::clone(&units));
                async move { open_unjoined(&store, &units, "w", LEASE, "b").await }
            });
            // Once the member leases are taken, every renewal of them fails.
            tokio::time::sleep(std::time::Duration::from_millis(200)).await;
            faults.fail_while(Op::Cas, |path| {
                path.as_ref() == "a/leases/writer.json" || path.as_ref() == "b/leases/writer.json"
            });
            let b = opening.await.expect("open the second log");
            a.join_unit().await;
            b.join_unit().await;
            assert_eq!(
                (
                    a.data_writes.allows(),
                    b.data_writes.allows(),
                    *a.data_writes.watch().borrow(),
                    *b.data_writes.watch().borrow(),
                ),
                (false, false, false, false),
                "no writes open, and this instance is not named their writer, while a member's own lease is unconfirmed"
            );
            faults.clear_rules();
            let opened = tokio::time::timeout(2 * LEASE, async {
                while !(a.data_writes.allows() && b.data_writes.allows()) {
                    tokio::time::sleep(std::time::Duration::from_millis(20)).await;
                }
            })
            .await;
            assert!(opened.is_ok(), "the writes open once every lease renews");
        }

        /// A shared consumer's log whose member another instance takes over,
        /// under that dataset's own lease, while the logs load opens no writes
        /// when they join: none of the unit is written here.
        #[tokio::test]
        async fn a_unit_whose_member_is_taken_elsewhere_while_loading_writes_none_of_it() {
            use object_store_sim::{Op, fault::FaultStore};

            const LEASE: std::time::Duration = std::time::Duration::from_millis(1500);
            let memory: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
            create_log(&memory, "a").await;
            create_log(&memory, "b").await;
            let faults = Arc::new(FaultStore::new(Arc::clone(&memory)));
            let slow = Arc::new(SlowLoad::new(
                Arc::clone(&faults) as Arc<dyn ObjectStore>,
                std::time::Duration::from_secs(4),
            ));
            let store: Arc<dyn ObjectStore> = Arc::clone(&slow) as Arc<dyn ObjectStore>;
            let units = units_grouped(
                &store,
                "w",
                LEASE,
                WriteUnits::default().with_consumer("slot", &["a", "b"]),
            );
            let a = open_unjoined(&store, &units, "w", LEASE, "a").await;
            let alone = units_lasting(&memory, "u", LEASE);
            let other = open_unjoined(&memory, &alone, "u", LEASE, "a").await;
            other.join_unit().await;
            slow.slow_next_load();
            let opening = tokio::spawn({
                let (store, units) = (Arc::clone(&store), Arc::clone(&units));
                async move { open_unjoined(&store, &units, "w", LEASE, "b").await }
            });
            // The renewals of a's own lease fail until the other instance
            // takes it over.
            tokio::time::sleep(std::time::Duration::from_millis(200)).await;
            faults.fail_while(Op::Cas, |path| path.as_ref() == "a/leases/writer.json");
            let taken = tokio::time::timeout(3 * LEASE, async {
                while !other.data_writes.allows() {
                    tokio::time::sleep(std::time::Duration::from_millis(20)).await;
                }
            })
            .await;
            assert!(
                taken.is_ok(),
                "precondition: the other instance takes a over"
            );
            faults.clear_rules();
            let b = opening.await.expect("open the second log");
            a.join_unit().await;
            b.join_unit().await;
            assert_eq!(
                (
                    *a.data_writes.watch().borrow(),
                    *b.data_writes.watch().borrow(),
                    other.data_writes.allows(),
                ),
                (false, false, true),
                "this instance writes none of the unit"
            );
        }

        /// A lease renewed through a store whose conditional writes are slow,
        /// while commits keep its log busy, is renewed on schedule: each
        /// renewal is due a period after the previous one started, and no
        /// check of the members waits for a commit in flight. The writes never
        /// close, and the commits land.
        #[tokio::test]
        async fn a_lease_renewed_through_a_slow_store_while_commits_run_keeps_the_writes_open() {
            const LEASE: std::time::Duration = std::time::Duration::from_secs(3);
            let (logs, _guard) = capture_logs();
            let memory: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
            create_log(&memory, "a").await;
            let slow = Arc::new(SlowLoad::new(
                Arc::clone(&memory),
                std::time::Duration::ZERO,
            ));
            let store: Arc<dyn ObjectStore> = Arc::clone(&slow) as Arc<dyn ObjectStore>;
            let units = units_lasting(&store, "w", LEASE);
            let domain = open_unjoined(&store, &units, "w", LEASE, "a").await;
            domain.join_unit().await;
            assert!(domain.data_writes.allows(), "precondition: the writes open");
            // Each lease write, and each commit's head write, now takes a
            // second: one renewal pass takes a renewal period, so a renewal due
            // a period after the previous pass ended lands after the writes'
            // deadline.
            slow.slow_conditional_writes(std::time::Duration::from_secs(1));
            let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
            let committing = tokio::spawn({
                let (domain, stop) = (Arc::clone(&domain), Arc::clone(&stop));
                async move {
                    let mut committed = 0_u64;
                    while !stop.load(std::sync::atomic::Ordering::Acquire) {
                        let set = domain
                            .set_sidecar_value("k", Some(committed.to_le_bytes().to_vec()))
                            .await;
                        if set.is_ok() {
                            committed += 1;
                        } else {
                            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
                        }
                    }
                    committed
                }
            });
            let started = std::time::Instant::now();
            let mut closed = 0;
            while started.elapsed() < 4 * LEASE {
                closed += usize::from(!domain.data_writes.allows());
                tokio::time::sleep(std::time::Duration::from_millis(50)).await;
            }
            stop.store(true, std::sync::atomic::Ordering::Release);
            let committed = committing.await.expect("the commits stop");
            let text = logs.text();
            assert_eq!(closed, 0, "the writes closed: {text}");
            assert!(
                !text.contains("could not renew its writer lease"),
                "the lease lapsed: {text}"
            );
            assert!(committed > 0, "no commit landed: {text}");
        }

        /// Opens of a shared consumer's logs queue on its lease one after
        /// another, each taking every member's lease: one that finds a renewal
        /// due makes it first, so the lease is renewed about every period
        /// however long the queue takes.
        #[tokio::test]
        async fn opens_queued_on_a_shared_lease_renew_it_when_it_is_due() {
            use object_store_sim::{LatencyProfile, LatencyStore, Op, latency::Delay};

            const LEASE: std::time::Duration = std::time::Duration::from_secs(3);
            let millisecond = Delay::new(
                std::time::Duration::from_millis(1),
                std::time::Duration::from_millis(1),
            );
            let memory: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
            let names: Vec<String> = (0..50).map(|i| format!("m{i:02}")).collect();
            for name in &names {
                create_log(&memory, name).await;
            }
            // Each lease and head request takes a millisecond, so the opens,
            // whose requests grow with the members opened before, take longer
            // than the lease in all.
            let leases: Arc<dyn ObjectStore> = Arc::new(LatencyStore::new(
                Arc::clone(&memory),
                LatencyProfile::default()
                    .with(Op::Get, millisecond)
                    .with(Op::Cas, millisecond),
                0,
            ));
            let members: Vec<&str> = names.iter().map(String::as_str).collect();
            let units = units_grouped(
                &leases,
                "w",
                LEASE,
                WriteUnits::default().with_consumer("slot", &members),
            );
            let started = std::time::Instant::now();
            let first = open_unjoined(&memory, &units, "w", LEASE, &names[0]).await;
            let lease = first
                .unit
                .as_ref()
                .expect("a leased log has a unit")
                .path
                .clone();
            let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
            let watching = tokio::spawn({
                let (memory, stop) = (Arc::clone(&memory), Arc::clone(&stop));
                async move {
                    let mut version = lease_version(&memory, &lease).await;
                    let mut changed = std::time::Instant::now();
                    let mut longest = std::time::Duration::ZERO;
                    while !stop.load(std::sync::atomic::Ordering::Acquire) {
                        let now = lease_version(&memory, &lease).await;
                        if now != version {
                            version = now;
                            changed = std::time::Instant::now();
                        }
                        longest = longest.max(changed.elapsed());
                        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
                    }
                    longest
                }
            });
            let opened = futures::future::join_all(
                names[1..]
                    .iter()
                    .map(|name| open_unjoined(&memory, &units, "w", LEASE, name)),
            )
            .await;
            stop.store(true, std::sync::atomic::Ordering::Release);
            let longest = watching.await.expect("watch the lease");
            assert!(
                started.elapsed() > LEASE,
                "precondition: the logs opened for longer than the lease lasts"
            );
            assert!(
                longest < LEASE * 2 / 3,
                "the lease went unrenewed for {longest:?} while the logs opened"
            );
            drop((first, opened));
        }

        /// A standby that takes over a log which loads for longer than the
        /// lease lasts renews the lease while the log loads: a third instance
        /// stands by throughout, and the writes open once the log is taken
        /// over.
        #[tokio::test]
        async fn a_standby_that_takes_over_a_slow_log_keeps_its_lease_while_it_loads() {
            const LEASE: std::time::Duration = std::time::Duration::from_millis(1500);
            let (logs, _guard) = capture_logs();
            let memory: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
            create_log(&memory, "a").await;
            let slow = Arc::new(SlowLoad::new(
                Arc::clone(&memory),
                std::time::Duration::from_secs(3),
            ));
            let store: Arc<dyn ObjectStore> = Arc::clone(&slow) as Arc<dyn ObjectStore>;
            let first_units = units_lasting(&memory, "w", LEASE);
            let first = open_unjoined(&memory, &first_units, "w", LEASE, "a").await;
            first.join_unit().await;
            let standby_units = units_lasting(&store, "s", LEASE);
            let standby = open_unjoined(&store, &standby_units, "s", LEASE, "a").await;
            standby.join_unit().await;
            let lease = standby
                .unit
                .as_ref()
                .expect("a leased log has a unit")
                .path
                .clone();
            slow.slow_next_load();
            drop(first);
            // A renewal already in flight may still land once.
            tokio::time::sleep(LEASE / 2).await;
            let last = lease_version(&memory, &lease).await;
            let taken = tokio::time::timeout(3 * LEASE, async {
                while lease_version(&memory, &lease).await == last {
                    tokio::time::sleep(std::time::Duration::from_millis(20)).await;
                }
            })
            .await;
            assert!(taken.is_ok(), "precondition: the standby takes the lease");
            let third_units = units_lasting(&memory, "t", LEASE);
            let third = open_unjoined(&memory, &third_units, "t", LEASE, "a").await;
            third.join_unit().await;
            let opened =
                tokio::time::timeout(2 * LEASE + std::time::Duration::from_secs(3), async {
                    while !standby.data_writes.allows() {
                        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
                    }
                })
                .await;
            assert!(
                opened.is_ok(),
                "the standby's writes never opened: {}",
                logs.text()
            );
            tokio::time::sleep(LEASE).await;
            assert_eq!(
                (
                    standby.data_writes.allows(),
                    *third.data_writes.watch().borrow()
                ),
                (true, false),
                "the third instance stands by: {}",
                logs.text()
            );
        }

        /// A unit whose last member closed keeps its lease for the next one: a
        /// dataset dropped elsewhere leaves its consumer's unit before the dataset
        /// created again joins it.
        #[tokio::test]
        async fn a_log_that_joins_a_unit_left_empty_keeps_its_writes_open() {
            const LEASE: std::time::Duration = std::time::Duration::from_millis(900);
            let (logs, _guard) = capture_logs();
            let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
            create_log(&store, "a").await;
            let units = units_lasting(&store, "w", LEASE);
            let first = open_unjoined(&store, &units, "w", LEASE, "a").await;
            first.join_unit().await;
            let unit = Arc::clone(first.unit.as_ref().expect("a leased log has a unit"));
            drop(first);
            tokio::time::sleep(LEASE).await;

            let next = open_unjoined(&store, &units, "w", LEASE, "a").await;
            assert!(
                Arc::ptr_eq(&unit, next.unit.as_ref().expect("its unit")),
                "precondition: the log joins the same unit"
            );
            next.join_unit().await;
            tokio::time::sleep(3 * LEASE).await;
            assert!(
                next.data_writes.allows(),
                "the lease lapsed unrenewed: {}",
                logs.text()
            );
        }

        /// A takeover cut short while a log loads, as when the request that
        /// drives it is dropped, leaves the next renewal free to take the log
        /// over and open its writes.
        #[tokio::test]
        async fn a_takeover_cut_short_while_a_log_loads_is_made_again_at_the_next_renewal() {
            const LEASE: std::time::Duration = std::time::Duration::from_millis(1500);
            let (logs, _guard) = capture_logs();
            let memory: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
            create_log(&memory, "a").await;
            let slow = Arc::new(SlowLoad::new(
                Arc::clone(&memory),
                std::time::Duration::from_secs(3),
            ));
            let store: Arc<dyn ObjectStore> = Arc::clone(&slow) as Arc<dyn ObjectStore>;
            let first_units = units_lasting(&memory, "w", LEASE);
            let first = open_unjoined(&memory, &first_units, "w", LEASE, "a").await;
            first.join_unit().await;
            let standby_units = units_lasting(&store, "s", LEASE);
            let standby = open_unjoined(&store, &standby_units, "s", LEASE, "a").await;
            let unit = Arc::clone(standby.unit.as_ref().expect("a leased log has a unit"));
            // Marked as kept, so the join starts no keeper: each renewal is
            // made below.
            unit.keeper
                .store(true, std::sync::atomic::Ordering::Release);
            standby.join_unit().await;
            slow.slow_next_load();
            drop(first);
            let cut = tokio::time::timeout(4 * LEASE, async {
                while tokio::time::timeout(LEASE / 3, unit.keep()).await.is_ok() {
                    tokio::time::sleep(LEASE / 10).await;
                }
            })
            .await;
            assert!(
                cut.is_ok(),
                "precondition: the standby takes the lease and starts loading the log"
            );
            tokio::time::timeout(LEASE, unit.keep())
                .await
                .expect("the next renewal returns");
            assert!(
                standby.data_writes.allows(),
                "the next renewal takes the log over and opens its writes: {}",
                logs.text()
            );
        }

        /// A standby that takes a log over while each renewal takes longer
        /// than a renewal period loads the log at its own pace, as renewals run
        /// beside the load rather than between its reads, and opens its writes
        /// once the renewal in flight as the load ends lands.
        #[tokio::test]
        async fn a_takeover_loads_at_its_own_pace_while_slow_renewals_run() {
            const LEASE: std::time::Duration = std::time::Duration::from_millis(1500);
            const READ: std::time::Duration = std::time::Duration::from_millis(50);
            let (logs, _guard) = capture_logs();
            let memory: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
            create_log(&memory, "a").await;
            let slow = Arc::new(SlowLoad::new(
                Arc::clone(&memory),
                std::time::Duration::ZERO,
            ));
            let store: Arc<dyn ObjectStore> = Arc::clone(&slow) as Arc<dyn ObjectStore>;
            let first_units = units_lasting(&memory, "w", LEASE);
            let first = open_unjoined(&memory, &first_units, "w", LEASE, "a").await;
            first.join_unit().await;
            let standby_units = units_lasting(&store, "s", LEASE);
            let standby = open_unjoined(&store, &standby_units, "s", LEASE, "a").await;
            standby.join_unit().await;
            let lease = standby
                .unit
                .as_ref()
                .expect("a leased log has a unit")
                .path
                .clone();
            slow.slow_log_reads(READ);
            slow.slow_lease_writes(LEASE * 2 / 5);
            drop(first);
            // A renewal already in flight may still land once.
            tokio::time::sleep(LEASE / 2).await;
            let last = lease_version(&memory, &lease).await;
            let taken = tokio::time::timeout(3 * LEASE, async {
                while lease_version(&memory, &lease).await == last {
                    tokio::time::sleep(std::time::Duration::from_millis(10)).await;
                }
            })
            .await;
            assert!(taken.is_ok(), "precondition: the standby takes the lease");
            let start = tokio::time::Instant::now();
            let loaded = tokio::time::timeout(4 * LEASE, async {
                while standby.published_writer_generation().is_none() {
                    tokio::time::sleep(std::time::Duration::from_millis(10)).await;
                }
            })
            .await;
            let elapsed = start.elapsed();
            // The renewal in flight as the load ends opens the writes as it
            // lands: count the renewals that land before.
            let opened = tokio::time::timeout(LEASE, async {
                let mut last = lease_version(&memory, &lease).await;
                let mut renewals = 0_usize;
                while !standby.data_writes.allows() {
                    let version = lease_version(&memory, &lease).await;
                    if version != last {
                        renewals += 1;
                        last = version;
                    }
                    tokio::time::sleep(std::time::Duration::from_millis(10)).await;
                }
                renewals
            })
            .await;
            assert!(
                loaded.is_ok() && elapsed < LEASE / 2 && matches!(opened, Ok(0)),
                "the log loaded in {elapsed:?}, and {opened:?} renewals landed before its writes opened: {}",
                logs.text()
            );
        }

        /// A store that, once [`Self::slow_next_load`] is called, delays the
        /// first read of a log after the next lease write: a log that loads
        /// slowly after its lease is taken; lease reads are never delayed.
        /// Once [`Self::slow_conditional_writes`] is called, it delays every
        /// conditional write too, once [`Self::slow_lease_writes`] is called,
        /// every lease write, and once [`Self::slow_log_reads`] is called,
        /// every read of a log.
        #[derive(Debug)]
        struct SlowLoad {
            inner: Arc<dyn ObjectStore>,
            delay: std::time::Duration,
            /// 1: waiting for a lease write; 2: the next log read waits.
            state: std::sync::atomic::AtomicU8,
            /// How long each conditional write waits, in milliseconds.
            write_delay_ms: std::sync::atomic::AtomicU64,
            /// How long each lease write waits, in milliseconds.
            lease_write_delay_ms: std::sync::atomic::AtomicU64,
            /// How long each read of a log waits, in milliseconds.
            read_delay_ms: std::sync::atomic::AtomicU64,
        }

        impl SlowLoad {
            fn new(inner: Arc<dyn ObjectStore>, delay: std::time::Duration) -> Self {
                Self {
                    inner,
                    delay,
                    state: std::sync::atomic::AtomicU8::new(0),
                    write_delay_ms: std::sync::atomic::AtomicU64::new(0),
                    lease_write_delay_ms: std::sync::atomic::AtomicU64::new(0),
                    read_delay_ms: std::sync::atomic::AtomicU64::new(0),
                }
            }

            fn slow_next_load(&self) {
                self.state.store(1, std::sync::atomic::Ordering::SeqCst);
            }

            fn slow_conditional_writes(&self, delay: std::time::Duration) {
                self.write_delay_ms.store(
                    u64::try_from(delay.as_millis()).unwrap_or(u64::MAX),
                    std::sync::atomic::Ordering::SeqCst,
                );
            }

            fn slow_lease_writes(&self, delay: std::time::Duration) {
                self.lease_write_delay_ms.store(
                    u64::try_from(delay.as_millis()).unwrap_or(u64::MAX),
                    std::sync::atomic::Ordering::SeqCst,
                );
            }
            fn slow_log_reads(&self, delay: std::time::Duration) {
                self.read_delay_ms.store(
                    u64::try_from(delay.as_millis()).unwrap_or(u64::MAX),
                    std::sync::atomic::Ordering::SeqCst,
                );
            }
            fn is_lease(location: &Path) -> bool {
                location.parts().any(|part| part.as_ref() == "leases")
            }
        }

        impl std::fmt::Display for SlowLoad {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("SlowLoad")
            }
        }

        #[async_trait::async_trait]
        impl ObjectStore for SlowLoad {
            async fn put_opts(
                &self,
                location: &Path,
                payload: PutPayload,
                opts: object_store::PutOptions,
            ) -> object_store::Result<object_store::PutResult> {
                let write_delay_ms = self
                    .write_delay_ms
                    .load(std::sync::atomic::Ordering::SeqCst);
                if write_delay_ms > 0 && !matches!(opts.mode, object_store::PutMode::Overwrite) {
                    tokio::time::sleep(std::time::Duration::from_millis(write_delay_ms)).await;
                }
                let lease_write_delay_ms = self
                    .lease_write_delay_ms
                    .load(std::sync::atomic::Ordering::SeqCst);
                if lease_write_delay_ms > 0 && Self::is_lease(location) {
                    tokio::time::sleep(std::time::Duration::from_millis(lease_write_delay_ms))
                        .await;
                }
                let put = self.inner.put_opts(location, payload, opts).await;
                if Self::is_lease(location) && put.is_ok() {
                    let _ = self.state.compare_exchange(
                        1,
                        2,
                        std::sync::atomic::Ordering::SeqCst,
                        std::sync::atomic::Ordering::SeqCst,
                    );
                }
                put
            }

            async fn put_multipart_opts(
                &self,
                location: &Path,
                opts: object_store::PutMultipartOptions,
            ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
                self.inner.put_multipart_opts(location, opts).await
            }

            async fn get_opts(
                &self,
                location: &Path,
                options: object_store::GetOptions,
            ) -> object_store::Result<object_store::GetResult> {
                if !Self::is_lease(location)
                    && self
                        .state
                        .compare_exchange(
                            2,
                            0,
                            std::sync::atomic::Ordering::SeqCst,
                            std::sync::atomic::Ordering::SeqCst,
                        )
                        .is_ok()
                {
                    tokio::time::sleep(self.delay).await;
                }
                let read_delay_ms = self.read_delay_ms.load(std::sync::atomic::Ordering::SeqCst);
                if read_delay_ms > 0 && !Self::is_lease(location) {
                    tokio::time::sleep(std::time::Duration::from_millis(read_delay_ms)).await;
                }
                self.inner.get_opts(location, options).await
            }

            fn delete_stream(
                &self,
                locations: futures::stream::BoxStream<'static, object_store::Result<Path>>,
            ) -> futures::stream::BoxStream<'static, object_store::Result<Path>> {
                self.inner.delete_stream(locations)
            }

            fn list(
                &self,
                prefix: Option<&Path>,
            ) -> futures::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>>
            {
                self.inner.list(prefix)
            }

            async fn list_with_delimiter(
                &self,
                prefix: Option<&Path>,
            ) -> object_store::Result<object_store::ListResult> {
                self.inner.list_with_delimiter(prefix).await
            }

            async fn copy_opts(
                &self,
                from: &Path,
                to: &Path,
                options: object_store::CopyOptions,
            ) -> object_store::Result<()> {
                self.inner.copy_opts(from, to, options).await
            }
        }
    }

    /// Everything the subscriber of [`capture_logs`] formatted.
    #[derive(Clone, Default)]
    struct Captured(std::sync::Arc<std::sync::Mutex<Vec<u8>>>);

    impl Captured {
        fn text(&self) -> String {
            String::from_utf8_lossy(&self.0.lock().expect("log buffer")).into_owned()
        }
    }

    impl std::io::Write for Captured {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            self.0.lock().expect("log buffer").extend_from_slice(buf);
            Ok(buf.len())
        }

        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    impl<'a> tracing_subscriber::fmt::MakeWriter<'a> for Captured {
        type Writer = Self;

        fn make_writer(&'a self) -> Self::Writer {
            self.clone()
        }
    }

    /// Capture this thread's logs, until the guard drops: a `#[tokio::test]`
    /// runs everything on this thread.
    fn capture_logs() -> (
        Captured,
        (tracing::subscriber::DefaultGuard, tracing::Dispatch),
    ) {
        let logs = Captured::default();
        let subscriber = tracing_subscriber::fmt()
            .with_writer(logs.clone())
            .with_ansi(false)
            .finish();
        // tracing-core's single-dispatcher callsite cache consults the
        // registering thread's default subscriber. Another test can register the
        // duplicate-identity event without this subscriber; a second dispatcher
        // makes its interest depend on all registered subscribers instead.
        let callsite_dispatch = tracing::Dispatch::new(tracing_subscriber::fmt().finish());
        (
            logs,
            (
                tracing::subscriber::set_default(subscriber),
                callsite_dispatch,
            ),
        )
    }
}
