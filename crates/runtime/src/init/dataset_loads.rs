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

//! Tracks the dataset loads that are still retrying, so a Spicepod change can
//! stop the load of a configuration it replaces or removes.
//!
//! `Runtime::load_dataset` retries a failed load for the life of the process.
//! Without a way to stop it, a load of a configuration that was later corrected
//! or removed keeps retrying, and the first attempt that succeeds registers the
//! old configuration over the one the Spicepod now declares (#1458).
//!
//! [`DatasetLoads::supersede`] cancels the loads of a dataset and then waits for
//! the attempt lock. `Runtime::load_dataset` drops its retry loop when its load
//! is cancelled, which drops any attempt in progress and releases the lock, so
//! once `supersede` returns no attempt of the replaced configuration is running
//! and none will start. It cannot register afterwards, even from a poll that was
//! already under way when the cancellation landed. The wait is bounded by how
//! long the superseded task takes to be polled once, not by the source: an
//! attempt stuck on a source that never answers is dropped, not waited for.
//!
//! Dropping an attempt part-way is what shutdown already does. An
//! `AcceleratedTable` the attempt built but had not registered aborts its
//! refresh tasks when dropped; one it had registered is the registration the
//! Spicepod change goes on to replace or remove, like any loaded dataset's.
//!
//! The one attempt that is waited for rather than dropped is a snapshot
//! dataset's restore of its first snapshot (`Runtime::resolve_snapshot_source`):
//! an archive is extracted on a blocking thread that dropping would not stop,
//! and that would go on writing after the locks keeping other restores out of
//! its files were released. `supersede` then waits for the restore to finish or
//! fail, and the load stops before it registers the dataset.

use std::{
    collections::{HashMap, HashSet},
    sync::Arc,
};

use app::App;
use datafusion::common::{ResolvedTableReference, TableReference};
use tokio::sync::{Mutex, OwnedMutexGuard};
use tokio_util::sync::CancellationToken;

use crate::datafusion::{TableInstance, resolve_table_reference};
use crate::otlp_datasets::OtlpSignal;

pub(crate) struct DatasetLoads {
    loads: parking_lot::Mutex<HashMap<ResolvedTableReference, Entry>>,
    // Only needed until startup takes its app snapshot. Applies after that
    // point are serialized with startup dispatch by the runtime's apply lock.
    before_startup: parking_lot::Mutex<Option<HashSet<ResolvedTableReference>>>,
    /// Datasets whose configuration was refused ([`DatasetLoads::refuse`]).
    refused: parking_lot::Mutex<HashSet<ResolvedTableReference>>,
    /// The spicepod names of the datasets whose definition was rejected before any load
    /// ([`DatasetLoads::reject_definitions`]).
    rejected: parking_lot::Mutex<HashSet<String>>,
    /// Datasets the Spicepod change being applied loads again or removes, until
    /// its app is installed ([`DatasetLoads::is_changing`]).
    changing: parking_lot::Mutex<HashSet<ResolvedTableReference>>,
    /// The app with the definition that stands for each dataset whose installed one was
    /// refused ([`DatasetLoads::stands`]).
    standing: parking_lot::Mutex<HashMap<ResolvedTableReference, Standing>>,
    /// Publish a change of definition or refusal only with its app.
    pending: parking_lot::Mutex<HashMap<ResolvedTableReference, DefinitionChange>>,
    /// How many of those have been installed for each dataset
    /// ([`DatasetLoads::replacements`]).
    replacements: parking_lot::Mutex<HashMap<ResolvedTableReference, u64>>,
}

struct Standing {
    app: Arc<App>,
    // An accelerator that failed to open can recover. Only a configuration
    // refusal lets an export skip the requested store.
    configuration_refused: bool,
}

enum DefinitionChange {
    Replace,
    Retain(Standing),
}

/// A Spicepod change being applied, from [`DatasetLoads::begin_change`] until its
/// app is installed or it is given up.
pub(crate) struct DatasetChange(Arc<DatasetLoads>);

impl DatasetChange {
    /// The app of this change is installed.
    pub(crate) fn installed(self) {
        for (name, change) in self.0.pending.lock().drain() {
            match change {
                DefinitionChange::Replace => {
                    self.0.standing.lock().remove(&name);
                    *self.0.replacements.lock().entry(name).or_default() += 1;
                }
                DefinitionChange::Retain(retained) => {
                    self.0
                        .standing
                        .lock()
                        .entry(name)
                        .and_modify(|standing| {
                            standing.configuration_refused = retained.configuration_refused;
                        })
                        .or_insert(retained);
                }
            }
        }
    }
}

impl Drop for DatasetChange {
    fn drop(&mut self) {
        self.0.pending.lock().clear();
        self.0.changing.lock().clear();
    }
}

impl Default for DatasetLoads {
    fn default() -> Self {
        Self {
            loads: parking_lot::Mutex::new(HashMap::new()),
            before_startup: parking_lot::Mutex::new(Some(HashSet::new())),
            refused: parking_lot::Mutex::new(HashSet::new()),
            rejected: parking_lot::Mutex::new(HashSet::new()),
            changing: parking_lot::Mutex::new(HashSet::new()),
            standing: parking_lot::Mutex::new(HashMap::new()),
            pending: parking_lot::Mutex::new(HashMap::new()),
            replacements: parking_lot::Mutex::new(HashMap::new()),
        }
    }
}

/// The table that keeps serving while its replacement retries initialization,
/// and the app it was loaded from. The table identity is weak.
#[derive(Clone)]
pub(super) struct RetainedRegistration {
    pub(super) table: TableInstance,
    pub(super) app: Arc<App>,
}

struct Entry {
    /// Held for the whole of each load attempt. Shared by every load of the
    /// dataset, including one that begins after an earlier load was superseded,
    /// so a new load's first attempt still waits for an old attempt to finish.
    attempt_lock: Arc<Mutex<()>>,
    /// Cancelled when the loads sharing it are superseded.
    token: CancellationToken,
    /// Loads holding a [`DatasetLoad`] for this dataset; the entry is removed
    /// when the last one ends.
    active: usize,
    retained: Option<RetainedRegistration>,
    /// The OpenTelemetry signal each of those loads would register a table
    /// storing, by load, with the token that load was superseded through: a
    /// superseded load registers nothing, even before it is dropped.
    storing: HashMap<u64, (OtlpSignal, CancellationToken)>,
    /// The id of the next load of this dataset.
    next_load: u64,
}

/// One running load of a dataset, from [`DatasetLoads::begin`] until it is
/// dropped.
pub(crate) struct DatasetLoad {
    loads: Arc<DatasetLoads>,
    name: ResolvedTableReference,
    /// This load's id among the dataset's loads ([`Entry::storing`]).
    id: u64,
    attempt_lock: Arc<Mutex<()>>,
    token: CancellationToken,
    /// An apply kept the previous dataset's registration until this load can
    /// initialize its replacement. Other same-name tables do not qualify.
    pub(crate) retains_registration: bool,
}

impl DatasetLoads {
    /// Registers a load of `name`, whose table stores the OpenTelemetry signal
    /// `stores`, if any. A load that begins after an earlier one was superseded
    /// is not itself superseded.
    pub(crate) fn begin(
        self: &Arc<Self>,
        name: &TableReference,
        stores: Option<OtlpSignal>,
    ) -> DatasetLoad {
        let name = resolve_table_reference(name.clone());
        self.refused.lock().remove(&name);
        let mut loads = self.loads.lock();
        let entry = loads.entry(name.clone()).or_insert_with(|| Entry {
            attempt_lock: Arc::new(Mutex::new(())),
            token: CancellationToken::new(),
            active: 0,
            retained: None,
            storing: HashMap::new(),
            next_load: 0,
        });
        if entry.token.is_cancelled() {
            entry.token = CancellationToken::new();
            entry.retained = None;
        }
        entry.active += 1;
        let id = entry.next_load;
        entry.next_load += 1;
        if let Some(signal) = stores {
            entry.storing.insert(id, (signal, entry.token.clone()));
        }
        DatasetLoad {
            loads: Arc::clone(self),
            name,
            id,
            attempt_lock: Arc::clone(&entry.attempt_lock),
            token: entry.token.clone(),
            retains_registration: false,
        }
    }

    /// Queues a replacement for a registered dataset from the previous app.
    pub(super) fn begin_replacing(
        self: &Arc<Self>,
        name: &TableReference,
        stores: Option<OtlpSignal>,
        retained: Option<RetainedRegistration>,
    ) -> DatasetLoad {
        let mut load = self.begin(name, stores);
        load.retains_registration = true;
        if let Some(entry) = self.loads.lock().get_mut(&load.name) {
            entry.retained = retained;
        }
        load
    }

    /// Snapshot before cancellation, which can drop the last load and its entry.
    pub(super) fn retained_registration(
        &self,
        name: &TableReference,
    ) -> Option<RetainedRegistration> {
        self.loads
            .lock()
            .get(&resolve_table_reference(name.clone()))?
            .retained
            .clone()
    }

    /// Takes the names an apply touched before startup obtained the apply lock.
    /// The caller holds that lock through startup initialization and dispatch.
    pub(crate) fn take_before_startup(&self) -> HashSet<ResolvedTableReference> {
        self.before_startup.lock().take().unwrap_or_default()
    }

    /// Records that the configuration the spicepod gives `name` was refused: no attempt to
    /// load it can succeed, so none is retried. It holds until a load of `name` begins
    /// ([`Self::begin`]) or attempts it again ([`Self::attempting`]), which is how a
    /// configuration that changed is loaded. An edit that changes nothing a load reads loads
    /// nothing, so the configuration it leaves stays refused.
    pub(crate) fn refuse(&self, name: &TableReference) {
        self.refused
            .lock()
            .insert(resolve_table_reference(name.clone()));
    }

    /// Notes that an attempt to load `name` started, so whatever refusal an earlier attempt
    /// recorded no longer describes the configuration being loaded.
    pub(crate) fn attempting(&self, name: &TableReference) {
        self.refused
            .lock()
            .remove(&resolve_table_reference(name.clone()));
    }

    /// Whether the configuration the spicepod gives `name` was refused ([`Self::refuse`]).
    pub(crate) fn is_refused(&self, name: &TableReference) -> bool {
        self.refused
            .lock()
            .contains(&resolve_table_reference(name.clone()))
    }

    /// Whether the requested configuration cannot load. When a different
    /// definition stands, its loads cannot decide this. Otherwise a running
    /// load decides its own outcome, since a refusal may come from the
    /// configuration it replaces (such as a delayed first query).
    pub(crate) fn refuses(&self, name: &TableReference) -> bool {
        let configuration_refused = self
            .standing
            .lock()
            .get(&resolve_table_reference(name.clone()))
            .map(|standing| standing.configuration_refused);
        configuration_refused.unwrap_or_else(|| !self.is_active(name) && self.is_refused(name))
    }

    /// Records `names`, the spicepod names of the datasets the app being applied defines but
    /// that are rejected before any load (an invalid setting, a name the runtime does not
    /// take), in place of the previous app's. Such a definition never loads, whatever an
    /// earlier definition's load does, until the spicepod changes it.
    pub(crate) fn reject_definitions(&self, names: HashSet<String>) {
        *self.rejected.lock() = names;
    }

    /// Whether the dataset the spicepod names `name` has a definition that was rejected
    /// before any load ([`Self::reject_definitions`]).
    pub(crate) fn rejects(&self, name: &str) -> bool {
        self.rejected.lock().contains(name)
    }

    /// Whether a load of `name` that has not been superseded may still register a table that
    /// stores `signal`: one queued, attempting, or still retrying.
    pub(crate) fn may_register_store(&self, name: &TableReference, signal: OtlpSignal) -> bool {
        self.loads
            .lock()
            .get(&resolve_table_reference(name.clone()))
            .is_some_and(|entry| {
                entry
                    .storing
                    .values()
                    .any(|(stores, token)| *stores == signal && !token.is_cancelled())
            })
    }

    /// Whether a load has already been queued, including one still retrying.
    pub(crate) fn is_active(&self, name: &TableReference) -> bool {
        self.loads
            .lock()
            .contains_key(&resolve_table_reference(name.clone()))
    }

    /// Starts applying a Spicepod change. The caller holds the runtime's apply
    /// lock, and calls [`DatasetChange::installed`] once the change's app is.
    pub(crate) fn begin_change(self: &Arc<Self>) -> DatasetChange {
        DatasetChange(Arc::clone(self))
    }

    /// Records that a Spicepod change to `name` was refused, so the definition `app` has
    /// for it stands, unless an earlier one already does.
    pub(crate) fn stands(
        &self,
        name: &TableReference,
        app: &Arc<App>,
        configuration_refused: bool,
    ) {
        self.pending.lock().insert(
            resolve_table_reference(name.clone()),
            DefinitionChange::Retain(Standing {
                app: Arc::clone(app),
                configuration_refused,
            }),
        );
    }

    /// Records that the Spicepod change being applied replaces the definition of `name`
    /// or removes it. One given up before its app is installed replaces nothing.
    pub(crate) fn replaced(&self, name: &TableReference) {
        self.pending.lock().insert(
            resolve_table_reference(name.clone()),
            DefinitionChange::Replace,
        );
    }

    /// How many installed Spicepod changes have replaced the definition of `name` or
    /// removed it.
    pub(crate) fn replacements(&self, name: &TableReference) -> u64 {
        self.replacements
            .lock()
            .get(&resolve_table_reference(name.clone()))
            .copied()
            .unwrap_or_default()
    }

    /// The app with the definition that stands for `name`, if the installed one was
    /// refused ([`Self::stands`]).
    pub(crate) fn standing(&self, name: &TableReference) -> Option<Arc<App>> {
        self.standing
            .lock()
            .get(&resolve_table_reference(name.clone()))
            .map(|standing| Arc::clone(&standing.app))
    }

    /// Notes that the Spicepod change being applied replaces or removes the table of
    /// `name`, for one that does so before it supersedes the loads of `name`.
    pub(crate) fn mark_changing(&self, name: &TableReference) {
        self.changing
            .lock()
            .insert(resolve_table_reference(name.clone()));
    }

    /// Whether a Spicepod change being applied loads `name` again or removes it.
    /// Its table may be replaced already, while the installed app still has the
    /// old definition.
    pub(crate) fn is_changing(&self, name: &TableReference) -> bool {
        self.changing
            .lock()
            .contains(&resolve_table_reference(name.clone()))
    }

    /// Stops every running load of `name`, and returns once none of them is
    /// attempting or will attempt again. Returns whether a load was running: a
    /// load still retrying never registered the dataset, so the configuration
    /// that replaces it has nothing to update and must be loaded instead. A
    /// no-op returning `false` when `name` has no load running.
    pub(crate) async fn supersede(&self, name: &TableReference) -> bool {
        let name = resolve_table_reference(name.clone());
        if let Some(before_startup) = self.before_startup.lock().as_mut() {
            before_startup.insert(name.clone());
        }
        self.changing.lock().insert(name.clone());
        let Some((attempt_lock, token)) = self
            .loads
            .lock()
            .get(&name)
            .map(|entry| (Arc::clone(&entry.attempt_lock), entry.token.clone()))
        else {
            return false;
        };
        token.cancel();
        // Released when the superseded load drops the attempt it was running.
        let _no_attempt_running = attempt_lock.lock().await;
        true
    }
}

impl DatasetLoad {
    /// Waits for the dataset's attempt lock and returns it, or `None` if this
    /// load was superseded. The attempt must hold the guard until it ends.
    pub(crate) async fn start_attempt(&self) -> Option<OwnedMutexGuard<()>> {
        let guard = Arc::clone(&self.attempt_lock).lock_owned().await;
        (!self.token.is_cancelled()).then_some(guard)
    }

    /// Resolves when this load is superseded. The load must then be dropped,
    /// together with any attempt it is running: [`DatasetLoads::supersede`]
    /// waits for that attempt's guard. An attempt whose work cannot be dropped
    /// part-way finishes it instead, and must not register what it built.
    pub(crate) async fn superseded(&self) {
        self.token.cancelled().await;
    }

    /// Whether this load has been superseded.
    pub(crate) fn is_superseded(&self) -> bool {
        self.token.is_cancelled()
    }
}

impl Drop for DatasetLoad {
    fn drop(&mut self) {
        let mut loads = self.loads.loads.lock();
        if let Some(entry) = loads.get_mut(&self.name) {
            entry.active = entry.active.saturating_sub(1);
            entry.storing.remove(&self.id);
            if entry.active == 0 {
                loads.remove(&self.name);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A definition stands until a change that replaces it is installed, and a refusal
    /// after another keeps the first.
    #[test]
    fn a_definition_stands_until_a_change_that_replaces_it_is_installed() {
        let loads = Arc::new(DatasetLoads::default());
        let name = TableReference::bare("orders");
        let [first, second] =
            ["first", "second"].map(|app| Arc::new(app::AppBuilder::new(app).build()));
        let standing = || loads.standing(&name).map(|app| app.name.clone());

        let change = loads.begin_change();
        loads.stands(&name, &first, true);
        change.installed();
        loads.attempting(&name);
        assert!(loads.refuses(&name));
        let abandoned = loads.begin_change();
        loads.stands(&name, &second, false);
        drop(abandoned);
        assert!(loads.refuses(&name));
        let change = loads.begin_change();
        loads.stands(&name, &second, false);
        change.installed();
        assert!(!loads.refuses(&name));
        assert_eq!(standing().as_deref(), Some("first"));

        let given_up = loads.begin_change();
        loads.replaced(&name);
        drop(given_up);
        loads.begin_change().installed();
        assert_eq!(standing().as_deref(), Some("first"));
        assert_eq!(loads.replacements(&name), 0);

        let change = loads.begin_change();
        loads.replaced(&name);
        change.installed();
        assert_eq!(standing(), None);
        assert_eq!(loads.replacements(&name), 1);
    }
    use std::{future::Future, time::Duration};

    fn name(table: &str) -> TableReference {
        TableReference::bare(table)
    }

    /// OpenTelemetry routing skips a refused dataset and waits for any other that is not
    /// loaded, so a refusal left in place while a new configuration loads would acknowledge
    /// exports that dataset never stores.
    #[test]
    fn a_refusal_lasts_until_the_dataset_is_loaded_again() {
        let loads = Arc::new(DatasetLoads::default());
        let spans = name("spans");
        let qualified = TableReference::partial("public", "spans");
        assert!(!loads.is_refused(&spans), "nothing is refused at first");

        loads.refuse(&spans);
        assert!(
            loads.is_refused(&qualified),
            "a refusal holds for every way of naming the dataset"
        );
        assert!(
            !loads.is_refused(&name("logs")),
            "a refusal holds for its dataset only"
        );
        assert!(
            loads.is_refused(&spans),
            "reading a refusal does not clear it"
        );

        let load = loads.begin(&spans, None);
        assert!(
            !loads.is_refused(&spans),
            "a load that begins clears the refusal"
        );
        loads.refuse(&spans);
        drop(load);
        assert!(
            loads.is_refused(&spans),
            "a refusal recorded by a load outlives the load"
        );

        loads.attempting(&qualified);
        assert!(
            !loads.is_refused(&spans),
            "another attempt to load the dataset clears the refusal"
        );
    }

    /// A refusal is trusted only once no load of the dataset runs: one recorded while a load
    /// runs may come from the configuration that load replaces, and that load decides.
    #[test]
    fn a_refusal_is_trusted_only_while_no_load_runs() {
        let loads = Arc::new(DatasetLoads::default());
        let spans = name("spans");
        let load = loads.begin(&spans, None);
        loads.refuse(&spans);
        assert!(loads.is_refused(&spans));
        assert!(
            !loads.refuses(&spans),
            "a refusal recorded while a load runs is not trusted"
        );
        drop(load);
        assert!(
            loads.refuses(&spans),
            "once no load runs, the refusal stands"
        );
        assert!(!loads.refuses(&name("logs")));
    }

    /// Whether a running load may register a table storing a signal, which holds that signal's
    /// exports back while the definition the spicepod now gives the dataset was rejected.
    #[test]
    fn a_load_may_register_a_store_only_of_its_signal_until_it_ends_or_is_superseded() {
        let loads = Arc::new(DatasetLoads::default());
        let spans = name("spans");
        assert!(
            !loads.may_register_store(&spans, OtlpSignal::Traces),
            "no load runs at first"
        );
        let other = loads.begin(&spans, None);
        assert!(
            !loads.may_register_store(&spans, OtlpSignal::Traces),
            "a load whose table stores no signal registers no store"
        );
        let traces = loads.begin(&spans, Some(OtlpSignal::Traces));
        assert!(loads.may_register_store(&spans, OtlpSignal::Traces));
        assert!(
            loads.may_register_store(
                &TableReference::full("spice", "public", "spans"),
                OtlpSignal::Traces
            ),
            "a qualified name is the same dataset"
        );
        assert!(!loads.may_register_store(&spans, OtlpSignal::Logs));
        assert!(!loads.may_register_store(&name("logs"), OtlpSignal::Traces));
        drop(traces);
        assert!(
            !loads.may_register_store(&spans, OtlpSignal::Traces),
            "a load that ended registers nothing more"
        );
        let traces = loads.begin(&spans, Some(OtlpSignal::Traces));
        assert!(loads.may_register_store(&spans, OtlpSignal::Traces));
        drop(other);
        drop(traces);
        assert!(!loads.is_active(&spans));
    }

    #[tokio::test]
    async fn a_superseded_load_registers_no_store() {
        let loads = Arc::new(DatasetLoads::default());
        let spans = name("spans");
        let load = loads.begin(&spans, Some(OtlpSignal::Traces));
        assert!(loads.may_register_store(&spans, OtlpSignal::Traces));
        assert!(loads.supersede(&spans).await, "the load was running");
        assert!(
            !loads.may_register_store(&spans, OtlpSignal::Traces),
            "a superseded load registers nothing, even before it is dropped"
        );
        let logs = loads.begin(&spans, Some(OtlpSignal::Logs));
        assert!(loads.may_register_store(&spans, OtlpSignal::Logs));
        assert!(
            !loads.may_register_store(&spans, OtlpSignal::Traces),
            "a load that begins after a superseded one does not revive its signal"
        );
        drop(load);
        assert!(loads.may_register_store(&spans, OtlpSignal::Logs));
        drop(logs);
        assert!(!loads.is_active(&spans));
    }

    /// A rejected definition is named as the spicepod names it, so one whose name is not a
    /// dataset name is rejected too, and each app's rejections replace the previous app's.
    #[test]
    fn an_app_s_rejected_definitions_replace_the_previous_app_s() {
        let loads = DatasetLoads::default();
        assert!(!loads.rejects("spans"), "nothing is rejected at first");
        loads.reject_definitions(HashSet::from([
            "spans".to_string(),
            "spice.public.qualified".to_string(),
        ]));
        assert!(loads.rejects("spans"));
        assert!(loads.rejects("spice.public.qualified"));
        assert!(!loads.rejects("logs"));
        loads.reject_definitions(HashSet::from(["logs".to_string()]));
        assert!(
            !loads.rejects("spans"),
            "a definition the next app accepts is no longer rejected"
        );
        assert!(loads.rejects("logs"));
    }

    #[tokio::test]
    async fn a_superseded_load_attempts_no_more() {
        let loads = Arc::new(DatasetLoads::default());
        let load = loads.begin(&name("t"), None);
        drop(
            load.start_attempt()
                .await
                .expect("the first attempt starts"),
        );

        assert!(
            loads.supersede(&name("t")).await,
            "superseding a running load reports that it stopped one"
        );

        assert!(
            load.start_attempt().await.is_none(),
            "a superseded load must not start another attempt"
        );
        tokio::time::timeout(Duration::from_secs(1), load.superseded())
            .await
            .expect("a superseded load must be told so");
    }

    /// What `Runtime::load_dataset` does with a load: attempts run under the
    /// guard, and the whole retry loop is dropped once the load is superseded.
    fn spawn_load(
        load: DatasetLoad,
        attempt: impl Future<Output = ()> + Send + 'static,
    ) -> tokio::task::JoinHandle<bool> {
        tokio::spawn(async move {
            let attempt_loop = async {
                let Some(_attempt) = load.start_attempt().await else {
                    return false;
                };
                attempt.await;
                true
            };
            tokio::select! {
                completed = attempt_loop => completed,
                () = load.superseded() => false,
            }
        })
    }

    /// The source that accepts a connection and never answers: superseding its
    /// load must not wait for it, or the apply that supersedes it never returns.
    #[tokio::test]
    async fn supersede_drops_an_attempt_that_never_returns() {
        let loads = Arc::new(DatasetLoads::default());
        let load = spawn_load(loads.begin(&name("t"), None), std::future::pending());
        tokio::task::yield_now().await;

        tokio::time::timeout(Duration::from_secs(5), loads.supersede(&name("t")))
            .await
            .expect("superseding a stuck attempt must not wait for its source");
        assert!(
            !load.await.expect("the load does not panic"),
            "the stuck attempt must not complete"
        );
    }

    /// An attempt that has not yet reached the point it registers at is dropped,
    /// so its registration never happens.
    #[tokio::test]
    async fn a_superseded_attempt_never_reaches_its_registration() {
        let loads = Arc::new(DatasetLoads::default());
        let registered = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let (release, released) = tokio::sync::oneshot::channel::<()>();
        let load = spawn_load(loads.begin(&name("t"), None), {
            let registered = Arc::clone(&registered);
            async move {
                let _ = released.await;
                registered.store(true, std::sync::atomic::Ordering::SeqCst);
            }
        });
        tokio::task::yield_now().await;

        loads.supersede(&name("t")).await;
        let _ = release.send(());

        assert!(!load.await.expect("the load does not panic"));
        assert!(
            !registered.load(std::sync::atomic::Ordering::SeqCst),
            "a superseded attempt must not register its configuration"
        );
    }

    #[tokio::test]
    async fn a_load_begun_after_supersede_runs() {
        let loads = Arc::new(DatasetLoads::default());
        let old = loads.begin(&name("t"), None);
        loads.supersede(&name("t")).await;

        let new = loads.begin(&name("t"), None);
        assert!(
            new.start_attempt().await.is_some(),
            "the load of the new configuration must not inherit the old one's cancellation"
        );
        assert!(old.start_attempt().await.is_none());
    }

    #[tokio::test]
    async fn supersede_reaches_every_running_load_and_only_that_dataset() {
        let loads = Arc::new(DatasetLoads::default());
        let first = loads.begin(&name("t"), None);
        let second = loads.begin(&name("t"), None);
        let other = loads.begin(&name("u"), None);

        loads.supersede(&name("t")).await;

        assert!(first.start_attempt().await.is_none());
        assert!(second.start_attempt().await.is_none());
        assert!(
            other.start_attempt().await.is_some(),
            "superseding one dataset must not stop another's load"
        );
    }

    #[tokio::test]
    async fn names_are_resolved_before_they_are_compared() {
        let loads = Arc::new(DatasetLoads::default());
        let load = loads.begin(&name("t"), None);

        loads
            .supersede(&TableReference::full("spice", "public", "t"))
            .await;

        assert!(load.start_attempt().await.is_none());
    }

    #[tokio::test]
    async fn the_entry_is_removed_when_the_last_load_ends() {
        let loads = Arc::new(DatasetLoads::default());
        let first = loads.begin(&name("t"), None);
        let second = loads.begin(&name("t"), None);
        drop(first);
        assert_eq!(loads.loads.lock().len(), 1);
        drop(second);
        assert!(loads.loads.lock().is_empty());

        // With nothing running, superseding is a no-op and a later load is unaffected.
        assert!(
            !loads.supersede(&name("t")).await,
            "with no load running there is nothing to stop"
        );
        let later = loads.begin(&name("t"), None);
        assert!(later.start_attempt().await.is_some());
    }
}
