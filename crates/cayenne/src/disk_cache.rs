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

//! The node's warm tier for the data files Cayenne keeps in an object-store
//! location: local-disk copies of those files' blocks, one [`NodeCache`] per
//! process, shared by every table whose data is there. The location keeps
//! every byte, so losing the warm tier loses no data.
//!
//! The runtime registers how to open the warm tier, or that it holds nothing;
//! the first object-native catalog opens it, and concurrent catalogs wait for
//! that same attempt. The
//! accelerator wraps the location's data store with it, and each table keeps
//! what the warm tier holds of it in step with its committed state (see
//! `CayenneTableProvider::reconcile_disk_cache`).

use std::fmt;
use std::future::Future;
use std::path::PathBuf;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use futures::FutureExt;
use futures::future::{BoxFuture, Shared};
use object_store::ObjectStore;
use object_store::path::Path;
use object_store_cache::{Cacheable, NodeCache};
use parking_lot::{Mutex, RwLock};
use tokio::sync::{Notify, OnceCell};
use tokio_util::sync::CancellationToken;

use crate::CAYENNE_DOCS_URL as CAYENNE_DOCS;
use crate::dataset_storage::DataFileKind;

/// How often cache errors since the last report are reported, at most once.
const ERROR_REPORT_PERIOD: Duration = Duration::from_secs(60);

/// The least time a shutdown gives the cache to close, however little of its
/// timeout is left: closing writes one index file.
const CLOSE_FLOOR: Duration = Duration::from_secs(1);

/// How long the accelerator's shutdown gives the cache to close: the runtime's
/// default shutdown timeout (`RUNTIME_DEFAULT_SHUTDOWN_TIMEOUT`, 30 s). A clean
/// close takes milliseconds; the bound only stops a stuck disk from hanging
/// shutdown.
pub const CLOSE_AT_SHUTDOWN: Duration = Duration::from_secs(30);

/// How often a table's failed reconciliation rounds are reported, at most once.
const RECONCILE_WARN_PERIOD: Duration = Duration::from_secs(60);

struct Installed {
    cache: Arc<NodeCache>,
    dir: PathBuf,
    /// The `runtime.state.location` whose data files the cache holds.
    location: String,
    /// Cancelled once, by [`close_process_disk_cache`] under the write lock of
    /// [`PROCESS_DISK_CACHE`].
    closed: CancellationToken,
    /// The error reporter, which holds the cache: the close waits for it, so
    /// the directory lock goes with the runtime's last reference.
    reporter: Mutex<Option<tokio::task::JoinHandle<()>>>,
}

/// The process's disk cache. A runtime's shutdown closes it and takes it out,
/// and the next runtime that installs one replaces it.
static PROCESS_DISK_CACHE: RwLock<Option<Arc<Installed>>> = RwLock::new(None);

type OpenFuture = Pin<Box<dyn Future<Output = ()> + Send + 'static>>;
type Opener = Box<dyn FnOnce() -> OpenFuture + Send + 'static>;

enum DeferredAction {
    Open(Opener),
    Report(String),
    /// The warm tier holds nothing, and its line was logged at startup.
    HoldNothing,
}

struct DeferredState {
    action: Option<DeferredAction>,
    /// The open, once started: a task of its own, so a caller that stops
    /// waiting cannot cancel it, and every caller waits for that one.
    opening: Option<Shared<BoxFuture<'static, ()>>>,
    closed: bool,
}

struct Deferred {
    /// Set once the action has run. The cache is read afresh on every call,
    /// so a cache closed since then is never returned.
    initialized: OnceCell<()>,
    state: Mutex<DeferredState>,
    /// Whether the warm tier is known to hold nothing unless a cache is
    /// installed: from the start for a registration that holds nothing, and
    /// once its opener has finished, installing a cache or not, for one that
    /// opens.
    settled: Arc<AtomicBool>,
}

/// Sets its flag when dropped: when the opener it is moved into finishes,
/// panics or is cancelled.
struct SetOnDrop(Arc<AtomicBool>);

impl Drop for SetOnDrop {
    fn drop(&mut self) {
        self.0.store(true, Ordering::Release);
    }
}

impl Deferred {
    fn new(action: DeferredAction) -> Self {
        let settled = !matches!(action, DeferredAction::Open(_));
        Self {
            initialized: OnceCell::new(),
            state: Mutex::new(DeferredState {
                action: Some(action),
                opening: None,
                closed: false,
            }),
            settled: Arc::new(AtomicBool::new(settled)),
        }
    }

    fn is_closed(&self) -> bool {
        self.state.lock().closed
    }

    async fn initialize(&self) -> Option<Arc<NodeCache>> {
        self.initialized
            .get_or_init(|| async {
                let (report, opening) = {
                    let mut state = self.state.lock();
                    let action = if state.closed {
                        None
                    } else {
                        state.action.take()
                    };
                    let report = match action {
                        Some(DeferredAction::Open(opener)) => {
                            let settled = SetOnDrop(Arc::clone(&self.settled));
                            let open = opener();
                            let task = tokio::spawn(async move {
                                let _settled = settled;
                                open.await;
                            });
                            state.opening = Some(
                                async move {
                                    // A failed open leaves the cache off, as
                                    // `process_disk_cache` then reports.
                                    let _ = task.await;
                                }
                                .boxed()
                                .shared(),
                            );
                            None
                        }
                        Some(DeferredAction::Report(message)) => Some(message),
                        Some(DeferredAction::HoldNothing) | None => None,
                    };
                    (report, state.opening.clone())
                };
                if let Some(message) = report {
                    tracing::info!("{message}");
                }
                if let Some(opening) = opening {
                    opening.await;
                }
            })
            .await;
        process_disk_cache()
    }

    /// Stops an open that has not started, or waits for the one running.
    async fn close(&self) {
        let opening = {
            let mut state = self.state.lock();
            state.closed = true;
            state.action = None;
            state.opening.clone()
        };
        if let Some(opening) = opening {
            opening.await;
        }
    }
}

/// The lazy action for the process's disk cache. A closed action is replaced
/// by the next runtime; an active action is kept for a second runtime in the
/// same process.
static DEFERRED_PROCESS_DISK_CACHE: RwLock<Option<Arc<Deferred>>> = RwLock::new(None);

fn register_deferred(action: DeferredAction) -> bool {
    if process_disk_cache().is_some() {
        return false;
    }
    let mut current = DEFERRED_PROCESS_DISK_CACHE.write();
    if current
        .as_ref()
        .is_some_and(|deferred| !deferred.is_closed())
    {
        return false;
    }
    *current = Some(Arc::new(Deferred::new(action)));
    true
}

/// Register how the first object-native catalog opens the process's disk
/// cache. Returns false when this process already has an open cache or an
/// active registration.
pub fn register_opener<F, Fut>(opener: F) -> bool
where
    F: FnOnce() -> Fut + Send + 'static,
    Fut: Future<Output = ()> + Send + 'static,
{
    register_deferred(DeferredAction::Open(Box::new(move || Box::pin(opener()))))
}

/// Register an INFO line for the first object-native catalog instead of an
/// opener: the warm tier holds nothing, for the reason it gives. Returns false
/// when this process already has an open cache or an active registration.
#[must_use]
pub fn register_deferred_info(message: String) -> bool {
    register_deferred(DeferredAction::Report(message))
}

/// Register that the warm tier holds nothing, its reason already logged.
/// Returns false when this process already has an open cache or an active
/// registration.
#[must_use]
pub fn register_holds_nothing() -> bool {
    register_deferred(DeferredAction::HoldNothing)
}

/// Make `cache`, opened in `dir` for the data in `location`, the process's
/// disk cache, and start reporting its errors. Returns false, and closes
/// `cache` instead, when an open cache is installed already (a second runtime
/// in one process keeps the first one's) or the runtime that registered the
/// open has shut down (an open that outlived the shutdown's wait). A closed
/// cache is replaced. Warns when the open dropped cache files that failed
/// their checks, or could not write the index of cache files it kept.
pub fn install(cache: Arc<NodeCache>, dir: PathBuf, location: String) -> bool {
    let stats = cache.stats();
    let shown = dir.display().to_string();
    if let Some(message) = quarantine_warning(&shown, stats.quarantined_slabs, stats.slabs_at_open)
    {
        tracing::warn!("{message}");
    }
    if let Some(message) =
        unindexed_warning(&shown, stats.unindexed_slabs, cache.last_error().as_deref())
    {
        tracing::warn!("{message}");
    }
    let installed = Arc::new(Installed {
        cache,
        dir,
        location,
        closed: CancellationToken::new(),
        reporter: Mutex::new(None),
    });
    {
        let mut current = PROCESS_DISK_CACHE.write();
        // Read under the write lock: a shutdown marks the registration closed
        // before it takes the installed cache out, so a cache installed here
        // is either refused now or closed by that shutdown.
        let shut_down = DEFERRED_PROCESS_DISK_CACHE
            .read()
            .as_ref()
            .is_some_and(|deferred| deferred.is_closed());
        if shut_down
            || current
                .as_ref()
                .is_some_and(|open| !open.closed.is_cancelled())
        {
            drop(current);
            close_refused(Arc::clone(&installed.cache));
            return false;
        }
        *current = Some(Arc::clone(&installed));
    }
    if let Ok(runtime) = tokio::runtime::Handle::try_current() {
        let reporter = runtime.spawn(report_errors(Arc::clone(&installed)));
        *installed.reporter.lock() = Some(reporter);
    }
    true
}

/// Closes a cache `install` refused, in the background, so the slab it was
/// writing is sealed and the directory lock goes with its last reference.
fn close_refused(cache: Arc<NodeCache>) {
    if let Ok(runtime) = tokio::runtime::Handle::try_current() {
        runtime.spawn(async move {
            let _ = cache.close().await;
        });
    }
}

/// The process's disk cache, when an open one is installed.
#[must_use]
pub fn process_disk_cache() -> Option<Arc<NodeCache>> {
    PROCESS_DISK_CACHE
        .read()
        .as_ref()
        .filter(|installed| !installed.closed.is_cancelled())
        .map(|installed| Arc::clone(&installed.cache))
}

/// What the process's warm tier publishes in its metrics.
#[derive(Debug, Clone)]
pub enum ProcessDiskCacheMetrics {
    /// The warm tier applies but holds nothing: it was registered as holding
    /// nothing, or its open finished without installing a cache.
    HoldsNothing,
    /// The open cache's statistics.
    HoldsData(Box<object_store_cache::NodeCacheStats>),
}

/// The process's warm tier as its metrics report it: the open cache's
/// statistics; [`ProcessDiskCacheMetrics::HoldsNothing`] while a runtime that
/// has not shut down registered a warm tier that holds nothing, or whose open
/// finished without installing a cache; `None` before that open finishes, and
/// where no runtime registered a warm tier, as where it does not apply.
#[must_use]
pub fn process_disk_cache_metrics() -> Option<ProcessDiskCacheMetrics> {
    // The flag before the cache: an open that installs its cache and settles
    // between the two reads is then seen as holding data, not nothing.
    let deferred = DEFERRED_PROCESS_DISK_CACHE.read().as_ref().map(Arc::clone);
    let settled = deferred
        .as_ref()
        .is_some_and(|deferred| deferred.settled.load(Ordering::Acquire));
    if let Some(cache) = process_disk_cache() {
        return Some(ProcessDiskCacheMetrics::HoldsData(Box::new(cache.stats())));
    }
    deferred
        .filter(|deferred| settled && !deferred.is_closed())
        .map(|_| ProcessDiskCacheMetrics::HoldsNothing)
}

/// Open the process's disk cache on the first call, or wait for the opening
/// already started by another caller. When the registered action only reports
/// why the cache is off, report it once and return `None`.
pub async fn process_disk_cache_or_open() -> Option<Arc<NodeCache>> {
    if let Some(cache) = process_disk_cache() {
        return Some(cache);
    }
    let deferred = DEFERRED_PROCESS_DISK_CACHE
        .read()
        .as_ref()
        .map(Arc::clone)?;
    deferred.initialize().await
}

/// Close the process's disk cache, once, giving it `within` (at least
/// [`CLOSE_FLOOR`]): running entry writes finish, and the slab
/// being written is sealed so the next start does not rescan it. Reads keep
/// working afterwards, without filling the cache. An open still running gets
/// the same `within`; one that has not finished by then is left unclosed, and
/// the next start rescans its last file.
pub async fn close_process_disk_cache(within: Duration) {
    let deadline = tokio::time::Instant::now() + within;
    let deferred = DEFERRED_PROCESS_DISK_CACHE.read().as_ref().map(Arc::clone);
    if let Some(deferred) = deferred {
        let _ = tokio::time::timeout_at(deadline, deferred.close()).await;
    }
    // Taken out of the process, so the directory lock goes with the last
    // reference and a later runtime can open the same directory again.
    let installed = {
        let mut current = PROCESS_DISK_CACHE.write();
        let Some(installed) = current.take() else {
            return;
        };
        if installed.closed.is_cancelled() {
            return;
        }
        installed.closed.cancel();
        installed
    };
    let within = deadline
        .saturating_duration_since(tokio::time::Instant::now())
        .max(CLOSE_FLOOR);
    let dir = installed.dir.display().to_string();
    let deadline = tokio::time::Instant::now() + within;
    match tokio::time::timeout_at(deadline, installed.cache.close()).await {
        Ok(Ok(())) => {}
        Ok(Err(error)) => tracing::warn!("{}", close_failure_warning(&dir, &error.to_string())),
        Err(_) => tracing::warn!("{}", close_timeout_warning(&dir, within)),
    }
    // The reporter holds the cache until it sees the close: awaited after the
    // close, in what is left of `within`, so a reporter on a runtime that is
    // not polling it delays only the directory's release and warns nothing.
    let reporter = installed.reporter.lock().take();
    if let Some(reporter) = reporter {
        let _ = tokio::time::timeout_at(deadline, reporter).await;
    }
}

/// The folder of the block files inside the warm tier's root `dir`.
fn blocks_dir(dir: &str) -> String {
    std::path::Path::new(dir)
        .join(object_store_cache::BLOCKS_DIR)
        .display()
        .to_string()
}

/// The WARN for an open that dropped `dropped` of the `total` cache files it
/// found in the blocks folder of the warm tier at `dir`, or `None` when it dropped none.
fn quarantine_warning(dir: &str, dropped: u64, total: u64) -> Option<String> {
    (dropped > 0).then(|| {
        let dir = blocks_dir(dir);
        format!(
            "The Cayenne warm tier dropped {dropped} of {total} files in '{dir}' at startup because they failed their checks, so their data will be read from the object store again. See: {CAYENNE_DOCS}"
        )
    })
}

/// The WARN for an open that could not write the index of `count` cache
/// files it kept in the blocks folder of the warm tier at `dir`, or `None` when it wrote every one.
fn unindexed_warning(dir: &str, count: u64, cause: Option<&str>) -> Option<String> {
    (count > 0).then(|| {
        let root = dir;
        let dir = blocks_dir(dir);
        let cause = cause.unwrap_or("unknown");
        let (files, them, it) = if count == 1 {
            ("file", "that file", "it")
        } else {
            ("files", "those files", "them")
        };
        format!(
            "The Cayenne warm tier failed to write the index of {count} {files} in '{dir}' at startup, so it serves {them} from a scan of {its} contents, and every start scans {it} again, which takes longer. Check the disk that holds '{root}'. Cause: {cause}. See: {CAYENNE_DOCS}",
            its = if count == 1 { "its" } else { "their" },
        )
    })
}

/// The WARN for a close that failed with `cause`.
fn close_failure_warning(dir: &str, cause: &str) -> String {
    format!(
        "The Cayenne warm tier at '{dir}' failed to close cleanly, so the next start rescans its last file and takes longer; no data is lost. Cause: {cause}. See: {CAYENNE_DOCS}"
    )
}

/// The WARN for a close that did not finish within `waited`.
fn close_timeout_warning(dir: &str, waited: Duration) -> String {
    format!(
        "The Cayenne warm tier at '{dir}' failed to close within {:.1} s of shutdown, so the next start rescans its last file and takes longer; no data is lost. See: {CAYENNE_DOCS}",
        waited.as_secs_f64()
    )
}

/// Until `installed` is closed: one WARN, once, as soon as it turns itself
/// off, and every minute one WARN when it had errors or block reads that
/// timed out since the last one.
async fn report_errors(installed: Arc<Installed>) {
    // Errors counted at open were logged by `install`.
    let at_open = installed.cache.stats();
    let mut reported = at_open.read_errors + at_open.fill_errors + at_open.evict_errors;
    let mut reported_timeouts = at_open.lookup_timeouts;
    let mut reported_off = false;
    let dir = installed.dir.display().to_string();
    let mut every_period = tokio::time::interval_at(
        tokio::time::Instant::now() + ERROR_REPORT_PERIOD,
        ERROR_REPORT_PERIOD,
    );
    loop {
        tokio::select! {
            () = installed.closed.cancelled() => return,
            () = installed.cache.turned_off(), if !reported_off => {
                if let Some((_, cause)) = installed.cache.disabled().into_iter().next() {
                    reported_off = true;
                    tracing::warn!("{}", turned_off_warning(&installed.location, &dir, &cause));
                }
                continue;
            }
            _ = every_period.tick() => {}
        }
        let stats = installed.cache.stats();
        let errors = stats.read_errors + stats.fill_errors + stats.evict_errors;
        if let Some(message) = minute_warning(
            &dir,
            errors.saturating_sub(reported),
            stats.lookup_timeouts.saturating_sub(reported_timeouts),
            installed.cache.last_error().as_deref(),
        ) {
            tracing::warn!("{message}");
        }
        reported = errors;
        reported_timeouts = stats.lookup_timeouts;
    }
}

/// The cause a minute's WARN gives when the last error left none: a byte
/// range the warm tier held failed its checksum.
const UNVERIFIED_RANGE: &str = "a byte range in the warm tier did not verify";

/// The WARN for `count` warm tier errors in the last report period. An error
/// can come from reading, storing or removing blocks; only a failed read goes
/// to the object store.
fn errors_warning(dir: &str, count: u64, cause: Option<&str>) -> String {
    let cause = cause.unwrap_or(UNVERIFIED_RANGE);
    let errors = if count == 1 { "error" } else { "errors" };
    format!(
        "The Cayenne warm tier at '{dir}' had {count} {errors} in the last minute (reading, storing or removing blocks), so the reads it could not serve went to the object store: results are unchanged, but those queries were slower. Check the disk that holds '{dir}'. Last cause: {cause}. See: {CAYENNE_DOCS}"
    )
}

/// The once-a-minute WARN for `errors` cache errors and `timeouts` block
/// reads the disk did not return in time in the last minute, or `None` when
/// there were neither. `cause` is the last error's, shown when there were
/// errors.
fn minute_warning(dir: &str, errors: u64, timeouts: u64, cause: Option<&str>) -> Option<String> {
    if timeouts == 0 {
        return (errors > 0).then(|| errors_warning(dir, errors, cause));
    }
    let plural = |n: u64, one: &str, many: &str| if n == 1 { one } else { many }.to_string();
    let errors_word = plural(errors, "error", "errors");
    let reads_word = plural(timeouts, "block read", "block reads");
    let cause = if errors > 0 {
        format!(" Last cause: {}.", cause.unwrap_or(UNVERIFIED_RANGE))
    } else {
        String::new()
    };
    Some(format!(
        "The Cayenne warm tier at '{dir}' had {errors} {errors_word} (reading, storing or removing blocks) and {timeouts} {reads_word} that timed out in the last minute, so the reads it could not serve went to the object store: results are unchanged, but those queries were slower. Check the disk that holds '{dir}'.{cause} See: {CAYENNE_DOCS}"
    ))
}

/// The WARN, once, for a cache that turned itself off for `location` because
/// an eviction could not be made durable.
fn turned_off_warning(location: &str, dir: &str, cause: &str) -> String {
    format!(
        "The Cayenne warm tier for '{location}' serves nothing until restart because a removal could not be saved, so reads of that location's data not in memory go to the object store. Restart Spice to use it again, and check the disk that holds '{dir}'. Cause: {cause}. See: {CAYENNE_DOCS}"
    )
}

/// [`DiskCacheBinding::cacheable`] for a location that keeps its datasets
/// under `datasets`.
fn cacheable(datasets: &Path) -> Cacheable {
    let datasets = datasets.clone();
    Arc::new(move |path: &Path| {
        crate::metastore::object_native::under_dataset_data(&datasets, path)
            .and_then(DataFileKind::of)
            .is_some()
    })
}

/// The process's cache, and the namespace under which it holds one location's
/// data files.
#[derive(Clone)]
pub struct DiskCacheBinding {
    cache: Arc<NodeCache>,
    namespace: Arc<str>,
    datasets: Path,
}

impl DiskCacheBinding {
    /// `cache`, holding one location's data files under `namespace`; the
    /// location keeps its datasets under `datasets`.
    #[must_use]
    pub fn new(cache: Arc<NodeCache>, namespace: &str, datasets: Path) -> Self {
        Self {
            cache,
            namespace: Arc::from(namespace),
            datasets,
        }
    }

    /// The paths the cache may hold, judged by the path alone: data files and
    /// deletion vectors, which are written once and never change, under the
    /// data path of a dataset folder in the location's datasets
    /// (`cayenne/v1/datasets`). Only the part of a path under a data path is
    /// classified, so the location's own prefix never makes an object
    /// cacheable. Staged files, lookup-index runs and every other object pass
    /// through uncached. Whether a file is committed is not checked here: the
    /// table's reconciler evicts what its committed state no longer names.
    #[must_use]
    pub fn cacheable(&self) -> Cacheable {
        cacheable(&self.datasets)
    }

    /// The process's cache.
    #[must_use]
    pub fn cache(&self) -> &Arc<NodeCache> {
        &self.cache
    }

    /// The namespace the location's data files are held under.
    #[must_use]
    pub fn namespace(&self) -> &str {
        &self.namespace
    }

    /// `store`, with reads of [`Self::cacheable`] paths served through the
    /// cache.
    #[must_use]
    pub fn wrap(&self, store: Arc<dyn ObjectStore>) -> Arc<dyn ObjectStore> {
        self.cache.wrap(&self.namespace, store, self.cacheable())
    }
}

impl fmt::Debug for DiskCacheBinding {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DiskCacheBinding")
            .field("namespace", &self.namespace)
            .finish_non_exhaustive()
    }
}

/// Runs a table's reconciliation rounds: `round()` runs one and returns what
/// wakes the next, or `None` to stop. A round runs at once, after each wake (a
/// reload from the catalog), and `period` after the last one when no wake
/// comes; rounds start at most one a `gap`.
pub(crate) async fn reconcile_rounds<F, Fut>(mut round: F, period: Duration, gap: Duration)
where
    F: FnMut() -> Fut,
    Fut: Future<Output = Option<Arc<Notify>>>,
{
    loop {
        let started = tokio::time::Instant::now();
        let Some(wake) = round().await else {
            return;
        };
        tokio::select! {
            () = wake.notified() => {}
            () = tokio::time::sleep_until(started + period) => {}
        }
        tokio::time::sleep(gap.saturating_sub(started.elapsed())).await;
    }
}

/// A table's view of the node disk cache: the cache its data store reads
/// through, and what its reconciler keeps between rounds.
pub(crate) struct TableDiskCache {
    pub binding: DiskCacheBinding,
    /// Wakes the reconciler after a reload from the catalog.
    pub wake: Arc<Notify>,
    /// When a failed round was last reported at WARN.
    warned: Mutex<Option<Instant>>,
}

impl TableDiskCache {
    pub(crate) fn new(binding: DiskCacheBinding) -> Self {
        Self {
            binding,
            wake: Arc::new(Notify::new()),
            warned: Mutex::new(None),
        }
    }

    /// Report dataset `dataset`'s failed round: at WARN at most once a
    /// [`RECONCILE_WARN_PERIOD`], at DEBUG otherwise.
    pub(crate) fn report_failure(&self, dataset: &str, cause: &str) {
        let message = reconcile_warning(dataset, cause);
        if reconcile_warning_due(&mut self.warned.lock(), Instant::now()) {
            tracing::warn!("{message}");
        } else {
            tracing::debug!("{message}");
        }
    }
}

impl fmt::Debug for TableDiskCache {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TableDiskCache")
            .field("binding", &self.binding)
            .finish_non_exhaustive()
    }
}

/// True when a failed round is reported now: none was within
/// [`RECONCILE_WARN_PERIOD`] before `now`, the last one being `last`.
fn reconcile_warning_due(last: &mut Option<Instant>, now: Instant) -> bool {
    if last.is_some_and(|at| now.saturating_duration_since(at) < RECONCILE_WARN_PERIOD) {
        return false;
    }
    *last = Some(now);
    true
}

/// The WARN for dataset `dataset`'s failed reconciliation round: it could
/// not read the files the committed state names, for `cause`.
fn reconcile_warning(dataset: &str, cause: &str) -> String {
    format!(
        "The Cayenne warm tier failed to read the committed files of dataset '{dataset}', so it does not remove the files the dataset no longer uses until a later attempt succeeds; query results are unchanged. Cause: {cause}. See: {CAYENNE_DOCS}"
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    fn path(p: &str) -> Path {
        Path::from(p)
    }

    #[test]
    fn cacheable_admits_committed_data_files_and_deletion_vectors_only() {
        let cacheable = cacheable(&path("state/cayenne/v1/datasets"));
        for (p, expected) in [
            ("state/cayenne/v1/datasets/t-1/data/9/a.vortex", true),
            (
                "state/cayenne/v1/datasets/t-1/data/s1/deletions/d.arrow",
                true,
            ),
            (
                "state/cayenne/v1/datasets/t-1/data/9/_staging/w/a.vortex",
                false,
            ),
            (
                "state/cayenne/v1/datasets/t-1/data/9/_staging_wal/a.vortex",
                false,
            ),
            (
                "state/cayenne/v1/datasets/t-1/data/9/_lookup_index/k/r.run",
                false,
            ),
            ("state/cayenne/v1/datasets/t-1/data/9/a.arrow", false),
            ("state/cayenne/v1/datasets/t-1/head", false),
            ("state/cayenne/v1/catalog/log/00000001", false),
        ] {
            assert_eq!(cacheable(&path(p)), expected, "{p}");
        }
    }

    /// Only what is under a dataset folder's data path is classified: the
    /// location's prefix, a `deletions` segment in it included, and objects
    /// beside the data path never make an object cacheable.
    #[test]
    fn cacheable_classifies_only_paths_under_a_dataset_data_path() {
        let cacheable = cacheable(&path("b/deletions/cayenne/v1/datasets"));
        for (p, expected) in [
            ("b/deletions/cayenne/v1/datasets/t-1/data/9/a.vortex", true),
            (
                "b/deletions/cayenne/v1/datasets/t-1/data/s1/deletions/d.arrow",
                true,
            ),
            (
                "b/deletions/cayenne/v1/datasets/t-1/data/9/_lookup_index/k/r.run",
                false,
            ),
            (
                "b/deletions/cayenne/v1/datasets/t-1/data/9/_staging/w/a.vortex",
                false,
            ),
            ("b/deletions/cayenne/v1/datasets/t-1/data/9/a.arrow", false),
            ("b/deletions/cayenne/v1/datasets/t-1/schema.vortex", false),
            ("b/deletions/cayenne/v1/datasets/t-1/head.arrow", false),
            ("b/deletions/cayenne/v1/catalog/log/00000001.arrow", false),
            ("b/deletions/cayenne/v1/datasets/data/a.vortex", false),
            ("b/deletions/d.arrow", false),
            ("other/cayenne/v1/datasets/t-1/data/9/a.vortex", false),
        ] {
            assert_eq!(cacheable(&path(p)), expected, "{p}");
        }
    }

    /// The error reporter stops when the cache closes, not at its next
    /// report.
    #[cfg(unix)]
    #[tokio::test(start_paused = true)]
    async fn error_reporter_exits_when_the_cache_closes() {
        let dir = tempfile::tempdir().expect("temp dir");
        // A fixed volume, so the capacity does not depend on the machine.
        let cache = NodeCache::open(object_store_cache::NodeCacheConfig {
            volume: Arc::new(object_store_cache::Space {
                total: 1 << 40,
                available: 1 << 40,
            }),
            ..object_store_cache::NodeCacheConfig::new(dir.path(), 64 << 20)
        })
        .await
        .expect("open the cache");
        let installed = Arc::new(Installed {
            cache,
            dir: dir.path().to_path_buf(),
            location: "s3://bucket/state/".to_string(),
            closed: CancellationToken::new(),
            reporter: Mutex::new(None),
        });
        let reporter = tokio::spawn(report_errors(Arc::clone(&installed)));
        tokio::task::yield_now().await;
        let closed_at = tokio::time::Instant::now();
        installed.closed.cancel();
        reporter.await.expect("the reporter task");
        assert_eq!(closed_at.elapsed(), Duration::ZERO);
    }

    /// A round runs at once, after each wake, and a period after the last
    /// round when no wake comes.
    #[tokio::test(start_paused = true)]
    async fn reconcile_rounds_run_on_each_wake_and_every_period_without_one() {
        let wake = Arc::new(Notify::new());
        let start = tokio::time::Instant::now();
        let waker = {
            let wake = Arc::clone(&wake);
            tokio::spawn(async move {
                for at in [60_u64, 120] {
                    tokio::time::sleep_until(start + Duration::from_millis(at * 1000 + 500)).await;
                    wake.notify_one();
                }
            })
        };
        let rounds = Arc::new(parking_lot::Mutex::new(Vec::new()));
        reconcile_rounds(
            || {
                let at = start.elapsed().as_secs();
                rounds.lock().push(at);
                let wake = Arc::clone(&wake);
                async move { (at < 700).then_some(wake) }
            },
            Duration::from_secs(300),
            Duration::from_secs(1),
        )
        .await;
        waker.abort();
        // Wakes at 60.5 s and 120.5 s, then none: a round at each, then one
        // every five minutes.
        assert_eq!(*rounds.lock(), vec![0, 60, 120, 420, 720]);
    }

    #[test]
    fn reconcile_warnings_name_the_dataset_and_come_once_a_minute() {
        assert_eq!(
            reconcile_warning("orders", "the head is unreadable"),
            "The Cayenne warm tier failed to read the committed files of dataset 'orders', so it does not remove the files the dataset no longer uses until a later attempt succeeds; query results are unchanged. Cause: the head is unreadable. See: https://spiceai.org/docs/components/data-accelerators/cayenne"
        );
        let now = Instant::now();
        let mut last = None;
        let due: Vec<bool> = [0, 30, 59, 60, 61, 125]
            .into_iter()
            .map(|secs| reconcile_warning_due(&mut last, now + Duration::from_secs(secs)))
            .collect();
        assert_eq!(due, [true, false, false, true, false, true]);
    }

    #[test]
    fn close_timeout_warning_names_the_dir_and_the_wait() {
        assert_eq!(
            close_timeout_warning("/data/warm", Duration::from_millis(1500)),
            "The Cayenne warm tier at '/data/warm' failed to close within 1.5 s of shutdown, so the next start rescans its last file and takes longer; no data is lost. See: https://spiceai.org/docs/components/data-accelerators/cayenne"
        );
    }

    #[test]
    fn quarantine_warning_counts_the_dropped_files_only_when_there_are_some() {
        assert_eq!(
            quarantine_warning("/data/warm", 2, 7).as_deref(),
            Some(
                "The Cayenne warm tier dropped 2 of 7 files in '/data/warm/blocks' at startup because they failed their checks, so their data will be read from the object store again. See: https://spiceai.org/docs/components/data-accelerators/cayenne"
            )
        );
        assert_eq!(quarantine_warning("/data/warm", 0, 7), None);
    }

    #[test]
    fn unindexed_warning_names_the_count_the_cause_and_the_fix() {
        assert_eq!(
            unindexed_warning("/data/warm", 1, Some("disk full")).as_deref(),
            Some(
                "The Cayenne warm tier failed to write the index of 1 file in '/data/warm/blocks' at startup, so it serves that file from a scan of its contents, and every start scans it again, which takes longer. Check the disk that holds '/data/warm'. Cause: disk full. See: https://spiceai.org/docs/components/data-accelerators/cayenne"
            )
        );
        assert_eq!(
            unindexed_warning("/data/warm", 3, Some("disk full")).as_deref(),
            Some(
                "The Cayenne warm tier failed to write the index of 3 files in '/data/warm/blocks' at startup, so it serves those files from a scan of their contents, and every start scans them again, which takes longer. Check the disk that holds '/data/warm'. Cause: disk full. See: https://spiceai.org/docs/components/data-accelerators/cayenne"
            )
        );
        assert_eq!(unindexed_warning("/data/warm", 0, Some("disk full")), None);
    }

    #[test]
    fn close_failure_warning_names_the_dir_the_cause_and_the_docs() {
        assert_eq!(
            close_failure_warning("/data/warm", "disk full"),
            "The Cayenne warm tier at '/data/warm' failed to close cleanly, so the next start rescans its last file and takes longer; no data is lost. Cause: disk full. See: https://spiceai.org/docs/components/data-accelerators/cayenne"
        );
    }

    #[test]
    fn errors_warning_names_the_dir_the_count_and_the_cause() {
        assert_eq!(
            errors_warning("/data/warm", 3, Some("Failed to read warm tier file x")),
            "The Cayenne warm tier at '/data/warm' had 3 errors in the last minute (reading, storing or removing blocks), so the reads it could not serve went to the object store: results are unchanged, but those queries were slower. Check the disk that holds '/data/warm'. Last cause: Failed to read warm tier file x. See: https://spiceai.org/docs/components/data-accelerators/cayenne"
        );
        assert_eq!(
            errors_warning("/data/warm", 1, None),
            "The Cayenne warm tier at '/data/warm' had 1 error in the last minute (reading, storing or removing blocks), so the reads it could not serve went to the object store: results are unchanged, but those queries were slower. Check the disk that holds '/data/warm'. Last cause: a byte range in the warm tier did not verify. See: https://spiceai.org/docs/components/data-accelerators/cayenne"
        );
    }

    /// Reads that timed out on a stalled disk are not errors, but they are
    /// still reported: alone, or with the errors, in one line.
    #[test]
    fn minute_warning_reports_timeouts_with_or_without_errors() {
        let dir = "/data/warm";
        assert_eq!(minute_warning(dir, 0, 0, Some("x")), None);
        assert_eq!(
            minute_warning(dir, 3, 0, Some("Failed to read warm tier file x")),
            Some(errors_warning(
                dir,
                3,
                Some("Failed to read warm tier file x")
            ))
        );
        assert_eq!(
            minute_warning(dir, 0, 5, None).as_deref(),
            Some(
                "The Cayenne warm tier at '/data/warm' had 0 errors (reading, storing or removing blocks) and 5 block reads that timed out in the last minute, so the reads it could not serve went to the object store: results are unchanged, but those queries were slower. Check the disk that holds '/data/warm'. See: https://spiceai.org/docs/components/data-accelerators/cayenne"
            )
        );
        assert_eq!(
            minute_warning(dir, 1, 1, Some("Failed to read warm tier file x")).as_deref(),
            Some(
                "The Cayenne warm tier at '/data/warm' had 1 error (reading, storing or removing blocks) and 1 block read that timed out in the last minute, so the reads it could not serve went to the object store: results are unchanged, but those queries were slower. Check the disk that holds '/data/warm'. Last cause: Failed to read warm tier file x. See: https://spiceai.org/docs/components/data-accelerators/cayenne"
            )
        );
    }

    #[test]
    fn turned_off_warning_names_the_location_the_dir_and_the_cause() {
        assert_eq!(
            turned_off_warning(
                "s3://bucket/state/",
                "/srv/.spice/data/warm",
                "Failed to write tombstone: No space left on device (os error 28)"
            ),
            "The Cayenne warm tier for 's3://bucket/state/' serves nothing until restart because a removal could not be saved, so reads of that location's data not in memory go to the object store. Restart Spice to use it again, and check the disk that holds '/srv/.spice/data/warm'. Cause: Failed to write tombstone: No space left on device (os error 28). See: https://spiceai.org/docs/components/data-accelerators/cayenne"
        );
    }
}
