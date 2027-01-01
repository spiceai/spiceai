/*
Copyright 2026 The Spice.ai OSS Authors
Licensed under the Apache License, Version 2.0 (the "License");
You may obtain a copy of the License at

     https://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

//! The files of a secondary index's paged runs: reading the pages a lookup
//! Paged secondary index runs: runs written to disk a page at a time, of which
//! memory keeps only where each page is. A run is paged out once it is over
//! files a reconcile has seen, and lookups then load the pages they need
//! ([`super::super::lookup_index_pages`]).
//!
//! A paged run is registered under a key of its own ([`paged_dir`]), which a
//! release that does not page removes as the runs of an index the table no
//! longer has. It is registered and published while holding the lock every
//! sync holds: a sync removes each registered run its view lacks, so one
//! between the two would remove the new run.

use std::io::Write;

use key_index::tiered::{LoadedPages, PagedMerge, PagedRun, Pages};

use super::super::lookup_index_pages::{
    PageLoadError, PagedRunFile, SHARED_LOOKUP_TIME, load_pages, load_run_pages,
};
use super::{
    Arc, Bytes, CayenneMemoryAccount, Duration, Entries, Followed, HashMap, HashSet, IndexRun,
    IndexRunRecord, Instant, LoadedRuns, LookupIndexReservation, LookupIndexState, LookupIndexView,
    MemoryConsumer, MemoryReservation, ObjectStore, ObjectStoreExt, Ordering, PersistedReadError,
    PersistedRuns, RunId, Shape, TieredIndex, file_name,
};
use object_store::path::Path;
use parking_lot::Mutex;

/// When a table pages out its secondary index runs.
#[doc(hidden)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum IndexPaging {
    /// Once the indexes of the memory pool come close to their share of it.
    UnderPressure,
    /// As soon as a run may be. For tests.
    Always,
}

impl IndexPaging {
    /// Whether paging `run` out is worth a file.
    fn takes(self, run: &IndexRun) -> bool {
        match self {
            Self::UnderPressure => run.heap_bytes() >= MIN_PAGED_RUN_BYTES,
            Self::Always => !run.is_empty(),
        }
    }
}

const MIN_PAGED_RUN_BYTES: usize = 1 << 20;

/// The most rows merging paged runs makes one of.
const MAX_PAGED_MERGE_ROWS: usize = 1 << 26;

/// The parts a paged run is uploaded in.
const PART_BYTES: usize = 5 << 20;

/// Parts of an upload in memory at once: one filling, one waiting, one sent.
const PARTS_HELD: usize = 3;

/// What a merge reads of a source at once.
const MERGE_READ_BYTES: u64 = 1 << 20;

/// The first read of a paged run's end, which holds a small run's trailer.
const TRAILER_FIRST_READ: u64 = 64 << 10;

/// The pause after paging failed.
const RETRY_AFTER: Duration = Duration::from_secs(60);

/// How long after a write its runs are reconciled, and how many times while it
/// is not visible.
const SETTLE_AFTER: Duration = Duration::from_secs(1);
const SETTLE_ATTEMPTS: usize = 5;

/// Page-outs and paged merges of the process at once. Each holds a blocking
/// thread that waits for file operations, which take one too.
static WRITERS: tokio::sync::Semaphore = tokio::sync::Semaphore::const_new(4);

/// The part of the query memory pool the pages of one query's lookup may take.
const QUERY_PAGES_POOL_SHARE: usize = 8;

/// The directory and registration key of the paged runs of the key whose
/// resident runs persist in `dir`.
pub(super) fn paged_dir(dir: &str) -> String {
    format!("{dir}-paged")
}

/// The directory of the key whose resident or paged runs are in `dir`.
pub(super) fn resident_dir(dir: &str) -> &str {
    dir.strip_suffix("-paged").unwrap_or(dir)
}

/// The registrations of `paged`, runs of the key whose resident runs are in
/// `dir`.
pub(super) fn registered_ids<'a>(
    dir: &str,
    paged: impl Iterator<Item = &'a Arc<PagedRun>>,
) -> Vec<RunId> {
    let dir = paged_dir(dir);
    paged
        .filter_map(|run| PagedRunFile::of(run))
        .map(|file| (dir.clone(), file.name().to_string()))
        .collect()
}

/// The pages a query's lookup loaded, charged to the pool until dropped.
pub(crate) struct ProbePages {
    pages: LoadedPages,
    _held: Arc<MemoryReservation>,
}

impl ProbePages {
    pub(super) fn pages(&self) -> &LoadedPages {
        &self.pages
    }
}

/// Which files a lookup's candidates are the complete answer for.
#[derive(Clone)]
pub(super) struct Answer {
    pub(super) index: Arc<LookupIndexView>,
    pub(super) shape: usize,
    /// Whether the candidates include those of paged runs.
    pub(super) paged: bool,
}

impl Answer {
    pub(super) fn covers(&self, path: &str) -> bool {
        self.index.indexes(path)
            && (self.paged || self.index.views[self.shape].covers(file_name(path)))
    }
}

impl LookupIndexView {
    /// Whether every key's runs, resident or paged, hold the file `path` names,
    /// so that it is not to be indexed again.
    pub(crate) fn indexes(&self, path: &str) -> bool {
        let name = file_name(path);
        (self.views.iter()).all(|view| view.covers(name) || view.covers_paged(name))
    }

    /// Per key, the files its paged runs among `registered` hold.
    pub(super) fn paged_files(&self, registered: &HashSet<RunId>) -> Vec<HashSet<Arc<str>>> {
        (self.shapes.iter().zip(&self.views))
            .map(|(shape, view)| {
                let dir = paged_dir(&shape.persisted_dir());
                let held = view.paged_runs().filter(|run| {
                    PagedRunFile::of(run).is_some_and(|file| {
                        registered.contains(&(dir.clone(), file.name().to_string()))
                    })
                });
                let files = held.flat_map(|run| run.files().iter());
                files
                    .filter(|file| view.covers_paged(file))
                    .cloned()
                    .collect()
            })
            .collect()
    }

    pub(crate) fn has_paged(&self, shape: usize) -> bool {
        self.views[shape].paged_runs().next().is_some()
    }
}

/// Counts a large write whose runs are being finished, until dropped.
pub(super) struct Finishing(Arc<LookupIndexState>);

impl Finishing {
    pub(super) fn of(state: &Arc<LookupIndexState>) -> Self {
        state.finishing.fetch_add(1, Ordering::AcqRel);
        Self(Arc::clone(state))
    }
}

impl Drop for Finishing {
    fn drop(&mut self) {
        self.0.finishing.fetch_sub(1, Ordering::AcqRel);
    }
}

/// Holds the `merging` flag, cleared when dropped.
pub(super) struct Merging(pub(super) Arc<LookupIndexState>);

impl Drop for Merging {
    fn drop(&mut self) {
        self.0.merging.store(false, Ordering::Release);
    }
}

impl Drop for LookupIndexState {
    fn drop(&mut self) {
        let mut paged = false;
        for shape in self.shapes.load().iter() {
            for run in shape.index.view().paged_runs() {
                self.account.index_pages().forget_run(run.id());
                paged = true;
            }
        }
        if paged {
            self.account.release_index_pages();
        }
    }
}

/// A paged run written and opened again, not registered yet.
struct Written {
    run: PagedRun,
    path: Path,
    size: u64,
    /// Covers the run until it is charged with the others.
    _held: LookupIndexReservation,
}

impl LookupIndexState {
    /// Makes the paged runs of `shape` on a replica those of its writer. The
    /// caller holds `publish_lock`, and repins and charges.
    pub(super) fn follow_paged(
        &self,
        shape: &Shape,
        paged: Vec<PagedRun>,
        registered: &HashSet<RunId>,
        live: &HashSet<&str>,
    ) {
        let dir = paged_dir(&shape.persisted_dir());
        let id = |run: &PagedRun| {
            PagedRunFile::of(run).map(|file| (dir.clone(), file.name().to_string()))
        };
        let keep = |run: &PagedRun| id(run).is_some_and(|id| registered.contains(&id));
        for run in shape.index.follow_paged(paged, keep, live) {
            self.account.index_pages().forget_run(run.id());
            if let Some(persisted) = self.persisted_runs.get()
                && let Some(id) = id(&run).filter(|id| registered.contains(id))
            {
                let files = run.files().iter().map(ToString::to_string).collect();
                persisted.skipped.lock().insert(id, files);
            }
        }
    }

    /// Lets go of the paged runs that are not `registered`. The caller holds
    /// `publish_lock`.
    pub(super) fn retain_registered(&self, registered: &HashSet<RunId>) {
        let mut changed = false;
        for shape in self.shapes.load().iter() {
            let dir = paged_dir(&shape.persisted_dir());
            let left = shape.index.retain_paged(|run| {
                PagedRunFile::of(run).is_some_and(|file| {
                    registered.contains(&(dir.clone(), file.name().to_string()))
                })
            });
            for run in left {
                changed = true;
                self.account.index_pages().forget_run(run.id());
            }
        }
        if changed {
            self.repin();
            self.charge_held();
        }
    }

    pub(crate) fn holds_paged(&self) -> bool {
        let shapes = self.shapes.load();
        (shapes.iter()).any(|shape| shape.index.view().paged_runs().next().is_some())
    }

    fn pager(&self) -> Option<(Arc<PersistedRuns>, IndexPaging)> {
        let persisted = self.persisted_runs.get()?;
        if self.paging_replaced.load(Ordering::Acquire) {
            return None;
        }
        let ready = persisted.loaded.load(Ordering::Acquire) && persisted.writes.allows();
        ready.then_some(())?;
        Some((Arc::clone(persisted), persisted.paging?))
    }

    /// Whether this provider still owns the table's persisted runs. One that
    /// does not never pages again.
    async fn owns(&self, persisted: &PersistedRuns) -> bool {
        let generation = persisted.coordinator.owner.lock().await;
        let owns = std::sync::Weak::ptr_eq(&generation, &Arc::downgrade(&persisted.owner));
        if !owns {
            self.paging_replaced.store(true, Ordering::Release);
        }
        owns
    }

    /// [`Self::settle_seen`], and starts the paging that lets.
    pub(crate) fn settle_visible<'a>(self: &Arc<Self>, live: impl Iterator<Item = &'a str>) {
        self.settle_seen(live);
        self.page_out_if_due();
    }

    /// Lets the runs over files of `live`, which a reader sees, be paged out: a
    /// large write's run can be published after its file set was reconciled.
    pub(super) fn settle_seen<'a>(&self, live: impl Iterator<Item = &'a str>) {
        if self.pager().is_none() {
            return;
        }
        let shapes = self.shapes.load();
        let waiting = |shape: &&Arc<Shape>| {
            let view = shape.index.view();
            view.settled_runs().count() < view.runs()
        };
        let mut waiting = shapes.iter().filter(waiting).peekable();
        if waiting.peek().is_none() {
            return;
        }
        let live: HashSet<&str> = live.map(file_name).collect();
        let _publishing = self.publish_lock.lock();
        for shape in waiting {
            shape.index.mark_seen(&live);
        }
    }

    /// Whether runs are to be paged out, or paged ones merged, now.
    pub(super) fn paging_due(&self) -> bool {
        let Some((_, paging)) = self.pager() else {
            return false;
        };
        let waiting = (self.paging_failed.lock()).is_some_and(|at| at.elapsed() < RETRY_AFTER);
        !waiting && (self.page_out_due(paging) || self.next_paged_merge().is_some())
    }

    /// Whether replicas read the runs this instance registers.
    fn shares_runs(&self) -> bool {
        (self.persisted_runs.get()).is_some_and(|runs| runs.native_catalog().is_some())
    }

    /// Whether memory was refused to a run that no runs were paged out for yet.
    fn refused_since_paging(&self) -> bool {
        let refused = self.memory_refused.lock().runs;
        let paged = *self.paged_out.lock();
        self.refused_runs() && refused.is_some_and(|at| paged.is_none_or(|paged| at > paged))
    }

    fn page_out_wanted(&self, paging: IndexPaging) -> bool {
        match paging {
            IndexPaging::Always => true,
            // A replica may have less memory than its writer, and pages out
            // nothing itself.
            IndexPaging::UnderPressure => {
                self.shares_runs()
                    || self.account.indexes_nearly_full()
                    || self.refused_since_paging()
            }
        }
    }

    /// Whether runs would be paged out, had a reconcile seen their files, or
    /// may be once those of a large write are finished.
    pub(crate) fn settling_due(&self) -> bool {
        let Some((_, paging)) = self.pager() else {
            return false;
        };
        self.finishing.load(Ordering::Acquire) > 0
            || (self.page_out_wanted(paging)
                && self.shapes.load().iter().any(|shape| {
                    let view = shape.index.view();
                    let all = view.run_list();
                    let all = all.iter().filter(|run| paging.takes(run)).count();
                    all > view.settled_runs().filter(|run| paging.takes(run)).count()
                }))
    }

    /// Runs `reconcile` soon, once for all the writes until then, when it lets
    /// the runs of the write that just finished be paged out: a table that only
    /// takes writes is otherwise not reconciled. The delay lets those writes
    /// become visible, and a table dropped during it is not kept.
    pub(crate) fn settle_later<F: Future<Output = ()> + Send>(
        self: &Arc<Self>,
        reconcile: impl Fn() -> F + Send + 'static,
    ) {
        let start = |state: &Self| {
            state.settling_due() && {
                state.settle_again.store(true, Ordering::Release);
                !state.settling.swap(true, Ordering::AcqRel)
            }
        };
        let Ok(runtime) = tokio::runtime::Handle::try_current() else {
            return;
        };
        if !start(self) {
            return;
        }
        let state = Arc::downgrade(self);
        runtime.spawn(async move {
            loop {
                let mut left = SETTLE_ATTEMPTS;
                if let Some(state) = state.upgrade() {
                    state.settle_again.store(false, Ordering::Release);
                }
                loop {
                    tokio::time::sleep(SETTLE_AFTER).await;
                    let Some(state) = state.upgrade() else {
                        return;
                    };
                    if left == 0 || !state.settling_due() {
                        break;
                    }
                    if state.finishing.load(Ordering::Acquire) == 0 {
                        reconcile().await;
                        left -= 1;
                    }
                }
                let Some(state) = state.upgrade() else {
                    return;
                };
                state.settling.store(false, Ordering::Release);
                // A write that finished before the store found this running.
                if (left == 0 && !state.settle_again.load(Ordering::Acquire)) || !start(&state) {
                    return;
                }
            }
        });
    }

    pub(crate) fn page_out_if_due(self: &Arc<Self>) {
        if self.paging_due() {
            self.maybe_merge();
        }
    }

    fn page_out_due(&self, paging: IndexPaging) -> bool {
        self.page_out_wanted(paging)
            && self.shapes.load().iter().any(|shape| {
                let view = shape.index.view();
                view.settled_runs().any(|run| paging.takes(run))
            })
    }

    fn next_paged_merge(&self) -> Option<(Arc<Shape>, PagedMerge)> {
        self.shapes.load().iter().find_map(|shape| {
            let merge = shape.index.paged_merge(MAX_PAGED_MERGE_ROWS)?;
            Some((Arc::clone(shape), merge))
        })
    }

    /// Pages out runs, oldest first, until the table's pageable runs take half
    /// the memory they did, and merges paged runs that are due. Returns whether
    /// it changed any. The caller holds the `merging` flag.
    pub(super) async fn page_runs(&self) -> bool {
        let Some((persisted, paging)) = self.pager() else {
            return false;
        };
        let mut changed = false;
        let started = Instant::now();
        let mut refused = None;
        let result = async {
            if self.page_out_due(paging) {
                let mut runs = Vec::new();
                for shape in self.shapes.load_full().iter() {
                    let view = shape.index.view();
                    let pageable = view.settled_runs().filter(|run| paging.takes(run));
                    runs.extend(pageable.map(|run| (Arc::clone(shape), Arc::clone(run))));
                }
                let total: usize = runs.iter().map(|(_, run)| run.heap_bytes()).sum();
                let mut left = match paging {
                    IndexPaging::UnderPressure if !self.shares_runs() => total.div_ceil(2),
                    _ => total,
                };
                for (shape, run) in runs {
                    if left == 0 || !self.owns(&persisted).await {
                        break;
                    }
                    let bytes = run.heap_bytes();
                    match self.page_out(&persisted, &shape, run).await {
                        Ok(true) => {
                            changed = true;
                            left = left.saturating_sub(bytes);
                        }
                        Ok(false) => {}
                        // A smaller one may still fit.
                        Err(error) => refused = Some(error),
                    }
                }
                if changed {
                    *self.paged_out.lock() = Some(started);
                }
            }
            while let Some((shape, merge)) = self.next_paged_merge() {
                if !self.owns(&persisted).await
                    || !self.merge_paged(&persisted, &shape, merge).await?
                {
                    break;
                }
                changed = true;
            }
            refused.map_or(Ok(()), Err)
        }
        .await;
        // One that changed nothing would do so again at once.
        *self.paging_failed.lock() = (result.is_err() || !changed).then(Instant::now);
        if let Err(error) = result {
            tracing::debug!(table = %self.table_name, %error, "Secondary index runs were not paged out or merged; a later change retries");
        }
        changed
    }

    async fn page_out(
        &self,
        persisted: &PersistedRuns,
        shape: &Arc<Shape>,
        run: Arc<IndexRun>,
    ) -> Result<bool, String> {
        let (source, index) = (Arc::clone(&run), shape.persisted_key());
        let written = self
            .write_paged_run(persisted, shape, run.heap_bytes(), 0, move |out| {
                (source.write_paged(index, out)).map_err(|error| error.to_string())
            })
            .await?;
        self.swap_in(persisted, shape, written, |index, paged| {
            index.page_out(&run, paged)
        })
        .await
    }

    async fn merge_paged(
        &self,
        persisted: &PersistedRuns,
        shape: &Arc<Shape>,
        merge: PagedMerge,
    ) -> Result<bool, String> {
        let merge = Arc::new(merge);
        let sources = Arc::clone(&merge);
        let runtime = tokio::runtime::Handle::current();
        let rows = merge.runs().map(|run| run.len());
        let stored = (rows.fold(0_usize, usize::saturating_add)).saturating_mul(BYTES_PER_ROW);
        let reading = merge.runs().count() * usize::try_from(MERGE_READ_BYTES).unwrap_or(0);
        let unreadable = Arc::new(Mutex::new(None));
        let found = Arc::clone(&unreadable);
        let written = self
            .write_paged_run(persisted, shape, stored, reading, move |out| {
                let mut reader = MergeReader {
                    runtime,
                    read: HashMap::new(),
                    last: None,
                };
                let written = sources.write(|run, page| reader.page(run, page), out);
                written.map_err(|error| {
                    if matches!(error, key_index::tiered::Error::Read { .. }) {
                        *found.lock() = reader.last;
                    }
                    error.to_string()
                })
            })
            .await;
        let written = match written {
            Ok(written) => written,
            Err(error) => {
                let unreadable = *unreadable.lock();
                let source = merge.runs().find(|run| Some(run.id()) == unreadable);
                let Some(source) = source else {
                    return Err(error);
                };
                self.let_go(shape, source, &error);
                return Ok(true);
            }
        };
        let merged = self
            .swap_in(persisted, shape, written, |index, paged| {
                index.publish_paged_merge(&merge, paged)
            })
            .await?;
        if merged {
            for run in merge.runs() {
                self.account.index_pages().forget_run(run.id());
            }
        }
        Ok(merged)
    }

    /// Writes a run of about `bytes` bytes to a new file and opens it from
    /// there, so what is published is what a restart would open. `write` may
    /// hold `reading` bytes of its own.
    async fn write_paged_run(
        &self,
        persisted: &PersistedRuns,
        shape: &Shape,
        bytes: usize,
        reading: usize,
        write: impl FnOnce(PartWriter) -> Result<(PagedRun, PartWriter), String> + Send + 'static,
    ) -> Result<Written, String> {
        let _writing = (WRITERS.acquire().await).map_err(|error| error.to_string())?;
        let part = part_bytes(self.shares_runs(), self.account.index_build_bytes(), bytes);
        let mut working = self.build_reservation();
        if !working.try_resize(part * PARTS_HELD + reading) {
            return Err("the memory pool refused the memory to write a run".to_string());
        }
        let name = format!("{:032x}.prun", uuid::Uuid::now_v7().as_u128());
        let path = persisted.path(&paged_dir(&shape.persisted_dir()), &name);
        let (parts, received) = tokio::sync::mpsc::channel(1);
        let writing = tokio::task::spawn_blocking(move || {
            // Held for as long as this writes, even when the caller is gone.
            let _working = working;
            let (run, out) = write(PartWriter {
                parts,
                part,
                filling: Vec::with_capacity(part),
            })?;
            out.finish().map_err(|error| error.to_string())?;
            Ok::<_, String>(run)
        });
        let stored = store_parts(persisted.store.as_ref(), &path, received).await;
        let written = writing.await.map_err(|error| error.to_string());
        let opened = async {
            let size = stored.map_err(|error| format!("write {path}: {error}"))?;
            let written = written??;
            let (mut run, held) = persisted
                .open_paged(&path, size, shape.persisted_key(), &self.account, true)
                .await
                .map_err(|error| format!("open {path}: {error}"))?;
            if !run.stand_in_for(&written) {
                return Err(format!("{path} is not what was written"));
            }
            Ok(Written {
                run,
                path: path.clone(),
                size,
                _held: held,
            })
        }
        .await;
        // Elsewhere than on local disk the orphan sweep removes the file.
        if opened.is_err() && persisted.native_catalog().is_none() {
            PagedRunFile::delete(&persisted.store, &path).await;
        }
        opened
    }

    /// Registers a written run and publishes it with `swap`, as one step to
    /// every sync. Returns whether it did; otherwise its file is deleted.
    async fn swap_in(
        &self,
        persisted: &PersistedRuns,
        shape: &Shape,
        written: Written,
        swap: impl FnOnce(&TieredIndex, PagedRun) -> bool,
    ) -> Result<bool, String> {
        let Written {
            run,
            path,
            size,
            _held: held,
        } = written;
        let record = IndexRunRecord {
            table_id: persisted.table_id.clone(),
            index_key: paged_dir(&shape.persisted_dir()),
            run_name: path.filename().unwrap_or_default().to_string(),
            row_count: run.len() as u64,
            size_bytes: size,
        };
        let files: Vec<String> = run.files().iter().map(ToString::to_string).collect();
        let swapped = async {
            let generation = persisted.coordinator.owner.lock().await;
            if !std::sync::Weak::ptr_eq(&generation, &Arc::downgrade(&persisted.owner))
                || !persisted.writes.allows()
            {
                return Ok(false);
            }
            if !persisted
                .register_paged(&record, &files)
                .await
                .map_err(|error| format!("register {path}: {error}"))?
            {
                return Ok(false);
            }
            let swapped = {
                let _publishing = self.publish_lock.lock();
                // A schema change may have given the key a new index meanwhile.
                let current =
                    (self.shapes.load().iter()).any(|now| Arc::ptr_eq(&now.index, &shape.index));
                let swapped = current && swap(&shape.index, run);
                if swapped {
                    // Joins the charge before the resident run leaves it.
                    let mut charged = self.reservation.lock();
                    if let Some(charge) = charged.as_mut() {
                        // Of this table's account, so nothing is handed back.
                        drop(charge.absorb(held));
                    } else {
                        *charged = Some(held);
                    }
                    drop(charged);
                    self.repin();
                    self.charge_held();
                }
                swapped
            };
            if !swapped {
                persisted
                    .remove(&record.index_key, &record.run_name)
                    .await?;
            }
            Ok(swapped)
        }
        .await;
        if !matches!(swapped, Ok(true)) {
            if persisted.native_catalog().is_none() {
                PagedRunFile::delete(&persisted.store, &path).await;
            } else {
                let id = (record.index_key, record.run_name);
                persisted.covering.lock().insert(id.clone(), files.into());
                persisted.kept.lock().insert(id);
            }
        }
        swapped
    }

    /// Lets go of a paged run whose file cannot be read: its files are read in
    /// full until they are indexed again.
    fn let_go(&self, shape: &Shape, run: &Arc<PagedRun>, reason: &str) {
        {
            let _publishing = self.publish_lock.lock();
            if !shape.index.drop_paged_run(run) {
                return;
            }
            if let Some(persisted) = self.persisted_runs.get()
                && !persisted.writes.allows()
            {
                let ids = registered_ids(&shape.persisted_dir(), std::iter::once(run));
                persisted.damaged.lock().extend(ids);
            }
            self.account.index_pages().forget_run(run.id());
            self.charge_held();
            self.repin();
        }
        self.report_coverage();
        self.write_failure.report(
            &self.table_name,
            &format!(
                "Dataset '{}' (cayenne): a file of its secondary index cannot be read, so lookups read the {} data files it covers in full until they are indexed again. Cause: {reason}",
                self.table_name,
                run.files().len()
            ),
        );
    }

    /// Loads the pages of paged runs that looking up the encoded `keys` of key
    /// `shape` needs. A run whose file is damaged or gone is let go of.
    pub(crate) async fn load_pages(
        &self,
        index: &LookupIndexView,
        shape: usize,
        keys: Vec<Vec<u8>>,
        held: &Arc<MemoryReservation>,
        limit: usize,
        deadline: tokio::time::Instant,
    ) -> Result<LoadedPages, PageLoadError> {
        let keys = Arc::new(keys);
        let loading = load_pages(&self.account, &index.views[shape], &keys, held, limit);
        let loaded = if self.shares_runs() {
            let loaded = tokio::time::timeout_at(deadline, loading).await;
            loaded.unwrap_or(Err(PageLoadError::TimedOut))
        } else {
            loading.await
        };
        match &loaded {
            Err(PageLoadError::Damaged { run, message }) => {
                self.let_go(&index.shapes[shape], run, message);
            }
            Err(error) => {
                tracing::debug!(table = %self.table_name, %error, "Pages of a secondary index were not loaded");
            }
            Ok(_) => {}
        }
        loaded
    }

    /// The pages a query's lookup of `keys` needs. `None` when it needs none, or
    /// when they cannot be loaded and it must read the files of paged runs in
    /// full.
    pub(crate) async fn probe_pages(
        &self,
        index: &LookupIndexView,
        shape: usize,
        keys: &[Option<Vec<u8>>],
    ) -> Option<ProbePages> {
        if !index.has_paged(shape) {
            return None;
        }
        let held = Arc::new(MemoryConsumer::new("cayenne_index_lookup").register(&self.pool));
        let limit =
            (self.account.pool_limit()).map_or(usize::MAX, |limit| limit / QUERY_PAGES_POOL_SHARE);
        let keys = keys.iter().flatten().cloned().collect();
        let deadline = tokio::time::Instant::now() + SHARED_LOOKUP_TIME;
        let pages = self
            .load_pages(index, shape, keys, &held, limit, deadline)
            .await
            .ok()?;
        Some(ProbePages { pages, _held: held })
    }

    /// The entries of the paged runs of key `shape` over `files` for the words
    /// of `read`, and how many rows those runs hold of `files`.
    pub(super) async fn paged_entries(
        &self,
        index: &LookupIndexView,
        shape: usize,
        files: &HashSet<&str>,
        read: &Entries,
    ) -> Result<(Entries, u64), String> {
        const WORDS_AT_ONCE: usize = 1024;
        let mut words: Vec<u64> = read.iter().map(|(word, _, _)| *word).collect();
        words.dedup();
        let (mut entries, mut rows) = (Entries::new(), 0);
        let view = &index.views[shape];
        for run in view.paged_runs() {
            let owned = |file: &str| files.contains(file) && view.covers_paged(file);
            rows += (run.files().iter().zip(run.file_rows()))
                .filter(|(file, _)| owned(file))
                .map(|(_, rows)| rows)
                .sum::<u64>();
            for words in words.chunks(WORDS_AT_ONCE) {
                let held =
                    Arc::new(MemoryConsumer::new("cayenne_index_verify").register(&self.pool));
                let mut pages = Pages::new();
                loop {
                    let needed = run.needed(words, &pages);
                    if needed.is_empty() {
                        break;
                    }
                    let ids = needed.into_iter().collect();
                    let loaded =
                        load_run_pages(&self.account, Arc::clone(run), ids, &held, usize::MAX);
                    for page in loaded.await.map_err(|error| error.to_string())? {
                        pages.insert(page.id(), page);
                    }
                }
                for &word in words {
                    let _ = run
                        .rows(word, &pages, |file, position| {
                            let file = &*run.files()[file];
                            if owned(file) {
                                entries.insert((word, file.to_string(), position));
                            }
                            std::ops::ControlFlow::Continue(())
                        })
                        .map_err(|missing| format!("{missing:?} was not loaded"))?;
                }
            }
        }
        Ok((entries, rows))
    }
}

/// About what a row takes in a paged run.
const BYTES_PER_ROW: usize = 16;

/// Reads the pages of a merge's sources, which it asks for in the order they
/// are stored, ahead of their use.
struct MergeReader {
    runtime: tokio::runtime::Handle,
    /// By run, bytes of its file and where they start.
    read: HashMap<u64, (u64, Bytes)>,
    /// The run whose page was read last, unless the store failed to.
    last: Option<u64>,
}

impl MergeReader {
    fn page(
        &mut self,
        run: &PagedRun,
        page: key_index::tiered::PageId,
    ) -> key_index::persist::Result<Vec<u8>> {
        use key_index::persist::Error;
        self.last = Some(run.id());
        let wanted = run.page_bytes(page).ok_or(Error::Corrupt)?;
        let held = |(start, bytes): &(u64, Bytes)| {
            let from = usize::try_from(wanted.start.checked_sub(*start)?).ok()?;
            let to = usize::try_from(wanted.end.checked_sub(*start)?).ok()?;
            bytes.get(from..to).map(<[u8]>::to_vec)
        };
        if let Some(bytes) = self.read.get(&run.id()).and_then(held) {
            return Ok(bytes);
        }
        let file = PagedRunFile::of(run).ok_or(Error::Corrupt)?;
        let end = wanted.end.max(wanted.start + MERGE_READ_BYTES);
        let read = (self.runtime).block_on(file.read(wanted.start..end));
        let read = read.map_err(|error| {
            if !self.runtime.block_on(file.lost(&error, wanted.end)) {
                self.last = None;
            }
            Error::Truncated
        })?;
        let read = (wanted.start, read);
        let bytes = held(&read).ok_or(Error::Truncated)?;
        self.read.insert(run.id(), read);
        Ok(bytes)
    }
}

/// Hands what is written to it on in parts of `part` bytes, waiting while the
/// receiver is behind.
struct PartWriter {
    parts: tokio::sync::mpsc::Sender<Bytes>,
    part: usize,
    filling: Vec<u8>,
}

impl PartWriter {
    fn send(&mut self, next: Vec<u8>) -> std::io::Result<()> {
        let part = std::mem::replace(&mut self.filling, next);
        (self.parts.blocking_send(part.into()))
            .map_err(|_| std::io::Error::from(std::io::ErrorKind::BrokenPipe))
    }

    fn finish(mut self) -> std::io::Result<()> {
        if self.filling.is_empty() {
            return Ok(());
        }
        self.send(Vec::new())
    }
}

impl Write for PartWriter {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        let taken = bytes.len().min(self.part - self.filling.len());
        self.filling.extend_from_slice(&bytes[..taken]);
        if self.filling.len() == self.part {
            self.send(Vec::with_capacity(self.part))?;
        }
        Ok(taken)
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// The parts to write a run of about `bytes` bytes in. An object store refuses
/// parts below 5 MiB; on local disk they fit the `share` of memory of builds.
fn part_bytes(shared: bool, share: usize, bytes: usize) -> usize {
    if shared {
        return PART_BYTES;
    }
    PART_BYTES
        .min(share / (2 * PARTS_HELD))
        .min(bytes.saturating_mul(2))
        .max(64 << 10)
}

/// Stores the parts received as one object, and returns its size.
async fn store_parts(
    store: &dyn ObjectStore,
    path: &Path,
    mut parts: tokio::sync::mpsc::Receiver<Bytes>,
) -> object_store::Result<u64> {
    let first = parts.recv().await.unwrap_or_default();
    let mut size = first.len() as u64;
    let Some(second) = parts.recv().await else {
        store.put(path, first.into()).await?;
        return Ok(size);
    };
    let mut upload = store.put_multipart(path).await?;
    let mut next = Some(first);
    let mut waiting = Some(second);
    while let Some(part) = next {
        if let Err(error) = upload.put_part(part.into()).await {
            let _ = upload.abort().await;
            return Err(error);
        }
        next = match waiting.take() {
            Some(part) => Some(part),
            None => parts.recv().await,
        };
        size += next.as_ref().map_or(0, |part| part.len() as u64);
    }
    upload.complete().await?;
    Ok(size)
}

impl PersistedRuns {
    /// Removes what an upload that a stopped process did not finish left in the
    /// directories of the paged runs. A local store stages it beside the file,
    /// as `<file>#<number>`, and does not list it.
    pub(super) async fn remove_unfinished(&self) {
        let root = std::path::PathBuf::from(format!("/{}", self.root));
        for key in &self.keys {
            let Ok(mut staged) = tokio::fs::read_dir(root.join(paged_dir(key))).await else {
                continue;
            };
            while let Ok(Some(file)) = staged.next_entry().await {
                let name = file.file_name();
                let unfinished = (name.to_str())
                    .and_then(|name| name.split_once(".prun#"))
                    .is_some_and(|(_, part)| part.parse::<u64>().is_ok());
                if unfinished && let Err(error) = tokio::fs::remove_file(file.path()).await {
                    tracing::debug!(table = %self.table_name, %error, "An unfinished paged secondary index run was not deleted; the next open retries");
                }
            }
        }
    }

    /// Whether registered paged runs are read: a replica reads those its writer
    /// made, whatever its own setting.
    pub(super) fn reads_paged(&self) -> bool {
        if self.writes.allows() {
            self.paging.is_some()
        } else {
            self.native_catalog().is_some()
        }
    }

    /// Registers a paged run over `files`. Returns whether it did: not when a
    /// shared table has lost one of them since, or a newer provider has it.
    async fn register_paged(
        &self,
        record: &IndexRunRecord,
        files: &[String],
    ) -> crate::catalog::CatalogResult<bool> {
        let Some(native) = self.native_catalog() else {
            self.catalog.register_index_run(record).await?;
            return Ok(true);
        };
        let Ok(_change) = self.enter_change() else {
            return Ok(false);
        };
        native
            .register_index_run_covering(
                record,
                files,
                &Self::retired_key(&record.index_key, &record.run_name),
                &self.in_flight.held_keys(),
            )
            .await
    }

    /// Opens the paged run at `path`, of `size` bytes, which was written for
    /// `index`. One that `replaces` runs still held is charged beside them, to
    /// the builds' share.
    async fn open_paged(
        &self,
        path: &Path,
        size: u64,
        index: u128,
        account: &Arc<CayenneMemoryAccount>,
        replaces: bool,
    ) -> Result<(PagedRun, LookupIndexReservation), PersistedReadError> {
        let reserve = |held: &mut LookupIndexReservation, resident: usize, scratch: usize| {
            if replaces {
                held.try_resize_overlapping(resident + scratch)
            } else {
                held.try_resize_with_scratch(resident, scratch)
            }
        };
        let unreadable =
            |error: key_index::persist::Error| PersistedReadError::unreadable(error.to_string());
        let held = self.store.head(path).await;
        if held.map_err(PersistedReadError::store)?.size != size {
            return Err(PersistedReadError::unreadable("its size has changed"));
        }
        let mut held = account
            .try_reserve_lookup_index(0)
            .ok_or(PersistedReadError::BudgetRefused)?;
        let first = size.min(TRAILER_FIRST_READ);
        let first_bytes = usize::try_from(first).unwrap_or(usize::MAX);
        if !reserve(&mut held, 0, first_bytes) {
            return Err(PersistedReadError::BudgetRefused);
        }
        let tail = self.store.get_range(path, size - first..size).await;
        let tail = tail.map_err(PersistedReadError::store)?;
        let range = PagedRun::trailer_bytes(size, &tail).map_err(unreadable)?;
        let len = usize::try_from(range.end - range.start)
            .map_err(|_| PersistedReadError::BudgetRefused)?;
        let opening = PagedRun::open_memory_bound(len).saturating_add(first_bytes);
        if !reserve(&mut held, 0, opening) {
            return Err(PersistedReadError::BudgetRefused);
        }
        let trailer = if let Some(from) = tail.len().checked_sub(len) {
            tail.slice(from..)
        } else {
            let read = self.store.get_range(path, range).await;
            read.map_err(PersistedReadError::store)?
        };
        let opened = tokio::task::spawn_blocking(move || {
            (PagedRun::open(&trailer, index).map_err(unreadable), held)
        });
        let (run, mut held) = opened
            .await
            .map_err(|error| PersistedReadError::Interrupted {
                message: error.to_string(),
            })?;
        let run = run?;
        // What is kept, and a byte for each file's state.
        if !reserve(&mut held, run.heap_bytes() + run.files().len() * 2, 0) {
            return Err(PersistedReadError::BudgetRefused);
        }
        let file = if self.native_catalog().is_some() {
            PagedRunFile::shared(&self.store, path)
        } else {
            PagedRunFile::open(&self.store, path)
        };
        Ok((run.with_attached(file), held))
    }

    /// Opens the paged runs among `registered`, taking their records out of it,
    /// and those of the resident runs whose every file the paged ones cover,
    /// which the next sync removes. A paged run that is damaged is removed.
    /// Every file still wanted is added to `kept`. A replica removes nothing,
    /// and leaves out what it cannot open now.
    pub(super) async fn load_paged(
        &self,
        (keys, replica): (&[String], Option<&Followed<'_>>),
        registered: &mut Vec<IndexRunRecord>,
        account: &Arc<CayenneMemoryAccount>,
        loaded: &mut LoadedRuns,
        kept: &mut HashSet<Path>,
    ) -> Result<(), PersistedReadError> {
        let writer = self.writes.allows() && replica.is_none();
        let deadline = tokio::time::Instant::now() + crate::metastore_layout::HEAD_CONFIRM_DEADLINE;
        for (slot, key) in keys.iter().enumerate() {
            let dir = paged_dir(key);
            let index = u128::from_str_radix(key, 16)
                .map_err(|error| PersistedReadError::unreadable(error.to_string()))?;
            let (paged, rest): (Vec<_>, Vec<_>) = std::mem::take(registered)
                .into_iter()
                .partition(|record| record.index_key == dir);
            *registered = rest;
            let mut covered: HashSet<Arc<str>> = HashSet::new();
            for record in paged {
                let path = self.path(&dir, &record.run_name);
                let id = (dir.clone(), record.run_name.clone());
                if let Some(followed) = replica {
                    let skipped = self.skipped.lock();
                    let owned = |file: &String| {
                        !followed.live.contains(file) || followed.paged[slot].contains(&**file)
                    };
                    if (skipped.get(&id)).is_some_and(|files| files.iter().all(owned)) {
                        continue;
                    }
                }
                let opening = self.open_paged(&path, record.size_bytes, index, account, false);
                let opened = if writer {
                    opening.await
                } else {
                    let opened = tokio::time::timeout_at(deadline, opening).await;
                    opened.unwrap_or_else(|_| {
                        Err(PersistedReadError::Interrupted {
                            message: "a paged run was not read before the deadline".to_string(),
                        })
                    })
                };
                let opened = opened.and_then(|opened| {
                    if opened.0.len() as u64 == record.row_count {
                        return Ok(opened);
                    }
                    Err(PersistedReadError::unreadable(
                        "paged run does not match its registry record",
                    ))
                });
                match opened {
                    Ok((run, held)) => {
                        kept.insert(path);
                        if writer && self.native_catalog().is_some() {
                            let files = run.files().iter().map(ToString::to_string).collect();
                            self.covering.lock().insert(id, files);
                        }
                        covered.extend(run.files().iter().cloned());
                        loaded.bytes = loaded.bytes.saturating_add(run.heap_bytes() as u64);
                        loaded.paged[slot].push(run);
                        match loaded.reservation.as_mut() {
                            Some(all) => all
                                .absorb(held)
                                .map_err(|_| PersistedReadError::BudgetRefused)?,
                            None => loaded.reservation = Some(held),
                        }
                    }
                    Err(error) if !writer => {
                        loaded.refused |= matches!(error, PersistedReadError::BudgetRefused);
                        if matches!(error, PersistedReadError::Unreadable { .. }) {
                            self.damaged.lock().insert(id);
                        }
                        tracing::debug!(table = %self.table_name, run_file = %path, %error, "A paged secondary index run is unavailable; its files can be scanned");
                    }
                    Err(PersistedReadError::BudgetRefused) => {
                        loaded.refused = true;
                        self.keep_refused(&dir, &record.run_name, &path).await;
                        kept.insert(path);
                    }
                    Err(error @ PersistedReadError::Unreadable { .. }) => {
                        tracing::debug!(table = %self.table_name, run_file = %path, %error, "Deleting a paged secondary index run that cannot be read; its files are indexed again");
                        if let Err(error) = self.remove(&dir, &record.run_name).await {
                            tracing::debug!(table = %self.table_name, run_file = %path, %error, "An unreadable paged secondary index run was not deleted; the next sync retries");
                            kept.insert(path);
                        }
                    }
                    Err(error) => return Err(error),
                }
            }
            if covered.is_empty() || replica.is_some() {
                continue;
            }
            for record in std::mem::take(registered) {
                let path = self.path(key, &record.run_name);
                if record.index_key == *key
                    && let Some(files) = self.describe(&path, &record.run_name).await
                    && files.iter().all(|file| covered.contains(file.as_str()))
                {
                    if !writer {
                        let id = (record.index_key, record.run_name);
                        self.skipped.lock().insert(id, files.into());
                    }
                    kept.insert(path);
                } else {
                    registered.push(record);
                }
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests;
