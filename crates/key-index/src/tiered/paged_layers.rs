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

//! Paged runs in a [`TieredIndex`], beside its resident ones.
//!
//! [`IndexView::covers`] and the lookups beside it answer for resident runs
//! only, so a caller that does not load pages reads a paged run's files in
//! full. One that does asks [`IndexView::needed_pages`], loads them, asks
//! again until none is needed, and then takes the rows of both kinds:
//! [`IndexView::try_candidates`] and [`IndexView::try_paged_candidates`].

use std::collections::{BTreeSet, HashMap, HashSet};
use std::io::Write;
use std::ops::ControlFlow;
use std::sync::Arc;

use super::paged::{
    MergeSource, MissingPage, Page, PageId, PagedRun, Pages, merge_to_paged, next_id,
};
use super::{
    Candidate, CoversFiles, FileState, IndexRun, IndexView, Layers, MERGE_FANOUT,
    REWRITE_RETIRED_ROWS_IN, RunEntry, TieredIndex, any_live, live_files, outdated, tier,
    transition_runs,
};
use crate::persist;

/// The pages a batch of lookups holds, by [`PagedRun::id`].
pub type LoadedPages = HashMap<u64, Pages>;

/// Paged runs a merge replaces, and which of their files it keeps.
#[derive(Debug)]
pub struct PagedMerge {
    id: u64,
    sources: Vec<(RunEntry<PagedRun>, Vec<bool>)>,
}

impl PagedMerge {
    /// The runs the merge reads.
    pub fn runs(&self) -> impl Iterator<Item = &Arc<PagedRun>> {
        self.sources.iter().map(|(entry, _)| &entry.run)
    }

    /// Writes the merged run to `out`. `read` returns a page's bytes
    /// ([`PagedRun::page_bytes`]).
    ///
    /// # Errors
    ///
    /// As [`merge_to_paged`].
    pub fn write<W: Write>(
        &self,
        mut read: impl FnMut(&PagedRun, PageId) -> persist::Result<Vec<u8>>,
        out: W,
    ) -> super::Result<(PagedRun, W)> {
        let sources: Vec<MergeSource<'_>> = self
            .sources
            .iter()
            .map(|(entry, live)| MergeSource::paged(&entry.run, live))
            .collect();
        let index = self.runs().next().map_or(0, |run| run.index());
        let (mut merged, out) = merge_to_paged(
            index,
            &sources,
            |i, page| read(&self.sources[i].0.run, page),
            out,
        )?;
        merged.set_origin(self.id);
        Ok((merged, out))
    }
}

fn retired_rows(entry: &RunEntry<PagedRun>) -> u64 {
    entry
        .files
        .iter()
        .zip(entry.run.file_rows())
        .filter(|(state, _)| !state.is_live())
        .map(|(_, rows)| rows)
        .sum()
}

/// Whether a run of `rows` rows whose live files are `files` takes the place
/// of `entry`: it covers all of its live files, and either more besides or the
/// same with fewer than `entry_rows` rows.
fn replaced_by<R: CoversFiles>(
    entry: &RunEntry<R>,
    entry_rows: usize,
    files: &HashSet<&str>,
    rows: usize,
) -> bool {
    let mut held = (entry.run.covered_files().iter())
        .zip(entry.files.iter())
        .filter(|(_, state)| state.is_live())
        .map(|(file, _)| &**file);
    let count = held.clone().count();
    held.all(|file| files.contains(file))
        && (files.len() > count || (files.len() == count && rows < entry_rows))
}

impl IndexView {
    /// Whether a live paged run covers every row of `file`, so that a caller
    /// that loads pages may take the candidates as its complete answer.
    #[must_use]
    pub fn covers_paged(&self, file: &str) -> bool {
        self.layers.paged_covered.contains(file)
    }

    /// The resident runs whose live files a reconcile has all seen, in the
    /// order they were published: those a caller may page out without racing
    /// the write that made them.
    pub fn settled_runs(&self) -> impl Iterator<Item = &Arc<IndexRun>> {
        (self.layers.runs.iter())
            .filter(|entry| {
                let pending = |state: &FileState| matches!(state, FileState::Pending(_));
                !entry.files.iter().any(pending)
            })
            .map(|entry| &entry.run)
    }

    /// The view's paged runs.
    pub fn paged_runs(&self) -> impl Iterator<Item = &Arc<PagedRun>> {
        self.layers.paged.iter().map(|entry| &entry.run)
    }

    /// The pages not in `pages` that looking up the encoded `keys` needs next,
    /// by run: empty once [`Self::try_paged_candidates`] can answer them all.
    /// Runs whose keys span other values are passed over.
    #[must_use]
    pub fn needed_pages(
        &self,
        keys: &[&[u8]],
        pages: &LoadedPages,
    ) -> Vec<(Arc<PagedRun>, BTreeSet<PageId>)> {
        let words: Vec<u64> = keys.iter().map(|key| self.encoder.key_word(key)).collect();
        let none = Pages::new();
        let mut within = Vec::new();
        self.layers
            .paged
            .iter()
            .filter_map(|entry| {
                within.clear();
                within.extend(
                    keys.iter()
                        .zip(&words)
                        .filter(|(key, _)| entry.run.may_hold(key))
                        .map(|(_, &word)| word),
                );
                let held = pages.get(&entry.run.id()).unwrap_or(&none);
                let needed = entry.run.needed(&within, held);
                (!needed.is_empty()).then(|| (Arc::clone(&entry.run), needed))
            })
            .collect()
    }

    /// Visit the candidate rows of `key` in live files of paged runs until the
    /// caller stops.
    ///
    /// # Errors
    ///
    /// When `pages` lacks a page the lookup needs. The rows visited are then
    /// not all of them, and the key must be checked another way.
    pub fn try_paged_candidates(
        &self,
        key: &[u8],
        pages: &LoadedPages,
        mut f: impl FnMut(Candidate<'_>) -> ControlFlow<()>,
    ) -> Result<ControlFlow<()>, MissingPage> {
        let word = self.encoder.key_word(key);
        let none = Pages::new();
        for entry in &self.layers.paged {
            if !entry.run.may_hold(key) {
                continue;
            }
            let held = pages.get(&entry.run.id()).unwrap_or(&none);
            let flow = entry.run.rows(word, held, |file, position| {
                if entry.files.get(file).is_some_and(|state| state.is_live())
                    && let Some(path) = entry.run.files().get(file)
                {
                    f(Candidate {
                        file: path,
                        position,
                    })
                } else {
                    ControlFlow::Continue(())
                }
            })?;
            if flow.is_break() {
                return Ok(flow);
            }
        }
        Ok(ControlFlow::Continue(()))
    }
}

/// Adds a page a caller loaded.
pub fn hold_page(pages: &mut LoadedPages, page: Arc<Page>) {
    pages.entry(page.run()).or_default().insert(page.id(), page);
}

impl TieredIndex {
    /// Replaces the resident `run` with `paged`, which was written from it, in
    /// one swap that keeps each file as live as it is now. Returns whether it
    /// did: not when `run` is no longer published or `paged` is another run's.
    pub fn page_out(&self, run: &Arc<IndexRun>, paged: PagedRun) -> bool {
        if paged.origin() != run.id {
            return false;
        }
        let _swap = self.swap.lock();
        let now = self.layers.load_full();
        let Some(at) = now
            .runs
            .iter()
            .position(|entry| Arc::ptr_eq(&entry.run, run))
        else {
            return false;
        };
        let mut runs = now.runs.clone();
        let files = runs.remove(at).files;
        let mut entries = now.paged.clone();
        entries.push(RunEntry {
            run: Arc::new(paged),
            files,
        });
        self.layers.store(Arc::new(Layers::new(
            runs,
            entries,
            Arc::clone(&now.filter),
        )));
        true
    }

    /// Publishes paged runs opened from storage, where `live` is the complete
    /// file set a reader can see now. A run that covers every live file of a
    /// published one and more, or the same with fewer rows (or as many, when
    /// the published one is resident), takes its place, as
    /// a merge another instance made does of its sources; any other file
    /// already covered keeps the run that covers it. Runs of another encoding, or with no file left, are passed over.
    /// Returns how many were published.
    ///
    /// The caller takes `live` and publishes under one lock with every other
    /// change of the listing, as for [`Self::publish_visible`].
    pub fn publish_paged(&self, add: Vec<PagedRun>, live: &HashSet<&str>) -> usize {
        let _swap = self.swap.lock();
        let now = self.layers.load_full();
        let (mut runs, mut entries) = (now.runs.clone(), now.paged.clone());
        let mut added = 0;
        for run in add {
            if run.encoding() != self.encoder.word_identity() {
                continue;
            }
            let brought: HashSet<&str> = (run.files().iter())
                .map(|file| &**file)
                .filter(|file| live.contains(file))
                .collect();
            // A resident run gives way to its own paged form, a paged one only
            // to a run without rows it holds in vain.
            runs.retain(|entry| !replaced_by(entry, entry.run.len() + 1, &brought, run.len()));
            entries.retain(|entry| !replaced_by(entry, entry.run.len(), &brought, run.len()));
            let (resident, paged) = (live_files(&runs), live_files(&entries));
            let files: Arc<[FileState]> = (run.files().iter())
                .map(|file| {
                    let owned = resident.contains(file) || paged.contains(file);
                    if brought.contains(&**file) && !owned {
                        FileState::Seen
                    } else {
                        FileState::Retired
                    }
                })
                .collect();
            if any_live(&files) {
                entries.push(RunEntry {
                    run: Arc::new(run),
                    files,
                });
                added += 1;
            }
        }
        if added > 0 {
            self.layers.store(Arc::new(Layers::new(
                runs,
                entries,
                Arc::clone(&now.filter),
            )));
        }
        added
    }

    /// Makes the paged runs of a replica those its writer has registered: the
    /// published ones `keep` accepts and `add`. Of runs over one file, as a
    /// merged run and a source of it are, the one with the most live files owns
    /// it, and a paged run owns a file before any resident one. Returns the runs
    /// of either kind that own no file and are not published.
    ///
    /// The caller takes `live` as for [`Self::publish_paged`].
    pub fn follow_paged(
        &self,
        add: Vec<PagedRun>,
        keep: impl Fn(&PagedRun) -> bool,
        live: &HashSet<&str>,
    ) -> Vec<Arc<PagedRun>> {
        let _swap = self.swap.lock();
        let now = self.layers.load_full();
        let mut left = Vec::new();
        let mut candidates: Vec<(usize, RunEntry<PagedRun>)> = Vec::new();
        let published = now.paged.iter().cloned();
        let added = add.into_iter().map(|run| RunEntry {
            files: vec![FileState::Retired; run.files().len()].into(),
            run: Arc::new(run),
        });
        for (at, entry) in published.chain(added).enumerate() {
            if entry.run.encoding() != self.encoder.word_identity()
                || (at < now.paged.len() && !keep(&entry.run))
            {
                left.push(entry.run);
                continue;
            }
            let files = entry.run.files().iter();
            candidates.push((files.filter(|file| live.contains(&***file)).count(), entry));
        }
        candidates.sort_by_key(|(live, entry)| (std::cmp::Reverse(*live), entry.run.len()));
        let mut owned: HashSet<Arc<str>> = HashSet::new();
        let mut paged = Vec::with_capacity(candidates.len());
        for (_, entry) in candidates {
            let files: Arc<[FileState]> = (entry.run.files().iter())
                .map(|file| {
                    if live.contains(&**file) && owned.insert(Arc::clone(file)) {
                        FileState::Seen
                    } else {
                        FileState::Retired
                    }
                })
                .collect();
            if any_live(&files) {
                let run = entry.run;
                paged.push(RunEntry { run, files });
            } else {
                left.push(entry.run);
            }
        }
        let (runs, _) = transition_runs(&now.runs, |file, state| {
            if owned.contains(file) {
                FileState::Retired
            } else {
                state
            }
        });
        self.layers
            .store(Arc::new(Layers::new(runs, paged, Arc::clone(&now.filter))));
        left
    }

    /// Lets go of the published paged runs `keep` rejects, and returns them.
    pub fn retain_paged(&self, keep: impl Fn(&PagedRun) -> bool) -> Vec<Arc<PagedRun>> {
        let _swap = self.swap.lock();
        let now = self.layers.load_full();
        let (kept, left): (Vec<_>, Vec<_>) =
            (now.paged.iter().cloned()).partition(|entry| keep(&entry.run));
        if !left.is_empty() {
            self.layers.store(Arc::new(Layers::new(
                now.runs.clone(),
                kept,
                Arc::clone(&now.filter),
            )));
        }
        left.into_iter().map(|entry| entry.run).collect()
    }

    /// Publishes paged runs of a write that is not visible yet, as
    /// [`Self::publish`] does resident ones: their files are pending until a
    /// reconcile sees them, and a run over a file already covered is passed
    /// over whole. Returns how many were published.
    pub fn publish_paged_pending(&self, add: Vec<PagedRun>) -> usize {
        let _swap = self.swap.lock();
        let now = self.layers.load_full();
        let mut covered: HashSet<Arc<str>> =
            now.covered.union(&now.paged_covered).cloned().collect();
        let mut entries = now.paged.clone();
        let before = entries.len();
        for run in add {
            if run.encoding() != self.encoder.word_identity()
                || run.files().is_empty()
                || run.files().iter().any(|file| covered.contains(file))
            {
                continue;
            }
            covered.extend(run.files().iter().cloned());
            entries.push(RunEntry {
                files: vec![FileState::Pending(0); run.files().len()].into(),
                run: Arc::new(run),
            });
        }
        let added = entries.len() - before;
        if added > 0 {
            self.layers.store(Arc::new(Layers::new(
                now.runs.clone(),
                entries,
                Arc::clone(&now.filter),
            )));
        }
        added
    }

    /// Lets go of `run`, whose file can no longer be read: its files are
    /// uncovered until they are indexed again, and those of a run that took its
    /// place are left alone. Returns whether it was published.
    pub fn drop_paged_run(&self, run: &Arc<PagedRun>) -> bool {
        let _swap = self.swap.lock();
        let now = self.layers.load_full();
        let mut entries = now.paged.clone();
        entries.retain(|entry| !Arc::ptr_eq(&entry.run, run));
        if entries.len() == now.paged.len() {
            return false;
        }
        self.layers.store(Arc::new(Layers::new(
            now.runs.clone(),
            entries,
            Arc::clone(&now.filter),
        )));
        true
    }

    /// The paged runs to merge next: as many of one size tier as a resident
    /// merge takes, when they hold at most `largest_rows` rows, or else one
    /// run at least a quarter of whose rows are of retired files. A bound
    /// keeps the runs of a key that leads with a timestamp narrow in time, so
    /// that lookups pass most of them over.
    #[must_use]
    pub fn paged_merge(&self, largest_rows: usize) -> Option<PagedMerge> {
        let current = self.layers.load();
        let mut by_tier: std::collections::BTreeMap<u32, Vec<&RunEntry<PagedRun>>> =
            std::collections::BTreeMap::new();
        for entry in &current.paged {
            by_tier
                .entry(tier(entry.run.len()))
                .or_default()
                .push(entry);
        }
        let merged = by_tier.into_values().find_map(|mut runs| {
            if runs.len() < MERGE_FANOUT {
                return None;
            }
            // Neighbours in key order, so that the merged run's span is
            // narrow. A run's name breaks ties alike on every instance.
            runs.sort_by_cached_key(|entry| {
                (
                    entry.run.key_range().map(|range| range.min.clone()),
                    entry.run.file_name(0),
                )
            });
            let rows = |runs: &[&RunEntry<PagedRun>]| {
                (runs.iter()).fold(0_usize, |rows, entry| rows.saturating_add(entry.run.len()))
            };
            runs.windows(MERGE_FANOUT)
                .find(|runs| rows(runs) <= largest_rows)
                .map(<[_]>::to_vec)
        });
        let picked = merged.or_else(|| {
            current
                .paged
                .iter()
                .find(|entry| {
                    let retired = u128::from(retired_rows(entry));
                    retired > 0 && retired * REWRITE_RETIRED_ROWS_IN >= entry.run.len() as u128
                })
                .map(|entry| vec![entry])
        })?;
        Some(PagedMerge {
            id: next_id(),
            sources: picked
                .into_iter()
                .map(|entry| {
                    let live = entry.files.iter().map(|state| state.is_live()).collect();
                    (entry.clone(), live)
                })
                .collect(),
        })
    }

    /// Replaces the sources of `merge` with `merged`, which it wrote, each
    /// file as live as it is now. Returns whether it did: not when no source is
    /// published any more, when another run took a source's place or a file the
    /// merge left out is live again, so that it is to be made anew, or when
    /// another merge wrote `merged`.
    pub fn publish_paged_merge(&self, merge: &PagedMerge, merged: PagedRun) -> bool {
        if merged.origin() != merge.id {
            return false;
        }
        let _swap = self.swap.lock();
        let now = self.layers.load_full();
        let mut states = Vec::with_capacity(merged.files().len());
        for (source, live) in &merge.sources {
            let entry = now
                .paged
                .iter()
                .find(|entry| Arc::ptr_eq(&entry.run, &source.run));
            if outdated(source, entry.map(|entry| &entry.files), &now) {
                return false;
            }
            for (at, _) in live.iter().enumerate().filter(|(_, live)| **live) {
                states.push(entry.map_or(FileState::Retired, |entry| entry.files[at]));
            }
        }
        let mut entries: Vec<RunEntry<PagedRun>> = now
            .paged
            .iter()
            .filter(|entry| !merge.runs().any(|run| Arc::ptr_eq(run, &entry.run)))
            .cloned()
            .collect();
        if entries.len() == now.paged.len() {
            return false;
        }
        if any_live(&states) {
            entries.push(RunEntry {
                run: Arc::new(merged),
                files: states.into(),
            });
        }
        self.layers.store(Arc::new(Layers::new(
            now.runs.clone(),
            entries,
            Arc::clone(&now.filter),
        )));
        true
    }
}

#[cfg(test)]
mod tests;
