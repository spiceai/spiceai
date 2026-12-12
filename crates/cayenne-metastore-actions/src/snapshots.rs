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

//! Replaced snapshots, kept as deltas from their successors until no query
//! reads them (`snapshot-deltas` in the protocol model).
//!
//! A query captures a live snapshot and may resolve its manifest (each file's
//! entry and the commit-sequence range the snapshot tags it with) for up to the
//! retention T. So the state keeps a snapshot a record replaces until the sweep
//! forgets it (`ForgetSnapshots`). A compaction carries most files into its new
//! snapshot and stamps one merged range on all of them, so a replaced snapshot
//! differs from its successor mostly in one range: the state keeps it as a
//! [`SnapshotDelta`] instead of a full manifest.

use std::collections::{BTreeMap, BTreeSet};
use std::ops::Bound;
use std::sync::Arc;

use crate::proto::{self as p, FileEntry};
use crate::state::{FileKey, SharedMap, SharedSet, TableState};

/// A snapshot's files by path.
pub type Manifest = BTreeMap<Arc<str>, Arc<FileEntry>>;

/// A commit-sequence range, inclusive: `(min_seq, max_seq)`.
pub type SeqRange = (i64, i64);

/// Per snapshot, the paths a record changed and each one's entry before it.
type Changed = BTreeMap<Arc<str>, Vec<(Arc<str>, Option<Arc<FileEntry>>)>>;

/// A replaced snapshot, kept as a delta from its successor: the table's
/// current snapshot when the record that replaced it committed. Its maps are
/// shared like the state's, so the copy a record makes to rebase it costs no
/// more than what the record changes.
///
/// It resolves to the successor's files, less `added` and the paths `own`
/// names, each with the range from `exceptions`, else `range`, else the
/// successor's own, plus every entry of `own`. The successor may be replaced
/// later, so a snapshot resolves through a chain of deltas to a live one.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SnapshotDelta {
    pub successor: Arc<str>,
    /// The snapshot's whole entry for each file the successor does not name
    /// with the same entry (ranges aside).
    pub own: SharedMap<Arc<str>, Arc<FileEntry>>,
    /// Paths the successor names and the snapshot does not.
    pub added: SharedSet<Arc<str>>,
    /// The range the shared files carry in the snapshot, or `None` when each
    /// takes the successor's range unless `exceptions` names it.
    pub range: Option<SeqRange>,
    /// Shared files whose range differs from `range` (or, with no `range`,
    /// from the successor's).
    pub exceptions: SharedMap<Arc<str>, SeqRange>,
    /// Which departure of the table kept this delta
    /// ([`crate::TableState::snapshot_departures`]).
    pub generation: u64,
}

fn range_of(entry: &FileEntry) -> SeqRange {
    (entry.min_seq, entry.max_seq)
}

/// Whether two entries name the same file with the same contents and
/// statistics, whatever ranges their snapshots tag them with.
fn same_file(a: &FileEntry, b: &FileEntry) -> bool {
    // Destructured, so a new field must be considered here.
    let FileEntry {
        path,
        rows,
        size,
        min_seq: _,
        max_seq: _,
        digest,
        stats,
        partition,
    } = a;
    *path == b.path
        && *rows == b.rows
        && *size == b.size
        && *digest == b.digest
        && *stats == b.stats
        && *partition == b.partition
}

fn with_range(entry: &Arc<FileEntry>, range: SeqRange) -> Arc<FileEntry> {
    if range_of(entry) == range {
        Arc::clone(entry)
    } else {
        Arc::new(FileEntry {
            min_seq: range.0,
            max_seq: range.1,
            ..(**entry).clone()
        })
    }
}

impl SnapshotDelta {
    /// The delta that keeps `old` once `new`, the manifest of `successor`,
    /// replaces it.
    #[must_use]
    pub fn between(old: &Manifest, new: &Manifest, successor: Arc<str>, generation: u64) -> Self {
        let shared = |path: &Arc<str>, entry: &FileEntry| {
            new.get(path).is_some_and(|next| same_file(entry, next))
        };
        let mut counts: BTreeMap<SeqRange, usize> = BTreeMap::new();
        let (mut shared_files, mut inherited) = (0_usize, 0_usize);
        for (path, entry) in old {
            if shared(path, entry) {
                *counts.entry(range_of(entry)).or_default() += 1;
                shared_files += 1;
                inherited += usize::from(
                    new.get(path)
                        .is_some_and(|next| range_of(next) == range_of(entry)),
                );
            }
        }
        // The commonest range, the smallest on a tie, so it is deterministic;
        // or none, each shared file taking the successor's range, when that
        // needs fewer exceptions (a record that replaces files' entries and
        // keeps their ranges, such as a restat).
        let commonest = counts
            .iter()
            .max_by(|a, b| a.1.cmp(b.1).then(b.0.cmp(a.0)))
            .map(|(range, count)| (*range, *count));
        let range = match commonest {
            Some((range, count)) if shared_files - count < shared_files - inherited => Some(range),
            _ => None,
        };
        let mut delta = Self {
            successor,
            own: SharedMap::new(),
            added: new
                .keys()
                .filter(|path| !old.contains_key(*path))
                .cloned()
                .collect(),
            range,
            exceptions: SharedMap::new(),
            generation,
        };
        for (path, entry) in old {
            if !shared(path, entry) {
                delta.own.insert(Arc::clone(path), Arc::clone(entry));
                continue;
            }
            let kept = range.or_else(|| new.get(path).map(|next| range_of(next)));
            if kept != Some(range_of(entry)) {
                delta.exceptions.insert(Arc::clone(path), range_of(entry));
            }
        }
        delta
    }

    /// The manifest this delta keeps, given its successor's.
    #[must_use]
    pub fn resolve(&self, successor: &Manifest) -> Manifest {
        let mut out = Manifest::new();
        for (path, entry) in successor {
            if self.added.contains(path) || self.own.contains_key(path) {
                continue;
            }
            let range = self
                .exceptions
                .get(path)
                .copied()
                .or(self.range)
                .unwrap_or_else(|| range_of(entry));
            out.insert(Arc::clone(path), with_range(entry, range));
        }
        out.extend(
            self.own
                .iter()
                .map(|(path, entry)| (Arc::clone(path), Arc::clone(entry))),
        );
        out
    }

    /// Before the successor's entry for `path` changes in place from
    /// `before`, keep this delta resolving as it does now.
    pub(crate) fn rebase(&mut self, path: &Arc<str>, before: Option<&Arc<FileEntry>>) {
        if self.added.contains(path) || self.own.contains_key(path) {
            return;
        }
        match before {
            None => {
                self.added.insert(Arc::clone(path));
            }
            Some(entry) => {
                let range = self
                    .exceptions
                    .remove(path)
                    .or(self.range)
                    .unwrap_or_else(|| range_of(entry));
                self.own.insert(Arc::clone(path), with_range(entry, range));
            }
        }
    }

    /// The action a checkpoint states this delta with.
    #[must_use]
    pub fn to_proto(&self, table_id: &str, snapshot_id: &str) -> p::SnapshotDelta {
        let range = |(min, max): SeqRange| p::SeqRange { min, max };
        p::SnapshotDelta {
            table_id: table_id.to_string(),
            snapshot_id: snapshot_id.to_string(),
            successor: self.successor.to_string(),
            own: self.own.values().map(|entry| (**entry).clone()).collect(),
            added: self.added.iter().map(ToString::to_string).collect(),
            range: self.range.map(range),
            exceptions: self
                .exceptions
                .iter()
                .map(|(path, r)| p::SeqRangeException {
                    path: path.to_string(),
                    range: Some(range(*r)),
                })
                .collect(),
            generation: self.generation,
        }
    }

    /// The delta a checkpoint's `SetSnapshotDelta` states, or `None` when a
    /// range exception names no range.
    #[must_use]
    pub fn from_proto(delta: &p::SnapshotDelta) -> Option<Self> {
        let range = |r: &p::SeqRange| (r.min, r.max);
        Some(Self {
            successor: Arc::from(delta.successor.as_str()),
            own: delta
                .own
                .iter()
                .map(|entry| (Arc::from(entry.path.as_str()), Arc::new(entry.clone())))
                .collect(),
            added: delta
                .added
                .iter()
                .map(|path| Arc::from(path.as_str()))
                .collect(),
            range: delta.range.as_ref().map(range),
            exceptions: delta
                .exceptions
                .iter()
                .map(|e| Some((Arc::from(e.path.as_str()), range(e.range.as_ref()?))))
                .collect::<Option<_>>()?,
            generation: delta.generation,
        })
    }
}

/// The manifest of `snapshot` in a table whose files, kept deltas and live
/// snapshots are these: its rows when it is live or staged, else its delta
/// resolved through the chain of successors.
fn resolve_in(
    files: &SharedMap<FileKey, Arc<FileEntry>>,
    replaced: &SharedMap<Arc<str>, Arc<SnapshotDelta>>,
    live: &BTreeSet<Arc<str>>,
    snapshot: &str,
) -> Option<Manifest> {
    let mut chain: Vec<&SnapshotDelta> = Vec::new();
    let mut at: &str = snapshot;
    // A chain visits each replaced snapshot at most once; a longer one would be
    // a cycle, which no record makes.
    for _ in 0..=replaced.len() {
        let rows = rows_of(files, at);
        // A kept delta comes before an empty live snapshot: a record that makes
        // a replaced snapshot live again restores its rows from it.
        if rows.is_empty()
            && let Some(delta) = replaced.get(at)
        {
            chain.push(delta);
            at = delta.successor.as_ref();
            continue;
        }
        if !rows.is_empty() || live.contains(at) {
            return Some(
                chain
                    .iter()
                    .rev()
                    .fold(rows, |manifest, delta| delta.resolve(&manifest)),
            );
        }
        return None;
    }
    None
}

/// Whether `files` holds a row for `snapshot`.
pub(crate) fn has_rows(files: &SharedMap<FileKey, Arc<FileEntry>>, snapshot: &str) -> bool {
    let start: FileKey = (Arc::from(snapshot), Arc::from(""));
    files
        .range((Bound::Included(start), Bound::Unbounded))
        .next()
        .is_some_and(|((s, _), _)| s.as_ref() == snapshot)
}

/// The rows `files` holds for `snapshot`.
pub(crate) fn rows_of(files: &SharedMap<FileKey, Arc<FileEntry>>, snapshot: &str) -> Manifest {
    let start: FileKey = (Arc::from(snapshot), Arc::from(""));
    files
        .range((Bound::Included(start), Bound::Unbounded))
        .take_while(|((s, _), _)| s.as_ref() == snapshot)
        .map(|((_, path), entry)| (Arc::clone(path), Arc::clone(entry)))
        .collect()
}

impl TableState {
    /// Whether the state keeps statistics for `snapshot`'s files: it is live,
    /// or holds rows (staged). Statistics are a cache of those files; one
    /// collected for a snapshot replaced or forgotten since is dropped.
    #[must_use]
    pub fn keeps_file_stats(&self, snapshot: &str) -> bool {
        self.live_snapshots().contains(snapshot) || has_rows(&self.files, snapshot)
    }

    /// The manifest of `snapshot`: its rows when it is live or staged, else
    /// its delta resolved through the chain of successors to a live snapshot.
    /// `None` for a snapshot the state does not hold (never written, or
    /// forgotten).
    #[must_use]
    pub fn snapshot_manifest(&self, snapshot: &str) -> Option<Manifest> {
        let live: BTreeSet<Arc<str>> = self.live_snapshots().into_iter().map(Arc::from).collect();
        resolve_in(&self.files, &self.replaced, &live, snapshot)
    }

    /// Every kept replaced snapshot's manifest, each chain resolved once: a
    /// snapshot resolves from its successor's manifest, resolved first.
    #[must_use]
    pub fn replaced_manifests(&self) -> BTreeMap<Arc<str>, Manifest> {
        let live: BTreeSet<Arc<str>> = self.live_snapshots().into_iter().map(Arc::from).collect();
        let mut resolved: BTreeMap<Arc<str>, Manifest> = BTreeMap::new();
        for start in self.replaced.keys() {
            // Walk to the first snapshot already resolved, or to a live one.
            let mut chain: Vec<&Arc<str>> = Vec::new();
            let mut at = start;
            let mut base: Option<Manifest> = None;
            for _ in 0..=self.replaced.len() {
                if let Some(manifest) = resolved.get(at) {
                    base = Some(manifest.clone());
                    break;
                }
                match self.replaced.get(at) {
                    Some(delta) if rows_of(&self.files, at).is_empty() => {
                        chain.push(at);
                        at = &delta.successor;
                    }
                    _ => {
                        base = resolve_in(&self.files, &self.replaced, &live, at);
                        break;
                    }
                }
            }
            let Some(mut manifest) = base else {
                continue;
            };
            for id in chain.into_iter().rev() {
                manifest = self.replaced[id].resolve(&manifest);
                resolved.insert(Arc::clone(id), manifest.clone());
            }
        }
        resolved
    }

    /// Turns the kept replaced snapshots among `snapshots` back into rows
    /// holding their manifests, before a record changes them, so it changes
    /// the manifest each resolves to and not an empty one. Every manifest
    /// resolves before any delta is dropped, so restoring one snapshot never
    /// cuts the chain of another that resolves through it. Returns the
    /// departure each was kept under.
    ///
    /// # Errors
    ///
    /// The id of a kept snapshot whose delta does not resolve; the state then
    /// is unchanged.
    pub(crate) fn restore_rows<'a>(
        &mut self,
        snapshots: impl IntoIterator<Item = &'a str>,
    ) -> Result<BTreeMap<Arc<str>, u64>, Arc<str>> {
        let mut manifests: BTreeMap<Arc<str>, (u64, Manifest)> = BTreeMap::new();
        for snapshot in snapshots {
            let Some((id, delta)) = self.replaced.get_key_value(snapshot) else {
                continue;
            };
            if manifests.contains_key(id) {
                continue;
            }
            let manifest = self
                .snapshot_manifest(snapshot)
                .ok_or_else(|| Arc::clone(id))?;
            manifests.insert(Arc::clone(id), (delta.generation, manifest));
        }
        let mut restored = BTreeMap::new();
        for (id, (generation, manifest)) in manifests {
            self.replaced.remove(&id);
            for (path, entry) in manifest {
                self.files.insert((Arc::clone(&id), path), entry);
            }
            restored.insert(id, generation);
        }
        Ok(restored)
    }

    /// The kept replaced snapshots outside `selected` whose chain of
    /// successors passes through a snapshot in it.
    pub(crate) fn resolving_through(&self, selected: &BTreeSet<&str>) -> Vec<Arc<str>> {
        self.replaced
            .iter()
            .filter(|(id, _)| !selected.contains(id.as_ref()))
            .filter(|(_, delta)| {
                let mut at = Some(delta.successor.as_ref());
                // A chain visits each replaced snapshot at most once.
                for _ in 0..=self.replaced.len() {
                    let Some(snapshot) = at else {
                        return false;
                    };
                    if selected.contains(snapshot) {
                        return true;
                    }
                    at = self.replaced.get(snapshot).map(|d| d.successor.as_ref());
                }
                false
            })
            .map(|(id, _)| Arc::clone(id))
            .collect()
    }

    /// Drops `snapshot`'s rows and statistics.
    fn drop_rows(&mut self, snapshot: &Arc<str>) {
        for path in rows_of(&self.files, snapshot).into_keys() {
            self.files.remove(&(Arc::clone(snapshot), path));
        }
        self.drop_file_stats(snapshot);
    }

    /// Drops `snapshot`'s statistics.
    pub(crate) fn drop_file_stats(&mut self, snapshot: &Arc<str>) {
        let stats: Vec<FileKey> = self
            .file_stats
            .range((
                Bound::Included((Arc::clone(snapshot), Arc::from(""))),
                Bound::Unbounded,
            ))
            .take_while(|((s, _), _)| s == snapshot)
            .map(|(key, _)| key.clone())
            .collect();
        for key in stats {
            self.file_stats.remove(&key);
        }
    }

    /// Keeps the snapshots a record took out of the live set, given the
    /// table's `files`, `replaced` and live snapshots before the record, and
    /// the replaced snapshots whose rows it restored to change them, with the
    /// departure each was kept under (`restored`): rebases the deltas that resolve through a snapshot the
    /// record changed, then keeps each departed or restored snapshot that is
    /// not live as a delta from the current one, dropping its rows and
    /// statistics. A restored snapshot the record left with no rows is kept
    /// with an empty manifest, so the deltas that resolve through it still do.
    ///
    /// # Errors
    ///
    /// The id of a replaced snapshot the record made live again whose delta
    /// does not resolve.
    pub(crate) fn keep_replaced(
        &mut self,
        files_before: &SharedMap<FileKey, Arc<FileEntry>>,
        replaced_before: &SharedMap<Arc<str>, Arc<SnapshotDelta>>,
        live_before: &BTreeSet<Arc<str>>,
        restored: &BTreeMap<Arc<str>, u64>,
    ) -> Result<(), Arc<str>> {
        let live_after: BTreeSet<Arc<str>> =
            self.live_snapshots().into_iter().map(Arc::from).collect();
        // A replaced snapshot made live again holds, as rows, the manifest it
        // had before the record, beside any row the record adds for it.
        for snapshot in &live_after {
            if self.replaced.contains_key(snapshot) {
                let manifest = resolve_in(files_before, replaced_before, live_before, snapshot)
                    .ok_or_else(|| Arc::clone(snapshot))?;
                for (path, entry) in manifest {
                    let key = (Arc::clone(snapshot), path);
                    if !self.files.contains_key(&key) {
                        self.files.insert(key, entry);
                    }
                }
                self.replaced.remove(snapshot);
            }
        }
        // Rebase the deltas kept before the record whose successor stayed live
        // and changed in place.
        let mut changed = Changed::new();
        for item in files_before.diff(&self.files) {
            let (key, before) = match item {
                imbl::ordmap::DiffItem::Add(key, _) => (key, None),
                imbl::ordmap::DiffItem::Update { old, new } => {
                    if old.1 == new.1 {
                        continue;
                    }
                    (old.0, Some(old.1))
                }
                imbl::ordmap::DiffItem::Remove(key, entry) => (key, Some(entry)),
            };
            // A snapshot with rows on both sides: live, or restored to change.
            let rows_before = live_before.contains(&key.0) || restored.contains_key(&key.0);
            let rows_after = live_after.contains(&key.0) || restored.contains_key(&key.0);
            if rows_before && rows_after {
                changed
                    .entry(Arc::clone(&key.0))
                    .or_default()
                    .push((Arc::clone(&key.1), before.cloned()));
            }
        }
        if !changed.is_empty() {
            let rebased: Vec<Arc<str>> = self
                .replaced
                .iter()
                .filter(|(id, delta)| {
                    replaced_before.contains_key(*id) && changed.contains_key(&delta.successor)
                })
                .map(|(id, _)| Arc::clone(id))
                .collect();
            for id in rebased {
                if let Some(delta) = self.replaced.get_mut(&id) {
                    let delta = Arc::make_mut(delta);
                    for (path, before) in &changed[&delta.successor] {
                        delta.rebase(path, before.as_ref());
                    }
                }
            }
        }
        // Keep each departed snapshot, with its manifest before the record,
        // under a new departure; and each restored one left out of the live
        // set, with its manifest after, under the departure it was kept under,
        // since it has not been live since: its forget stays due when it was.
        let departed: Vec<(Arc<str>, Manifest, Option<u64>)> = live_before
            .iter()
            .filter(|snapshot| !live_after.contains(*snapshot))
            .map(|snapshot| (Arc::clone(snapshot), rows_of(files_before, snapshot), None))
            .chain(
                restored
                    .iter()
                    .filter(|(snapshot, _)| !live_after.contains(*snapshot))
                    .map(|(snapshot, generation)| {
                        (
                            Arc::clone(snapshot),
                            rows_of(&self.files, snapshot),
                            Some(*generation),
                        )
                    }),
            )
            .collect();
        if departed.is_empty() {
            return Ok(());
        }
        let current: Arc<str> = Arc::from(self.current_snapshot_id.as_str());
        let successor = rows_of(&self.files, &current);
        for (snapshot, old, kept_under) in departed {
            let generation = kept_under.unwrap_or_else(|| {
                self.snapshot_departures += 1;
                self.snapshot_departures
            });
            let delta = SnapshotDelta::between(&old, &successor, Arc::clone(&current), generation);
            self.replaced.insert(Arc::clone(&snapshot), Arc::new(delta));
            self.drop_rows(&snapshot);
        }
        Ok(())
    }

    /// Forgets `snapshots` and every kept snapshot that resolves through one.
    pub(crate) fn forget_snapshots<'a>(&mut self, snapshots: impl IntoIterator<Item = &'a str>) {
        let mut gone: BTreeSet<Arc<str>> = snapshots
            .into_iter()
            .filter(|s| self.replaced.contains_key(*s))
            .map(Arc::from)
            .collect();
        loop {
            let more: Vec<Arc<str>> = self
                .replaced
                .iter()
                .filter(|(id, delta)| !gone.contains(*id) && gone.contains(&delta.successor))
                .map(|(id, _)| Arc::clone(id))
                .collect();
            if more.is_empty() {
                break;
            }
            gone.extend(more);
        }
        for id in gone {
            self.replaced.remove(&id);
            self.drop_rows(&id);
        }
    }

    /// Takes forgotten retired files out of every delta: a retired file is
    /// live nowhere, so no delta resolves to it through a successor.
    pub(crate) fn forget_in_deltas(&mut self, forgotten: &BTreeSet<&str>) {
        let touched: Vec<Arc<str>> = self
            .replaced
            .iter()
            .filter(|(_, delta)| forgotten.iter().any(|path| delta.own.contains_key(*path)))
            .map(|(id, _)| Arc::clone(id))
            .collect();
        for id in touched {
            if let Some(delta) = self.replaced.get_mut(&id) {
                let own = &mut Arc::make_mut(delta).own;
                for path in forgotten {
                    own.remove(*path);
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    //! Replaced snapshots against an oracle that keeps every snapshot's full
    //! manifest as it was when a record replaced it: the representation this
    //! module replaces, kept independently of any delta.
    use std::collections::{BTreeMap, BTreeSet};
    use std::sync::Arc;

    use prost::Message;

    use crate::proto::{
        self as p, Action, AddFiles, CreateTable, FileEntry, Record, Select, action::Kind,
    };
    use crate::{DatasetState, state_as_root};

    const TABLE: &str = "t";

    /// `SplitMix64`: a seeded generator, so a failure names its seed.
    struct Rng(u64);
    impl Rng {
        fn next(&mut self) -> u64 {
            self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
            let mut z = self.0;
            z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
            z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
            z ^ (z >> 31)
        }
        fn below(&mut self, n: usize) -> usize {
            usize::try_from(self.next() % u64::try_from(n).expect("n fits")).expect("fits")
        }
    }

    type Files = BTreeMap<String, FileEntry>;

    /// What a query may resolve: every snapshot's manifest, kept in full.
    #[derive(Default)]
    struct Oracle {
        current: String,
        groups: BTreeSet<String>,
        live: BTreeMap<String, Files>,
        replaced: BTreeMap<String, (Files, String)>,
        /// Departures so far, and the one each replaced snapshot is kept
        /// under: a write to a replaced snapshot keeps its departure.
        departures: u64,
        generations: BTreeMap<String, u64>,
    }

    impl Oracle {
        fn depart(&mut self, snapshot: &str) {
            if let Some(files) = self.live.remove(snapshot) {
                self.replaced
                    .insert(snapshot.to_string(), (files, self.current.clone()));
                self.departures += 1;
                self.generations
                    .insert(snapshot.to_string(), self.departures);
            }
        }
    }

    fn entry(path: &str, seq: i64) -> FileEntry {
        FileEntry {
            path: path.to_string(),
            rows: 1,
            size: 10,
            min_seq: seq,
            max_seq: seq,
            digest: Some(format!("d-{path}")),
            ..FileEntry::default()
        }
    }

    fn add(snapshot: &str, files: Vec<FileEntry>, upsert: bool) -> Action {
        Action::new(Kind::AddFiles(AddFiles {
            table_id: TABLE.into(),
            snapshot_id: snapshot.into(),
            files,
            upsert,
        }))
    }

    fn set_current(snapshot: &str) -> Action {
        Action::new(Kind::SetCurrentSnapshot(p::SetCurrentSnapshot {
            table_id: TABLE.into(),
            snapshot_id: snapshot.into(),
            expected_previous: None,
        }))
    }

    fn by_snapshot(kind: fn(p::RemoveBySnapshot) -> Kind, ids: &[String]) -> Action {
        Action::new(kind(p::RemoveBySnapshot {
            table_id: TABLE.into(),
            select: Select::Listed as i32,
            snapshot_ids: ids.to_vec(),
        }))
    }

    fn commit(state: &mut DatasetState, actions: Vec<Action>) {
        state
            .apply(&Record {
                actions,
                committed_unix_ms: 0,
            })
            .expect("a record the generator builds applies");
    }

    /// Every snapshot the oracle keeps resolves to its manifest exactly, and
    /// `files` holds rows for live snapshots only.
    fn check(state: &DatasetState, oracle: &Oracle, seed: u64, step: usize) {
        let table = &state.tables[TABLE];
        let all = oracle
            .live
            .iter()
            .chain(oracle.replaced.iter().map(|(s, (f, _))| (s, f)));
        for (snapshot, files) in all {
            let found: Files = table
                .snapshot_manifest(snapshot)
                .unwrap_or_else(|| panic!("seed {seed} step {step}: {snapshot} resolves"))
                .into_iter()
                .map(|(path, e)| (path.to_string(), (*e).clone()))
                .collect();
            assert_eq!(
                &found, files,
                "seed {seed} step {step}: snapshot {snapshot}"
            );
        }
        // The memoized resolution of every chain agrees with the oracle too.
        let all_replaced: BTreeMap<String, Files> = table
            .replaced_manifests()
            .into_iter()
            .map(|(snapshot, manifest)| {
                let files = manifest
                    .into_iter()
                    .map(|(path, e)| (path.to_string(), (*e).clone()))
                    .collect();
                (snapshot.to_string(), files)
            })
            .collect();
        let expected_replaced: BTreeMap<String, Files> = oracle
            .replaced
            .iter()
            .map(|(s, (f, _))| (s.clone(), f.clone()))
            .collect();
        assert_eq!(
            all_replaced, expected_replaced,
            "seed {seed} step {step}: all replaced"
        );
        let kept: BTreeMap<&str, u64> = table
            .replaced
            .iter()
            .map(|(s, d)| (s.as_ref(), d.generation))
            .collect();
        let expected: BTreeMap<&str, u64> = oracle
            .replaced
            .keys()
            .map(|s| (s.as_str(), oracle.generations[s]))
            .collect();
        assert_eq!(
            table.snapshot_departures, oracle.departures,
            "seed {seed} step {step}: departures"
        );
        assert_eq!(
            kept, expected,
            "seed {seed} step {step}: kept snapshots and generations"
        );
        for (snapshot, _) in table.files.keys() {
            assert!(
                oracle.live.contains_key(snapshot.as_ref()),
                "seed {seed} step {step}: rows for {snapshot}, which is not live"
            );
        }
        for (snapshot, _) in table.file_stats.keys() {
            assert!(
                oracle.live.contains_key(snapshot.as_ref()),
                "seed {seed} step {step}: statistics for {snapshot}, which is not live"
            );
        }
    }

    /// Runs one seeded history; returns how many replaced snapshots it made
    /// live again.
    fn run(seed: u64, steps: usize) -> usize {
        let mut revived = 0;
        let mut rng = Rng(seed);
        let mut state = DatasetState::default();
        commit(
            &mut state,
            vec![Action::new(Kind::CreateTable(CreateTable {
                table_id: TABLE.into(),
                name: TABLE.into(),
                path: "data".into(),
                current_snapshot_id: "s0".into(),
                ..CreateTable::default()
            }))],
        );
        let mut oracle = Oracle {
            current: "s0".into(),
            ..Oracle::default()
        };
        oracle.live.insert("s0".into(), Files::new());
        let (mut next_snapshot, mut next_file, mut seq) = (1, 0, 1_i64);
        for step in 0..steps {
            let last = state.clone();
            let current = oracle.current.clone();
            let files = oracle.live[&current].clone();
            match rng.below(15) {
                // Append in place.
                0..=2 => {
                    let path = format!("f{next_file}");
                    next_file += 1;
                    let file = entry(&path, seq);
                    seq += 1;
                    commit(&mut state, vec![add(&current, vec![file.clone()], false)]);
                    oracle
                        .live
                        .get_mut(&current)
                        .expect("live")
                        .insert(path, file);
                }
                // Upsert an entry in place.
                3 if !files.is_empty() => {
                    let path = files.keys().nth(rng.below(files.len())).expect("some");
                    let mut file = files[path].clone();
                    file.rows += 1;
                    commit(&mut state, vec![add(&current, vec![file.clone()], true)]);
                    oracle
                        .live
                        .get_mut(&current)
                        .expect("live")
                        .insert(path.clone(), file);
                }
                // Remove in place: the record shape `remove_snapshot_files` commits.
                4 if !files.is_empty() => {
                    let path = files
                        .keys()
                        .nth(rng.below(files.len()))
                        .expect("some")
                        .clone();
                    let kept: Vec<FileEntry> = files
                        .iter()
                        .filter(|(p, _)| **p != path)
                        .map(|(_, f)| f.clone())
                        .collect();
                    let mut actions = vec![by_snapshot(
                        Kind::RemoveFiles,
                        std::slice::from_ref(&current),
                    )];
                    if !kept.is_empty() {
                        actions.push(add(&current, kept, false));
                    }
                    commit(&mut state, actions);
                    oracle.live.get_mut(&current).expect("live").remove(&path);
                }
                // Compact: merge two files, carry the rest with one stamped range,
                // or restat: a new snapshot with one entry changed.
                5 | 6 if files.len() >= 2 => {
                    let snapshot = format!("s{next_snapshot}");
                    next_snapshot += 1;
                    let mut new = Files::new();
                    if rng.below(3) == 0 {
                        let path = files.keys().nth(rng.below(files.len())).expect("some");
                        new.clone_from(&files);
                        new.get_mut(path).expect("some").digest = Some(format!("restat-{step}"));
                    } else {
                        let min = files.values().map(|f| f.min_seq).min().expect("some");
                        let max = files.values().map(|f| f.max_seq).max().expect("some");
                        for (path, file) in files.iter().skip(2) {
                            let mut file = file.clone();
                            file.min_seq = min;
                            file.max_seq = max;
                            new.insert(path.clone(), file);
                        }
                        let path = format!("f{next_file}");
                        next_file += 1;
                        let mut merged = entry(&path, min);
                        merged.max_seq = max;
                        new.insert(path, merged);
                    }
                    commit(
                        &mut state,
                        vec![
                            add(&snapshot, new.values().cloned().collect(), false),
                            set_current(&snapshot),
                        ],
                    );
                    oracle.current.clone_from(&snapshot);
                    oracle.live.insert(snapshot, new);
                    oracle.depart(&current);
                }
                // Protect the current snapshot behind a copy.
                7 if oracle.groups.len() < 2 => {
                    let snapshot = format!("s{next_snapshot}");
                    next_snapshot += 1;
                    commit(
                        &mut state,
                        vec![
                            Action::new(Kind::SetGroup(p::SetGroup {
                                table_id: TABLE.into(),
                                snapshot_id: current.clone(),
                                seq,
                            })),
                            add(&snapshot, files.values().cloned().collect(), false),
                            set_current(&snapshot),
                        ],
                    );
                    oracle.groups.insert(current);
                    oracle.current.clone_from(&snapshot);
                    oracle.live.insert(snapshot, files);
                }
                // Drop a protection: the snapshot leaves the live set.
                8 if !oracle.groups.is_empty() => {
                    let group = oracle
                        .groups
                        .iter()
                        .nth(rng.below(oracle.groups.len()))
                        .expect("some")
                        .clone();
                    commit(
                        &mut state,
                        vec![Action::new(Kind::RemoveGroups(p::RemoveGroups {
                            table_id: TABLE.into(),
                            select: Select::Listed as i32,
                            snapshot_ids: vec![group.clone()],
                            require_present: true,
                        }))],
                    );
                    oracle.groups.remove(&group);
                    oracle.depart(&group);
                }
                // Protect a replaced snapshot again: refused while it names a
                // retired file, else it is live with the manifest it had.
                9 if !oracle.replaced.is_empty() => {
                    let snapshot = oracle
                        .replaced
                        .keys()
                        .nth(rng.below(oracle.replaced.len()))
                        .expect("some")
                        .clone();
                    let outcome = state.apply(&Record {
                        actions: vec![Action::new(Kind::SetGroup(p::SetGroup {
                            table_id: TABLE.into(),
                            snapshot_id: snapshot.clone(),
                            seq,
                        }))],
                        committed_unix_ms: 0,
                    });
                    let retired = &state.tables[TABLE].retired;
                    let names_retired = oracle.replaced[&snapshot]
                        .0
                        .keys()
                        .any(|path| retired.contains(path));
                    match outcome {
                        Ok(()) => {
                            assert!(
                                !names_retired,
                                "seed {seed} step {step}: revived a retired file"
                            );
                            revived += 1;
                            let (files, _) = oracle.replaced.remove(&snapshot).expect("kept");
                            oracle.generations.remove(&snapshot);
                            // What resolved through it now resolves through its rows.
                            oracle.groups.insert(snapshot.clone());
                            oracle.live.insert(snapshot, files);
                        }
                        Err(error) => assert!(
                            names_retired,
                            "seed {seed} step {step}: revive refused: {error:?}"
                        ),
                    }
                }
                // Write a replaced snapshot's files: upsert an entry or add a
                // new file, rewrite it without one file (the record
                // `remove_snapshot_files` commits), or protect it again in the
                // record that rewrites it.
                10 if !oracle.replaced.is_empty() => {
                    let snapshot = oracle
                        .replaced
                        .keys()
                        .nth(rng.below(oracle.replaced.len()))
                        .expect("some")
                        .clone();
                    let mut files = oracle.replaced[&snapshot].0.clone();
                    let variant = rng.below(3);
                    let mut actions = Vec::new();
                    if variant == 2 {
                        actions.push(Action::new(Kind::SetGroup(p::SetGroup {
                            table_id: TABLE.into(),
                            snapshot_id: snapshot.clone(),
                            seq,
                        })));
                    }
                    if variant == 0 || files.is_empty() {
                        let file = if files.is_empty() || rng.below(2) == 0 {
                            let path = format!("f{next_file}");
                            next_file += 1;
                            seq += 1;
                            entry(&path, seq - 1)
                        } else {
                            let path = files.keys().nth(rng.below(files.len())).expect("some");
                            let mut file = files[path].clone();
                            file.rows += 1;
                            file
                        };
                        actions.push(add(&snapshot, vec![file.clone()], true));
                        files.insert(file.path.clone(), file);
                    } else {
                        let path = files
                            .keys()
                            .nth(rng.below(files.len()))
                            .expect("some")
                            .clone();
                        files.remove(&path);
                        actions.push(by_snapshot(
                            Kind::RemoveFiles,
                            std::slice::from_ref(&snapshot),
                        ));
                        if !files.is_empty() {
                            actions.push(add(&snapshot, files.values().cloned().collect(), false));
                        }
                    }
                    let retired = state.tables[TABLE].retired.clone();
                    let outcome = state.apply(&Record {
                        actions,
                        committed_unix_ms: 0,
                    });
                    let names_retired = files.keys().any(|path| retired.contains(path));
                    match outcome {
                        Ok(()) if variant == 2 => {
                            assert!(
                                !names_retired,
                                "seed {seed} step {step}: revived a retired file"
                            );
                            revived += 1;
                            oracle.replaced.remove(&snapshot);
                            oracle.generations.remove(&snapshot);
                            oracle.groups.insert(snapshot.clone());
                            oracle.live.insert(snapshot, files);
                        }
                        // It stays replaced, resolving through the current
                        // snapshot to its new manifest.
                        Ok(()) => {
                            oracle
                                .replaced
                                .insert(snapshot, (files, oracle.current.clone()));
                        }
                        Err(error) => {
                            assert!(
                                variant == 2 && names_retired,
                                "seed {seed} step {step}: write refused: {error:?}"
                            );
                            // A refused record leaves no usable state: rebuild
                            // it from a checkpoint of the last committed one.
                            state = last.clone();
                        }
                    }
                }
                // A scan's statistics for a live or replaced snapshot.
                11 => {
                    let snapshots: Vec<String> = oracle
                        .live
                        .keys()
                        .chain(oracle.replaced.keys())
                        .cloned()
                        .collect();
                    let snapshot = &snapshots[rng.below(snapshots.len())];
                    commit(
                        &mut state,
                        vec![Action::new(Kind::SetFileStats(p::SetFileStats {
                            table_id: TABLE.into(),
                            stat: Some(p::FileStat {
                                snapshot_id: snapshot.clone(),
                                path: format!("stat-{step}"),
                                size: 1,
                                rows: 1,
                                blob: None,
                            }),
                        }))],
                    );
                }
                // Stage files and their statistics in a snapshot not yet live,
                // then clear it, as a write that gives up does.
                13 => {
                    let staged = format!("staged{step}");
                    let path = format!("f{next_file}");
                    next_file += 1;
                    commit(
                        &mut state,
                        vec![add(&staged, vec![entry(&path, seq)], false)],
                    );
                    commit(
                        &mut state,
                        vec![Action::new(Kind::SetFileStats(p::SetFileStats {
                            table_id: TABLE.into(),
                            stat: Some(p::FileStat {
                                snapshot_id: staged.clone(),
                                path,
                                size: 1,
                                rows: 1,
                                blob: None,
                            }),
                        }))],
                    );
                    commit(
                        &mut state,
                        vec![by_snapshot(
                            Kind::RemoveFiles,
                            std::slice::from_ref(&staged),
                        )],
                    );
                }
                // Clear every snapshot's files but the current one's, as the
                // local manifest prune does; or but the current one's and a
                // replaced one's, which keeps its manifest even when it
                // resolves through a cleared one.
                12 if oracle.groups.is_empty() && rng.below(4) == 0 => {
                    let kept: Option<String> = (!oracle.replaced.is_empty() && rng.below(2) == 0)
                        .then(|| {
                            oracle
                                .replaced
                                .keys()
                                .nth(rng.below(oracle.replaced.len()))
                                .expect("some")
                                .clone()
                        });
                    commit(
                        &mut state,
                        vec![Action::new(Kind::RemoveFiles(p::RemoveBySnapshot {
                            table_id: TABLE.into(),
                            select: Select::AllExcept as i32,
                            snapshot_ids: std::iter::once(current.clone())
                                .chain(kept.clone())
                                .collect(),
                        }))],
                    );
                    let kept = kept.map(|snapshot| {
                        let (files, _) = oracle.replaced.remove(&snapshot).expect("kept");
                        let generation = oracle.generations[&snapshot];
                        (snapshot, files, generation)
                    });
                    oracle.replaced.clear();
                    oracle.generations.clear();
                    if let Some((snapshot, files, generation)) = kept {
                        oracle.generations.insert(snapshot.clone(), generation);
                        oracle.replaced.insert(snapshot, (files, current));
                    }
                }
                // The sweep: forget retired files no live snapshot names, and
                // replaced snapshots with what resolves through them.
                _ => {
                    let forget: Vec<String> = state.tables[TABLE]
                        .retired
                        .iter()
                        .filter(|_| rng.below(2) == 0)
                        .cloned()
                        .collect();
                    let mut gone: BTreeSet<String> = oracle
                        .replaced
                        .keys()
                        .filter(|_| rng.below(3) == 0)
                        .cloned()
                        .collect();
                    loop {
                        let more: Vec<String> = oracle
                            .replaced
                            .iter()
                            .filter(|(s, (_, next))| !gone.contains(*s) && gone.contains(next))
                            .map(|(s, _)| s.clone())
                            .collect();
                        if more.is_empty() {
                            break;
                        }
                        gone.extend(more);
                    }
                    let listed: Vec<String> = gone.iter().cloned().collect();
                    commit(
                        &mut state,
                        vec![
                            Action::new(Kind::ForgetRetired(p::FileKeys {
                                table_id: TABLE.into(),
                                keys: forget.clone(),
                            })),
                            by_snapshot(Kind::ForgetSnapshots, &listed),
                        ],
                    );
                    oracle.replaced.retain(|s, _| !gone.contains(s));
                    oracle.generations.retain(|s, _| !gone.contains(s));
                    for (files, _) in oracle.replaced.values_mut() {
                        files.retain(|path, _| !forget.contains(path));
                    }
                }
            }
            check(&state, &oracle, seed, step);
            // A checkpoint rebuilds the same state, and the run continues from it.
            if rng.below(8) == 0 {
                let root = state_as_root(&state);
                let decoded = Record::decode(root.encode_to_vec().as_slice()).expect("decode");
                let mut rebuilt = DatasetState::default();
                rebuilt.apply(&decoded).expect("checkpoint applies");
                assert_eq!(rebuilt, state, "seed {seed} step {step}: checkpoint");
                state = rebuilt;
            }
        }
        revived
    }

    /// Seeded sweep: replaced snapshots resolve exactly through appends,
    /// upserts and removals in place, compactions, restats, protections,
    /// forgets and checkpoints.
    #[test]
    fn replaced_snapshots_resolve_exactly() {
        let seeds: u64 = std::env::var("SNAPSHOT_DELTA_SEEDS")
            .ok()
            .and_then(|s| s.parse().ok())
            .unwrap_or(400);
        let revived: usize = (0..seeds).map(|seed| run(seed, 80)).sum();
        assert!(
            revived > 0,
            "no history made a replaced snapshot live again"
        );
        eprintln!("{seeds} seeds, {revived} replaced snapshots made live again");
    }

    /// Checkpoint sizes over 41 compactions of `live` files, each merging the
    /// two oldest and stamping one range on the rest: after the first, after
    /// the last, and once every replaced snapshot and retired file is
    /// forgotten.
    fn compactions(live: i64) -> (usize, usize, usize) {
        let mut state = DatasetState::default();
        commit(
            &mut state,
            vec![Action::new(Kind::CreateTable(CreateTable {
                table_id: TABLE.into(),
                name: TABLE.into(),
                path: "data".into(),
                current_snapshot_id: "s0".into(),
                ..CreateTable::default()
            }))],
        );
        let mut files: Vec<FileEntry> = (0..live).map(|i| entry(&format!("f{i}"), i)).collect();
        commit(&mut state, vec![add("s0", files.clone(), false)]);
        let size = |state: &DatasetState| state_as_root(state).encoded_len();
        let mut after_first = 0;
        for k in 1..=41_i64 {
            let max = files.iter().map(|f| f.max_seq).max().expect("some");
            let mut carried: Vec<FileEntry> = files.split_off(2);
            for file in &mut carried {
                file.min_seq = 0;
                file.max_seq = max;
            }
            let mut merged = entry(&format!("f{}", live + k), 0);
            merged.max_seq = max;
            carried.push(merged);
            files = carried;
            let snapshot = format!("s{k}");
            commit(
                &mut state,
                vec![add(&snapshot, files.clone(), false), set_current(&snapshot)],
            );
            if k == 1 {
                after_first = size(&state);
            }
        }
        let table = &state.tables[TABLE];
        assert_eq!(table.replaced.len(), 41);
        assert_eq!(
            table.files.len(),
            files.len(),
            "rows for the live snapshot only"
        );
        let shared = usize::try_from(live).expect("fits") - 2;
        for (snapshot, delta) in &table.replaced {
            assert_eq!(delta.own.len(), 2, "{snapshot}: the two merged files");
            assert_eq!(delta.added.len(), 1, "{snapshot}: the merged output");
            // The first snapshot's appended files each carry their own range;
            // every compaction stamps one on all it carries.
            let exceptions = if snapshot.as_ref() == "s0" {
                shared - 1
            } else {
                0
            };
            assert_eq!(delta.exceptions.len(), exceptions, "{snapshot}: ranges");
        }
        let after_last = size(&state);
        let all: Vec<String> = table.replaced.keys().map(ToString::to_string).collect();
        commit(&mut state, vec![by_snapshot(Kind::ForgetSnapshots, &all)]);
        assert!(state.tables[TABLE].replaced.is_empty());
        let retired: Vec<String> = state.tables[TABLE].retired.iter().cloned().collect();
        commit(
            &mut state,
            vec![Action::new(Kind::ForgetRetired(p::FileKeys {
                table_id: TABLE.into(),
                keys: retired,
            }))],
        );
        (after_first, after_last, size(&state))
    }

    /// A checkpoint grows with what compactions change, not with replaced
    /// snapshots times live files: 40 compactions add the same bytes over 200
    /// live files as over 800 (a full manifest per replaced snapshot would add
    /// four times as many), and forgetting brings it back under the size before
    /// them. The counts keep every varint and name the same width in both.
    #[test]
    fn checkpoint_growth_does_not_scale_with_live_files() {
        let (small_first, small_last, small_forgotten) = compactions(200);
        let (large_first, large_last, large_forgotten) = compactions(800);
        assert_eq!(
            small_last - small_first,
            large_last - large_first,
            "40 compactions over 200 live files ({small_first} -> {small_last} bytes) and over \
             800 ({large_first} -> {large_last} bytes)"
        );
        assert!(
            small_forgotten < small_first,
            "{small_forgotten} vs {small_first}"
        );
        assert!(
            large_forgotten < large_first,
            "{large_forgotten} vs {large_first}"
        );
    }

    /// Replacements that keep every file's own range, such as restats after
    /// appends, keep no exception per file: each shared file takes its
    /// successor's range.
    #[test]
    fn replacements_that_keep_ranges_keep_no_exceptions() {
        let mut state = DatasetState::default();
        create(&mut state);
        let mut files: Vec<FileEntry> = (0..200).map(|i| entry(&format!("f{i}"), i)).collect();
        commit(&mut state, vec![add("s0", files.clone(), false)]);
        for k in 1..=40_usize {
            files[k].rows += 1;
            let snapshot = format!("s{k}");
            commit(
                &mut state,
                vec![add(&snapshot, files.clone(), false), set_current(&snapshot)],
            );
        }
        let table = &state.tables[TABLE];
        assert_eq!(table.replaced.len(), 40);
        for (snapshot, delta) in &table.replaced {
            assert_eq!(delta.range, None, "{snapshot}");
            assert!(
                delta.exceptions.is_empty(),
                "{snapshot}: {:?}",
                delta.exceptions
            );
            assert_eq!(delta.own.len(), 1, "{snapshot}: the restated file");
        }
        assert_eq!(names(&state, "s0").len(), 200);
        assert_eq!(
            state.tables[TABLE]
                .snapshot_manifest("s0")
                .expect("resolves")[&Arc::<str>::from("f7")]
                .min_seq,
            7
        );
    }

    fn create(state: &mut DatasetState) {
        commit(
            state,
            vec![Action::new(Kind::CreateTable(CreateTable {
                table_id: TABLE.into(),
                name: TABLE.into(),
                path: "data".into(),
                current_snapshot_id: "s0".into(),
                ..CreateTable::default()
            }))],
        );
    }

    fn names(state: &DatasetState, snapshot: &str) -> Vec<(String, i64)> {
        state.tables[TABLE]
            .snapshot_manifest(snapshot)
            .expect("resolves")
            .into_values()
            .map(|e| (e.path.clone(), e.rows))
            .collect()
    }

    /// A replaced snapshot a record makes live again holds the manifest it had
    /// when it was replaced, even when the same record changes its successor in
    /// place.
    #[test]
    fn a_snapshot_made_live_again_keeps_its_manifest() {
        let mut state = DatasetState::default();
        create(&mut state);
        commit(&mut state, vec![add("s0", vec![entry("a", 1)], false)]);
        commit(
            &mut state,
            vec![
                add("s1", vec![entry("a", 1), entry("b", 2)], false),
                set_current("s1"),
            ],
        );
        assert_eq!(names(&state, "s0"), [("a".to_string(), 1)]);
        let mut upserted = entry("a", 1);
        upserted.rows = 7;
        commit(
            &mut state,
            vec![
                add("s1", vec![entry("x", 3), upserted], true),
                Action::new(Kind::SetGroup(p::SetGroup {
                    table_id: TABLE.into(),
                    snapshot_id: "s0".into(),
                    seq: 1,
                })),
            ],
        );
        assert_eq!(names(&state, "s0"), [("a".to_string(), 1)]);
        assert!(state.tables[TABLE].replaced.is_empty());
    }

    /// A record that drops a table and creates another under its id leaves the
    /// new table no deltas of the old one's snapshots.
    #[test]
    fn a_recreated_table_inherits_no_deltas() {
        let mut state = DatasetState::default();
        create(&mut state);
        commit(&mut state, vec![add("s0", vec![entry("a", 1)], false)]);
        let created = state.apply(&Record {
            actions: vec![
                Action::new(Kind::DropTable(p::TableRef {
                    table_id: TABLE.into(),
                })),
                Action::new(Kind::CreateTable(CreateTable {
                    table_id: TABLE.into(),
                    name: TABLE.into(),
                    path: "data".into(),
                    current_snapshot_id: "n0".into(),
                    ..CreateTable::default()
                })),
                add("n0", vec![entry("z", 1)], false),
            ],
            committed_unix_ms: 0,
        });
        created.expect("drop and create one table id in one record");
        let table = &state.tables[TABLE];
        assert!(
            table.replaced.is_empty(),
            "{:?}",
            table.replaced.keys().collect::<Vec<_>>()
        );
    }

    /// A forget refuses a live snapshot, and a forgotten snapshot no longer
    /// resolves, with every one kept through it.
    #[test]
    fn forget_snapshots_refuses_live_and_cascades() {
        let mut state = DatasetState::default();
        commit(
            &mut state,
            vec![Action::new(Kind::CreateTable(CreateTable {
                table_id: TABLE.into(),
                name: TABLE.into(),
                path: "data".into(),
                current_snapshot_id: "s0".into(),
                ..CreateTable::default()
            }))],
        );
        commit(
            &mut state,
            vec![add("s0", vec![entry("a", 1), entry("b", 2)], false)],
        );
        commit(
            &mut state,
            vec![
                add("s1", vec![entry("b", 2), entry("c", 3)], false),
                set_current("s1"),
            ],
        );
        commit(
            &mut state,
            vec![
                add("s2", vec![entry("c", 3), entry("d", 4)], false),
                set_current("s2"),
            ],
        );
        let live = state.apply(&Record {
            actions: vec![by_snapshot(Kind::ForgetSnapshots, &["s2".into()])],
            committed_unix_ms: 0,
        });
        assert!(
            matches!(&live, Err(crate::ApplyError::Guard { guard, .. }) if guard == "forgotten snapshot s2 is not live"),
            "{live:?}"
        );
        let s0: Vec<String> = state.tables[TABLE]
            .snapshot_manifest("s0")
            .expect("s0 resolves through s1")
            .into_keys()
            .map(|p| p.to_string())
            .collect();
        assert_eq!(s0, ["a", "b"]);
        commit(
            &mut state,
            vec![by_snapshot(Kind::ForgetSnapshots, &["s1".into()])],
        );
        let table = &state.tables[TABLE];
        assert!(table.replaced.is_empty(), "s0 resolved through s1");
        assert_eq!(table.snapshot_manifest("s0"), None);
        assert_eq!(table.snapshot_manifest("s1"), None);
    }

    /// A state rebuilt from its checkpoint equals it.
    fn assert_replays(state: &DatasetState) {
        let root = state_as_root(state);
        let decoded = Record::decode(root.encode_to_vec().as_slice()).expect("decode");
        let mut rebuilt = DatasetState::default();
        rebuilt.apply(&decoded).expect("checkpoint applies");
        assert_eq!(&rebuilt, state, "checkpoint");
    }

    fn snapshots_s0_s1_s2(state: &mut DatasetState, s1: Vec<FileEntry>) {
        create(state);
        commit(
            state,
            vec![add("s0", vec![entry("a", 1), entry("b", 2)], false)],
        );
        commit(state, vec![add("s1", s1, false), set_current("s1")]);
        commit(
            state,
            vec![
                add("s2", vec![entry("c", 3), entry("d", 4)], false),
                set_current("s2"),
            ],
        );
    }

    /// A removal of every snapshot's files but some keeps the manifest of an
    /// excluded replaced snapshot that resolves through a removed one.
    #[test]
    fn a_removal_keeps_excluded_snapshots_that_resolve_through_removed_ones() {
        let mut state = DatasetState::default();
        snapshots_s0_s1_s2(&mut state, vec![entry("b", 2), entry("c", 3)]);
        commit(
            &mut state,
            vec![Action::new(Kind::RemoveFiles(p::RemoveBySnapshot {
                table_id: TABLE.into(),
                select: Select::AllExcept as i32,
                snapshot_ids: vec!["s0".into(), "s2".into()],
            }))],
        );
        assert_eq!(
            names(&state, "s0"),
            [("a".to_string(), 1), ("b".to_string(), 1)]
        );
        assert_eq!(state.tables[TABLE].snapshot_manifest("s1"), None);
        assert_eq!(
            names(&state, "s2"),
            [("c".to_string(), 1), ("d".to_string(), 1)]
        );
        assert_replays(&state);
    }

    /// A record that writes two replaced snapshots, one resolving through the
    /// other, whose manifest is empty, restores each with its own manifest.
    #[test]
    fn writes_to_chained_replaced_snapshots_restore_each_manifest() {
        let mut state = DatasetState::default();
        snapshots_s0_s1_s2(&mut state, vec![]);
        commit(
            &mut state,
            vec![
                add("s1", vec![entry("x", 5)], false),
                add("s0", vec![entry("y", 6)], false),
            ],
        );
        assert_eq!(
            names(&state, "s0"),
            [
                ("a".to_string(), 1),
                ("b".to_string(), 1),
                ("y".to_string(), 1)
            ]
        );
        assert_eq!(names(&state, "s1"), [("x".to_string(), 1)]);
        assert_replays(&state);
    }

    /// Statistics a record stores for a snapshot it makes live and takes out
    /// of the live set again are dropped with it, as a checkpoint drops them.
    #[test]
    fn statistics_of_a_snapshot_live_only_within_a_record_are_dropped() {
        let mut state = DatasetState::default();
        create(&mut state);
        commit(
            &mut state,
            vec![
                Action::new(Kind::SetGroup(p::SetGroup {
                    table_id: TABLE.into(),
                    snapshot_id: "s1".into(),
                    seq: 1,
                })),
                Action::new(Kind::SetFileStats(p::SetFileStats {
                    table_id: TABLE.into(),
                    stat: Some(p::FileStat {
                        snapshot_id: "s1".into(),
                        path: "a".into(),
                        size: 10,
                        rows: 1,
                        blob: None,
                    }),
                })),
                Action::new(Kind::RemoveGroups(p::RemoveGroups {
                    table_id: TABLE.into(),
                    select: Select::Listed as i32,
                    snapshot_ids: vec!["s1".into()],
                    require_present: true,
                })),
            ],
        );
        assert!(
            state.tables[TABLE].file_stats.is_empty(),
            "{:?}",
            state.tables[TABLE].file_stats.keys().collect::<Vec<_>>()
        );
        assert_replays(&state);
    }

    /// A record that protects a kept snapshot whose delta does not resolve is
    /// refused, as a write to one is, rather than protecting it with an empty
    /// manifest.
    #[test]
    fn protecting_a_snapshot_whose_delta_does_not_resolve_is_refused() {
        let mut state = DatasetState::default();
        create(&mut state);
        commit(&mut state, vec![add("s0", vec![entry("a", 1)], false)]);
        commit(
            &mut state,
            vec![
                add("s1", vec![entry("a", 1), entry("b", 2)], false),
                set_current("s1"),
            ],
        );
        let mut broken = state.tables[TABLE].replaced["s0"].to_proto(TABLE, "ghost");
        broken.successor = "nowhere".into();
        commit(
            &mut state,
            vec![Action::new(Kind::SetSnapshotDelta(broken))],
        );
        let protect = |snapshot: &str| Record {
            actions: vec![Action::new(Kind::SetGroup(p::SetGroup {
                table_id: TABLE.into(),
                snapshot_id: snapshot.into(),
                seq: 1,
            }))],
            committed_unix_ms: 0,
        };
        let refused = state.clone().apply(&protect("ghost"));
        assert!(
            matches!(&refused, Err(crate::ApplyError::Guard { action: "SetGroup", guard, .. })
                if guard == "replaced snapshot ghost made live does not resolve"),
            "{refused:?}"
        );
        let mut written = state.clone();
        let refused = written.apply(&Record {
            actions: vec![add("ghost", vec![entry("c", 3)], false)],
            committed_unix_ms: 0,
        });
        assert!(
            matches!(&refused, Err(crate::ApplyError::Guard { action: "AddFiles", guard, .. })
                if guard == "replaced snapshot ghost does not resolve"),
            "{refused:?}"
        );
        state.apply(&protect("s0")).expect("s0 resolves through s1");
        assert_eq!(names(&state, "s0"), [("a".to_string(), 1)]);
    }
}
