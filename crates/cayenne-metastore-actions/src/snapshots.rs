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
//! forgets it (`ForgetSnapshots`), or forgets a retired file it names
//! (`ForgetRetired`), with the snapshots resolving through it. A compaction carries most files into its new
//! snapshot and stamps one merged range on all of them, so a replaced snapshot
//! differs from its successor mostly in one range: the state keeps it as a
//! [`SnapshotDelta`] instead of a full manifest.

use std::collections::{BTreeMap, BTreeSet, HashMap};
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
        e_tag,
        stats,
        partition,
        layout,
        // Never stored with an entry.
        sketch_pending: _,
    } = a;
    *path == b.path
        && *rows == b.rows
        && *size == b.size
        && *digest == b.digest
        && *e_tag == b.e_tag
        && *stats == b.stats
        && *partition == b.partition
        && *layout == b.layout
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

/// `entry` without its recorded statistics and layout. A replaced snapshot keeps
/// the files only it names without them: a scan plans on a live snapshot, so
/// one listing a replaced snapshot is rare, and it reads the footers instead,
/// and compaction reads the layout of the current snapshot's files alone.
fn without_stats(entry: Arc<FileEntry>) -> Arc<FileEntry> {
    if entry.stats.is_none() && entry.layout.is_none() {
        return entry;
    }
    Arc::new(FileEntry {
        stats: None,
        layout: None,
        ..(*entry).clone()
    })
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

    /// This delta with the recorded statistics of its own files dropped.
    #[must_use]
    pub(crate) fn without_own_stats(mut self) -> Self {
        let own = std::mem::take(&mut self.own);
        self.own = own
            .into_iter()
            .map(|(path, entry)| (path, without_stats(entry)))
            .collect();
        self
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
                self.own
                    .insert(Arc::clone(path), without_stats(with_range(entry, range)));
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
        self.resolving_into(selected.iter().copied())
            .into_iter()
            .filter(|id| !selected.contains(id.as_ref()))
            .collect()
    }

    /// The kept replaced snapshots whose chain of successors reaches one of
    /// `to`, found by walking back from `to` through an index of each
    /// snapshot's predecessors, so each is visited once.
    fn resolving_into<'a>(&'a self, to: impl IntoIterator<Item = &'a str>) -> BTreeSet<Arc<str>> {
        let mut predecessors: HashMap<&str, Vec<&Arc<str>>> = HashMap::new();
        for (id, delta) in &self.replaced {
            predecessors
                .entry(delta.successor.as_ref())
                .or_default()
                .push(id);
        }
        let mut reached = BTreeSet::new();
        let mut queue: Vec<&str> = to.into_iter().collect();
        while let Some(snapshot) = queue.pop() {
            for &id in predecessors.get(snapshot).into_iter().flatten() {
                if reached.insert(Arc::clone(id)) {
                    queue.push(id.as_ref());
                }
            }
        }
        reached
    }

    /// Drops `snapshot`'s rows.
    fn drop_rows(&mut self, snapshot: &Arc<str>) {
        for path in rows_of(&self.files, snapshot).into_keys() {
            self.files.remove(&(Arc::clone(snapshot), path));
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
            let delta = SnapshotDelta::between(&old, &successor, Arc::clone(&current), generation)
                .without_own_stats();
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
        let through = self.resolving_into(gone.iter().map(AsRef::as_ref));
        gone.extend(through);
        for id in gone {
            self.replaced.remove(&id);
            self.drop_rows(&id);
        }
    }

    /// Forgets every kept snapshot whose delta names a forgotten retired file,
    /// with the snapshots that resolve through it: without that file it no
    /// longer resolves to the manifest it had, and a retired file is live
    /// nowhere, so no other delta resolves to it.
    pub(crate) fn forget_naming(&mut self, forgotten: &BTreeSet<&str>) {
        let naming: Vec<Arc<str>> = self.naming(forgotten).collect();
        self.forget_snapshots(naming.iter().map(AsRef::as_ref));
    }

    /// The kept snapshots whose deltas name one of `forgotten`, probing
    /// the smaller of each delta's files and `forgotten`.
    fn naming<'a>(&'a self, forgotten: &'a BTreeSet<&str>) -> impl Iterator<Item = Arc<str>> + 'a {
        self.replaced
            .iter()
            .filter(|(_, delta)| {
                if delta.own.len() < forgotten.len() {
                    delta
                        .own
                        .keys()
                        .any(|path| forgotten.contains(path.as_ref()))
                } else {
                    forgotten.iter().any(|path| delta.own.contains_key(*path))
                }
            })
            .map(|(id, _)| Arc::clone(id))
    }

    /// The kept snapshots [`Self::forget_naming`] would forget for
    /// `forgotten`: those naming a file, and those resolving through them.
    pub(crate) fn forgotten_with(&self, forgotten: &BTreeSet<&str>) -> BTreeSet<Arc<str>> {
        let naming: BTreeSet<Arc<str>> = self.naming(forgotten).collect();
        let selected: BTreeSet<&str> = naming.iter().map(AsRef::as_ref).collect();
        let through = self.resolving_through(&selected);
        naming.into_iter().chain(through).collect()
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
        apply(
            state,
            &Record {
                actions,
                committed_unix_ms: 0,
            },
        )
        .expect("a record the generator builds applies");
    }

    thread_local! {
        static CARRIED: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
        /// Replaces in place refused because a protected snapshot names an input.
        static REPLACES_REFUSED: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
        /// Joined runs compared whose first record carried files.
        static JOINED_CARRIED: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
        /// Rollbacks refused because the snapshot names a retired file.
        static REFUSED_ROLLBACKS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    }

    thread_local! {
        /// The last records applied, oldest first, each as written and as
        /// carried, with the state before it: a writer that buffers commits
        /// publishes consecutive ones joined into one record.
        static PREVIOUS: std::cell::RefCell<Vec<(DatasetState, Record, Record)>> =
            const { std::cell::RefCell::new(Vec::new()) };
    }

    /// Applies `record` as a writer commits it, with its files carried, and
    /// checks it changes the state exactly as `record` as written does, alone
    /// and joined after the record before it.
    fn apply(state: &mut DatasetState, record: &Record) -> crate::state::Result<()> {
        let before = state.clone();
        let mut written = state.clone();
        let expected = written.apply(record);
        let mut carried = record.clone();
        state.carry_files(&mut carried.actions);
        // Through the encoding, as a reader replays it.
        let carried = Record::decode(carried.encode_to_vec().as_slice()).expect("decodes");
        if expected.is_ok() {
            check_joined(record);
        }
        let count = carried
            .actions
            .iter()
            .filter(|action| matches!(action.kind, Some(Kind::AddFilesFrom(_))))
            .count();
        CARRIED.with(|c| c.set(c.get() + count));
        let outcome = state.apply(&carried);
        assert_eq!(
            outcome.is_ok(),
            expected.is_ok(),
            "{outcome:?} {expected:?}"
        );
        if outcome.is_ok() {
            assert_eq!(
                *state, written,
                "a carried record changes the state as written"
            );
            check_pages(state);
        }
        PREVIOUS.with(|cell| {
            let mut previous = cell.borrow_mut();
            if outcome.is_ok() {
                previous.push((before, record.clone(), carried));
                if previous.len() > 2 {
                    previous.remove(0);
                }
            } else {
                previous.clear();
            }
        });
        outcome
    }

    /// `record` joined after the one or two records before it, as a writer
    /// publishes buffered commits: only the first is carried, against the
    /// state before it, since the writer carries only a record that publishes
    /// first for its tables. That changes the state exactly as the records
    /// joined as written do.
    fn check_joined(record: &Record) {
        PREVIOUS.with(|cell| {
            let previous = cell.borrow();
            for first in 0..previous.len() {
                let (before, _, first_carried) = &previous[first];
                let written: Vec<Action> = previous[first..]
                    .iter()
                    .flat_map(|(_, written, _)| written.actions.iter().cloned())
                    .chain(record.actions.iter().cloned())
                    .collect();
                let published: Vec<Action> = first_carried
                    .actions
                    .iter()
                    .cloned()
                    .chain(
                        previous[first + 1..]
                            .iter()
                            .flat_map(|(_, written, _)| written.actions.iter().cloned()),
                    )
                    .chain(record.actions.iter().cloned())
                    .collect();
                let replay = |actions: Vec<Action>| {
                    let mut state = before.clone();
                    let outcome = state.apply(&Record {
                        actions,
                        committed_unix_ms: 0,
                    });
                    (state, outcome)
                };
                let (as_written, written_outcome) = replay(written);
                let (as_published, published_outcome) = replay(published);
                assert_eq!(
                    published_outcome.is_ok(),
                    written_outcome.is_ok(),
                    "joined: {published_outcome:?} {written_outcome:?}"
                );
                if published_outcome.is_ok() {
                    assert_eq!(
                        as_published, as_written,
                        "records joined after a carried one change the state as written"
                    );
                    if first_carried
                        .actions
                        .iter()
                        .any(|a| matches!(a.kind, Some(Kind::AddFilesFrom(_))))
                    {
                        JOINED_CARRIED.with(|c| c.set(c.get() + 1));
                    }
                }
            }
        });
    }

    thread_local! {
        /// An encoder kept across every state the histories reach, and the
        /// digests of the pages it last returned.
        static PAGES: std::cell::RefCell<(crate::PageEncoder, Vec<Vec<u8>>, usize)> =
            std::cell::RefCell::new((crate::PageEncoder::new(96), Vec::new(), 0));
    }

    /// The pages an encoder kept from earlier states returns for `state` are
    /// the pages a new encoder returns, it omits the bytes only of pages it
    /// returned last time, and the pages rebuild `state`.
    fn check_pages(state: &DatasetState) {
        let fresh: Vec<Vec<u8>> = crate::PageEncoder::new(96)
            .encode(state)
            .into_iter()
            .map(|page| {
                let bytes = page.bytes.expect("a new encoder writes every page");
                assert_eq!(page.digest, blake3::hash(&bytes).as_bytes().to_vec());
                bytes
            })
            .collect();
        let digests: Vec<Vec<u8>> = fresh
            .iter()
            .map(|bytes| blake3::hash(bytes).as_bytes().to_vec())
            .collect();
        PAGES.with(|cell| {
            let (encoder, last, reused) = &mut *cell.borrow_mut();
            let pages = encoder.encode(state);
            let kept: Vec<Vec<u8>> = pages.iter().map(|page| page.digest.clone()).collect();
            assert_eq!(kept, digests, "an encoder that kept earlier states agrees");
            for page in &pages {
                if let Some(bytes) = &page.bytes {
                    assert_eq!(blake3::hash(bytes).as_bytes().as_slice(), page.digest);
                } else {
                    assert!(
                        last.contains(&page.digest),
                        "omits a page it did not return last"
                    );
                    *reused += 1;
                }
            }
            *last = kept;
        });
        let record = Record::decode(fresh.concat().as_slice()).expect("pages decode");
        let mut rebuilt = DatasetState::default();
        rebuilt.apply(&record).expect("pages apply");
        assert_eq!(rebuilt.tables, state.tables, "pages rebuild the state");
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
    }

    /// Runs one seeded history; returns how many replaced snapshots it made
    /// live again.
    fn run(seed: u64, steps: usize) -> usize {
        PREVIOUS.with(|cell| cell.borrow_mut().clear());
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
            match rng.below(16) {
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
                // Compact in place: two or more of the current snapshot's files
                // leave it and one merged file joins it; every other entry stays.
                // Only files no protected snapshot names can be inputs: a replace
                // of one is refused and changes nothing.
                5 if files.len() >= 2 && rng.below(2) == 0 => {
                    let protected: BTreeSet<&String> = oracle
                        .groups
                        .iter()
                        .filter(|group| **group != current)
                        .filter_map(|group| oracle.live.get(group))
                        .flat_map(Files::keys)
                        .collect();
                    let free: Vec<String> = files
                        .keys()
                        .filter(|path| !protected.contains(path))
                        .cloned()
                        .collect();
                    if free.len() < 2 {
                        let unchanged = state.clone();
                        let inputs: Vec<String> = files.keys().take(2).cloned().collect();
                        let refused = state.apply(&Record {
                            actions: vec![Action::new(Kind::ReplaceFiles(p::ReplaceFiles {
                                table_id: TABLE.into(),
                                snapshot_id: current.clone(),
                                inputs,
                                outputs: vec![entry(&format!("f{next_file}"), seq)],
                                applied_deletes: Vec::new(),
                            }))],
                            committed_unix_ms: 0,
                        });
                        assert!(
                            matches!(&refused, Err(crate::state::ApplyError::Lost { guard, .. })
                                if guard.starts_with("protected snapshot ")),
                            "a replace of a protected snapshot's file loses: {refused:?}"
                        );
                        assert_eq!(state, unchanged, "a refused replace changes nothing");
                        REPLACES_REFUSED.with(|c| c.set(c.get() + 1));
                        continue;
                    }
                    let take = 2 + rng.below(free.len() - 1);
                    let inputs: Vec<String> = free.into_iter().take(take).collect();
                    let min = inputs.iter().map(|p| files[p].min_seq).min().expect("some");
                    let max = inputs.iter().map(|p| files[p].max_seq).max().expect("some");
                    let path = format!("f{next_file}");
                    next_file += 1;
                    let mut merged = entry(&path, min);
                    merged.max_seq = max;
                    commit(
                        &mut state,
                        vec![Action::new(Kind::ReplaceFiles(p::ReplaceFiles {
                            table_id: TABLE.into(),
                            snapshot_id: current.clone(),
                            inputs: inputs.clone(),
                            outputs: vec![merged.clone()],
                            applied_deletes: Vec::new(),
                        }))],
                    );
                    let live = oracle.live.get_mut(&current).expect("live");
                    for input in &inputs {
                        live.remove(input);
                    }
                    live.insert(path, merged);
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
                    let outcome = apply(
                        &mut state,
                        &Record {
                            actions: vec![Action::new(Kind::SetGroup(p::SetGroup {
                                table_id: TABLE.into(),
                                snapshot_id: snapshot.clone(),
                                seq,
                            }))],
                            committed_unix_ms: 0,
                        },
                    );
                    let retired = &state.tables[TABLE].retired;
                    let names_retired = oracle.replaced[&snapshot]
                        .0
                        .keys()
                        .any(|path| retired.contains_key(path));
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
                    let outcome = apply(
                        &mut state,
                        &Record {
                            actions,
                            committed_unix_ms: 0,
                        },
                    );
                    let names_retired = files.keys().any(|path| retired.contains_key(path));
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
                            state = last;
                        }
                    }
                }
                // Stage files in a snapshot not yet live, then clear it, as a
                // write that gives up does.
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
                // Make a replaced snapshot current again (a rollback): refused
                // while it names a retired file, else it is current with the
                // manifest it had, and the snapshot it replaces departs.
                15 if !oracle.replaced.is_empty() => {
                    let snapshot = oracle
                        .replaced
                        .keys()
                        .nth(rng.below(oracle.replaced.len()))
                        .expect("some")
                        .clone();
                    let names_retired = oracle.replaced[&snapshot]
                        .0
                        .keys()
                        .any(|path| state.tables[TABLE].retired.contains_key(path));
                    let outcome = apply(
                        &mut state,
                        &Record {
                            actions: vec![set_current(&snapshot)],
                            committed_unix_ms: 0,
                        },
                    );
                    match outcome {
                        Ok(()) => {
                            assert!(
                                !names_retired,
                                "seed {seed} step {step}: made a retired file current"
                            );
                            revived += 1;
                            let (files, _) = oracle.replaced.remove(&snapshot).expect("kept");
                            oracle.generations.remove(&snapshot);
                            oracle.live.insert(snapshot.clone(), files);
                            oracle.current = snapshot;
                            oracle.depart(&current);
                        }
                        Err(error) => {
                            assert!(
                                names_retired
                                    && error.to_string().contains("is not made live again"),
                                "seed {seed} step {step}: rollback refused: {error:?}"
                            );
                            REFUSED_ROLLBACKS.with(|c| c.set(c.get() + 1));
                            // A refused apply leaves the state as it was.
                            assert_eq!(
                                state, last,
                                "seed {seed} step {step}: a refused rollback changed the state"
                            );
                        }
                    }
                }
                // The sweep: forget retired files no live snapshot names, and
                // replaced snapshots with what resolves through them.
                _ => {
                    let forget: Vec<String> = state.tables[TABLE]
                        .retired
                        .keys()
                        .filter(|_| rng.below(2) == 0)
                        .cloned()
                        .collect();
                    let mut gone: BTreeSet<String> = oracle
                        .replaced
                        .keys()
                        .filter(|_| rng.below(3) == 0)
                        .cloned()
                        .collect();
                    let cascade = |gone: &mut BTreeSet<String>| loop {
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
                    };
                    cascade(&mut gone);
                    let listed: Vec<String> = gone.iter().cloned().collect();
                    // The record lists only the due snapshots; `apply` also
                    // forgets each kept snapshot whose manifest names a
                    // forgotten file, with those resolving through it.
                    gone.extend(
                        oracle
                            .replaced
                            .iter()
                            .filter(|(_, (files, _))| forget.iter().any(|f| files.contains_key(f)))
                            .map(|(s, _)| s.clone()),
                    );
                    cascade(&mut gone);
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
        let carried = CARRIED.with(std::cell::Cell::get);
        assert!(carried > 0, "no history carried a snapshot's files");
        let joined = JOINED_CARRIED.with(std::cell::Cell::get);
        assert!(joined > 0, "no joined run began with a carried record");
        let reused = PAGES.with(|cell| cell.borrow().2);
        assert!(reused > 0, "no state reused a page");
        let refusals = REFUSED_ROLLBACKS.with(std::cell::Cell::get);
        assert!(refusals > 0, "no rollback was refused for a retired file");
        let replaces_refused = REPLACES_REFUSED.with(std::cell::Cell::get);
        assert!(
            replaces_refused > 0,
            "no replace in place met a protected snapshot's file"
        );
        eprintln!(
            "{seeds} seeds, {revived} replaced snapshots made live again, {refusals} rollbacks refused, {replaces_refused} replaces refused for a protected file, {carried} carried, {joined} joined runs began carried, {reused} pages reused"
        );
    }

    /// A paged root states each retired key as an action of its own, and
    /// loads in about the time the single-record root does: a run of
    /// `RetireFiles` builds the table's live keys once, not once per key
    /// (which took over a minute here). The bound is loose, as wall time
    /// varies, and the two roots load to the same state.
    #[test]
    fn a_paged_root_with_many_retired_keys_loads_like_a_single_record() {
        let (live, retired) = (20_000_usize, 10_000_usize);
        let mut state = DatasetState::default();
        let all: Vec<FileEntry> = (0..live + retired)
            .map(|i| entry(&format!("f{i:06}"), i64::try_from(i).expect("fits")))
            .collect();
        let one = |actions| Record {
            actions,
            committed_unix_ms: 0,
        };
        state
            .apply(&one(vec![
                Action::new(Kind::CreateTable(CreateTable {
                    table_id: TABLE.into(),
                    name: TABLE.into(),
                    path: "data".into(),
                    current_snapshot_id: "s0".into(),
                    ..CreateTable::default()
                })),
                add("s1", all.clone(), false),
                set_current("s1"),
            ]))
            .expect("s1");
        state
            .apply(&one(vec![
                add("s2", all[..live].to_vec(), false),
                set_current("s2"),
                by_snapshot(Kind::ForgetSnapshots, &["s1".to_string()]),
            ]))
            .expect("s2");
        assert_eq!(state.tables[TABLE].retired.len(), retired);
        let single = state_as_root(&state);
        let started = std::time::Instant::now();
        let mut from_single = DatasetState::default();
        from_single.apply(&single).expect("single root");
        let single_time = started.elapsed();
        let bytes: Vec<u8> = crate::PageEncoder::new(16 * 1024)
            .encode(&state)
            .into_iter()
            .flat_map(|page| page.bytes.expect("a first encoding has every page"))
            .collect();
        let paged = Record::decode(bytes.as_slice()).expect("decodes");
        let retirements = paged
            .actions
            .iter()
            .filter(|action| matches!(action.kind, Some(Kind::RetireFiles(_))))
            .count();
        assert_eq!(retirements, retired, "each retired key is its own action");
        let started = std::time::Instant::now();
        let mut from_pages = DatasetState::default();
        from_pages.apply(&paged).expect("paged root");
        let paged_time = started.elapsed();
        assert_eq!(from_pages, from_single);
        assert!(
            paged_time < single_time * 10 + std::time::Duration::from_secs(2),
            "the paged root took {paged_time:?}, the single-record root {single_time:?}"
        );
    }

    /// A record that writes a replaced snapshot's files restores its rows
    /// before any action applies, so a snapshot started from it in the same
    /// record is carried from the restored files: carried from the files the
    /// write alone names, the new snapshot would pick up the restored ones.
    /// Regression guard: `commit` checks the carried record against the
    /// record as written.
    #[test]
    fn a_snapshot_started_from_a_restored_snapshot_is_carried_from_its_restored_files() {
        let mut state = DatasetState::default();
        commit(
            &mut state,
            vec![
                Action::new(Kind::CreateTable(CreateTable {
                    table_id: TABLE.into(),
                    name: TABLE.into(),
                    path: "data".into(),
                    current_snapshot_id: "s0".into(),
                    ..CreateTable::default()
                })),
                add("s1", vec![entry("a", 1), entry("b", 2)], false),
                set_current("s1"),
            ],
        );
        commit(
            &mut state,
            vec![
                add(
                    "s2",
                    vec![entry("a", 1), entry("b", 2), entry("c", 3)],
                    false,
                ),
                set_current("s2"),
            ],
        );
        // s1 is replaced. The record writes s1's files, makes it current, and
        // starts s3 from it with files s1 holds only once restored, left out.
        commit(
            &mut state,
            vec![
                add("s1", vec![entry("d", 4), entry("e", 5)], false),
                set_current("s1"),
                add(
                    "s3",
                    vec![entry("d", 4), entry("e", 5), entry("x", 6)],
                    false,
                ),
                set_current("s3"),
            ],
        );
        let s3: BTreeSet<String> = state.tables[TABLE]
            .snapshot_manifest("s3")
            .expect("s3 is live")
            .keys()
            .map(ToString::to_string)
            .collect();
        assert_eq!(
            s3,
            ["d", "e", "x"].into_iter().map(String::from).collect(),
            "s3 names exactly the files its record lists"
        );
    }

    /// A writer publishes buffered records joined into one, and replicas,
    /// restarts and checkpoints replay that one: steps a record takes around
    /// its actions then run once around them all. Here the first makes the
    /// replaced s1 current, which restores its rows only after its actions;
    /// the second changes s2, which s1 resolves through until then; the
    /// third starts s3 from s1. Carried against the state the second left,
    /// the third would name s1's files as replay resolves them, after the
    /// change, so a record is carried only first for its tables in what
    /// publishes, and the joined record changes the state as written.
    #[test]
    fn buffered_records_joined_replay_as_written() {
        let files = |seq: i64| -> Vec<FileEntry> {
            (0..32).map(|i| entry(&format!("f{i}"), seq)).collect()
        };
        let mut start = DatasetState::default();
        commit(
            &mut start,
            vec![
                Action::new(Kind::CreateTable(CreateTable {
                    table_id: TABLE.into(),
                    name: TABLE.into(),
                    path: "data".into(),
                    current_snapshot_id: "s0".into(),
                    ..CreateTable::default()
                })),
                add("s1", files(1), false),
                set_current("s1"),
            ],
        );
        commit(
            &mut start,
            vec![add("s2", files(1), false), set_current("s2")],
        );
        let records = [
            vec![set_current("s1")],
            vec![add("s2", vec![entry("f0", 2)], true)],
            vec![add("s3", files(1), false), set_current("s3")],
        ];
        let carries = |actions: &[Action]| {
            actions
                .iter()
                .any(|a| matches!(a.kind, Some(Kind::AddFilesFrom(_))))
        };
        // The writer applies each record alone, carried against the state the
        // ones before it left.
        let mut writer = start.clone();
        let mut each_carried = Vec::new();
        for actions in &records {
            let mut actions = actions.clone();
            writer.carry_files(&mut actions);
            writer
                .apply(&Record {
                    actions: actions.clone(),
                    committed_unix_ms: 0,
                })
                .expect("the writer applies it");
            each_carried.push(actions);
        }
        assert!(
            carries(&each_carried[2]),
            "the third record alone is carried"
        );
        let joined = |records: &[Vec<Action>]| Record {
            actions: records.concat(),
            committed_unix_ms: 0,
        };
        let replay = |record: &Record| {
            let mut state = start.clone();
            state.apply(record).expect("the joined record applies");
            state
        };
        let as_written = replay(&joined(&records));
        let s3 = |state: &DatasetState| state.tables[TABLE].snapshot_manifest("s3").expect("s3");
        assert_eq!(
            s3(&as_written),
            s3(&writer),
            "s3 names the files its record lists, joined or not"
        );
        // Carrying only a run's first record for its table, as the writer
        // does, replays as written.
        let published: Vec<Vec<Action>> = records
            .iter()
            .enumerate()
            .map(|(i, actions)| {
                let mut actions = actions.clone();
                if i == 0 {
                    start.carry_files(&mut actions);
                }
                actions
            })
            .collect();
        assert_eq!(replay(&joined(&published)), as_written);
        // Carrying every record against the state the ones before it left
        // does not.
        assert_ne!(
            s3(&replay(&joined(&each_carried))),
            s3(&as_written),
            "a later record carried from a source the joined record has not settled"
        );
    }

    /// A record that changes the current snapshot's files before starting a
    /// snapshot from them carries from the files as changed: carried from the
    /// state before the record, the new snapshot would pick up the change.
    /// And a compaction's record, which clears its staged snapshot before
    /// listing its files, is carried.
    #[test]
    fn a_snapshot_started_after_its_source_changes_in_the_record_is_carried_from_the_change() {
        let mut state = DatasetState::default();
        commit(
            &mut state,
            vec![
                Action::new(Kind::CreateTable(CreateTable {
                    table_id: TABLE.into(),
                    name: TABLE.into(),
                    path: "data".into(),
                    current_snapshot_id: "s0".into(),
                    ..CreateTable::default()
                })),
                add(
                    "s0",
                    (0..8).map(|i| entry(&format!("f{i}"), i)).collect(),
                    false,
                ),
            ],
        );
        let before = CARRIED.with(std::cell::Cell::get);
        // Carried with nothing before it in the record.
        let mut kept: Vec<FileEntry> = (1..8).map(|i| entry(&format!("f{i}"), i)).collect();
        commit(
            &mut state,
            vec![add("s1", kept.clone(), false), set_current("s1")],
        );
        assert_eq!(
            CARRIED.with(std::cell::Cell::get),
            before + 1,
            "s1 is carried"
        );
        // An append to s1 in the same record comes first; s2 leaves it out.
        commit(
            &mut state,
            vec![
                add("s1", vec![entry("g", 100)], false),
                add("s2", kept.split_off(1), false),
                set_current("s2"),
            ],
        );
        let s2: Vec<String> = state.tables[TABLE]
            .snapshot_manifest("s2")
            .expect("s2 is live")
            .into_keys()
            .map(|path| path.to_string())
            .collect();
        let expected: Vec<String> = ["f2", "f3", "f4", "f5", "f6", "f7"]
            .map(String::from)
            .to_vec();
        assert_eq!(s2, expected);
        assert_eq!(
            CARRIED.with(std::cell::Cell::get),
            before + 2,
            "s2 is carried"
        );
        // A compaction: clear the staged snapshot, list its files, and make
        // it current in a later record.
        let staged: Vec<FileEntry> = (3..8).map(|i| entry(&format!("f{i}"), i)).collect();
        commit(
            &mut state,
            vec![
                by_snapshot(Kind::RemoveFiles, &["s3".to_string()]),
                add("s3", staged, false),
            ],
        );
        assert_eq!(
            CARRIED.with(std::cell::Cell::get),
            before + 3,
            "s3 is carried"
        );
        commit(&mut state, vec![set_current("s3")]);
    }

    /// A replaced snapshot keeps the files only it names without their
    /// recorded statistics or layout, and resolves the files it shares with its
    /// successor with the successor's, both included.
    #[test]
    fn a_replaced_snapshot_keeps_its_own_files_without_statistics() {
        let with_stats = |path: &str, seq: i64| FileEntry {
            e_tag: Some(format!("etag-{path}")),
            stats: Some(p::RecordedStats {
                blob: prost::bytes::Bytes::from(format!("stats-{path}")),
                schema: 7,
                dictionary_columns: None,
                key_value_list: Some(p::KeyValueList {
                    column: "ScopeName".into(),
                    hashes: vec![7],
                }),
            }),
            layout: Some(p::FileLayout {
                columns: vec![format!("column-{path}")],
                order: p::FileOrder::Sort as i32,
            }),
            ..entry(path, seq)
        };
        let mut state = DatasetState::default();
        commit(
            &mut state,
            vec![
                Action::new(Kind::CreateTable(CreateTable {
                    table_id: TABLE.into(),
                    name: TABLE.into(),
                    path: "data".into(),
                    current_snapshot_id: "s0".into(),
                    ..CreateTable::default()
                })),
                add("s1", vec![with_stats("a", 1), with_stats("b", 2)], false),
                set_current("s1"),
            ],
        );
        // s2 keeps b and replaces a with c.
        commit(
            &mut state,
            vec![
                add("s2", vec![with_stats("b", 2), with_stats("c", 3)], false),
                set_current("s2"),
            ],
        );
        let s1 = state.tables[TABLE]
            .snapshot_manifest("s1")
            .expect("s1 is kept as a delta");
        assert!(
            state.tables[TABLE].replaced.contains_key("s1"),
            "s1 is replaced"
        );
        let recorded = |path: &str| s1[path].stats.as_ref().map(|s| s.blob.clone());
        assert_eq!(
            recorded("a"),
            None,
            "a, named only by s1, loses its statistics"
        );
        assert_eq!(
            recorded("b"),
            Some(prost::bytes::Bytes::from("stats-b")),
            "b, shared with s2, keeps s2's statistics"
        );
        let s2 = state.tables[TABLE]
            .snapshot_manifest("s2")
            .expect("s2 is live");
        assert!(
            s2.values().all(|e| e.stats.is_some()),
            "the live snapshot keeps every file's statistics"
        );
        assert_eq!(s1["b"].stats, with_stats("b", 2).stats);
        assert_eq!(s1["b"].e_tag.as_deref(), Some("etag-b"));
        assert_eq!(s1["b"].layout, with_stats("b", 2).layout);
        assert_eq!(s2["b"].e_tag, s1["b"].e_tag);
        assert!(!super::same_file(
            &s2["b"],
            &FileEntry {
                e_tag: None,
                ..with_stats("b", 2)
            }
        ));
        assert_replays(&state);
        // Everything else about a is kept.
        assert_eq!(
            *s1["a"],
            FileEntry {
                stats: None,
                layout: None,
                ..with_stats("a", 1)
            }
        );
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
        let retired: Vec<String> = state.tables[TABLE].retired.keys().cloned().collect();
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

    /// A retired file forgotten before the replaced snapshots naming it takes
    /// them, and those resolving through them, with it: a kept snapshot
    /// always resolves to the manifest it had.
    #[test]
    fn forgetting_a_retired_file_forgets_the_snapshots_naming_it() {
        let mut state = DatasetState::default();
        snapshots_s0_s1_s2(&mut state, vec![entry("b", 2), entry("c", 3)]);
        let retired: Vec<&str> = state.tables[TABLE]
            .retired
            .keys()
            .map(String::as_str)
            .collect();
        assert_eq!(
            retired,
            ["a", "b"],
            "precondition: s0 and s1 retired a and b"
        );

        let mut only_a = state.clone();
        commit(
            &mut only_a,
            vec![Action::new(Kind::ForgetRetired(p::FileKeys {
                table_id: TABLE.into(),
                keys: vec!["a".into()],
            }))],
        );
        let table = &only_a.tables[TABLE];
        assert_eq!(table.snapshot_manifest("s0"), None, "s0 named a");
        let s1: Vec<String> = table
            .snapshot_manifest("s1")
            .expect("s1 names no forgotten file")
            .into_keys()
            .map(|p| p.to_string())
            .collect();
        assert_eq!(s1, ["b", "c"]);
        assert_replays(&only_a);

        commit(
            &mut state,
            vec![Action::new(Kind::ForgetRetired(p::FileKeys {
                table_id: TABLE.into(),
                keys: vec!["b".into()],
            }))],
        );
        let table = &state.tables[TABLE];
        assert_eq!(table.snapshot_manifest("s1"), None, "s1 named b");
        assert_eq!(
            table.snapshot_manifest("s0"),
            None,
            "s0 resolved through s1"
        );
        assert!(table.replaced.is_empty());
        assert_replays(&state);
    }

    /// A record that changes a replaced snapshot, or makes it live, and also
    /// forgets a retired file that snapshot names is refused, in either order:
    /// the forget would drop the snapshot the record changes, or keep it
    /// without the file. A record whose other actions touch no snapshot the
    /// forget drops applies.
    #[test]
    fn a_record_that_changes_a_snapshot_does_not_forget_a_file_it_names() {
        let mut state = DatasetState::default();
        snapshots_s0_s1_s2(&mut state, vec![entry("b", 2), entry("c", 3)]);
        let forget = |key: &str| {
            Action::new(Kind::ForgetRetired(p::FileKeys {
                table_id: TABLE.into(),
                keys: vec![key.into()],
            }))
        };
        let protect = |snapshot: &str| {
            Action::new(Kind::SetGroup(p::SetGroup {
                table_id: TABLE.into(),
                snapshot_id: snapshot.into(),
                seq: 1,
            }))
        };
        let refused = |actions: Vec<Action>, snapshot: &str| {
            let mut tried = state.clone();
            let result = tried.apply(&Record {
                actions,
                committed_unix_ms: 0,
            });
            let expected =
                format!("snapshot {snapshot}, which the record changes, names no file it forgets");
            assert!(
                matches!(&result, Err(crate::ApplyError::Guard { action: "ForgetRetired", guard, .. })
                    if *guard == expected),
                "{result:?}"
            );
        };
        // s1 names b; s0 resolves through s1.
        refused(vec![protect("s1"), forget("b")], "s1");
        refused(vec![forget("b"), protect("s1")], "s1");
        refused(vec![protect("s0"), forget("b")], "s0");
        refused(
            vec![add("s1", vec![entry("b", 2)], true), forget("b")],
            "s1",
        );
        refused(
            vec![forget("b"), add("s0", vec![entry("e", 5)], false)],
            "s0",
        );
        // A delta the record sets names b, or resolves through one the forget
        // drops.
        let delta = |snapshot: &str, successor: &str, own: Vec<FileEntry>| {
            Action::new(Kind::SetSnapshotDelta(p::SnapshotDelta {
                table_id: TABLE.into(),
                snapshot_id: snapshot.into(),
                successor: successor.into(),
                own,
                generation: 9,
                ..p::SnapshotDelta::default()
            }))
        };
        refused(
            vec![delta("x", "s2", vec![entry("b", 2)]), forget("b")],
            "x",
        );
        refused(
            vec![forget("b"), delta("x", "s2", vec![entry("b", 2)])],
            "x",
        );
        refused(vec![delta("x", "s1", Vec::new()), forget("b")], "x");
        // A file the record itself retires counts as retired for the guard.
        let retire = Action::new(Kind::RetireFiles(p::RetiredFiles {
            table_id: TABLE.into(),
            files: vec![p::RetiredFile {
                key: "z".into(),
                size: 9,
            }],
        }));
        refused(
            vec![retire, forget("z"), delta("x", "s2", vec![entry("z", 9)])],
            "x",
        );

        // Forgetting a drops s0 alone, so changing the current snapshot and
        // forgetting it in one record applies.
        let mut applied = state.clone();
        applied
            .apply(&Record {
                actions: vec![add("s2", vec![entry("e", 5)], false), forget("a")],
                committed_unix_ms: 0,
            })
            .expect("s2 names no forgotten file");
        let table = &applied.tables[TABLE];
        assert_eq!(table.snapshot_manifest("s0"), None);
        let names_of = |snapshot: &str| -> Vec<String> {
            applied.tables[TABLE]
                .snapshot_manifest(snapshot)
                .expect("resolves")
                .into_keys()
                .map(|p| p.to_string())
                .collect()
        };
        assert_eq!(names_of("s1"), ["b", "c"]);
        assert_eq!(names_of("s2"), ["c", "d", "e"]);
        assert_replays(&applied);
    }

    /// A chain of replaced snapshots, each kept as a delta from the next and
    /// naming the one file the next dropped, as a table replaced many times
    /// keeps them: forgetting file `j` forgets `c0` to `cj` (`cj` names it, and
    /// every older one resolves through `cj`) and keeps every newer one with
    /// the files it was built with.
    #[test]
    fn forgetting_a_file_of_a_chain_forgets_exactly_the_snapshots_resolving_through_it() {
        const CHAIN: usize = 40;
        const LIVE: usize = 3;
        let file = |k: usize| format!("f{k:03}");
        let built = |k: usize| -> Vec<String> { (k..k + LIVE).map(file).collect() };
        let entries = |k: usize| -> Vec<FileEntry> {
            (k..k + LIVE)
                .map(|i| entry(&file(i), i64::try_from(i).expect("fits") + 1))
                .collect()
        };
        let mut chain = DatasetState::default();
        commit(
            &mut chain,
            vec![Action::new(Kind::CreateTable(CreateTable {
                table_id: TABLE.into(),
                name: TABLE.into(),
                path: "data".into(),
                current_snapshot_id: "c0".into(),
                ..CreateTable::default()
            }))],
        );
        commit(&mut chain, vec![add("c0", entries(0), false)]);
        for k in 1..=CHAIN {
            let id = format!("c{k}");
            commit(
                &mut chain,
                vec![add(&id, entries(k), false), set_current(&id)],
            );
        }
        let table = &chain.tables[TABLE];
        let replaced: BTreeSet<String> = table.replaced.keys().map(ToString::to_string).collect();
        let expected: BTreeSet<String> = (0..CHAIN).map(|k| format!("c{k}")).collect();
        assert_eq!(
            replaced, expected,
            "precondition: c0 to c39 are kept replaced"
        );
        let retired: BTreeSet<&str> = table.retired.keys().map(String::as_str).collect();
        let expected: Vec<String> = (0..CHAIN).map(file).collect();
        assert_eq!(
            retired,
            expected.iter().map(String::as_str).collect(),
            "precondition: each replacement retired the file it dropped"
        );

        for j in [0, 1, CHAIN / 2, CHAIN - 2, CHAIN - 1] {
            let mut state = chain.clone();
            commit(
                &mut state,
                vec![Action::new(Kind::ForgetRetired(p::FileKeys {
                    table_id: TABLE.into(),
                    keys: vec![file(j)],
                }))],
            );
            let table = &state.tables[TABLE];
            let kept: BTreeSet<String> = table.replaced.keys().map(ToString::to_string).collect();
            let expected: BTreeSet<String> = (j + 1..CHAIN).map(|k| format!("c{k}")).collect();
            assert_eq!(
                kept,
                expected,
                "forgetting {} keeps exactly the newer snapshots",
                file(j)
            );
            for k in 0..=j {
                assert_eq!(
                    table.snapshot_manifest(&format!("c{k}")),
                    None,
                    "forgetting {} forgets c{k}",
                    file(j)
                );
            }
            for k in j + 1..=CHAIN {
                let paths: Vec<String> = names(&state, &format!("c{k}"))
                    .into_iter()
                    .map(|(path, _)| path)
                    .collect();
                assert_eq!(paths, built(k), "c{k} keeps the files it was built with");
            }
            assert_replays(&state);
        }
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
