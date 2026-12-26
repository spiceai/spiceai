// Copyright 2024-2026 The Spice.ai OSS Authors
// SPDX-License-Identifier: Apache-2.0

//! How a table's state keeps the snapshots a record takes out of the live set
//! (decision G1's retention applied to manifests, #17333). A snapshot's
//! manifest names each of its files with the file's entry (size, statistics,
//! digest) and the commit-sequence range the snapshot tags it with. A
//! compaction carries most files into its new snapshot and stamps one merged
//! range on all of them, so consecutive snapshots share their files' entries
//! but not their ranges. Appends, upserts and removals change the current
//! snapshot's manifest in place.
//!
//! The state keeps full manifests only for live snapshots. When a record
//! takes snapshot S out of the live set, it keeps S as a delta from the
//! table's current snapshot N after the record: the files N names that S does
//! not (`added`), S's range for the files both name with the same entry as one
//! default range plus exceptions, and S's whole entry for every other file S
//! names (`own`: the files N lacks, which that record retires, and those whose
//! entry N changed). S resolves through N, and N may itself be replaced later,
//! so through a chain of deltas to a live manifest. Before a record changes a
//! snapshot's manifest in place, it rebases every delta that resolves through
//! that snapshot for the files it changes: a file it adds goes into the
//! delta's `added`, and a file whose entry it replaces or removes goes into
//! the delta's `own` with the delta's range, so no later record changes what
//! a replaced snapshot resolves to.
//!
//! A local query captures a live snapshot and may resolve its manifest until
//! the retention T has passed since the capture. The holder's sweep observes
//! each replaced snapshot, and once more than T has passed on that
//! observation (the code waits T plus a twelfth, `data_file_reclaim_after`)
//! it forgets it, together with every kept snapshot that resolves through it
//! (they were replaced earlier, so their T has passed too). A separate pass
//! forgets a retired file the same way, and with it every kept snapshot
//! whose delta names the file, so the file pass may run first. A restart
//! loses the observations, and the next pass starts them again, which only
//! delays a forget.
//!
//! The oracle is the manifest each snapshot had when a record replaced it,
//! recorded by that record beside the state and never derived from a delta;
//! since appends change the current snapshot in place, a query of a live
//! snapshot checks that every file it captured keeps the entry it captured.
//!
//! Controls: `forget-at-departure` keeps no delta (a replaced snapshot's
//! carried files are dropped by the record that replaces it);
//! `forget-ignores-retention` forgets a replaced snapshot as soon as the sweep
//! sees it; `no-cascade` forgets a snapshot without the snapshots that resolve
//! through it, which the file pass needs: a file an in-place change retired
//! may be named only by a later snapshot's delta that earlier ones resolve
//! through; `drops-ranges` keeps no ranges, so a replaced snapshot's carried
//! files take its successor's; `drops-changed` keeps no entry for a file whose
//! entry the successor changed; `no-rebase` changes a successor in place
//! without rebasing the deltas that resolve through it;
//! `carry-no-version-check` publishes a compaction's carry although the
//! carried snapshot changed in place after the plan; `timer-by-id` times a
//! replaced snapshot by its id alone, so one protected again and replaced
//! again between two sweep passes keeps its first timer;
//! `file-forget-keeps-snapshot` forgets a retired file while keeping the
//! replaced snapshots whose deltas name it, which then resolve without it.
//!
//! A replaced snapshot may be protected again (refused while it names a
//! retired file) and replaced again when the protection is dropped. Each
//! departure keeps its delta under a new generation, and the sweep times and
//! forgets a snapshot only under the generation it observed.
//!
//! A compaction may be planned on another node and published later, racing the
//! writer's in-place appends. Its record carries the planned snapshot by
//! reference, so it names the version it read, and `apply` refuses it when an
//! in-place change has bumped that version since: carried as `apply` finds it,
//! a file appended after the plan would take a range that does not cover its
//! sequence.
use stateright::{Model, Property};
use std::collections::{BTreeMap, BTreeSet};

/// Files the run can create.
const FILES: u8 = 3;
/// Snapshots the run can mint (the first included).
const SNAPSHOTS: u8 = 4;
/// Logical clock ticks; the retention T in ticks.
const TICKS: u8 = 3;
const RETENTION: u8 = 2;
/// Local queries.
const QUERIES: u8 = 2;
/// In-place upserts and removals of the current snapshot's files.
const IN_PLACE: u8 = 1;
// Replaced snapshots protected again, and holder restarts: see
// `Protocol::bounds`.

/// A file's entry (its statistics, size, digest) and its range in a snapshot.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct Member {
    body: u8,
    range: (u8, u8),
}
type Manifest = BTreeMap<u8, Member>;

/// A compaction planned on some node: the snapshot and version it read, the
/// files it merges, and the range it stamps on the result.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct Plan {
    snapshot: u8,
    version: u8,
    picked: Vec<u8>,
    range: (u8, u8),
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct Delta {
    successor: u8,
    own: Manifest,
    added: BTreeSet<u8>,
    range: Option<(u8, u8)>,
    exceptions: BTreeMap<u8, (u8, u8)>,
    /// Which departure kept it: a snapshot protected again and replaced again
    /// is kept under a new one.
    generation: u8,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
#[expect(
    clippy::struct_excessive_bools,
    reason = "Independent finite-state protocol facts and witness flags"
)]
pub struct State {
    current: u8,
    live: BTreeMap<u8, Manifest>,
    /// Live snapshots other than the current one: replaced ones protected
    /// again.
    groups: BTreeSet<u8>,
    replaced: BTreeMap<u8, Delta>,
    departures: u8,
    revives: u8,
    revived: BTreeSet<u8>,
    /// Replaced snapshots whose delta an in-place change rebased.
    rebased: BTreeSet<u8>,
    /// Retired files' keys.
    retired: BTreeSet<u8>,
    /// The sweep's observations: replaced snapshots (with the generation each
    /// is kept under) and retired files, with the tick each was first seen at;
    /// lost at a restart.
    seen_snapshots: BTreeMap<(u8, u8), u8>,
    seen_files: BTreeMap<u8, u8>,
    next_snapshot: u8,
    next_file: u8,
    seq: u8,
    now: u8,
    restarts: u8,
    in_place: u8,
    /// The current snapshot's version: each in-place change bumps it.
    version: u8,
    /// A compaction planned but not yet published.
    plan: Option<Plan>,
    /// Each file's own commit sequences: an appended file's `seq`, a merged
    /// file's inputs' range.
    origin: BTreeMap<u8, (u8, u8)>,
    /// The oracle: each replaced snapshot's manifest when it was replaced,
    /// recorded by the record that replaced it, never derived from a delta,
    /// and kept while the state keeps the snapshot or a query holds it.
    finals: BTreeMap<u8, Manifest>,
    /// Running queries, sorted: the snapshot each captured, its manifest
    /// then, and the tick it started. A query reads until T has passed since
    /// it started, and is dropped then; every state checks every running
    /// query, so the order they started in is not state.
    queries: Vec<(u8, Manifest, u8)>,
    started: u8,
    dangling: bool,
    bad_range: bool,
    refused_stale_carry: bool,
    forgot: bool,
    /// A kept replaced snapshot resolved to something other than the
    /// manifest it had when replaced.
    changed_kept: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Action {
    /// Append a new file to the current snapshot, in place.
    Append,
    /// Upsert an existing file's entry in the current snapshot, in place.
    Upsert(u8),
    /// Remove a file from the current snapshot, in place, retiring it.
    Remove(u8),
    /// Plan a compaction, on any node: merge the two oldest files into one,
    /// carry the rest, stamp one range.
    Plan,
    /// Publish the planned compaction as one record carrying the planned
    /// snapshot's files; `apply` refuses it when the snapshot changed since.
    Publish,
    /// Protect a replaced snapshot again; refused while it names a retired file.
    Revive(u8),
    /// Drop a protection: the snapshot is replaced again.
    Unprotect(u8),
    /// Replace a file's entry in a new snapshot.
    Restat(u8),
    Query(u8),
    Tick,
    /// The holder's pass over replaced snapshots: observe each, forget what
    /// is due.
    SweepSnapshots,
    /// The holder's pass over retired files, run apart from the snapshot
    /// pass: observe each, forget what is due.
    SweepFiles,
    Restart,
}

#[derive(Clone, Debug)]
pub struct Protocol {
    mode: String,
}

impl Protocol {
    pub fn new(mode: &str) -> Self {
        Self { mode: mode.into() }
    }

    fn removes(&self, what: &str) -> bool {
        self.mode.contains(what)
    }

    /// Revivals and restarts. Both at once do not fit the checker's time cap,
    /// so the runs that must hold split them: one with a restart and two
    /// queries, one with a revival and one query. A restart only clears the
    /// sweep's timers, which delays a forget, and a revival re-keeps a
    /// snapshot under a new generation, which starts its timer again; neither
    /// shortens the other's wait. The controls, which fail fast, take both.
    fn bounds(&self) -> (u8, u8) {
        if self.removes("revival") {
            (1, 0)
        } else if self.mode == "snapshot-deltas" || self.mode == "no-cascade" {
            (0, 1)
        } else {
            (1, 1)
        }
    }

    /// `s`'s manifest from the state, or `None` when it cannot be resolved.
    fn resolve(state: &State, s: u8) -> Option<Manifest> {
        if let Some(manifest) = state.live.get(&s) {
            return Some(manifest.clone());
        }
        let delta = state.replaced.get(&s)?;
        let next = Self::resolve(state, delta.successor)?;
        let mut out = Manifest::new();
        for (file, member) in &next {
            if delta.added.contains(file) || delta.own.contains_key(file) {
                continue;
            }
            let range = delta
                .exceptions
                .get(file)
                .copied()
                .or(delta.range)
                .unwrap_or(member.range);
            out.insert(
                *file,
                Member {
                    body: member.body,
                    range,
                },
            );
        }
        out.extend(delta.own.iter().map(|(f, m)| (*f, *m)));
        Some(out)
    }

    /// Whether a running query resolves anything but its snapshot's manifest.
    /// Every entry the query captured is there unchanged: an in-place upsert
    /// or removal of a file takes that file out of what each query of the
    /// current snapshot captured, and nothing else may change an entry. A
    /// replaced snapshot, and one protected again, also holds exactly what it
    /// held when it was replaced: appends after the capture are in it.
    fn bad_resolve(state: &State) -> bool {
        state.queries.iter().any(|(s, captured, _)| {
            let Some(found) = Self::resolve(state, *s) else {
                return true;
            };
            let keeps_captured = captured.iter().all(|(f, m)| found.get(f) == Some(m));
            let held = if state.live.contains_key(s) && !state.groups.contains(s) {
                true
            } else {
                // Nothing changes a protected snapshot in place, so one
                // captured after it was protected again holds what it held.
                state
                    .finals
                    .get(s)
                    .map_or(found == *captured, |held| *held == found)
            };
            !(keeps_captured && held)
        })
    }

    /// The deltas running queries resolve through.
    /// An in-place change of `file` on snapshot `s`: what the queries of `s`
    /// captured of it is no longer expected.
    fn forget_captured(next: &mut State, s: u8, file: u8) {
        for (snapshot, captured, _) in &mut next.queries {
            if *snapshot == s {
                captured.remove(&file);
            }
        }
        next.queries.sort();
    }

    fn queried_deltas(state: &State) -> impl Iterator<Item = (u8, &Delta)> {
        state
            .queries
            .iter()
            .filter_map(|(s, _, _)| state.replaced.get(s).map(|d| (*s, d)))
    }

    /// The delta that keeps `old` once `new` replaces it.
    fn delta(&self, old: &Manifest, new: &Manifest, successor: u8, generation: u8) -> Delta {
        let shared = |file: &u8, member: &Member| {
            new.get(file)
                .is_some_and(|next| next.body == member.body || self.removes("drops-changed"))
        };
        let mut counts: BTreeMap<(u8, u8), usize> = BTreeMap::new();
        let (mut shared_files, mut inherited) = (0, 0);
        for (file, member) in old {
            if shared(file, member) {
                *counts.entry(member.range).or_default() += 1;
                shared_files += 1;
                inherited += usize::from(new.get(file).is_some_and(|n| n.range == member.range));
            }
        }
        // The commonest range, the smallest on a tie, so it is deterministic;
        // or none, each shared file taking the successor's range, when that
        // needs fewer exceptions.
        let range = counts
            .iter()
            .max_by(|a, b| a.1.cmp(b.1).then(b.0.cmp(a.0)))
            .filter(|(_, count)| shared_files - **count < shared_files - inherited)
            .map(|(range, _)| *range);
        let mut delta = Delta {
            successor,
            own: Manifest::new(),
            added: new
                .keys()
                .filter(|f| !old.contains_key(f))
                .copied()
                .collect(),
            range,
            exceptions: BTreeMap::new(),
            generation,
        };
        for (file, member) in old {
            let kept = range.or_else(|| new.get(file).map(|n| n.range));
            if !shared(file, member) {
                delta.own.insert(*file, *member);
            } else if kept != Some(member.range) {
                delta.exceptions.insert(*file, member.range);
            }
        }
        if self.removes("drops-ranges") {
            delta.range = None;
            delta.exceptions.clear();
        }
        delta
    }

    /// Before `files` of snapshot `s` change in place, keep every delta that
    /// resolves through `s` resolving as it does now.
    fn rebase(&self, next: &mut State, s: u8, files: &[u8]) {
        if self.removes("no-rebase") {
            return;
        }
        let Some(base) = Self::resolve(next, s) else {
            return;
        };
        for (id, delta) in next.replaced.iter_mut().filter(|(_, d)| d.successor == s) {
            for file in files {
                if delta.added.contains(file) || delta.own.contains_key(file) {
                    continue;
                }
                next.rebased.insert(*id);
                match base.get(file) {
                    None => {
                        delta.added.insert(*file);
                    }
                    Some(member) => {
                        let range = delta
                            .exceptions
                            .remove(file)
                            .or(delta.range)
                            .unwrap_or(member.range);
                        delta.own.insert(
                            *file,
                            Member {
                                body: member.body,
                                range,
                            },
                        );
                    }
                }
            }
        }
    }

    /// Replace the current snapshot with `new`: what one record does.
    fn replace_current(&self, next: &mut State, new: &Manifest) {
        let old_id = next.current;
        let old = next.live.remove(&old_id).unwrap_or_default();
        next.finals.insert(old_id, old.clone());
        let new_id = next.next_snapshot;
        next.next_snapshot += 1;
        next.current = new_id;
        next.version = 0;
        next.departures += 1;
        next.live.insert(new_id, new.clone());
        Self::retire_unless_live(next, old.keys().copied());
        if !self.removes("forget-at-departure") {
            let delta = self.delta(&old, new, new_id, next.departures);
            next.replaced.insert(old_id, delta);
        }
    }

    /// Retires each of `files` no live snapshot names.
    fn retire_unless_live(next: &mut State, files: impl IntoIterator<Item = u8>) {
        for file in files {
            if !next.live.values().any(|m| m.contains_key(&file)) {
                next.retired.insert(file);
            }
        }
    }

    /// The key the sweep times a replaced snapshot under.
    fn timer_key(&self, s: u8, delta: &Delta) -> (u8, u8) {
        if self.removes("timer-by-id") {
            (s, 0)
        } else {
            (s, delta.generation)
        }
    }

    /// Forget `s` and every kept snapshot that resolves through it.
    fn forget(&self, next: &mut State, s: u8) {
        let mut gone = BTreeSet::from([s]);
        if !self.removes("no-cascade") {
            loop {
                let more: Vec<u8> = next
                    .replaced
                    .iter()
                    .filter(|(id, d)| !gone.contains(id) && gone.contains(&d.successor))
                    .map(|(id, _)| *id)
                    .collect();
                if more.is_empty() {
                    break;
                }
                gone.extend(more);
            }
        }
        for id in gone {
            next.replaced.remove(&id);
            next.rebased.remove(&id);
            next.seen_snapshots.retain(|(s, _), _| *s != id);
            next.forgot = true;
        }
    }
}

impl Model for Protocol {
    type State = State;
    type Action = Action;

    fn init_states(&self) -> Vec<State> {
        vec![State {
            current: 0,
            live: BTreeMap::from([(0, Manifest::new())]),
            groups: BTreeSet::new(),
            replaced: BTreeMap::new(),
            departures: 0,
            revives: 0,
            revived: BTreeSet::new(),
            rebased: BTreeSet::new(),
            retired: BTreeSet::new(),
            seen_snapshots: BTreeMap::new(),
            seen_files: BTreeMap::new(),
            next_snapshot: 1,
            next_file: 0,
            seq: 1,
            now: 0,
            restarts: 0,
            in_place: 0,
            version: 0,
            plan: None,
            origin: BTreeMap::new(),
            finals: BTreeMap::new(),
            queries: Vec::new(),
            started: 0,
            dangling: false,
            bad_range: false,
            refused_stale_carry: false,
            forgot: false,
            changed_kept: false,
        }]
    }

    fn actions(&self, state: &State, actions: &mut Vec<Action>) {
        if state.next_file < FILES {
            actions.push(Action::Append);
        }
        if let Some(manifest) = state.live.get(&state.current) {
            if state.next_snapshot < SNAPSHOTS && manifest.len() >= 2 && state.plan.is_none() {
                actions.push(Action::Plan);
            }
            for (file, member) in manifest {
                if state.next_snapshot < SNAPSHOTS && member.body == 0 {
                    actions.push(Action::Restat(*file));
                }
                if state.in_place < IN_PLACE {
                    actions.push(Action::Upsert(*file));
                    actions.push(Action::Remove(*file));
                }
            }
        }
        if state.plan.is_some() {
            actions.push(Action::Publish);
        }
        let (revives, restarts) = self.bounds();
        if state.revives < revives {
            for s in state.replaced.keys() {
                actions.push(Action::Revive(*s));
            }
        }
        for s in &state.groups {
            actions.push(Action::Unprotect(*s));
        }
        let queries = if revives > 0 && restarts == 0 {
            1
        } else {
            QUERIES
        };
        if state.started < queries {
            for s in state.live.keys() {
                actions.push(Action::Query(*s));
            }
        }
        if state.now < TICKS
            && (!state.queries.is_empty()
                || !state.seen_snapshots.is_empty()
                || !state.seen_files.is_empty())
        {
            actions.push(Action::Tick);
        }
        actions.push(Action::SweepSnapshots);
        actions.push(Action::SweepFiles);
        if state.restarts < restarts {
            actions.push(Action::Restart);
        }
    }

    fn next_state(&self, state: &State, action: Action) -> Option<State> {
        let mut next = state.clone();
        match action {
            Action::Append => {
                let file = next.next_file;
                next.next_file += 1;
                let seq = next.seq;
                next.seq += 1;
                let current = next.current;
                self.rebase(&mut next, current, &[file]);
                next.version += 1;
                next.origin.insert(file, (seq, seq));
                next.live.get_mut(&current)?.insert(
                    file,
                    Member {
                        body: 0,
                        range: (seq, seq),
                    },
                );
            }
            Action::Upsert(file) => {
                next.in_place += 1;
                let current = next.current;
                self.rebase(&mut next, current, &[file]);
                next.version += 1;
                next.live.get_mut(&current)?.get_mut(&file)?.body = 2;
                Self::forget_captured(&mut next, current, file);
            }
            Action::Remove(file) => {
                next.in_place += 1;
                let current = next.current;
                self.rebase(&mut next, current, &[file]);
                next.version += 1;
                next.live.get_mut(&current)?.remove(&file)?;
                Self::forget_captured(&mut next, current, file);
                Self::retire_unless_live(&mut next, [file]);
            }
            Action::Plan => {
                let old = next.live.get(&next.current)?;
                next.plan = Some(Plan {
                    snapshot: next.current,
                    version: next.version,
                    picked: old.keys().take(2).copied().collect(),
                    range: (
                        old.values().map(|m| m.range.0).min()?,
                        old.values().map(|m| m.range.1).max()?,
                    ),
                });
            }
            Action::Publish => {
                let plan = next.plan.take()?;
                let old = next.live.get(&next.current)?.clone();
                // The inputs must still be live, and a carry must name the
                // version of the snapshot it carries. Either failing, the node
                // re-plans.
                let inputs_live = plan.snapshot == next.current
                    && plan.picked.iter().all(|f| old.contains_key(f));
                let same_version =
                    plan.version == next.version || self.removes("carry-no-version-check");
                if inputs_live && same_version {
                    // The carry: every file of the snapshot as `apply` finds it,
                    // except the merged ones, stamped with the planned range.
                    let stamp = |body| Member {
                        body,
                        range: plan.range,
                    };
                    let mut new: Manifest = old
                        .iter()
                        .filter(|(f, _)| !plan.picked.contains(f))
                        .map(|(f, m)| (*f, stamp(m.body)))
                        .collect();
                    if next.next_file < FILES {
                        new.insert(next.next_file, stamp(0));
                        next.origin.insert(next.next_file, plan.range);
                        next.next_file += 1;
                    }
                    self.replace_current(&mut next, &new);
                } else {
                    next.refused_stale_carry |= inputs_live;
                }
            }
            Action::Restat(file) => {
                let mut new = next.live.get(&next.current)?.clone();
                new.get_mut(&file)?.body = 1;
                self.replace_current(&mut next, &new);
            }
            Action::Query(s) => {
                next.started += 1;
                let manifest = next.live.get(&s)?.clone();
                next.queries.push((s, manifest, next.now));
                next.queries.sort();
            }
            Action::Revive(s) => {
                let manifest = Self::resolve(&next, s)?;
                if manifest.keys().any(|f| next.retired.contains(f)) {
                    return None;
                }
                next.revives += 1;
                next.replaced.remove(&s);
                next.rebased.remove(&s);
                next.groups.insert(s);
                next.revived.insert(s);
                next.live.insert(s, manifest);
            }
            Action::Unprotect(s) => {
                next.groups.take(&s)?;
                let old = next.live.remove(&s)?;
                next.finals.insert(s, old.clone());
                next.departures += 1;
                Self::retire_unless_live(&mut next, old.keys().copied());
                if !self.removes("forget-at-departure") {
                    let current = next.current;
                    let new = next.live.get(&current)?.clone();
                    let delta = self.delta(&old, &new, current, next.departures);
                    next.replaced.insert(s, delta);
                }
            }
            Action::Tick => {
                next.now += 1;
                // A query stops reading at T after it started.
                let now = next.now;
                next.queries.retain(|q| now <= q.2 + RETENTION);
            }
            Action::SweepSnapshots => {
                // Each pass times what is kept now, and drops what is not.
                let kept: BTreeSet<(u8, u8)> = next
                    .replaced
                    .iter()
                    .map(|(s, d)| self.timer_key(*s, d))
                    .collect();
                next.seen_snapshots.retain(|key, _| kept.contains(key));
                for key in kept {
                    next.seen_snapshots.entry(key).or_insert(next.now);
                }
                // Strictly after T, as `data_file_reclaim_after` waits T plus a
                // twelfth: a query may still read at T after it started.
                let ignores = self.removes("forget-ignores-retention");
                let due: Vec<(u8, u8)> = next
                    .seen_snapshots
                    .iter()
                    .filter(|(_, at)| ignores || next.now > **at + RETENTION)
                    .map(|(key, _)| *key)
                    .collect();
                for (s, generation) in due {
                    // Only while kept under the generation it was timed under.
                    if next
                        .replaced
                        .get(&s)
                        .is_some_and(|d| self.timer_key(s, d) == (s, generation))
                    {
                        self.forget(&mut next, s);
                    }
                }
            }
            Action::SweepFiles => {
                for f in &next.retired {
                    next.seen_files.entry(*f).or_insert(next.now);
                }
                let files: Vec<u8> = next
                    .seen_files
                    .iter()
                    .filter(|(_, at)| next.now > **at + RETENTION)
                    .map(|(f, _)| *f)
                    .collect();
                for f in files {
                    // A forgotten file is live nowhere, so no delta carries it.
                    // A kept snapshot whose delta names it would resolve
                    // without it, so it goes with the file, with the
                    // snapshots that resolve through it: its query would have
                    // to start before the file was retired, more than T ago.
                    next.retired.remove(&f);
                    next.seen_files.remove(&f);
                    if self.removes("file-forget-keeps-snapshot") {
                        for delta in next.replaced.values_mut() {
                            delta.own.remove(&f);
                        }
                    } else {
                        let naming: Vec<u8> = next
                            .replaced
                            .iter()
                            .filter(|(_, d)| d.own.contains_key(&f))
                            .map(|(s, _)| *s)
                            .collect();
                        for s in naming {
                            if next.replaced.contains_key(&s) {
                                self.forget(&mut next, s);
                            }
                        }
                    }
                }
            }
            Action::Restart => {
                next.restarts += 1;
                next.seen_snapshots.clear();
                next.seen_files.clear();
            }
        }
        next.bad_range |= next.live.values().flatten().any(|(f, m)| {
            next.origin
                .get(f)
                .is_some_and(|o| m.range.0 > o.0 || m.range.1 < o.1)
        });
        next.changed_kept |= next.replaced.keys().any(|s| {
            next.finals
                .get(s)
                .is_some_and(|held| Self::resolve(&next, *s).is_some_and(|found| found != *held))
        });
        next.finals
            .retain(|s, _| next.replaced.contains_key(s) || next.queries.iter().any(|q| q.0 == *s));
        next.dangling |= next
            .replaced
            .keys()
            .any(|s| Self::resolve(&next, *s).is_none());
        if next == *state { None } else { Some(next) }
    }

    fn format_action(&self, action: &Action) -> String {
        match action {
            Action::Append => "append a file to the current snapshot, in place".into(),
            Action::Upsert(f) => {
                format!("upsert file {f}'s entry in the current snapshot, in place")
            }
            Action::Remove(f) => format!("remove file {f} from the current snapshot, in place"),
            Action::Plan => {
                "plan a compaction: merge the two oldest files, carry the rest, stamp one range"
                    .into()
            }
            Action::Publish => "publish the planned compaction, carrying its snapshot".into(),
            Action::Restat(f) => format!("replace file {f}'s entry in a new snapshot"),
            Action::Query(s) => format!("start a local query on live snapshot {s}"),
            Action::Revive(s) => format!("protect replaced snapshot {s} again"),
            Action::Unprotect(s) => format!("drop the protection of snapshot {s}: replaced again"),
            Action::Tick => "the clock ticks".into(),
            Action::SweepSnapshots => {
                "the holder's snapshot pass observes and forgets what is due".into()
            }
            Action::SweepFiles => "the holder's file pass observes and forgets what is due".into(),
            Action::Restart => "the holder restarts, losing its observations".into(),
        }
    }

    fn format_step(&self, last_state: &State, action: Action) -> Option<String> {
        let state = self.next_state(last_state, action)?;
        Some(crate::explorer::summary(&[
            format!(
                "now {}, current snapshot {}, retired files {:?}",
                state.now, state.current, state.retired
            ),
            format!(
                "sweep has seen snapshots {:?} and files {:?} (tick first seen)",
                state.seen_snapshots, state.seen_files
            ),
            crate::explorer::flags(&[
                ("BAD resolve", Self::bad_resolve(&state)),
                ("DANGLING delta", state.dangling),
                ("CHANGED kept snapshot", state.changed_kept),
                ("forgot a snapshot", state.forgot),
            ]),
        ]))
    }

    fn as_svg(&self, path: stateright::Path<State, Action>) -> Option<String> {
        use crate::explorer::Tone;
        let state = path.last_state();
        let member = |(f, m): (&u8, &Member)| {
            format!(
                "file {f}: entry {} range {}..{}",
                m.body, m.range.0, m.range.1
            )
        };
        let mut boxes: Vec<(String, Vec<String>, Tone)> = Vec::new();
        for (id, manifest) in &state.live {
            let label = if *id == state.current {
                "current"
            } else {
                "live"
            };
            let mut lines: Vec<String> = manifest.iter().map(member).collect();
            if lines.is_empty() {
                lines.push("no files".into());
            }
            boxes.push((format!("SNAPSHOT {id} ({label})"), lines, Tone::Live));
        }
        for (id, delta) in &state.replaced {
            let mut lines = vec![format!("resolves through snapshot {}", delta.successor)];
            if let Some((lo, hi)) = delta.range {
                lines.push(format!("default range {lo}..{hi}"));
            }
            lines.extend(
                delta
                    .exceptions
                    .iter()
                    .map(|(f, (lo, hi))| format!("file {f}: range {lo}..{hi}")),
            );
            if !delta.added.is_empty() {
                lines.push(format!("not mine: files {:?}", delta.added));
            }
            lines.extend(delta.own.iter().map(|e| format!("own {}", member(e))));
            let tone = if Self::resolve(state, *id).is_some() {
                Tone::Staged
            } else {
                Tone::Bad
            };
            boxes.push((
                format!("SNAPSHOT {id} (replaced, kept as a delta)"),
                lines,
                tone,
            ));
        }
        for (i, (snapshot, captured, at)) in state.queries.iter().enumerate() {
            let lines = vec![
                format!("captured snapshot {snapshot} at tick {at}"),
                format!("{} files", captured.len()),
            ];
            let tone = if Self::bad_resolve(state) {
                Tone::Bad
            } else {
                Tone::Actor
            };
            boxes.push((format!("QUERY {i}"), lines, tone));
        }
        Some(crate::explorer::stacked_with(&boxes, &[]))
    }

    fn properties(&self) -> Vec<Property<Self>> {
        vec![
            Property::always(
                "a query resolves its snapshot's manifest exactly within T",
                |_, state: &State| !Self::bad_resolve(state),
            ),
            Property::always(
                "every kept replaced snapshot resolves",
                |_, state: &State| !state.dangling,
            ),
            Property::always(
                "every kept replaced snapshot resolves to the manifest it had when replaced",
                |_, state: &State| !state.changed_kept,
            ),
            Property::always(
                "a live file's range covers its commit sequences",
                |_, state: &State| !state.bad_range,
            ),
            Property::sometimes(
                "a compaction's carry is refused after an in-place change",
                |_, s: &State| s.refused_stale_carry,
            ),
            Property::sometimes("a query resolves a replaced snapshot", |_, s: &State| {
                Self::queried_deltas(s).next().is_some()
            }),
            Property::sometimes(
                "a query resolves through a chain of deltas",
                |_, s: &State| {
                    Self::queried_deltas(s).any(|(_, d)| s.replaced.contains_key(&d.successor))
                },
            ),
            Property::sometimes(
                "a query resolves a snapshot whose successor changed in place",
                |_, s: &State| Self::queried_deltas(s).any(|(id, _)| s.rebased.contains(&id)),
            ),
            Property::sometimes("a replaced snapshot is forgotten", |_, s: &State| s.forgot),
            Property::sometimes(
                "a query resolves a snapshot protected again and replaced again",
                |_, s: &State| Self::queried_deltas(s).any(|(id, _)| s.revived.contains(&id)),
            ),
            Property::sometimes("a delta keeps a range exception", |_, s: &State| {
                s.replaced.values().any(|d| !d.exceptions.is_empty())
            }),
            Property::sometimes("a delta keeps a changed entry", |_, s: &State| {
                s.replaced.values().any(|d| {
                    Self::resolve(s, d.successor)
                        .is_some_and(|m| d.own.keys().any(|f| m.contains_key(f)))
                })
            }),
        ]
    }
}
