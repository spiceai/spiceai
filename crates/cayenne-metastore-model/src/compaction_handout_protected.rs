// Copyright 2024-2026 The Spice.ai OSS Authors
// SPDX-License-Identifier: Apache-2.0

//! The publisher hands merges of protected snapshots out to other instances and
//! lets each swap ride on the commit of its next writes.
//!
//! One table. A row is a key and the sequence that wrote it. A protected
//! snapshot, a run here, holds rows, the delete sequence already applied to it
//! (its watermark) and the lowest sequence its manifest records. The head holds
//! the runs and one tombstone per key, the newest. A scan hides a run's row when
//! its key has a tombstone above the run's watermark.
//!
//! - A write is a delete, which records a tombstone, or an upsert, which records
//!   one and adds a run with its row, whose watermark is its own sequence. The
//!   publisher buffers it. One commit carries everything buffered, or leaves one
//!   delete or upsert in the publisher's memory for a later commit.
//! - The publisher hands out two runs and a cutoff: the newest committed delete,
//!   but below every delete still in its memory. While one is there, only runs
//!   whose watermark is at or below the cutoff are handed out. With none, a run
//!   above it is too: an insert of a key with no live row records no delete.
//! - A commit can leave a buffered delete or upsert behind and carry later writes
//!   of other keys.
//! - The worker captures the runs and the committed tombstones at a head no
//!   older than the hand-out. Its output holds the rows no captured tombstone
//!   hides, each run judged by its own watermark.
//! - The swap can reach the publisher at any time after that, any number of
//!   times. The publisher buffers it when its inputs are live in the state with
//!   everything buffered applied. The output's watermark is the cutoff.
//! - The bake's prune drops the tombstones at or below a sequence when every
//!   live run either has a watermark at or above it or starts above it, and none in
//!   the publisher's memory is at or below it. It is a
//!   step of its own, so it covers a prune by any pass, and it drops them from
//!   the head, so it also covers the sweep of deletion vectors.
//! - Everything buffered can be lost: a commit that fails, or a takeover.
//!
//! The property: the head's visible rows equal the serial history's.
//!
//! Any two runs can be handed out, claimed or not, and a swap never expires, so
//! the claims are not needed for the property. States that differ only in the
//! names of the runs or in the distance between sequences are one.
//!
//! Controls: `no-input-guard` buffers a swap whose inputs are gone.
//! `checks-committed` checks a swap's inputs in the committed state, so one
//! record can carry two swaps of one run. `cutoff-ignores-memory` does not keep
//! the cutoff below a delete in the publisher's memory. `cutoff-at-landing`
//! gives the output the newest delete's sequence at its landing as its
//! watermark. `hands-out-above-cutoff` hands out a run whose watermark is above
//! the cutoff while a delete is in the publisher's memory. `reads-older-head` has the worker read the tombstones of the head
//! before the newest commit. `prunes-unchecked` drops tombstones without
//! checking the live runs.
//!
//! Not modelled: the objects, the holds and the orphan sweep, the claims, and
//! the answers (`compaction-handout`); a commit that carries only part of what
//! is buffered while more arrives (`commit-joining`); the current snapshot's
//! files (`replace-in-place-keyed`); and position deletes, whose merges stay on
//! the writer.
use stateright::{Model, Property};

/// Runs at the start, each holding one key.
const RUNS: u8 = 3;
const HANDOUTS: u8 = 2;
/// `no-input-guard`: a swap could land forever, so it lands in this many runs at
/// most.
const RUNS_WITHOUT_GUARD: usize = 5;

#[derive(Clone, Debug)]
pub(crate) struct Protocol {
    mode: String,
    /// How many writes run.
    writes: u8,
}

/// A key and the sequence that wrote it.
type Row = (u8, u8);
/// A key and the sequence of its newest delete.
type Tombstone = (u8, u8);

#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
struct Run {
    rows: Vec<Row>,
    watermark: u8,
    min_sequence: u8,
    id: u8,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
struct Job {
    inputs: Vec<u8>,
    cutoff: u8,
    /// The output, once the worker captured its inputs.
    output: Option<Run>,
    /// Whether a buffered copy of its swap was lost.
    lost: bool,
    /// Whether an input's watermark was above the cutoff.
    above_cutoff: bool,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
enum Change {
    Delete(u8, u8),
    Upsert(u8, u8),
    /// An upsert of a key with no live row, which may record no delete.
    Insert(u8, u8),
    Swap(Job),
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Hash)]
#[expect(
    clippy::struct_excessive_bools,
    reason = "independent finite-state protocol witnesses"
)]
struct Seen {
    rode_on_a_write: bool,
    landed_over_delete: bool,
    landed_after_loss: bool,
    refused_for_buffered: bool,
    capped_cutoff: bool,
    landed_above_cutoff: bool,
    pruned_beside_merged: bool,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub(crate) struct State {
    runs: Vec<Run>,
    tombstones: Vec<Tombstone>,
    /// The newest delete pruned: no cutoff goes below it but for a delete that
    /// is still in memory.
    pruned: u8,
    /// `reads-older-head`: the tombstones before the newest commit.
    older: Vec<Tombstone>,
    /// What the publisher has not committed, in the order it was applied.
    buffered: Vec<Change>,
    jobs: Vec<Job>,
    expected: Vec<Row>,
    writes: u8,
    handouts: u8,
    losses: u8,
    seen: Seen,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Action {
    Delete(u8),
    Upsert(u8),
    Insert(u8),
    HandOut(u8, u8),
    Capture(usize),
    Receive(usize),
    Commit,
    CommitAllBut(usize),
    LoseBuffered,
    Prune(u8),
}

fn set_newest(rows: &mut Vec<Row>, key: u8, sequence: u8) {
    if let Some(row) = rows.iter_mut().find(|row| row.0 == key) {
        row.1 = row.1.max(sequence);
    } else {
        rows.push((key, sequence));
    }
}

fn hidden(tombstones: &[Tombstone], run: &Run, key: u8) -> bool {
    tombstones
        .iter()
        .any(|(deleted, sequence)| *deleted == key && *sequence > run.watermark)
}

fn visible(runs: &[Run], tombstones: &[Tombstone]) -> Vec<Row> {
    let mut rows: Vec<Row> = runs
        .iter()
        .flat_map(|run| {
            run.rows
                .iter()
                .filter(|(key, _)| !hidden(tombstones, run, *key))
        })
        .copied()
        .collect();
    rows.sort_unstable();
    rows
}

fn has_inputs(runs: &[Run], inputs: &[u8]) -> bool {
    inputs.iter().all(|id| runs.iter().any(|run| run.id == *id))
}

impl Protocol {
    pub(crate) fn new(mode: &str, writes: usize) -> Self {
        Self {
            mode: mode.into(),
            writes: u8::try_from(writes).unwrap_or(u8::MAX),
        }
    }
    fn has(&self, word: &str) -> bool {
        self.mode.contains(word)
    }

    /// The runs once `changes` are applied.
    fn apply_to_runs(runs: &mut Vec<Run>, changes: &[Change]) {
        for change in changes {
            match change {
                Change::Delete(..) => {}
                Change::Upsert(key, sequence) | Change::Insert(key, sequence) => runs.push(Run {
                    rows: vec![(*key, *sequence)],
                    watermark: *sequence,
                    min_sequence: *sequence,
                    id: Self::unused_id(runs, &[]),
                }),
                Change::Swap(job) => {
                    runs.retain(|run| !job.inputs.contains(&run.id));
                    if let Some(output) = &job.output {
                        runs.push(Run {
                            id: Self::unused_id(runs, &job.inputs),
                            ..output.clone()
                        });
                    }
                }
            }
        }
    }

    /// A name no run or job uses: runs that left are named by jobs only.
    fn unused_id(runs: &[Run], left: &[u8]) -> u8 {
        let used = runs.iter().map(|run| run.id).chain(left.iter().copied());
        used.max().map_or(0, |id| id + 1)
    }

    /// Whether `key` has a live row once everything buffered is applied.
    fn is_live(s: &State, key: u8) -> bool {
        let committed = s.expected.iter().filter(|(live, _)| *live == key);
        let written = committed.map(|(_, sequence)| (*sequence, true));
        // A delete left behind by a commit can be older than a committed write.
        let buffered = s.buffered.iter().filter_map(|change| match change {
            Change::Delete(changed, sequence) if *changed == key => Some((*sequence, false)),
            Change::Upsert(changed, sequence) | Change::Insert(changed, sequence)
                if *changed == key =>
            {
                Some((*sequence, true))
            }
            _ => None,
        });
        written.chain(buffered).max().is_some_and(|(_, live)| live)
    }

    fn has_buffered_delete(s: &State) -> bool {
        s.buffered
            .iter()
            .any(|change| matches!(change, Change::Delete(..) | Change::Upsert(..)))
    }

    fn cutoff(&self, s: &State) -> u8 {
        let newest = s.tombstones.iter().map(|(_, sequence)| *sequence).max();
        let newest = newest.unwrap_or(0).max(s.pruned);
        if self.has("cutoff-ignores-memory") {
            return newest;
        }
        s.buffered
            .iter()
            .filter_map(|change| match change {
                Change::Delete(_, sequence) | Change::Upsert(_, sequence) => Some(sequence - 1),
                Change::Insert(..) | Change::Swap(_) => None,
            })
            .fold(newest, u8::min)
    }

    fn capture(&self, s: &State, job: &mut Job) {
        let tombstones = if self.has("reads-older-head") {
            &s.older
        } else {
            &s.tombstones
        };
        let inputs: Vec<&Run> = s
            .runs
            .iter()
            .filter(|run| job.inputs.contains(&run.id))
            .collect();
        let mut rows: Vec<Row> = inputs
            .iter()
            .flat_map(|run| {
                run.rows
                    .iter()
                    .filter(|(key, _)| !hidden(tombstones, run, *key))
            })
            .copied()
            .collect();
        rows.sort_unstable();
        job.output = Some(Run {
            rows,
            watermark: job.cutoff,
            min_sequence: inputs.iter().map(|run| run.min_sequence).min().unwrap_or(0),
            id: 0,
        });
    }

    fn receive(&self, s: &State, next: &mut State, i: usize) -> Option<()> {
        let mut applied = s.runs.clone();
        if !self.has("checks-committed") {
            Self::apply_to_runs(&mut applied, &s.buffered);
        }
        let job = &s.jobs[i];
        if !has_inputs(&applied, &job.inputs) && !self.has("no-input-guard") {
            next.seen.refused_for_buffered |= has_inputs(&s.runs, &job.inputs);
            return Some(());
        }
        if self.has("no-input-guard") && applied.len() > RUNS_WITHOUT_GUARD {
            return None;
        }
        // The same swap twice in one record is the same refusal.
        if s.buffered.contains(&Change::Swap(job.clone())) {
            return None;
        }
        next.buffered.push(Change::Swap(job.clone()));
        Some(())
    }

    fn commit(&self, s: &State, next: &mut State, left_behind: Option<usize>) {
        next.buffered.clear();
        let mut carried = s.buffered.clone();
        if let Some(i) = left_behind {
            next.buffered.push(carried.remove(i));
        }
        next.older.clone_from(&s.tombstones);
        for change in &mut carried {
            match change {
                Change::Delete(key, sequence) => {
                    set_newest(&mut next.tombstones, *key, *sequence);
                    next.expected
                        .retain(|(live, version)| live != key || version > sequence);
                }
                Change::Upsert(key, sequence) => {
                    set_newest(&mut next.tombstones, *key, *sequence);
                    set_newest(&mut next.expected, *key, *sequence);
                }
                Change::Insert(key, sequence) => set_newest(&mut next.expected, *key, *sequence),
                Change::Swap(job) => {
                    let newest = next.tombstones.iter().map(|(_, sequence)| *sequence).max();
                    if let Some(output) = &mut job.output {
                        if self.has("cutoff-at-landing") {
                            output.watermark = newest.unwrap_or(0);
                        }
                        next.seen.landed_over_delete |= output
                            .rows
                            .iter()
                            .any(|(key, _)| hidden(&next.tombstones, output, *key));
                    }
                    next.seen.landed_after_loss |= job.lost;
                    next.seen.landed_above_cutoff |= job.above_cutoff;
                }
            }
        }
        let swaps = |change: &Change| matches!(change, Change::Swap(_));
        next.seen.rode_on_a_write |= carried.iter().any(swaps) && !carried.iter().all(swaps);
        Self::apply_to_runs(&mut next.runs, &carried);
    }

    fn may_prune(&self, s: &State, through: u8) -> bool {
        self.has("prunes-unchecked")
            || (through <= self.cutoff(s)
                && s.runs
                    .iter()
                    .all(|run| run.watermark >= through || run.min_sequence > through))
    }

    /// Give states that differ in nothing the protocol can observe one form.
    fn normalize(&self, state: &mut State) {
        // A run that left the head never returns, so a job that names one can
        // only be refused.
        if !self.has("no-input-guard") {
            let State { jobs, runs, .. } = state;
            jobs.retain(|job| has_inputs(runs, &job.inputs));
        }
        if !self.has("reached") {
            state.seen = Seen::default();
            for job in &mut state.jobs {
                job.lost = false;
                job.above_cutoff = false;
            }
        }
        if !self.has("reads-older-head") {
            state.older.clear();
        }
        // A name that a job of a run that left still holds must not be reused.
        if !self.has("no-input-guard") {
            Self::rename_runs(state);
        }
        Self::renumber_sequences(state);
        state.runs.sort_unstable();
        state.tombstones.sort_unstable();
        state.older.sort_unstable();
        state.expected.sort_unstable();
        state.jobs.sort_unstable();
        state.jobs.dedup();
    }

    fn rename_runs(state: &mut State) {
        state.runs.sort_unstable();
        let names: Vec<u8> = state.runs.iter().map(|run| run.id).collect();
        let renamed = |id: &mut u8| {
            if let Some(name) = names.iter().position(|name| name == id) {
                *id = u8::try_from(name).unwrap_or(u8::MAX);
            }
        };
        for run in &mut state.runs {
            renamed(&mut run.id);
        }
        let buffered = state.buffered.iter_mut().filter_map(|change| match change {
            Change::Swap(job) => Some(job),
            Change::Delete(..) | Change::Upsert(..) | Change::Insert(..) => None,
        });
        for job in state.jobs.iter_mut().chain(buffered) {
            job.inputs.iter_mut().for_each(renamed);
            job.inputs.sort_unstable();
        }
    }

    /// Only the order of sequences matters, and whether a cutoff falls below a
    /// sequence or on it.
    fn renumber_sequences(state: &mut State) {
        fn each(state: &mut State, visit: &mut dyn FnMut(&mut u8)) {
            fn run(run: &mut Run, visit: &mut dyn FnMut(&mut u8)) {
                run.rows.iter_mut().for_each(|row| visit(&mut row.1));
                visit(&mut run.watermark);
                visit(&mut run.min_sequence);
            }
            fn job(job: &mut Job, visit: &mut dyn FnMut(&mut u8)) {
                visit(&mut job.cutoff);
                if let Some(output) = &mut job.output {
                    run(output, visit);
                }
            }
            visit(&mut state.pruned);
            state.runs.iter_mut().for_each(|r| run(r, visit));
            state.jobs.iter_mut().for_each(|j| job(j, visit));
            let State {
                tombstones,
                older,
                expected,
                ..
            } = state;
            for row in tombstones.iter_mut().chain(older).chain(expected) {
                visit(&mut row.1);
            }
            for change in &mut state.buffered {
                match change {
                    Change::Delete(_, sequence)
                    | Change::Upsert(_, sequence)
                    | Change::Insert(_, sequence) => visit(sequence),
                    Change::Swap(swap) => job(swap, visit),
                }
            }
        }
        // Zero stays zero: a cutoff before every delete.
        let mut used = vec![0];
        each(state, &mut |sequence| used.push(*sequence));
        used.sort_unstable();
        used.dedup();
        each(state, &mut |sequence| {
            let rank = used.partition_point(|other| *other < *sequence);
            *sequence = u8::try_from(rank).unwrap_or(u8::MAX);
        });
    }

    fn next_sequence(s: &State) -> u8 {
        let runs = s.runs.iter().map(|run| run.watermark.max(run.min_sequence));
        let rows = s.runs.iter().flat_map(|run| &run.rows).map(|row| row.1);
        let marks = s.tombstones.iter().chain(&s.expected).map(|row| row.1);
        let jobs = s.jobs.iter().map(|job| job.cutoff);
        let buffered = s.buffered.iter().filter_map(|change| match change {
            Change::Delete(_, sequence)
            | Change::Upsert(_, sequence)
            | Change::Insert(_, sequence) => Some(*sequence),
            Change::Swap(_) => None,
        });
        let runs = runs.chain([s.pruned]);
        let used = runs.chain(rows).chain(marks).chain(jobs).chain(buffered);
        used.max().unwrap_or(0) + 1
    }
}

impl Model for Protocol {
    type State = State;
    type Action = Action;

    fn init_states(&self) -> Vec<Self::State> {
        let rows: Vec<Row> = (0..RUNS).map(|key| (key, key + 1)).collect();
        vec![State {
            runs: rows
                .iter()
                .map(|&(key, sequence)| Run {
                    rows: vec![(key, sequence)],
                    watermark: sequence,
                    min_sequence: sequence,
                    id: key,
                })
                .collect(),
            tombstones: rows.clone(),
            pruned: 0,
            older: Vec::new(),
            buffered: Vec::new(),
            jobs: Vec::new(),
            expected: rows,
            writes: 0,
            handouts: 0,
            losses: 0,
            seen: Seen::default(),
        }]
    }

    fn actions(&self, s: &Self::State, actions: &mut Vec<Self::Action>) {
        if s.writes < self.writes {
            // The keys the hand-outs start with; the last one is never written,
            // so that a run without a newer version stays in play.
            for key in 0..RUNS - 1 {
                actions.push(Action::Delete(key));
                actions.push(Action::Upsert(key));
                if !Self::is_live(s, key) {
                    actions.push(Action::Insert(key));
                }
            }
        }
        if s.handouts < HANDOUTS {
            let cutoff = self.cutoff(s);
            let free: Vec<u8> = s
                .runs
                .iter()
                .filter(|run| {
                    run.watermark <= cutoff
                        || !Self::has_buffered_delete(s)
                        || self.has("hands-out-above-cutoff")
                })
                .map(|run| run.id)
                .collect();
            for (i, first) in free.iter().enumerate() {
                for second in &free[i + 1..] {
                    actions.push(Action::HandOut(*first, *second));
                }
            }
        }
        for (i, job) in s.jobs.iter().enumerate() {
            actions.push(if job.output.is_none() {
                Action::Capture(i)
            } else {
                Action::Receive(i)
            });
        }
        if !s.buffered.is_empty() {
            actions.push(Action::Commit);
            if s.losses < 1 {
                actions.push(Action::LoseBuffered);
            }
            if s.buffered.len() > 1 {
                for (i, change) in s.buffered.iter().enumerate() {
                    // A key's changes commit in order, but for a delete that a
                    // later upsert of the key repeats.
                    let overtakes = |later: &Change| match (change, later) {
                        (
                            Change::Delete(key, _) | Change::Upsert(key, _),
                            Change::Insert(other, _),
                        )
                        | (
                            Change::Upsert(key, _),
                            Change::Delete(other, _) | Change::Upsert(other, _),
                        ) => key == other,
                        _ => false,
                    };
                    if matches!(change, Change::Delete(..) | Change::Upsert(..))
                        && !s.buffered[i + 1..].iter().any(overtakes)
                    {
                        actions.push(Action::CommitAllBut(i));
                    }
                }
            }
        }
        for (_, sequence) in &s.tombstones {
            if self.may_prune(s, *sequence) {
                actions.push(Action::Prune(*sequence));
            }
        }
    }

    fn next_state(&self, s: &Self::State, action: Self::Action) -> Option<Self::State> {
        let mut next = s.clone();
        match action {
            Action::Delete(key) => {
                next.writes += 1;
                next.buffered
                    .push(Change::Delete(key, Self::next_sequence(s)));
            }
            Action::Upsert(key) => {
                next.writes += 1;
                next.buffered
                    .push(Change::Upsert(key, Self::next_sequence(s)));
            }
            Action::Insert(key) => {
                next.writes += 1;
                next.buffered
                    .push(Change::Insert(key, Self::next_sequence(s)));
            }
            Action::HandOut(first, second) => {
                let cutoff = self.cutoff(s);
                next.handouts += 1;
                let above_cutoff = s
                    .runs
                    .iter()
                    .any(|run| [first, second].contains(&run.id) && run.watermark > cutoff);
                next.seen.capped_cutoff |= s.tombstones.iter().any(|(_, seq)| *seq > cutoff);
                next.jobs.push(Job {
                    inputs: vec![first, second],
                    cutoff,
                    output: None,
                    lost: false,
                    above_cutoff,
                });
            }
            Action::Capture(i) => self.capture(s, &mut next.jobs[i]),
            Action::Receive(i) => self.receive(s, &mut next, i)?,
            Action::Commit => self.commit(s, &mut next, None),
            Action::CommitAllBut(i) => self.commit(s, &mut next, Some(i)),
            Action::LoseBuffered => {
                next.losses += 1;
                for job in &mut next.jobs {
                    job.lost |= s.buffered.contains(&Change::Swap(job.clone()));
                }
                next.buffered.clear();
            }
            Action::Prune(through) => {
                next.seen.pruned_beside_merged |= s.runs.iter().any(|run| run.rows.len() > 1);
                next.tombstones.retain(|(_, sequence)| *sequence > through);
                next.pruned = next.pruned.max(through);
            }
        }
        self.normalize(&mut next);
        (next != *s).then_some(next)
    }

    fn format_action(&self, action: &Action) -> String {
        match action {
            Action::Delete(key) => format!("the publisher buffers a delete of key {key}"),
            Action::Upsert(key) => format!("the publisher buffers an upsert of key {key}"),
            Action::Insert(key) => format!("the publisher buffers an insert of key {key}"),
            Action::HandOut(first, second) => {
                format!("the publisher hands runs {first} and {second} out")
            }
            Action::Capture(i) => format!("the worker of job {i} captures and merges its inputs"),
            Action::Receive(i) => format!("the publisher receives the swap of job {i}"),
            Action::Commit => "everything buffered commits".into(),
            Action::CommitAllBut(i) => format!("everything buffered but write {i} commits"),
            Action::LoseBuffered => "everything buffered is lost".into(),
            Action::Prune(through) => format!("the deletes through {through} are pruned"),
        }
    }

    fn properties(&self) -> Vec<Property<Self>> {
        let mut properties = vec![
            Property::always(
                "the visible rows equal the serial history's",
                |_, s: &State| visible(&s.runs, &s.tombstones) == s.expected,
            ),
            Property::sometimes("a swap lands", |_, s: &State| {
                s.runs.len() < usize::from(RUNS)
            }),
        ];
        if self.has("reached") {
            properties.extend([
                Property::sometimes("a swap rides on a write's commit", |_, s: &State| {
                    s.seen.rode_on_a_write
                }),
                Property::sometimes(
                    "a swap lands over a delete of a row its output holds",
                    |_, s: &State| s.seen.landed_over_delete,
                ),
                Property::sometimes(
                    "a swap lands after a copy of it was lost",
                    |_, s: &State| s.seen.landed_after_loss,
                ),
                Property::sometimes(
                    "a swap is refused for one buffered before it",
                    |_, s: &State| s.seen.refused_for_buffered,
                ),
                Property::sometimes("a delete in memory lowers a cutoff", |_, s: &State| {
                    s.seen.capped_cutoff
                }),
                Property::sometimes(
                    "a swap lands whose input's watermark is above the cutoff",
                    |_, s: &State| s.seen.landed_above_cutoff,
                ),
                Property::sometimes("deletes are pruned beside a merged run", |_, s: &State| {
                    s.seen.pruned_beside_merged
                }),
            ]);
        }
        properties
    }
}
