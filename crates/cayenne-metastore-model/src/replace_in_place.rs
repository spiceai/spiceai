// Copyright 2024-2026 The Spice.ai OSS Authors
// SPDX-License-Identifier: Apache-2.0

//! A compaction committed in place: `ReplaceFiles` on the table's current
//! snapshot, accepted on any head where its guards hold, instead of a new
//! snapshot published on the exact head it read.
//!
//! One table, one publisher. The head holds the current snapshot id, its live
//! files, the manifests of the snapshots it replaced (kept for readers), the
//! deletion vectors (DVs) on the files and the retired files. Rows are
//! distinct keys. A record is applied to the head when it lands, in any order
//! relative to the others: the publisher applies buffered actions in buffer
//! order against its node state, so any order of landing is a buffer order.
//! Applying a record checks its guards against the head at that moment; a
//! refused record changes nothing.
//!
//! - An append (`AddFiles`) adds a new file holding one new row to the current
//!   snapshot. It has no guard: appends commute with every other record.
//! - An overwrite mints a new snapshot holding one new file, retires every
//!   live file and drops their DVs. The replaced snapshot's manifest is kept.
//! - A carrying switch (`carry-switch`) mints a new snapshot that carries
//!   every live file by reference, as a snapshot switch that rewrites only
//!   some files would. No object-native path does this concurrently with a
//!   compaction today (cold promotion and full rewrites hold the compaction
//!   lock, and overwrites retire every file), so the run shows what the
//!   snapshot guard protects if one ever does.
//! - A position delete (`AddDeleteFiles`) is planned against the head: a
//!   visible row in a live file. Guard: that file is still live. A refused
//!   delete plans again against the head, where the row now sits in a
//!   compaction's output.
//! - A compaction pass captures the head: the snapshot id, two or more live
//!   files as inputs, and the DVs on them, which its output applies. The output
//!   is a new file holding the inputs' visible rows. Its record
//!   (`ReplaceFiles`) is guarded: the snapshot is still current, every input is
//!   live, the DVs on the inputs are exactly the ones it applied, and the
//!   output's name is new (as for `AddFiles`). Like every action that names a
//!   snapshot, it edits the manifest of the snapshot it names, which the input
//!   guard checks against. Accepted, it retires the inputs (when that manifest
//!   is the current one), drops their DVs and adds the output. A refused pass
//!   deletes its output object. The pass's response can be lost: the pass then
//!   holds an unknown outcome, and may resend the identical record or resolve
//!   it by reading the head (landed when the head names the output as live or
//!   retired); resolved as not landed, it deletes its output object.
//!
//! The properties: after every record, the visible rows equal the serial
//! history's (every append's row, minus every accepted delete's row, reset by
//! an overwrite), and a violation is a row lost, duplicated or brought back;
//! the output of every accepted replace is live in the current snapshot or
//! retired, never stranded in a replaced snapshot, where no reader of the
//! current one finds it and the orphan sweep reclaims it under the writer that
//! published it; no pass deletes the object of a file the head names as live
//! or retired; and replaying the committed log from the start, under the rules
//! every reader applies, accepts every entry and reaches the writer's visible
//! rows.
//!
//! Controls: `no-input-guard` accepts a replace whose inputs are no longer
//! live (two passes over the same file both land); `no-applied-deletes-guard`
//! accepts a replace whose inputs gained a DV after it captured them (the
//! deleted row comes back in the output); `delete-no-source-live-guard`
//! accepts a delete on a retired input (the row lives on in the output);
//! `overwrite-no-snapshot-guard` accepts a replace after an overwrite, whose
//! inputs are retired too, so the input guard alone refuses it (rule not
//! required); `carry-switch-no-snapshot-guard` accepts a replace after a
//! switch that carried its inputs (the output lands in the replaced snapshot's
//! manifest: stranded); `no-output-name-guard` accepts a resent record whose
//! first copy landed, which the input guard alone refuses, since the first
//! copy retired its inputs (rule not required: the name guard is the generic
//! `AddFiles` one); `legacy-log` adds a deletion vector an older build
//! committed on a retired file, which every reader must still replay, since
//! the source-live check of a new delete is the writer's alone, and
//! `check-in-replay` makes replay apply that check too (the log no longer
//! replays); `readback-ignores-head` resolves an unknown outcome as not
//! landed without reading the head, and deletes a live output.
//!
//! A scan reader (`reader`) captures the head in one read: the snapshot id, its
//! files, their DVs and the registered full-text runs. Every file is indexed by
//! a run registered in the record that adds the file (an append, an overwrite,
//! or a replace's output). The reader later reads what it captured: each
//! captured file through a captured run. The snapshot id names a logical
//! version, so the reader never reads the files back by it. Controls:
//! `reader-rereads-manifest` reads the files back by the captured snapshot id,
//! and a replace that landed since names other files (the engine fails the
//! query, or would read another file set); `reader-no-output-runs` lands a
//! replace without its output's run (a later scan finds a live file no run
//! covers); `reader-retire-input-runs` retires a replaced file's run once no
//! snapshot names the file, while a scan that captured it can still reach it
//! (its run object is gone). `reader-retire-runs-after-readers` retires such a
//! run only once no scan holds a capture naming it, the rule a run's retirement
//! keeps: full-text runs are never retired while a reader can reach a view that
//! needs them. Run retirement is not in the replayed log.
//!
//! Not modelled: protected snapshots. A table that compacts in place has
//! none, since the pass is picked only when the table has no protected
//! snapshot and checks again under writers; the action's own refusal of an
//! input a protected snapshot names is checked by the actions crate's tests.
//! Also not modelled: keyed tables' key tombstones and per-file sequence ranges,
//! and the in-memory listing the engine publishes after acceptance (the
//! sorted-run claim and maintained aggregates are withdrawn before the record
//! is buffered, which the engine's tests check). An inline deletion vector
//! takes the same source-live check as one in an object, so one delete stands
//! for both.
use stateright::{Model, Property};

/// Compaction passes per compactor.
const PASSES: u8 = 1;
/// Resends of a record with an unknown outcome.
const RESENDS: u8 = 1;
/// Plans of the position delete (a refused delete plans again).
const DELETE_PLANS: u8 = 2;
/// The row an overwrite writes; appends write rows from 2 up.
const OVERWRITE_ROW: u8 = 9;

#[derive(Clone, Debug)]
pub(crate) struct Protocol {
    mode: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
struct File {
    id: u8,
    rows: Vec<u8>,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct Pass {
    snapshot: u8,
    inputs: Vec<u8>,
    applied: Vec<(u8, u8)>,
    output: File,
    /// Appends applied when the pass captured the head.
    appends_at_capture: u8,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
enum Record {
    Replace { compactor: usize, pass: Pass },
    Delete { file: u8, row: u8 },
}

/// An entry of the committed log, in commit order, as a reader replays it.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
enum Logged {
    /// The id is the writer's: a pass reserves its output's id before it
    /// commits, so a reader's next id differs.
    Append(u8),
    Overwrite(u8),
    CarrySwitch,
    Record(Record),
    /// A deletion vector an older build committed on a file a replace had
    /// already retired: no check refused it when it was written.
    Legacy {
        file: u8,
        row: u8,
    },
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct Request {
    record: Record,
    /// `Some(accepted)` once the record has landed.
    outcome: Option<bool>,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
enum Compactor {
    Idle { passes: u8 },
    Waiting(Pass),
    Unknown { pass: Pass, resends: u8 },
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
enum Deleter {
    /// `row`: the row a refused delete still has to delete, planned again
    /// against the head; `None` before the first plan.
    Idle {
        plans: u8,
        row: Option<u8>,
    },
    Waiting {
        file: u8,
        row: u8,
        plans: u8,
    },
    Done,
}

/// A scan: idle, holding what it captured in one read of the head, or done.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
enum Reader {
    Idle,
    Holding {
        snapshot: u8,
        files: Vec<File>,
        /// Registered full-text runs, by the file each indexes.
        runs: Vec<u8>,
        /// Accepted replaces when it captured.
        replaces_at_capture: usize,
    },
    /// Finished, with the runs it had captured, now released.
    Done {
        runs: Vec<u8>,
    },
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
#[expect(
    clippy::struct_excessive_bools,
    reason = "independent finite-state protocol witnesses"
)]
pub(crate) struct State {
    snapshot: u8,
    files: Vec<File>,
    /// Kept manifests of replaced snapshots, as file ids.
    replaced: Vec<(u8, Vec<u8>)>,
    /// Outputs of accepted replaces.
    landed: Vec<u8>,
    /// Objects a pass deleted as its own unpublished output.
    deleted: Vec<u8>,
    dvs: Vec<(u8, u8)>,
    retired: Vec<u8>,
    next_id: u8,
    expected: Vec<u8>,
    broken: bool,
    stranded: bool,
    named_deleted: bool,
    requests: Vec<Request>,
    /// Every committed entry, in order.
    log: Vec<Logged>,
    /// Replaying `log` with the rules every reader applies refused an entry or
    /// reached other visible rows than the writer's.
    replay_diverged: bool,
    legacy: bool,
    compactors: Vec<Compactor>,
    deleter: Deleter,
    /// Registered full-text runs, by the file each indexes.
    runs: Vec<u8>,
    /// Run objects deleted by a run's retirement.
    runs_deleted: Vec<u8>,
    reader: Reader,
    /// A scan read files other than those it captured, or a captured file no
    /// captured run covers.
    reader_broken: bool,
    /// A scan reached a captured run whose object was deleted.
    runs_lost: bool,
    appends: u8,
    overwrites: u8,
    switches: u8,
    // Witnesses.
    replaced_over_append: bool,
    delete_replanned_and_landed: bool,
    replace_refused_by_delete: bool,
    replace_refused_by_overwrite: bool,
    replace_refused_by_switch: bool,
    resend_refused: bool,
    readback_landed: bool,
    read_across_replace: bool,
    run_retired: bool,
    run_retired_after_scan: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Action {
    Append,
    Overwrite,
    CarrySwitch,
    /// A compactor captures the head and sends its pass over the inputs whose
    /// positions in the live set the mask's bits name.
    PlanPass(usize, u8),
    PlanDelete(u8, u8),
    Land(usize),
    Respond(usize),
    LoseResponse(usize),
    Resend(usize),
    ReadBack(usize),
    /// An older build commits a deletion vector on a retired file.
    LegacyDelete(u8),
    /// A scan captures the head.
    ScanCapture,
    /// The scan reads what it captured.
    ScanRead,
    /// Retire the full-text runs of files no snapshot names.
    RetireRuns,
}

impl Protocol {
    pub(crate) fn new(mode: &str) -> Self {
        Self { mode: mode.into() }
    }
    fn has(&self, word: &str) -> bool {
        self.mode.contains(word)
    }
    fn compactors(&self) -> usize {
        if self.has("two-passes") { 2 } else { 1 }
    }
    fn append_limit(&self) -> u8 {
        u8::from(!self.has("no-append"))
    }
    fn overwrite_limit(&self) -> u8 {
        u8::from(self.has("overwrite"))
    }
    fn switch_limit(&self) -> u8 {
        u8::from(self.has("carry-switch"))
    }
    /// File ids of snapshot `id`'s manifest, current or kept.
    fn manifest(s: &State, id: u8) -> Vec<u8> {
        if id == s.snapshot {
            s.files.iter().map(|f| f.id).collect()
        } else {
            s.replaced
                .iter()
                .find(|(snapshot, _)| *snapshot == id)
                .map_or_else(Vec::new, |(_, ids)| ids.clone())
        }
    }
    /// Whether the head names file `id`: in any manifest, or retired.
    fn named(s: &State, id: u8) -> bool {
        Self::live(s, id)
            || s.retired.contains(&id)
            || s.replaced.iter().any(|(_, ids)| ids.contains(&id))
    }
    fn replace_snapshot(next: &mut State) {
        let ids = next.files.iter().map(|f| f.id).collect();
        next.replaced.push((next.snapshot, ids));
        next.snapshot += 1;
    }
    fn append(next: &mut State) {
        let row = 2 + next.appends;
        next.files.push(File {
            id: next.next_id,
            rows: vec![row],
        });
        next.files.sort();
        next.runs.push(next.next_id);
        next.next_id += 1;
        next.appends += 1;
        next.expected.push(row);
        next.expected.sort_unstable();
    }
    fn overwrite(next: &mut State) {
        let ids: Vec<u8> = next.files.iter().map(|f| f.id).collect();
        next.retired.extend(ids);
        next.retired.sort_unstable();
        Self::replace_snapshot(next);
        next.files = vec![File {
            id: next.next_id,
            rows: vec![OVERWRITE_ROW],
        }];
        next.runs.push(next.next_id);
        next.dvs.clear();
        next.next_id += 1;
        next.overwrites += 1;
        next.expected = vec![OVERWRITE_ROW];
    }
    /// The visible rows a reader reaches by replaying `log` from the start
    /// under the rules every reader applies; `None` when it refuses an entry.
    fn replay(&self, log: &[Logged]) -> Option<Vec<u8>> {
        let mut state = self.init_states().into_iter().next()?;
        for entry in log {
            match entry {
                Logged::Append(id) => {
                    state.next_id = *id;
                    Self::append(&mut state);
                }
                Logged::Overwrite(id) => {
                    state.next_id = *id;
                    Self::overwrite(&mut state);
                }
                Logged::CarrySwitch => {
                    Self::replace_snapshot(&mut state);
                    state.switches += 1;
                }
                Logged::Record(record) => {
                    if !self.apply_as(&mut state, record, true) {
                        return None;
                    }
                }
                Logged::Legacy { file, row } => {
                    let record = Record::Delete {
                        file: *file,
                        row: *row,
                    };
                    if !self.apply_as(&mut state, &record, true) {
                        return None;
                    }
                }
            }
        }
        Some(Self::visible(&state.files, &state.dvs))
    }
    fn visible(files: &[File], dvs: &[(u8, u8)]) -> Vec<u8> {
        let mut rows: Vec<u8> = files
            .iter()
            .flat_map(|f| {
                f.rows
                    .iter()
                    .filter(|row| !dvs.contains(&(f.id, **row)))
                    .copied()
            })
            .collect();
        rows.sort_unstable();
        rows
    }
    /// Whether the run indexing file `run` may be retired: no snapshot names the
    /// file, and (unless `retire-input-runs`) no scan holds a capture naming the
    /// run.
    fn retirable(&self, s: &State, run: u8) -> bool {
        let named = Self::live(s, run) || s.replaced.iter().any(|(_, ids)| ids.contains(&run));
        let held = matches!(&s.reader, Reader::Holding { runs, .. } if runs.contains(&run));
        !named && (self.has("retire-input-runs") || !held)
    }
    fn live(s: &State, id: u8) -> bool {
        s.files.iter().any(|f| f.id == id)
    }
    fn dvs_on(dvs: &[(u8, u8)], inputs: &[u8]) -> Vec<(u8, u8)> {
        let mut on: Vec<(u8, u8)> = dvs
            .iter()
            .filter(|(f, _)| inputs.contains(f))
            .copied()
            .collect();
        on.sort_unstable();
        on
    }
    fn check(next: &mut State) {
        if Self::visible(&next.files, &next.dvs) != next.expected {
            next.broken = true;
        }
        // An accepted replace's output is live in the current snapshot or retired.
        if next
            .landed
            .iter()
            .any(|id| !Self::live(next, *id) && !next.retired.contains(id))
        {
            next.stranded = true;
        }
        // No pass deletes the object of a file the head names as live or retired.
        if next
            .deleted
            .iter()
            .any(|id| Self::live(next, *id) || next.retired.contains(id))
        {
            next.named_deleted = true;
        }
    }
    /// Applies `record` to the head when its guards hold; returns whether it
    /// was accepted.
    fn apply(&self, next: &mut State, record: &Record) -> bool {
        self.apply_as(next, record, false)
    }
    /// [`Self::apply`] by a writer, or with `replaying` by a reader replaying
    /// the log: the source-live check of a new delete is the writer's alone,
    /// so a reader accepts a delete on a file a replace retired, which an
    /// older build may have committed.
    fn apply_as(&self, next: &mut State, record: &Record, replaying: bool) -> bool {
        match record {
            Record::Replace { pass, .. } => {
                let snapshot_ok = self.has("no-snapshot-guard") || next.snapshot == pass.snapshot;
                let manifest = Self::manifest(next, pass.snapshot);
                let inputs_ok = self.has("no-input-guard")
                    || pass
                        .inputs
                        .iter()
                        .all(|i| manifest.contains(i) && !next.retired.contains(i));
                let deletes_ok = self.has("no-applied-deletes-guard")
                    || Self::dvs_on(&next.dvs, &pass.inputs) == pass.applied;
                let name_ok =
                    self.has("no-output-name-guard") || !Self::named(next, pass.output.id);
                if !(snapshot_ok && inputs_ok && deletes_ok && name_ok) {
                    if snapshot_ok && inputs_ok && !deletes_ok {
                        next.replace_refused_by_delete = true;
                    }
                    if !snapshot_ok {
                        if next.overwrites > 0 {
                            next.replace_refused_by_overwrite = true;
                        }
                        if next.switches > 0 {
                            next.replace_refused_by_switch = true;
                        }
                    }
                    return false;
                }
                if pass.snapshot == next.snapshot {
                    next.files.retain(|f| !pass.inputs.contains(&f.id));
                    next.dvs.retain(|(f, _)| !pass.inputs.contains(f));
                    for &input in &pass.inputs {
                        if !next.retired.contains(&input) {
                            next.retired.push(input);
                        }
                    }
                    next.retired.sort_unstable();
                    next.files.push(pass.output.clone());
                    next.files.sort();
                } else if let Some((_, ids)) = next
                    .replaced
                    .iter_mut()
                    .find(|(snapshot, _)| *snapshot == pass.snapshot)
                {
                    // The edit lands in the replaced snapshot's manifest; nothing
                    // live changes, so nothing retires.
                    ids.retain(|id| !pass.inputs.contains(id));
                    ids.push(pass.output.id);
                    ids.sort_unstable();
                }
                if !next.landed.contains(&pass.output.id) {
                    next.landed.push(pass.output.id);
                    next.landed.sort_unstable();
                    // The output's run is an action of the same record.
                    if !self.has("no-output-runs") {
                        next.runs.push(pass.output.id);
                        next.runs.sort_unstable();
                    }
                }
                if next.appends > pass.appends_at_capture {
                    next.replaced_over_append = true;
                }
                true
            }
            Record::Delete { file, row } => {
                let checked = if replaying {
                    self.has("check-in-replay")
                } else {
                    !self.has("delete-no-source-live-guard")
                };
                if checked && !Self::live(next, *file) {
                    return false;
                }
                next.dvs.push((*file, *row));
                next.dvs.sort_unstable();
                next.expected.retain(|r| r != row);
                true
            }
        }
    }
    fn record_label(record: &Record) -> String {
        match record {
            Record::Replace { compactor, pass } => format!(
                "pass {compactor}: ReplaceFiles {:?} -> file {} {:?} (snapshot {}, applied DVs {:?})",
                pass.inputs, pass.output.id, pass.output.rows, pass.snapshot, pass.applied
            ),
            Record::Delete { file, row } => format!("delete row {row} in file {file}"),
        }
    }
    fn render(state: &State) -> Result<String, std::fmt::Error> {
        use std::fmt::Write as _;
        let mut out = String::new();
        writeln!(out, "HEAD snapshot {}", state.snapshot)?;
        for file in &state.files {
            writeln!(out, "  file {}: rows {:?}", file.id, file.rows)?;
        }
        writeln!(out, "  DVs {:?}  retired {:?}", state.dvs, state.retired)?;
        for (snapshot, ids) in &state.replaced {
            writeln!(out, "  replaced snapshot {snapshot}: files {ids:?}")?;
        }
        writeln!(
            out,
            "  landed outputs {:?}  deleted objects {:?}",
            state.landed, state.deleted
        )?;
        writeln!(
            out,
            "VISIBLE {:?}  expected {:?}  {}",
            Self::visible(&state.files, &state.dvs),
            state.expected,
            if state.broken || state.stranded || state.named_deleted {
                "BROKEN"
            } else {
                "ok"
            }
        )?;
        writeln!(out, "IN FLIGHT")?;
        for (i, r) in state.requests.iter().enumerate() {
            writeln!(
                out,
                "  {i}. {} {:?}",
                Self::record_label(&r.record),
                r.outcome
            )?;
        }
        writeln!(out, "COMPACTORS {:?}", state.compactors)?;
        writeln!(out, "DELETER {:?}", state.deleter)?;
        writeln!(
            out,
            "RUNS {:?}  deleted run objects {:?}",
            state.runs, state.runs_deleted
        )?;
        writeln!(out, "READER {:?}", state.reader)?;
        Ok(out)
    }
}

impl Model for Protocol {
    type State = State;
    type Action = Action;

    fn init_states(&self) -> Vec<State> {
        let files = vec![
            File {
                id: 0,
                rows: vec![0],
            },
            File {
                id: 1,
                rows: vec![1],
            },
        ];
        let expected = Self::visible(&files, &[]);
        vec![State {
            snapshot: 0,
            files,
            replaced: Vec::new(),
            landed: Vec::new(),
            deleted: Vec::new(),
            dvs: Vec::new(),
            retired: Vec::new(),
            next_id: 2,
            expected,
            broken: false,
            stranded: false,
            named_deleted: false,
            requests: Vec::new(),
            log: Vec::new(),
            replay_diverged: false,
            legacy: false,
            compactors: vec![Compactor::Idle { passes: PASSES }; self.compactors()],
            deleter: if self.has("no-delete") {
                Deleter::Done
            } else {
                Deleter::Idle {
                    plans: DELETE_PLANS,
                    row: None,
                }
            },
            runs: vec![0, 1],
            runs_deleted: Vec::new(),
            reader: if self.has("reader") {
                Reader::Idle
            } else {
                Reader::Done { runs: Vec::new() }
            },
            reader_broken: false,
            runs_lost: false,
            appends: 0,
            overwrites: 0,
            switches: 0,
            replaced_over_append: false,
            delete_replanned_and_landed: false,
            replace_refused_by_delete: false,
            replace_refused_by_overwrite: false,
            replace_refused_by_switch: false,
            resend_refused: false,
            readback_landed: false,
            read_across_replace: false,
            run_retired: false,
            run_retired_after_scan: false,
        }]
    }

    fn actions(&self, s: &State, actions: &mut Vec<Action>) {
        if s.broken
            || s.stranded
            || s.named_deleted
            || s.replay_diverged
            || s.reader_broken
            || s.runs_lost
        {
            return;
        }
        match s.reader {
            Reader::Idle => actions.push(Action::ScanCapture),
            Reader::Holding { .. } => actions.push(Action::ScanRead),
            Reader::Done { .. } => {}
        }
        if self.has("retire") && s.runs.iter().any(|run| Self::retirable(self, s, *run)) {
            actions.push(Action::RetireRuns);
        }
        if s.appends < self.append_limit() {
            actions.push(Action::Append);
        }
        if s.overwrites < self.overwrite_limit() {
            actions.push(Action::Overwrite);
        }
        if self.has("legacy-log") && !s.legacy {
            for &file in &s.retired {
                actions.push(Action::LegacyDelete(file));
            }
        }
        if s.switches < self.switch_limit() {
            actions.push(Action::CarrySwitch);
        }
        for (c, compactor) in s.compactors.iter().enumerate() {
            match compactor {
                Compactor::Idle { passes } if *passes > 0 => {
                    let n = s.files.len();
                    for mask in 0..(1u8 << n) {
                        if mask.count_ones() >= 2 {
                            actions.push(Action::PlanPass(c, mask));
                        }
                    }
                }
                Compactor::Unknown { resends, .. } => {
                    if *resends > 0 {
                        actions.push(Action::Resend(c));
                    }
                    actions.push(Action::ReadBack(c));
                }
                Compactor::Waiting(_) | Compactor::Idle { .. } => {}
            }
        }
        if let Deleter::Idle { plans, row: target } = s.deleter
            && plans > 0
        {
            for f in &s.files {
                for &row in &f.rows {
                    if !s.dvs.contains(&(f.id, row)) && target.is_none_or(|t| t == row) {
                        actions.push(Action::PlanDelete(f.id, row));
                    }
                }
            }
        }
        for (i, r) in s.requests.iter().enumerate() {
            if r.outcome.is_none() {
                actions.push(Action::Land(i));
            }
            if matches!(r.record, Record::Replace { .. }) {
                actions.push(Action::LoseResponse(i));
            }
            if r.outcome.is_some() {
                actions.push(Action::Respond(i));
            }
        }
        crate::prune_for_simulation(self, s, actions);
    }

    #[expect(
        clippy::too_many_lines,
        reason = "one arm per protocol step keeps the model readable"
    )]
    fn next_state(&self, s: &State, action: Action) -> Option<State> {
        let mut next = s.clone();
        match action {
            Action::Append => {
                Self::append(&mut next);
                next.log.push(Logged::Append(s.next_id));
                Self::check(&mut next);
            }
            Action::Overwrite => {
                Self::overwrite(&mut next);
                next.log.push(Logged::Overwrite(s.next_id));
                Self::check(&mut next);
            }
            Action::CarrySwitch => {
                Self::replace_snapshot(&mut next);
                next.switches += 1;
                next.log.push(Logged::CarrySwitch);
                Self::check(&mut next);
            }
            Action::LegacyDelete(file) => {
                if s.legacy || !s.retired.contains(&file) {
                    return None;
                }
                // The older build checked nothing, so the vector lands as written.
                next.dvs.push((file, 0));
                next.dvs.sort_unstable();
                next.log.push(Logged::Legacy { file, row: 0 });
                next.legacy = true;
                Self::check(&mut next);
            }
            Action::ScanCapture => {
                if s.reader != Reader::Idle {
                    return None;
                }
                next.reader = Reader::Holding {
                    snapshot: s.snapshot,
                    files: s
                        .files
                        .iter()
                        .map(|f| File {
                            id: f.id,
                            rows: f
                                .rows
                                .iter()
                                .filter(|row| !s.dvs.contains(&(f.id, **row)))
                                .copied()
                                .collect(),
                        })
                        .collect(),
                    runs: s.runs.clone(),
                    replaces_at_capture: s.landed.len(),
                };
            }
            Action::ScanRead => {
                let Reader::Holding {
                    snapshot,
                    files,
                    runs,
                    replaces_at_capture,
                } = &s.reader
                else {
                    return None;
                };
                // The files it reads: the captured ones, or with
                // `reader-rereads-manifest` the ones the head now names under
                // the captured snapshot id, each needing its captured row.
                let read: Vec<u8> = if self.has("rereads-manifest") {
                    Self::manifest(s, *snapshot)
                } else {
                    files.iter().map(|f| f.id).collect()
                };
                if files.iter().any(|f| !read.contains(&f.id))
                    || files.iter().any(|f| !runs.contains(&f.id))
                {
                    next.reader_broken = true;
                }
                // The engine opens every run it captured, not only those of
                // its files.
                if runs.iter().any(|run| s.runs_deleted.contains(run)) {
                    next.runs_lost = true;
                }
                if s.landed.len() > *replaces_at_capture {
                    next.read_across_replace = true;
                }
                next.reader = Reader::Done { runs: runs.clone() };
            }
            Action::RetireRuns => {
                let retired: Vec<u8> = s
                    .runs
                    .iter()
                    .copied()
                    .filter(|run| self.retirable(s, *run))
                    .collect();
                if retired.is_empty() {
                    return None;
                }
                if let Reader::Done { runs: read } = &s.reader
                    && retired.iter().any(|run| read.contains(run))
                {
                    next.run_retired_after_scan = true;
                }
                next.runs.retain(|run| !retired.contains(run));
                next.runs_deleted.extend(retired);
                next.runs_deleted.sort_unstable();
                next.run_retired = true;
            }
            Action::PlanPass(c, mask) => {
                let Compactor::Idle { passes } = s.compactors[c] else {
                    return None;
                };
                let inputs: Vec<u8> = s
                    .files
                    .iter()
                    .enumerate()
                    .filter(|(i, _)| mask & (1 << i) != 0)
                    .map(|(_, f)| f.id)
                    .collect();
                if inputs.len() < 2 {
                    return None;
                }
                let input_files: Vec<File> = s
                    .files
                    .iter()
                    .filter(|f| inputs.contains(&f.id))
                    .cloned()
                    .collect();
                let pass = Pass {
                    snapshot: s.snapshot,
                    applied: Self::dvs_on(&s.dvs, &inputs),
                    output: File {
                        id: s.next_id,
                        rows: Self::visible(&input_files, &s.dvs),
                    },
                    inputs,
                    appends_at_capture: s.appends,
                };
                next.next_id += 1;
                next.requests.push(Request {
                    record: Record::Replace {
                        compactor: c,
                        pass: pass.clone(),
                    },
                    outcome: None,
                });
                if passes == 0 {
                    return None;
                }
                next.compactors[c] = Compactor::Waiting(pass);
            }
            Action::PlanDelete(file, row) => {
                let Deleter::Idle { plans, row: target } = s.deleter else {
                    return None;
                };
                // A refused delete plans the same row again.
                if target.is_some_and(|t| t != row) {
                    return None;
                }
                next.requests.push(Request {
                    record: Record::Delete { file, row },
                    outcome: None,
                });
                next.deleter = Deleter::Waiting {
                    file,
                    row,
                    plans: plans - 1,
                };
            }
            Action::Land(i) => {
                let record = s.requests.get(i)?.record.clone();
                let accepted = self.apply(&mut next, &record);
                next.requests[i].outcome = Some(accepted);
                if accepted {
                    next.log.push(Logged::Record(record.clone()));
                }
                // Only this pass's own copies name its output, so a refused copy
                // whose output the head already names lost to its first copy.
                if !accepted
                    && let Record::Replace { pass, .. } = &record
                    && (Self::live(s, pass.output.id) || s.retired.contains(&pass.output.id))
                {
                    next.resend_refused = true;
                }
                Self::check(&mut next);
            }
            Action::Respond(i) => {
                let r = s.requests.get(i)?.clone();
                let accepted = r.outcome?;
                next.requests.remove(i);
                match r.record {
                    Record::Replace { compactor, pass } => {
                        let unknown = matches!(&s.compactors[compactor],
                            Compactor::Unknown { pass: p, .. } if *p == pass);
                        if matches!(&s.compactors[compactor], Compactor::Waiting(p) if *p == pass)
                            || unknown
                        {
                            // A refusal of the pass's only copy shows the record did not
                            // land, so the output was never published and the pass
                            // deletes it. Once an answer was lost, an earlier copy may
                            // have landed, and a refusal of a later one shows nothing:
                            // the outcome stays unknown until it is read back.
                            if !accepted && unknown && !self.has("refused-resend-deletes") {
                                return (next != *s).then_some(next);
                            }
                            next.compactors[compactor] = Compactor::Idle { passes: 0 };
                            if !accepted && !next.deleted.contains(&pass.output.id) {
                                next.deleted.push(pass.output.id);
                                next.deleted.sort_unstable();
                            }
                            Self::check(&mut next);
                        }
                    }
                    Record::Delete { file, row } => {
                        if let Deleter::Waiting {
                            file: f,
                            row: w,
                            plans,
                        } = s.deleter
                            && f == file
                            && w == row
                        {
                            next.deleter = if accepted {
                                if plans < DELETE_PLANS - 1 {
                                    next.delete_replanned_and_landed = true;
                                }
                                Deleter::Done
                            } else {
                                Deleter::Idle {
                                    plans,
                                    row: Some(row),
                                }
                            };
                        }
                    }
                }
            }
            Action::LoseResponse(i) => {
                let r = s.requests.get(i)?.clone();
                let Record::Replace { compactor, pass } = r.record else {
                    return None;
                };
                let Compactor::Waiting(p) = &s.compactors[compactor] else {
                    return None;
                };
                if *p != pass {
                    return None;
                }
                next.compactors[compactor] = Compactor::Unknown {
                    pass,
                    resends: RESENDS,
                };
                // A landed request whose response is lost leaves nothing in flight.
                if r.outcome.is_some() {
                    next.requests.remove(i);
                }
            }
            Action::Resend(c) => {
                let Compactor::Unknown { pass, resends } = s.compactors[c].clone() else {
                    return None;
                };
                next.requests.push(Request {
                    record: Record::Replace {
                        compactor: c,
                        pass: pass.clone(),
                    },
                    outcome: None,
                });
                next.compactors[c] = Compactor::Unknown {
                    pass,
                    resends: resends - 1,
                };
            }
            Action::ReadBack(c) => {
                let Compactor::Unknown { pass, .. } = &s.compactors[c] else {
                    return None;
                };
                // A read succeeds only once the log has recovered from the
                // unconfirmed commit, and the recovery takes the log over at a new
                // generation, so no copy of the request still in flight can land
                // after the read. Without that fence a copy lands over the deleted
                // output.
                if !self.has("readback-unfenced") {
                    next.requests.retain(|r| {
                        r.outcome.is_some()
                            || !matches!(&r.record, Record::Replace { compactor, .. } if *compactor == c)
                    });
                }
                // Landed when the head names the output as live or retired. Not
                // landed, the pass deletes its output object. Either way the pass
                // is over; the next one captures the head anew.
                let landed = !self.has("readback-ignores-head")
                    && (Self::live(s, pass.output.id) || s.retired.contains(&pass.output.id));
                if landed {
                    next.readback_landed = true;
                } else if !next.deleted.contains(&pass.output.id) {
                    next.deleted.push(pass.output.id);
                    next.deleted.sort_unstable();
                }
                next.compactors[c] = Compactor::Idle { passes: 0 };
                Self::check(&mut next);
            }
        }
        next.requests.retain(|r| {
            r.outcome.is_none()
                || match &r.record {
                    Record::Replace { compactor, pass } => matches!(
                        &next.compactors[*compactor],
                        Compactor::Waiting(p) | Compactor::Unknown { pass: p, .. } if p == pass
                    ),
                    Record::Delete { .. } => true,
                }
        });
        if next.log != s.log
            && self.replay(&next.log) != Some(Self::visible(&next.files, &next.dvs))
        {
            next.replay_diverged = true;
        }
        (next != *s).then_some(next)
    }

    fn format_action(&self, action: &Action) -> String {
        match action {
            Action::Append => "append a file with one new row".into(),
            Action::Overwrite => "overwrite: a new snapshot with one new file".into(),
            Action::CarrySwitch => "a new snapshot that carries every live file".into(),
            Action::PlanPass(c, mask) => {
                format!("pass {c} captures the head and sends ReplaceFiles (inputs mask {mask:b})")
            }
            Action::PlanDelete(file, row) => {
                format!("plan and send a delete of row {row} in file {file}")
            }
            Action::Land(i) => format!("request {i} lands"),
            Action::Respond(i) => format!("request {i}'s response arrives"),
            Action::LoseResponse(i) => format!("request {i}'s response is lost"),
            Action::Resend(c) => format!("pass {c} resends its record"),
            Action::ReadBack(c) => format!("pass {c} resolves its unknown outcome from the head"),
            Action::LegacyDelete(file) => {
                format!("an older build commits a deletion vector on retired file {file}")
            }
            Action::ScanCapture => "a scan captures the head".into(),
            Action::ScanRead => "the scan reads what it captured".into(),
            Action::RetireRuns => "retire the runs of files no snapshot names".into(),
        }
    }

    fn format_step(&self, last_state: &State, action: Action) -> Option<String> {
        self.next_state(last_state, action)
            .and_then(|next| Self::render(&next).ok())
    }

    fn properties(&self) -> Vec<Property<Self>> {
        vec![
            Property::always("visible rows match the serial history", |_, s: &State| {
                !s.broken
            }),
            Property::always(
                "an accepted replace's output is live or retired",
                |_, s: &State| !s.stranded,
            ),
            Property::always("no pass deletes a file the head names", |_, s: &State| {
                !s.named_deleted
            }),
            Property::always(
                "every committed log replays to the writer's state",
                |_, s: &State| !s.replay_diverged,
            ),
            Property::sometimes(
                "a log with an older build's delete on a retired file replays",
                |_, s: &State| s.legacy,
            ),
            Property::sometimes(
                "replace lands over an append committed after its capture",
                |_, s: &State| s.replaced_over_append,
            ),
            Property::sometimes("a refused delete plans again and lands", |_, s: &State| {
                s.delete_replanned_and_landed
            }),
            Property::sometimes("replace refused by a delete on an input", |_, s: &State| {
                s.replace_refused_by_delete
            }),
            Property::sometimes("replace refused after an overwrite", |_, s: &State| {
                s.replace_refused_by_overwrite
            }),
            Property::sometimes(
                "a resent replace is refused after its first copy landed",
                |_, s: &State| s.resend_refused,
            ),
            Property::sometimes("replace refused after a carrying switch", |_, s: &State| {
                s.replace_refused_by_switch
            }),
            Property::sometimes("an unknown outcome reads back as landed", |_, s: &State| {
                s.readback_landed
            }),
            Property::always("a scan reads the files it captured", |_, s: &State| {
                !s.reader_broken
            }),
            Property::always("a scan's captured runs stay readable", |_, s: &State| {
                !s.runs_lost
            }),
            Property::sometimes("a scan reads across an accepted replace", |_, s: &State| {
                s.read_across_replace
            }),
            Property::sometimes("a run is retired", |_, s: &State| s.run_retired),
            Property::sometimes(
                "a run a scan captured is retired after the scan",
                |_, s: &State| s.run_retired_after_scan,
            ),
        ]
    }
}
