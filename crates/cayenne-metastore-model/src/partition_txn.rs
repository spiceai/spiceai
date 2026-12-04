// Copyright 2024-2026 The Spice.ai OSS Authors
// SPDX-License-Identifier: Apache-2.0

//! Who resolves a prepared cross-partition transaction after a participant's
//! partition is taken over. Partitions P (0) and Q (1) each have a log whose
//! head carries the partition's lease generation. The coordinator (instance
//! 0) holds both and runs one transaction across them: an intent naming each
//! log's generation, a `Prepare` on each log through its own writer, a
//! create-if-absent decision, and a `Resolve` on each log through its writer
//! (refused once that log was taken over, as the coordinator's writer is then
//! fenced). Instance 1 takes P over at any point by a head commit on P's log;
//! in the coordinator-crash modes the coordinator may crash once, after which
//! instance 2 may take Q over, or the coordinator restarts and opens its
//! catalog.
//!
//! The current code (`current` modes): the coordinator decides with no check of
//! the participants' leases; a new holder's takeover resolves only a
//! transaction that is already decided and leaves an undecided one prepared;
//! a catalog open aborts an undecided transaction only when every participant
//! is past the intent's lease, and resolves only the logs it writes. The
//! candidate fixes: (i) `holder-resolves`, a live holder of a participant log
//! resolves a transaction it did not coordinate from its decision at any later
//! point, and creates an abort once the intent's deadline has passed with no
//! decision; (ii) `decision-checks-leases`, the coordinator reads each
//! participant's head before deciding and decides commit only while every one
//! is still at the intent's lease; (ii-b) `resolve-checks-leases`, the decision
//! records the leases and a committing `Resolve` is refused on a log whose head
//! lease differs from the recorded one.
//!
//! `holder-aborts-at-takeover` is the shipped fix (d91652224b): the new
//! holder's takeover (`take_over_at`, then `resolve_decided_transactions` with
//! `taken_over`) records an abort create-if-absent for every transaction its
//! log holds prepared with no decision, at once and not at the intent's
//! deadline, and then applies the transaction's one outcome read back while
//! the intent exists (`try_decide`). The decision read, the create and the
//! `Resolve` are one step here: the new holder alone writes its log, so only
//! the decision's create can race, and create-if-absent returns whichever
//! decision stands. A catalog open (the coordinator's restart) is unchanged.
//!
//! `-late-takeover` starts the coordinator writing both logs at generation 2,
//! taken over after its catalog opened them at generation 1, as an executor
//! takes over the partitions it is assigned after opening its catalog.
//! `-other-open` adds instance Z, which opens its catalog while the
//! transaction runs: the open's recovery (`ObjectNativeCatalog::recover`)
//! aborts a transaction with no decision once every participant's head is past
//! the lease the intent names, and resolves only logs it writes (none here).
//! The intent names the generation the coordinator writes each log at; the
//! code before the fix named the generation it opened each log at
//! (`-intent-at-open`), so Z's open aborted a transaction whose coordinator
//! still wrote every participant.
//!
//! The reader reads each partition log's head separately and resolves and
//! closes over the transaction as `partition-logs` does; `holder-reads` adds a
//! scan of what each holder serves from its own state, which the code does for
//! a partition its instance writes (`follow_resolving` returns the writer's
//! state unresolved).
use stateright::{Model, Property};

const P: usize = 0;
const Q: usize = 1;
/// The coordinator, holding both partitions at first.
const C: usize = 0;
/// P's new holder.
const X: usize = 1;
/// Q's new holder once the coordinator crashed.
const Y: usize = 2;

#[derive(Clone, Debug)]
pub(crate) struct Protocol {
    mode: String,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
enum Rec {
    /// A head commit raising the log's lease generation.
    Takeover { generation: usize },
    /// The transaction's actions on this partition, under the generation the
    /// coordinator writes the log at.
    Prepare { generation: usize },
    /// The decision, copied into the log.
    Resolve { commit: bool },
}
fn rec_label(r: Rec) -> String {
    match r {
        Rec::Takeover { generation } => format!("takeover -> g{generation}"),
        Rec::Prepare { generation } => format!("Prepare txn g{generation}"),
        Rec::Resolve { commit } => format!("Resolve {}", if commit { "commit" } else { "abort" }),
    }
}
/// The generation in a log's head.
fn generation(log: &[Rec]) -> usize {
    log.iter()
        .filter_map(|r| match r {
            Rec::Takeover { generation } => Some(*generation),
            _ => None,
        })
        .max()
        .unwrap_or(1)
}
fn has_prepare(log: &[Rec]) -> bool {
    log.iter().any(|r| matches!(r, Rec::Prepare { .. }))
}
fn resolution(log: &[Rec]) -> Option<bool> {
    log.iter().find_map(|r| match r {
        Rec::Resolve { commit } => Some(*commit),
        _ => None,
    })
}
/// The log holds the transaction prepared: its table refuses every other
/// action until a `Resolve`.
fn unresolved(log: &[Rec]) -> bool {
    has_prepare(log) && resolution(log).is_none()
}
/// What the log's own state shows: the row only after a committing `Resolve`.
fn shown(log: &[Rec]) -> bool {
    resolution(log) == Some(true)
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
struct Coordinator {
    crashed: bool,
    /// Restarted and opened its catalog; it coordinates nothing after this.
    restarted: bool,
    /// The catalog open's transaction recovery ran.
    recovered: bool,
    /// The generation its writer writes each log at.
    gens: [usize; 2],
    /// The generation its catalog opened each log at: below `gens` for a log
    /// taken over after the open (`-late-takeover`).
    open_gens: [usize; 2],
    /// Each `Prepare`'s result.
    prepared: [Option<bool>; 2],
    /// `decision-checks-leases`: each participant's head lease, read before
    /// deciding.
    leases_read: [Option<usize>; 2],
    /// The outcome it read back after creating the decision.
    decided: Option<bool>,
    /// Each `Resolve` it sent: landed, or refused.
    resolved: [Option<bool>; 2],
}
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
struct Holder {
    took: bool,
    /// The takeover's resolution of decided transactions has yet to run.
    takeover_pending: bool,
}
/// The `transactions/<id>/intent` and `transactions/<id>/decision` objects.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
struct Txn {
    intent: Option<[usize; 2]>,
    intent_written: bool,
    intent_removed: bool,
    decision: Option<bool>,
    /// `resolve-checks-leases`: the leases the decision records.
    decision_leases: Option<[usize; 2]>,
    /// The transaction's one outcome: the first decision ever created.
    outcome: Option<bool>,
    decisions_created: usize,
    deadline: bool,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
enum Seen {
    Absent,
    Abort,
    Commit,
}
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
struct Reader {
    heads: [Option<usize>; 2],
    decision: Option<Seen>,
    intent: Option<bool>,
    served: Option<[bool; 2]>,
}
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
#[expect(
    clippy::struct_excessive_bools,
    reason = "Independent protocol facts, witnesses and violations"
)]
pub(crate) struct State {
    logs: [Vec<Rec>; 2],
    /// The instance that holds each partition's lease.
    holder: [usize; 2],
    c: Coordinator,
    x: Holder,
    y: Holder,
    txn: Txn,
    reader: Reader,
    holder_scan: Option<[bool; 2]>,
    torn_read: bool,
    bad_read: bool,
    holder_torn: bool,
    records_removed_early: bool,
    resolved_by_holder: bool,
    aborted_by_holder: bool,
    resolved_at_takeover: bool,
    aborted_at_takeover: bool,
    read_resolved_prepare: bool,
    closed: bool,
    /// Z opened its catalog (`-other-open`).
    z_opened: bool,
    /// Z opened its catalog with the transaction's intent written and no
    /// decision.
    z_opened_undecided: bool,
    /// Z's open aborted the transaction while its coordinator was live, wrote
    /// both participants, and had not decided.
    open_aborted_live: bool,
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Action {
    Intent,
    Prepare(usize),
    ReadLease(usize),
    Decide,
    CoordinatorResolve(usize),
    RemoveIntent,
    RemoveDecision,
    CoordinatorCrash,
    CoordinatorRestart,
    RecoverAtOpen,
    /// Z opens its catalog and recovers the transactions under `transactions/`.
    OtherOpen,
    Takeover(usize),
    ResolveAtTakeover(usize),
    HolderResolve(usize),
    HolderAbort(usize),
    Deadline,
    ReadHead(usize),
    ReadDecision,
    ReadIntent,
    Close(usize),
    Serve,
    HolderScan,
}
impl Protocol {
    pub(crate) fn new(mode: &str) -> Self {
        Self { mode: mode.into() }
    }
    fn has(&self, mode: &str) -> bool {
        self.mode.contains(mode)
    }
    fn holder_resolves(&self) -> bool {
        self.has("holder-resolves")
    }
    fn decision_checks_leases(&self) -> bool {
        self.has("decision-checks-leases")
    }
    fn resolve_checks_leases(&self) -> bool {
        self.has("resolve-checks-leases")
    }
    fn coordinator_crash(&self) -> bool {
        self.has("coordinator-crash")
    }
    fn aborts_at_takeover(&self) -> bool {
        self.has("holder-aborts-at-takeover")
    }
    fn holder_reads(&self) -> bool {
        self.has("holder-reads")
    }
    fn late_takeover(&self) -> bool {
        self.has("-late-takeover")
    }
    fn other_open(&self) -> bool {
        self.has("-other-open")
    }
    /// Whether a `Resolve` with `commit` is accepted on `p`'s log now.
    fn admits_resolve(&self, s: &State, p: usize, commit: bool) -> bool {
        unresolved(&s.logs[p])
            && !(self.resolve_checks_leases()
                && commit
                && s.txn
                    .decision_leases
                    .is_some_and(|l| l[p] != generation(&s.logs[p])))
    }
    /// Whether instance `i` is live and writes `p`'s log as a holder that is
    /// not the transaction's coordinator in flight.
    fn non_coordinator_holder(s: &State, p: usize) -> bool {
        match s.holder[p] {
            C => s.c.restarted,
            X => s.x.took && !s.x.takeover_pending,
            _ => s.y.took && !s.y.takeover_pending,
        }
    }
    /// The coordinator prepares nothing more, and no log holds the transaction
    /// prepared: decided and resolved everywhere it prepared, or never
    /// prepared anywhere (a coordinator that crashed before its first
    /// `Prepare` blocks no partition, though its intent stays).
    fn finished(s: &State) -> bool {
        s.txn.intent_written
            && (s.c.crashed || s.c.decided.is_some())
            && s.logs.iter().all(|log| !unresolved(log))
            && (s.txn.outcome.is_some() || s.logs.iter().all(|log| !has_prepare(log)))
    }
    fn view(s: &State, p: usize) -> Option<bool> {
        let prefix = &s.logs[p][..s.reader.heads[p]?];
        let include = unresolved(prefix)
            && s.reader.decision == Some(Seen::Commit)
            && s.reader.intent == Some(true);
        Some(shown(prefix) || include)
    }
    fn needs_resolution(s: &State) -> bool {
        (0..2).any(|p| s.reader.heads[p].is_some_and(|h| unresolved(&s.logs[p][..h])))
    }
    fn needs_closure(s: &State) -> Option<usize> {
        let prepared = |p: usize| s.reader.heads[p].is_some_and(|h| has_prepare(&s.logs[p][..h]));
        let visible = (0..2).any(|p| prepared(p) && Self::view(s, p).unwrap_or(false));
        if !visible {
            return None;
        }
        (0..2).find(|q| !prepared(*q))
    }
    fn take(next: &mut State, p: usize, who: usize) {
        let raised = generation(&next.logs[p]) + 1;
        next.logs[p].push(Rec::Takeover { generation: raised });
        next.holder[p] = who;
        let holder = if who == X { &mut next.x } else { &mut next.y };
        holder.took = true;
        holder.takeover_pending = true;
    }
    fn create_decision(next: &mut State, commit: bool) {
        if next.txn.decision.is_none() && next.txn.decisions_created == 0 {
            next.txn.decision = Some(commit);
            next.txn.decision_leases = next.txn.intent;
            next.txn.decisions_created += 1;
            next.txn.outcome = next.txn.outcome.or(Some(commit));
        }
    }
}
impl Model for Protocol {
    type State = State;
    type Action = Action;
    fn init_states(&self) -> Vec<State> {
        let (logs, gens) = if self.late_takeover() {
            let taken = vec![Rec::Takeover { generation: 2 }];
            ([taken.clone(), taken], [2, 2])
        } else {
            ([vec![], vec![]], [1, 1])
        };
        vec![State {
            logs,
            holder: [C, C],
            c: Coordinator {
                gens,
                open_gens: [1, 1],
                ..Coordinator::default()
            },
            x: Holder::default(),
            y: Holder::default(),
            txn: Txn::default(),
            reader: Reader::default(),
            holder_scan: None,
            torn_read: false,
            bad_read: false,
            holder_torn: false,
            records_removed_early: false,
            resolved_by_holder: false,
            aborted_by_holder: false,
            resolved_at_takeover: false,
            aborted_at_takeover: false,
            read_resolved_prepare: false,
            closed: false,
            z_opened: false,
            z_opened_undecided: false,
            open_aborted_live: false,
        }]
    }
    fn actions(&self, s: &State, actions: &mut Vec<Action>) {
        actions.extend([
            Action::Intent,
            Action::Decide,
            Action::RemoveIntent,
            Action::RemoveDecision,
            Action::Deadline,
        ]);
        if self.coordinator_crash() {
            actions.extend([
                Action::CoordinatorCrash,
                Action::CoordinatorRestart,
                Action::RecoverAtOpen,
            ]);
        }
        if self.other_open() {
            actions.push(Action::OtherOpen);
        }
        for p in 0..2 {
            actions.extend([
                Action::Prepare(p),
                Action::CoordinatorResolve(p),
                Action::Takeover(p),
                Action::ResolveAtTakeover(p),
                Action::ReadHead(p),
                Action::Close(p),
            ]);
            if self.decision_checks_leases() {
                actions.push(Action::ReadLease(p));
            }
            if self.holder_resolves() {
                actions.extend([Action::HolderResolve(p), Action::HolderAbort(p)]);
            }
        }
        actions.extend([Action::ReadDecision, Action::ReadIntent, Action::Serve]);
        if self.holder_reads() {
            actions.push(Action::HolderScan);
        }
        crate::prune_for_simulation(self, s, actions);
    }
    #[expect(
        clippy::too_many_lines,
        reason = "One match arm per protocol step keeps the steps side by side"
    )]
    fn next_state(&self, s: &State, action: Action) -> Option<State> {
        let mut next = s.clone();
        let live = !s.c.crashed;
        match action {
            Action::Intent => {
                if !live || s.txn.intent_written {
                    return None;
                }
                next.txn.intent = Some(if self.has("-intent-at-open") {
                    s.c.open_gens
                } else {
                    s.c.gens
                });
                next.txn.intent_written = true;
            }
            Action::Prepare(p) => {
                if !live
                    || !s.txn.intent_written
                    || s.c.decided.is_some()
                    || s.c.prepared[p].is_some()
                {
                    return None;
                }
                // Through the coordinator's writer: refused once the log's
                // head names a newer generation.
                if s.c.gens[p] == generation(&s.logs[p]) {
                    next.logs[p].push(Rec::Prepare {
                        generation: s.c.gens[p],
                    });
                    next.c.prepared[p] = Some(true);
                } else {
                    next.c.prepared[p] = Some(false);
                }
            }
            Action::ReadLease(p) => {
                if !self.decision_checks_leases()
                    || !live
                    || s.c.decided.is_some()
                    || !s.c.prepared.iter().all(Option::is_some)
                    || s.c.leases_read[p].is_some()
                {
                    return None;
                }
                next.c.leases_read[p] = Some(generation(&s.logs[p]));
            }
            Action::Decide => {
                if !live || s.c.decided.is_some() || !s.c.prepared.iter().all(Option::is_some) {
                    return None;
                }
                if self.decision_checks_leases() && !s.c.leases_read.iter().all(Option::is_some) {
                    return None;
                }
                let intent = s.txn.intent?;
                // Past the deadline, the coordinator records an abort instead.
                let leases_held = !self.decision_checks_leases()
                    || (0..2).all(|p| s.c.leases_read[p] == Some(intent[p]));
                let commit =
                    s.c.prepared.iter().all(|p| *p == Some(true)) && !s.txn.deadline && leases_held;
                Protocol::create_decision(&mut next, commit);
                next.c.decided = next.txn.decision;
            }
            Action::CoordinatorResolve(p) => {
                let commit = s.c.decided?;
                if !live || s.c.prepared[p] != Some(true) || s.c.resolved[p].is_some() {
                    return None;
                }
                // Through its writer: a log taken over fences it.
                if s.c.gens[p] == generation(&s.logs[p]) && self.admits_resolve(s, p, commit) {
                    next.logs[p].push(Rec::Resolve { commit });
                    next.c.resolved[p] = Some(true);
                } else {
                    next.c.resolved[p] = Some(false);
                }
            }
            Action::RemoveIntent => {
                // Only when every participant prepared and the coordinator
                // resolved each one itself.
                if !live
                    || s.c.decided.is_none()
                    || s.txn.intent.is_none()
                    || !s.c.prepared.iter().all(|p| *p == Some(true))
                    || !s.c.resolved.iter().all(|r| *r == Some(true))
                {
                    return None;
                }
                next.records_removed_early |= s.logs.iter().any(|log| unresolved(log));
                next.txn.intent = None;
                next.txn.intent_removed = true;
            }
            Action::RemoveDecision => {
                if !live || !s.txn.intent_removed {
                    return None;
                }
                s.txn.decision?;
                next.txn.decision = None;
            }
            Action::CoordinatorCrash => {
                if !self.coordinator_crash()
                    || s.c.crashed
                    || !s.txn.intent_written
                    || s.txn.intent_removed
                {
                    return None;
                }
                next.c.crashed = true;
            }
            Action::CoordinatorRestart => {
                // Opening the catalog takes over every log still assigned to it.
                if !s.c.crashed || s.c.restarted || !s.holder.contains(&C) {
                    return None;
                }
                next.c.restarted = true;
                for p in 0..2 {
                    if s.holder[p] == C {
                        let raised = generation(&s.logs[p]) + 1;
                        next.logs[p].push(Rec::Takeover { generation: raised });
                        next.c.gens[p] = raised;
                    }
                }
            }
            Action::RecoverAtOpen => {
                if !s.c.restarted || s.c.recovered {
                    return None;
                }
                next.c.recovered = true;
                if let Some(intent) = s.txn.intent {
                    let fenced = (0..2).all(|p| generation(&s.logs[p]) > intent[p]);
                    if s.txn.decision.is_none() && fenced {
                        Protocol::create_decision(&mut next, false);
                    }
                    if let Some(commit) = next.txn.decision {
                        for p in 0..2 {
                            if s.holder[p] == C && self.admits_resolve(&next, p, commit) {
                                next.logs[p].push(Rec::Resolve { commit });
                            }
                        }
                    }
                    // Remove the records once nothing needs them.
                    if next.txn.decision.is_some()
                        && fenced
                        && next.logs.iter().all(|log| !unresolved(log))
                    {
                        next.txn.intent = None;
                        next.txn.intent_removed = true;
                        next.txn.decision = None;
                    }
                } else if s.txn.decision.is_some() {
                    next.txn.decision = None;
                }
            }
            Action::OtherOpen => {
                if !self.other_open() || s.z_opened {
                    return None;
                }
                next.z_opened = true;
                let undecided = s.txn.intent_written && s.txn.decision.is_none();
                next.z_opened_undecided = undecided;
                if let Some(intent) = s.txn.intent {
                    let fenced = (0..2).all(|p| generation(&s.logs[p]) > intent[p]);
                    if s.txn.decision.is_none() && fenced {
                        let coordinator_writes = live
                            && s.c.decided.is_none()
                            && (0..2)
                                .all(|p| s.holder[p] == C && s.c.gens[p] == generation(&s.logs[p]));
                        next.open_aborted_live |= coordinator_writes;
                        Protocol::create_decision(&mut next, false);
                    }
                }
            }
            Action::Takeover(p) => {
                if p == P {
                    if s.x.took || self.has("without-takeover") {
                        return None;
                    }
                    Protocol::take(&mut next, P, X);
                } else {
                    // Q moves only off a crashed coordinator.
                    if !self.coordinator_crash()
                        || !s.c.crashed
                        || s.c.restarted
                        || s.y.took
                        || s.holder[Q] != C
                    {
                        return None;
                    }
                    Protocol::take(&mut next, Q, Y);
                }
            }
            Action::ResolveAtTakeover(p) => {
                let holder = if p == P { s.x } else { s.y };
                if !holder.takeover_pending {
                    return None;
                }
                if p == P {
                    next.x.takeover_pending = false;
                } else {
                    next.y.takeover_pending = false;
                }
                // With the fix, a transaction the log holds prepared and
                // undecided is aborted create-if-absent first; the outcome
                // applied is the decision read back while the intent exists.
                // Otherwise only an already-decided transaction is resolved.
                if self.aborts_at_takeover() && unresolved(&s.logs[p]) && s.txn.decision.is_none() {
                    // Create-if-absent on the decision object alone: a second
                    // creation is counted, so `one outcome` would catch it.
                    next.txn.decision = Some(false);
                    next.txn.decision_leases = s.txn.intent;
                    next.txn.decisions_created += 1;
                    next.txn.outcome = next.txn.outcome.or(Some(false));
                    next.aborted_at_takeover = true;
                }
                // A decision read first is applied as read; an abort this
                // takeover created is applied only while the intent exists
                // (`try_decide`), and is otherwise an error.
                let read_back = match s.txn.decision {
                    Some(commit) => Some(commit),
                    None if next.aborted_at_takeover && !s.aborted_at_takeover => {
                        next.txn.decision.filter(|_| s.txn.intent.is_some())
                    }
                    None => None,
                };
                if let Some(commit) = read_back
                    && self.admits_resolve(&next, p, commit)
                {
                    next.logs[p].push(Rec::Resolve { commit });
                    next.resolved_at_takeover = true;
                }
            }
            Action::HolderResolve(p) => {
                let commit = s.txn.decision?;
                if !self.holder_resolves()
                    || !Protocol::non_coordinator_holder(s, p)
                    || !self.admits_resolve(s, p, commit)
                {
                    return None;
                }
                next.logs[p].push(Rec::Resolve { commit });
                next.resolved_by_holder = true;
            }
            Action::HolderAbort(p) => {
                if !self.holder_resolves()
                    || !Protocol::non_coordinator_holder(s, p)
                    || !unresolved(&s.logs[p])
                    || !s.txn.deadline
                    || s.txn.decision.is_some()
                    || s.txn.decisions_created > 0
                {
                    return None;
                }
                Protocol::create_decision(&mut next, false);
                next.aborted_by_holder = true;
            }
            Action::Deadline => {
                if !s.txn.intent_written || s.txn.deadline {
                    return None;
                }
                next.txn.deadline = true;
            }
            Action::ReadHead(p) => {
                if s.reader.heads[p].is_some() || s.reader.served.is_some() {
                    return None;
                }
                next.reader.heads[p] = Some(s.logs[p].len());
            }
            Action::Close(q) => {
                if s.reader.served.is_some()
                    || !s.reader.heads.iter().all(Option::is_some)
                    || Protocol::needs_resolution(s) && s.reader.intent.is_none()
                    || Protocol::needs_closure(s) != Some(q)
                {
                    return None;
                }
                next.reader.heads[q] = Some(s.logs[q].len());
                next.closed = true;
            }
            Action::ReadDecision => {
                if s.reader.served.is_some()
                    || !s.reader.heads.iter().all(Option::is_some)
                    || s.reader.decision.is_some()
                    || !Protocol::needs_resolution(s)
                {
                    return None;
                }
                next.reader.decision = Some(match s.txn.decision {
                    None => Seen::Absent,
                    Some(false) => Seen::Abort,
                    Some(true) => Seen::Commit,
                });
            }
            Action::ReadIntent => {
                if s.reader.served.is_some()
                    || s.reader.decision.is_none()
                    || s.reader.intent.is_some()
                {
                    return None;
                }
                if s.txn.intent.is_some() {
                    next.reader.intent = Some(true);
                } else {
                    // The records are gone, so every Prepare was resolved:
                    // read those logs again.
                    next.reader.decision = None;
                    for p in 0..2 {
                        let h = s.reader.heads[p]?;
                        if unresolved(&s.logs[p][..h]) {
                            next.reader.heads[p] = Some(s.logs[p].len());
                        }
                    }
                }
            }
            Action::Serve => {
                if s.reader.served.is_some()
                    || !s.reader.heads.iter().all(Option::is_some)
                    || Protocol::needs_resolution(s)
                        && (s.reader.decision.is_none() || s.reader.intent.is_none())
                    || Protocol::needs_closure(s).is_some()
                {
                    return None;
                }
                let views = [Protocol::view(s, P)?, Protocol::view(s, Q)?];
                next.read_resolved_prepare |= (0..2)
                    .any(|p| views[p] && unresolved(&s.logs[p][..s.reader.heads[p].unwrap_or(0)]));
                next.torn_read |= views[P] != views[Q];
                next.bad_read |= views.iter().any(|v| *v) && s.txn.outcome != Some(true);
                next.reader.served = Some(views);
            }
            Action::HolderScan => {
                if !self.holder_reads() || s.holder_scan.is_some() {
                    return None;
                }
                // Each holder serves its own state, resolving nothing.
                let views = [shown(&s.logs[P]), shown(&s.logs[Q])];
                next.holder_torn |= views[P] != views[Q];
                next.holder_scan = Some(views);
            }
        }
        (next != *s).then_some(next)
    }
    fn properties(&self) -> Vec<Property<Self>> {
        let mut properties: Vec<Property<Self>> = vec![
            Property::always(
                "one outcome per cross-partition transaction",
                |_, s: &State| {
                    s.txn.decisions_created <= 1
                        && s.logs.iter().all(|log| {
                            log.iter().all(|r| match r {
                                Rec::Resolve { commit } => s.txn.outcome == Some(*commit),
                                _ => true,
                            })
                        })
                },
            ),
            Property::always(
                "readers see a cross-partition transaction in every partition or none",
                |_, s: &State| !s.torn_read,
            ),
            Property::always(
                "readers never see an aborted or undecided transaction",
                |_, s: &State| !s.bad_read,
            ),
            Property::always("no committed transaction lost", |_, s: &State| {
                s.txn.outcome != Some(true)
                    || s.logs
                        .iter()
                        .all(|log| has_prepare(log) && resolution(log) != Some(false))
            }),
            Property::always(
                "transaction records kept while a participant holds it prepared",
                |_, s: &State| !s.records_removed_early,
            ),
            Property::sometimes("P taken over after its Prepare", |_, s: &State| {
                let log = &s.logs[P];
                let prepared = log.iter().position(|r| matches!(r, Rec::Prepare { .. }));
                let taken = log.iter().rposition(|r| matches!(r, Rec::Takeover { .. }));
                s.x.took && prepared.zip(taken).is_some_and(|(p, t)| p < t)
            }),
            Property::sometimes(
                "transaction committed in both partitions after P's takeover",
                |_, s: &State| {
                    let log = &s.logs[P];
                    let prepared = log.iter().position(|r| matches!(r, Rec::Prepare { .. }));
                    let taken = log.iter().rposition(|r| matches!(r, Rec::Takeover { .. }));
                    prepared.zip(taken).is_some_and(|(p, t)| p < t)
                        && s.logs.iter().all(|log| shown(log))
                },
            ),
            Property::sometimes(
                "takeover fences a Prepare and the transaction aborts",
                |_, s: &State| {
                    s.c.prepared[P] == Some(false)
                        && s.txn.outcome == Some(false)
                        && s.logs.iter().all(|log| !unresolved(log))
                },
            ),
            Property::sometimes("replica reads match", |_, s: &State| {
                s.reader.served.is_some() && !s.torn_read && !s.bad_read
            }),
            Property::sometimes(
                "reader resolves a pending Prepare from the decision",
                |_, s: &State| s.read_resolved_prepare && !s.torn_read,
            ),
        ];
        // `-safety` runs check only the safety properties, exhaustively, for a
        // design whose progress fails.
        if !self.has("-safety") {
            properties.push(Property::eventually(
                "every partition eventually accepts writes again",
                |_, s: &State| Protocol::finished(s),
            ));
        }
        if self.holder_resolves() {
            properties.extend([
                Property::sometimes(
                    "a holder resolves a transaction it did not coordinate",
                    |_, s: &State| s.resolved_by_holder && Protocol::finished(s),
                ),
                Property::sometimes(
                    "a holder aborts an undecided transaction after its deadline",
                    |_, s: &State| s.aborted_by_holder && Protocol::finished(s),
                ),
            ]);
        }
        if self.aborts_at_takeover() {
            properties.push(Property::sometimes(
                "a takeover aborts an undecided transaction and every partition finishes",
                |_, s: &State| s.aborted_at_takeover && Protocol::finished(s),
            ));
        }
        if self.coordinator_crash() {
            properties.push(Property::sometimes(
                "crashed coordinator's prepared transaction finished",
                |_, s: &State| {
                    s.c.crashed
                        && s.logs.iter().any(|log| has_prepare(log))
                        && Protocol::finished(s)
                },
            ));
        }
        if self.holder_reads() {
            properties.push(Property::always(
                "holders serve a cross-partition transaction in every partition or none",
                |_, s: &State| !s.holder_torn,
            ));
        }
        if self.other_open() {
            properties.extend([
                Property::always(
                    "a catalog open aborts no transaction its live coordinator still writes",
                    |_, s: &State| !s.open_aborted_live,
                ),
                Property::sometimes(
                    "another instance opens its catalog while the transaction is undecided",
                    |_, s: &State| s.z_opened_undecided,
                ),
            ]);
        }
        properties
    }
    fn format_action(&self, action: &Action) -> String {
        match action {
            Action::Intent => "coordinator writes the intent naming each log's generation".into(),
            Action::Prepare(p) => format!("coordinator Prepares on {}'s log", name(*p)),
            Action::ReadLease(p) => format!(
                "coordinator reads {}'s head lease before deciding",
                name(*p)
            ),
            Action::Decide => "coordinator creates the decision (create-if-absent)".into(),
            Action::CoordinatorResolve(p) => {
                format!("coordinator Resolves {}'s log through its writer", name(*p))
            }
            Action::RemoveIntent => "coordinator removes the intent".into(),
            Action::RemoveDecision => "coordinator removes the decision".into(),
            Action::CoordinatorCrash => "coordinator crashes".into(),
            Action::CoordinatorRestart => {
                "coordinator restarts and takes over the logs still assigned to it".into()
            }
            Action::RecoverAtOpen => "coordinator's catalog open recovers the transaction".into(),
            Action::OtherOpen => {
                "instance Z opens its catalog and recovers the transactions under `transactions/`"
                    .into()
            }
            Action::Takeover(p) => format!(
                "instance {} takes {}'s lease: head commit on {}'s log",
                if *p == P { X } else { Y },
                name(*p),
                name(*p)
            ),
            Action::ResolveAtTakeover(p) => format!(
                "{}'s new holder resolves the transactions already decided",
                name(*p)
            ),
            Action::HolderResolve(p) => format!(
                "{}'s holder reads the decision and Resolves its log",
                name(*p)
            ),
            Action::HolderAbort(p) => format!(
                "{}'s holder creates an abort decision after the deadline",
                name(*p)
            ),
            Action::Deadline => "the transaction's deadline passes".into(),
            Action::ReadHead(p) => format!("replica reads {}'s log head", name(*p)),
            Action::ReadDecision => "reader reads the decision".into(),
            Action::ReadIntent => "reader reads the intent".into(),
            Action::Close(p) => format!(
                "replica reads {}'s log head again: the transaction shows in the other partition",
                name(*p)
            ),
            Action::Serve => "reader serves, with pending Prepares resolved".into(),
            Action::HolderScan => "a scan reads each partition from its holder's own state".into(),
        }
    }
    fn format_step(&self, before: &State, action: Action) -> Option<String> {
        let s = self.next_state(before, action)?;
        Some(crate::explorer::summary(&[
            format!(
                "heads: P {} g{} held by {}, Q {} g{} held by {}",
                s.logs[P].len(),
                generation(&s.logs[P]),
                s.holder[P],
                s.logs[Q].len(),
                generation(&s.logs[Q]),
                s.holder[Q],
            ),
            format!(
                "intent {:?}; decision {:?}; outcome {:?}; deadline {}",
                s.txn.intent, s.txn.decision, s.txn.outcome, s.txn.deadline
            ),
            format!(
                "coordinator prepared {:?}, resolved {:?}, crashed {}, restarted {}",
                s.c.prepared, s.c.resolved, s.c.crashed, s.c.restarted
            ),
            format!(
                "replica heads {:?}, decision {:?}, intent {:?}, served {:?}",
                s.reader.heads, s.reader.decision, s.reader.intent, s.reader.served
            ),
            crate::explorer::flags(&[
                ("torn read", s.torn_read),
                ("bad read", s.bad_read),
                ("holders torn", s.holder_torn),
                ("records removed early", s.records_removed_early),
                ("resolved by a holder", s.resolved_by_holder),
                ("aborted by a holder", s.aborted_by_holder),
                ("aborted at takeover", s.aborted_at_takeover),
            ]),
        ]))
    }
    fn as_svg(&self, path: stateright::Path<State, Action>) -> Option<String> {
        use crate::explorer::{Event, Timeline, Tone, state_and_trace, steps};
        let s = path.last_state().clone();
        let log_box = |p: usize| {
            let log = &s.logs[p];
            let mut lines: Vec<String> = log
                .iter()
                .enumerate()
                .map(|(k, r)| format!("{}: {}", k + 1, rec_label(*r)))
                .collect();
            lines.push(format!("held by instance {}", s.holder[p]));
            (
                format!("{} LOG head {} g{}", name(p), log.len(), generation(log)),
                lines,
                if unresolved(log) {
                    Tone::Staged
                } else {
                    Tone::Live
                },
            )
        };
        let boxes = vec![
            log_box(P),
            log_box(Q),
            (
                "TRANSACTION".into(),
                vec![
                    format!("intent {:?}", s.txn.intent),
                    format!("decision {:?}", s.txn.decision),
                    format!("deadline passed {}", s.txn.deadline),
                ],
                Tone::Staged,
            ),
            (
                "READERS".into(),
                vec![
                    format!("replica heads {:?}", s.reader.heads),
                    format!("replica served {:?}", s.reader.served),
                    format!("holder scan {:?}", s.holder_scan),
                ],
                if s.torn_read || s.bad_read || s.holder_torn {
                    Tone::Bad
                } else {
                    Tone::Actor
                },
            ),
        ];
        let mut events = vec![];
        for (before, action, after) in steps(path) {
            let (lane, to) = match action {
                Action::Prepare(p) | Action::CoordinatorResolve(p) | Action::ReadLease(p) => {
                    (0, Some(4 + p))
                }
                Action::Intent
                | Action::Decide
                | Action::RemoveIntent
                | Action::RemoveDecision
                | Action::CoordinatorCrash
                | Action::CoordinatorRestart
                | Action::RecoverAtOpen => (0, None),
                Action::OtherOpen => (3, None),
                Action::Takeover(p)
                | Action::ResolveAtTakeover(p)
                | Action::HolderResolve(p)
                | Action::HolderAbort(p) => (if p == P { 1 } else { 2 }, Some(4 + p)),
                Action::Deadline => (3, None),
                Action::ReadHead(p) | Action::Close(p) => (6, Some(4 + p)),
                Action::ReadDecision | Action::ReadIntent | Action::Serve | Action::HolderScan => {
                    (6, None)
                }
            };
            let mut event = Event::on(lane, self.format_action(&action));
            if let Some(to) = to {
                event = event.to(to);
            }
            if matches!(action, Action::CoordinatorCrash) {
                event = event.tone(Tone::Bad);
            }
            events.push(event.breaking(&crate::explorer::broken(self, &before, &after)));
        }
        Some(state_and_trace(
            &boxes,
            &Timeline {
                lanes: vec![
                    "coordinator".into(),
                    "P's new holder".into(),
                    "Q's new holder".into(),
                    "clock".into(),
                    "P log".into(),
                    "Q log".into(),
                    "readers".into(),
                ],
                events,
            },
        ))
    }
}
fn name(p: usize) -> &'static str {
    if p == P { "P" } else { "Q" }
}

/// One partition log of a [`Step`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct LogView {
    /// The generation in the log's head (1 until a takeover).
    pub generation: usize,
    /// The instance holding the partition: 0 the coordinator, 1 P's new
    /// holder, 2 Q's new holder.
    pub holder: usize,
    /// The log holds the transaction's `Prepare`.
    pub prepared: bool,
    /// The log's `Resolve`, if any: `true` commit.
    pub resolved: Option<bool>,
}

/// What one action of a trace leaves, as a replay through real partition logs
/// compares it. Partitions are 0 (P) and 1 (Q).
#[derive(Clone, Debug, PartialEq, Eq)]
#[expect(
    clippy::struct_excessive_bools,
    reason = "Independent facts a replay compares, one per field"
)]
pub struct Step {
    pub action: String,
    pub logs: [LogView; 2],
    /// The decision object: `true` commit.
    pub decision: Option<bool>,
    pub intent: bool,
    /// The transaction's one outcome: the first decision created.
    pub outcome: Option<bool>,
    /// Each coordinator `Prepare`'s result.
    pub coordinator_prepared: [Option<bool>; 2],
    /// The outcome the coordinator read back after deciding.
    pub coordinator_decided: Option<bool>,
    /// Each coordinator `Resolve`'s result: landed, or refused.
    pub coordinator_resolved: [Option<bool>; 2],
    pub coordinator_crashed: bool,
    pub coordinator_restarted: bool,
    /// What the reader served of each partition, once it served.
    pub served: Option<[bool; 2]>,
    /// No log holds the transaction prepared and the coordinator prepares
    /// nothing more: every partition accepts writes.
    pub finished: bool,
}

/// Step `actions` through the model in `mode`, or `None` when one is not
/// enabled where it occurs.
#[must_use]
pub fn steps(mode: &str, actions: &[String]) -> Option<Vec<Step>> {
    let protocol = Protocol::new(mode);
    let stepped = crate::debug_steps(&protocol, actions)?;
    Some(
        stepped
            .into_iter()
            .zip(actions)
            .map(|((_, s), action)| {
                let log = |p: usize| LogView {
                    generation: generation(&s.logs[p]),
                    holder: s.holder[p],
                    prepared: has_prepare(&s.logs[p]),
                    resolved: resolution(&s.logs[p]),
                };
                Step {
                    action: action.clone(),
                    logs: [log(P), log(Q)],
                    decision: s.txn.decision,
                    intent: s.txn.intent.is_some(),
                    outcome: s.txn.outcome,
                    coordinator_prepared: s.c.prepared,
                    coordinator_decided: s.c.decided,
                    coordinator_resolved: s.c.resolved,
                    coordinator_crashed: s.c.crashed,
                    coordinator_restarted: s.c.restarted,
                    served: s.reader.served,
                    finished: Protocol::finished(&s),
                }
            })
            .collect(),
    )
}
