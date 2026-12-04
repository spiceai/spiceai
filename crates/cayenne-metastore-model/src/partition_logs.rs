// Copyright 2024-2026 The Spice.ai OSS Authors
// SPDX-License-Identifier: Apache-2.0

//! Several writers on one dataset, one log per partition. Partitions P (0) and
//! Q (1) each have their own log; that log's head carries the partition's lease
//! generation, and a takeover of a partition is a head commit on its log that
//! raises it. Each partition's source position rides in the record with its
//! data. The parent dataset log keeps the dataset entry and the partition
//! registry; neither changes in this graph, so it is not modeled. One
//! cross-partition write (one row in each partition) uses two-phase commit: an
//! intent naming each log's generation, a `Prepare` on each log, a
//! create-if-absent decision and a `Resolve` on each log, written by anyone who
//! finds the decision. A replica reads each partition log's head separately, at
//! any point; a lagging replica's prefix is the head an earlier read returns,
//! so separate head reads cover it. It then resolves an unresolved `Prepare` by
//! reading the decision and then the intent, and reads a partition again when
//! the transaction shows in one partition and its prefix of the other holds no
//! `Prepare`. Instances: 0 owns P, 1 owns Q, 2 is P's replacement.
use stateright::{Model, Property};

const P: usize = 0;
const Q: usize = 1;

#[derive(Clone, Debug)]
pub(crate) struct Protocol {
    mode: String,
    bound: usize,
}
/// A record in a partition log.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
enum Rec {
    /// Ingest: the partition key's delete at `delete`, an upsert's row at
    /// `insert`, and (unless the split-position control drops it) the source
    /// position, all in one record.
    Data {
        generation: usize,
        position: usize,
        delete: usize,
        insert: usize,
        value: Option<usize>,
        with_position: bool,
    },
    /// Split-position control only: the source position in its own record.
    Position { generation: usize, position: usize },
    /// A lease turnover: raises the log head's generation.
    Takeover { generation: usize },
    /// The cross-partition transaction's row in this partition, prepared under
    /// the generation its intent names; its sequence is reserved here.
    Prepare { generation: usize, seq: usize },
    /// The decision, copied into the log.
    Resolve { commit: bool },
    /// No-intent control only: the transaction's row committed directly.
    Direct { seq: usize },
}
fn rec_label(r: Rec) -> String {
    match r {
        Rec::Data {
            generation,
            position,
            delete,
            insert,
            value,
            with_position,
        } => format!(
            "data #{position} g{generation} seq {delete}{}{}",
            value.map_or(String::new(), |v| format!("/{insert}={v}")),
            if with_position { " + position" } else { "" }
        ),
        Rec::Position {
            generation,
            position,
        } => format!("position #{position} g{generation}"),
        Rec::Takeover { generation } => format!("takeover -> g{generation}"),
        Rec::Prepare { generation, seq } => format!("Prepare txn g{generation} seq {seq}"),
        Rec::Resolve { commit } => format!("Resolve {}", if commit { "commit" } else { "abort" }),
        Rec::Direct { seq } => format!("txn row seq {seq} (no intent)"),
    }
}
/// A partition's table, replayed from a prefix of its log.
#[derive(Clone, Debug, Default, PartialEq, Eq, Hash)]
struct Table {
    high: usize,
    deleted: usize,
    /// (seq, value) of the partition key's rows.
    rows: Vec<(usize, usize)>,
    /// Committed rows of the cross-partition transaction.
    txn_rows: usize,
    /// An unresolved `Prepare`'s reserved sequence.
    prepared: Option<usize>,
}
impl Table {
    fn visible(&self) -> Vec<usize> {
        self.rows
            .iter()
            .filter(|(seq, _)| *seq > self.deleted)
            .map(|(_, v)| *v)
            .collect()
    }
}
fn replay(log: &[Rec]) -> Table {
    let mut t = Table::default();
    for r in log {
        match *r {
            Rec::Data {
                delete,
                insert,
                value,
                ..
            } => {
                t.deleted = t.deleted.max(delete);
                t.high = t.high.max(delete).max(insert);
                if let Some(v) = value {
                    t.rows.push((insert, v));
                }
            }
            Rec::Prepare { seq, .. } => {
                t.high = t.high.max(seq);
                t.prepared = Some(seq);
            }
            Rec::Resolve { commit } => {
                if t.prepared.take().is_some() && commit {
                    t.txn_rows += 1;
                }
            }
            Rec::Direct { seq } => {
                t.high = t.high.max(seq);
                t.txn_rows += 1;
            }
            Rec::Position { .. } | Rec::Takeover { .. } => (),
        }
    }
    t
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
fn committed_position(log: &[Rec]) -> usize {
    let mut position = 0;
    for r in log {
        match *r {
            Rec::Data {
                position: p,
                with_position: true,
                ..
            }
            | Rec::Position { position: p, .. } => position = p,
            _ => (),
        }
    }
    position
}
fn data_positions(log: &[Rec]) -> Vec<usize> {
    log.iter()
        .filter_map(|r| match r {
            Rec::Data { position, .. } => Some(*position),
            _ => None,
        })
        .collect()
}
/// Every record that draws sequences draws them above every earlier one in
/// its partition's table (I9), read from the log alone.
fn seq_ordered(log: &[Rec]) -> bool {
    let mut high = 0;
    for r in log {
        let (low, top) = match *r {
            Rec::Data { delete, insert, .. } => (delete, delete.max(insert)),
            Rec::Prepare { seq, .. } | Rec::Direct { seq } => (seq, seq),
            _ => continue,
        };
        if low <= high {
            return false;
        }
        high = top;
    }
    true
}
/// Independent source oracle: one key per partition; odd positions upsert the
/// absolute value `10 * (partition + 1) + position`, even positions delete it.
fn source(partition: usize, position: usize) -> Vec<usize> {
    if position % 2 == 1 {
        vec![10 * (partition + 1) + position]
    } else {
        vec![]
    }
}
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
struct Pending {
    base: usize,
    rec: Rec,
    position: usize,
    /// The response was lost: resolution must inspect the log.
    unknown: bool,
    retries: usize,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
struct Writer {
    partition: usize,
    generation: usize,
    /// The last source position this instance knows committed.
    cursor: usize,
    pending: Option<Pending>,
    /// Split-position control only: a committed position not yet published.
    position: Option<usize>,
    crashed: bool,
    /// Fenced, or not a lease holder.
    stopped: bool,
    /// Committed since the P takeover (instance 1 only uses it).
    committed_after_takeover: bool,
}
/// The cross-partition transaction: the coordinator's state and the
/// `transactions/<id>/intent` and `transactions/<id>/decision` objects.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
#[expect(
    clippy::struct_excessive_bools,
    reason = "Independent coordinator and object facts"
)]
struct Txn {
    /// The intent object: the generation it names on each log.
    intent: Option<[usize; 2]>,
    intent_written: bool,
    intent_removed: bool,
    decision: Option<bool>,
    /// The transaction's one outcome: the first decision ever created.
    outcome: Option<bool>,
    decisions_created: usize,
    /// The coordinator's result for each `Prepare` (or direct commit).
    prepared: [Option<bool>; 2],
    decided: bool,
    crashed: bool,
    deadline: bool,
}
/// The reader's view of one partition: its live rows and whether the
/// transaction's row is visible.
type View = (Vec<usize>, bool);
/// What a reader found at `transactions/<id>/decision`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
enum Seen {
    Absent,
    Abort,
    Commit,
}
#[derive(Clone, Debug, Default, PartialEq, Eq, Hash)]
struct Reader {
    /// The log prefix read for each partition.
    heads: [Option<usize>; 2],
    decision: Option<Seen>,
    intent: Option<bool>,
    served: Option<[View; 2]>,
}
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
#[expect(
    clippy::struct_excessive_bools,
    reason = "Independent protocol facts, witnesses and violations"
)]
pub(crate) struct State {
    logs: [Vec<Rec>; 2],
    writers: [Writer; 3],
    holders: [usize; 2],
    took_over: bool,
    crashed: bool,
    unknown_used: bool,
    txn: Txn,
    reader: Reader,
    stale: bool,
    q_blocked: bool,
    q_lost_after_takeover: bool,
    torn_read: bool,
    bad_read: bool,
    resolved: u8,
    unchanged: bool,
    fenced: bool,
    recovered: bool,
    read_resolved_prepare: bool,
    reread: bool,
    closed: bool,
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Action {
    Buffer(usize),
    Publish(usize, bool),
    UnknownNotApplied(usize),
    Resolve(usize),
    Retry(usize),
    Position(usize),
    Crash(usize),
    Restart(usize),
    Takeover,
    Intent,
    Prepare(usize),
    Direct(usize),
    Decide,
    CoordinatorCrash,
    Deadline,
    AbortAfterDeadline,
    ResolveTxn(usize),
    RemoveIntent,
    RemoveDecision,
    ReadHead(usize),
    Close(usize),
    ReadDecision,
    ReadIntent,
    Serve,
}
fn unresolved(log: &[Rec]) -> bool {
    replay(log).prepared.is_some()
}
impl Protocol {
    pub(crate) fn new(mode: &str, bound: usize) -> Self {
        Self {
            mode: mode.into(),
            bound,
        }
    }
    fn has(&self, mode: &str) -> bool {
        self.mode.contains(mode)
    }
    fn generation_checked(&self) -> bool {
        !self.has("no-generation-check")
    }
    fn split_position(&self) -> bool {
        self.has("position-separate-commit")
    }
    fn direct_txn(&self) -> bool {
        self.has("txn-without-intent")
    }
    fn resolving_reader(&self) -> bool {
        !self.has("reader-ignores-intents")
    }
    /// The larger exhaustive graph leaves the replica out to fit the watchdog;
    /// every other run composes it.
    fn reads(&self) -> bool {
        !self.has("exhaust")
    }
    fn one_lease(&self) -> bool {
        self.has("one-lease")
    }
    fn finished(&self, s: &State) -> bool {
        (0..2).all(|p| committed_position(&s.logs[p]) == self.bound)
    }
    /// Whether a record written under `record` may be accepted on a log whose
    /// head carries `head`.
    fn admits(&self, record: usize, head: usize) -> bool {
        !self.generation_checked() || record >= head
    }
    /// What a reader serves from its head reads and resolution.
    fn view(&self, s: &State, p: usize) -> Option<View> {
        let prefix = &s.logs[p][..s.reader.heads[p]?];
        let table = replay(prefix);
        let include = table.prepared.is_some()
            && self.resolving_reader()
            && s.reader.decision == Some(Seen::Commit)
            && s.reader.intent == Some(true);
        Some((table.visible(), table.txn_rows > 0 || include))
    }
    /// A partition whose head the reader must read again: the reader would
    /// show the transaction (from a `Prepare` naming both partitions) in one
    /// partition while its prefix of the other holds no `Prepare` for it.
    fn needs_closure(&self, s: &State) -> Option<usize> {
        if !self.resolving_reader() || self.has("reader-without-closure") {
            return None;
        }
        let prepared = |p: usize| {
            s.reader.heads[p].is_some_and(|h| {
                s.logs[p][..h]
                    .iter()
                    .any(|r| matches!(r, Rec::Prepare { .. }))
            })
        };
        let shown = (0..2).any(|p| prepared(p) && self.view(s, p).is_some_and(|v| v.1));
        if !shown {
            return None;
        }
        (0..2).find(|q| !prepared(*q))
    }
    fn needs_resolution(&self, s: &State) -> bool {
        self.resolving_reader()
            && (0..2).any(|p| s.reader.heads[p].is_some_and(|h| unresolved(&s.logs[p][..h])))
    }
}
impl Model for Protocol {
    type State = State;
    type Action = Action;
    fn init_states(&self) -> Vec<State> {
        vec![State {
            logs: [vec![], vec![]],
            writers: std::array::from_fn(|i| Writer {
                partition: usize::from(i == 1),
                generation: 1,
                cursor: 0,
                pending: None,
                position: None,
                crashed: false,
                stopped: i == 2,
                committed_after_takeover: false,
            }),
            holders: [0, 1],
            took_over: false,
            crashed: false,
            unknown_used: false,
            txn: Txn::default(),
            reader: Reader::default(),
            stale: false,
            q_blocked: false,
            q_lost_after_takeover: false,
            torn_read: false,
            bad_read: false,
            resolved: 0,
            unchanged: false,
            fenced: false,
            recovered: false,
            read_resolved_prepare: false,
            reread: false,
            closed: false,
        }]
    }
    fn actions(&self, s: &State, actions: &mut Vec<Action>) {
        for (i, w) in s.writers.iter().enumerate() {
            if w.crashed {
                actions.push(Action::Restart(i));
                continue;
            }
            if w.stopped {
                continue;
            }
            if !s.crashed {
                actions.push(Action::Crash(i));
            }
            if let Some(p) = &w.pending {
                if p.unknown {
                    actions.push(Action::Resolve(i));
                } else if p.base != s.logs[w.partition].len() {
                    actions.push(Action::Retry(i));
                } else {
                    actions.push(Action::Publish(i, false));
                    if !s.unknown_used {
                        actions.extend([Action::Publish(i, true), Action::UnknownNotApplied(i)]);
                    }
                }
            } else if w.position.is_some() {
                actions.push(Action::Position(i));
            } else if w.cursor < self.bound {
                actions.push(Action::Buffer(i));
            }
        }
        if !s.took_over && committed_position(&s.logs[P]) < self.bound {
            actions.push(Action::Takeover);
        }
        let t = &s.txn;
        if !t.crashed {
            if !t.intent_removed {
                actions.push(Action::CoordinatorCrash);
            }
            if self.direct_txn() {
                for p in 0..2 {
                    if t.prepared[p].is_none() {
                        actions.push(Action::Direct(p));
                    }
                }
            } else if !t.intent_written {
                actions.push(Action::Intent);
            } else if !t.decided {
                for p in 0..2 {
                    if t.prepared[p].is_none() {
                        actions.push(Action::Prepare(p));
                    }
                }
                if t.prepared.iter().all(Option::is_some) {
                    actions.push(Action::Decide);
                }
            } else if t.intent.is_some() {
                actions.push(Action::RemoveIntent);
            } else if t.intent_removed && t.decision.is_some() {
                actions.push(Action::RemoveDecision);
            }
        }
        if t.crashed && t.intent_written && !t.deadline {
            actions.push(Action::Deadline);
        }
        if t.deadline && t.decision.is_none() && t.decisions_created < 2 {
            actions.push(Action::AbortAfterDeadline);
        }
        for p in 0..2 {
            if t.decision.is_some() && unresolved(&s.logs[p]) {
                actions.push(Action::ResolveTxn(p));
            }
            if self.reads() && s.reader.heads[p].is_none() && s.reader.served.is_none() {
                actions.push(Action::ReadHead(p));
            }
        }
        if s.reader.served.is_none() && s.reader.heads.iter().all(Option::is_some) {
            if self.needs_resolution(s) && s.reader.decision.is_none() {
                actions.push(Action::ReadDecision);
            } else if self.needs_resolution(s) && s.reader.intent.is_none() {
                actions.push(Action::ReadIntent);
            } else if let Some(q) = self.needs_closure(s) {
                actions.push(Action::Close(q));
            } else {
                actions.push(Action::Serve);
            }
        }
        crate::prune_for_simulation(self, s, actions);
    }
    #[expect(
        clippy::too_many_lines,
        reason = "One match arm per protocol step keeps the steps side by side"
    )]
    fn next_state(&self, state: &State, action: Action) -> Option<State> {
        let mut next = state.clone();
        match action {
            Action::Buffer(i) => {
                let w = state.writers[i];
                if w.stopped || w.crashed || w.pending.is_some() || w.cursor >= self.bound {
                    return None;
                }
                // A head read: the base, and sequences above the table's high.
                let log = &state.logs[w.partition];
                let position = w.cursor + 1;
                let delete = replay(log).high + 1;
                let value = source(w.partition, position).first().copied();
                next.writers[i].pending = Some(Pending {
                    base: log.len(),
                    rec: Rec::Data {
                        generation: w.generation,
                        position,
                        delete,
                        insert: delete + usize::from(value.is_some()),
                        value,
                        with_position: !self.split_position(),
                    },
                    position,
                    unknown: false,
                    retries: 0,
                });
            }
            Action::Publish(i, lost) => {
                let w = state.writers[i];
                let pending = w.pending?;
                let log = &state.logs[w.partition];
                if pending.base != log.len() || pending.unknown {
                    return None;
                }
                let head = generation(log);
                let table = replay(log);
                let Rec::Data { delete, .. } = pending.rec else {
                    return None;
                };
                if !self.admits(w.generation, head) {
                    // Refused: the head names a newer generation for this log.
                    next.fenced |= state.took_over;
                    next.q_blocked |= w.partition == Q;
                    next.q_lost_after_takeover |= w.partition == Q && state.took_over;
                    next.writers[i].pending = None;
                    next.writers[i].stopped = true;
                } else if delete <= table.high {
                    // The sequence rule refuses it; re-plan from the head.
                    next.writers[i].pending = None;
                } else {
                    next.stale |= w.generation < head;
                    next.logs[w.partition].push(pending.rec);
                    if w.partition == Q && state.took_over {
                        next.writers[i].committed_after_takeover = true;
                    }
                    next.unchanged |= pending.retries > 0;
                    let writer = &mut next.writers[i];
                    if lost {
                        next.unknown_used = true;
                        writer.pending.as_mut()?.unknown = true;
                    } else {
                        writer.pending = None;
                        if self.split_position() {
                            writer.position = Some(pending.position);
                        } else {
                            writer.cursor = pending.position;
                        }
                    }
                }
            }
            Action::UnknownNotApplied(i) => {
                if state.unknown_used {
                    return None;
                }
                next.unknown_used = true;
                next.writers[i].pending.as_mut()?.unknown = true;
            }
            Action::Resolve(i) => {
                let w = state.writers[i];
                let pending = w.pending?;
                if !pending.unknown {
                    return None;
                }
                // Resolve from the log alone: is the identical record there?
                if state.logs[w.partition][pending.base.min(state.logs[w.partition].len())..]
                    .contains(&pending.rec)
                {
                    next.resolved |= 1;
                    let writer = &mut next.writers[i];
                    writer.pending = None;
                    if self.split_position() {
                        writer.position = Some(pending.position);
                    } else {
                        writer.cursor = pending.position;
                    }
                } else {
                    next.resolved |= 2;
                    next.writers[i].pending.as_mut()?.unknown = false;
                }
            }
            Action::Retry(i) => {
                let w = state.writers[i];
                let pending = w.pending?;
                let log = &state.logs[w.partition];
                if pending.base == log.len() || pending.unknown {
                    return None;
                }
                let winners = &log[pending.base..];
                if w.partition == Q {
                    next.q_blocked |= winners.iter().any(|r| matches!(r, Rec::Takeover { .. }));
                    next.q_lost_after_takeover |= state.took_over;
                }
                let raised = winners.iter().any(|r| {
                    matches!(
                        r,
                        Rec::Data { .. } | Rec::Prepare { .. } | Rec::Direct { .. }
                    )
                });
                if raised {
                    // A winner drew sequences: re-plan from the new head.
                    next.writers[i].pending = None;
                } else {
                    // Retry the identical record on the new head. The writer
                    // does not judge its own generation: the log refuses it.
                    let p = next.writers[i].pending.as_mut()?;
                    p.base = log.len();
                    p.retries += 1;
                }
            }
            Action::Position(i) => {
                let w = state.writers[i];
                let position = w.position?;
                let log = &state.logs[w.partition];
                next.writers[i].position = None;
                if self.admits(w.generation, generation(log)) {
                    next.stale |= w.generation < generation(log);
                    next.logs[w.partition].push(Rec::Position {
                        generation: w.generation,
                        position,
                    });
                    next.writers[i].cursor = position;
                } else {
                    next.writers[i].stopped = true;
                    next.fenced |= state.took_over;
                }
            }
            Action::Crash(i) => {
                if state.crashed || state.writers[i].crashed {
                    return None;
                }
                next.crashed = true;
                let writer = &mut next.writers[i];
                writer.crashed = true;
                writer.pending = None;
                writer.position = None;
            }
            Action::Restart(i) => {
                if !state.writers[i].crashed {
                    return None;
                }
                let writer = &mut next.writers[i];
                let log = &state.logs[writer.partition];
                writer.crashed = false;
                writer.stopped = state.holders[writer.partition] != i;
                // Recovery reads only the partition's log: resume after its
                // committed source position, never a local read offset.
                writer.cursor = committed_position(log);
                next.recovered |= !writer.stopped && writer.cursor > 0;
            }
            Action::Takeover => {
                if state.took_over {
                    return None;
                }
                next.took_over = true;
                next.holders[P] = 2;
                let raised = generation(&state.logs[P]) + 1;
                next.logs[P].push(Rec::Takeover { generation: raised });
                if self.one_lease() {
                    // One lease for every partition log: its generation is in
                    // each log's head, so the takeover raises them all.
                    next.logs[Q].push(Rec::Takeover { generation: raised });
                }
                next.writers[2] = Writer {
                    partition: P,
                    generation: raised,
                    cursor: committed_position(&state.logs[P]),
                    pending: None,
                    position: None,
                    crashed: false,
                    stopped: false,
                    committed_after_takeover: false,
                };
            }
            Action::Intent => {
                if state.txn.intent_written || state.txn.crashed || self.direct_txn() {
                    return None;
                }
                next.txn.intent = Some([generation(&state.logs[P]), generation(&state.logs[Q])]);
                next.txn.intent_written = true;
            }
            Action::Prepare(p) => {
                let t = state.txn;
                let intent = t.intent?;
                if t.crashed || t.decided || t.prepared[p].is_some() {
                    return None;
                }
                // A head read and an exact-base CAS in one step; the reservation
                // has nothing to check here, since no other record writes the
                // transaction's key.
                let log = &state.logs[p];
                if self.admits(intent[p], generation(log)) {
                    next.stale |= intent[p] < generation(log);
                    next.logs[p].push(Rec::Prepare {
                        generation: intent[p],
                        seq: replay(log).high + 1,
                    });
                    next.txn.prepared[p] = Some(true);
                } else {
                    next.txn.prepared[p] = Some(false);
                }
            }
            Action::Direct(p) => {
                let t = state.txn;
                if !self.direct_txn() || t.crashed || t.prepared[p].is_some() {
                    return None;
                }
                let seq = replay(&state.logs[p]).high + 1;
                next.logs[p].push(Rec::Direct { seq });
                next.txn.prepared[p] = Some(true);
                if next.txn.prepared.iter().all(Option::is_some) {
                    next.txn.outcome = Some(true);
                }
            }
            Action::Decide => {
                let t = state.txn;
                if t.crashed || t.decided || !t.prepared.iter().all(Option::is_some) {
                    return None;
                }
                next.txn.decided = true;
                if t.decision.is_none() {
                    let commit = t.prepared.iter().all(|p| *p == Some(true));
                    next.txn.decision = Some(commit);
                    next.txn.decisions_created += 1;
                    next.txn.outcome = next.txn.outcome.or(Some(commit));
                }
            }
            Action::CoordinatorCrash => {
                if state.txn.crashed || state.txn.intent_removed {
                    return None;
                }
                next.txn.crashed = true;
            }
            Action::Deadline => {
                if !state.txn.crashed || !state.txn.intent_written || state.txn.deadline {
                    return None;
                }
                next.txn.deadline = true;
            }
            Action::AbortAfterDeadline => {
                let t = state.txn;
                if !t.deadline || t.decision.is_some() || t.decisions_created >= 2 {
                    return None;
                }
                next.txn.decision = Some(false);
                next.txn.decisions_created += 1;
                next.txn.outcome = t.outcome.or(Some(false));
            }
            Action::ResolveTxn(p) => {
                let decision = state.txn.decision?;
                if !unresolved(&state.logs[p]) {
                    return None;
                }
                next.logs[p].push(Rec::Resolve { commit: decision });
            }
            Action::RemoveIntent => {
                let t = state.txn;
                if t.crashed
                    || !t.decided
                    || t.intent.is_none()
                    || t.decision.is_none()
                    || state.logs.iter().any(|log| unresolved(log))
                {
                    return None;
                }
                next.txn.intent = None;
                next.txn.intent_removed = true;
            }
            Action::RemoveDecision => {
                if state.txn.crashed || !state.txn.intent_removed {
                    return None;
                }
                next.txn.decision?;
                next.txn.decision = None;
            }
            Action::ReadHead(p) => {
                if state.reader.heads[p].is_some() || state.reader.served.is_some() {
                    return None;
                }
                next.reader.heads[p] = Some(state.logs[p].len());
            }
            Action::Close(q) => {
                if self.needs_closure(state) != Some(q) {
                    return None;
                }
                // The other partition must hold the Prepare: a commit decision
                // follows every participant's accepted Prepare.
                // Bounded without a counter: heads only advance, and the new
                // prefix holds the Prepare.
                next.reader.heads[q] = Some(state.logs[q].len());
                next.closed = true;
            }
            Action::ReadDecision => {
                if state.reader.decision.is_some() || !self.needs_resolution(state) {
                    return None;
                }
                next.reader.decision = Some(match state.txn.decision {
                    None => Seen::Absent,
                    Some(false) => Seen::Abort,
                    Some(true) => Seen::Commit,
                });
            }
            Action::ReadIntent => {
                if state.reader.decision.is_none() || state.reader.intent.is_some() {
                    return None;
                }
                let present = state.txn.intent.is_some();
                if present {
                    next.reader.intent = Some(true);
                } else {
                    // The records are gone, so every Prepare was resolved: read
                    // those logs again at their current heads.
                    // Bounded without a counter: no Prepare follows the
                    // removal, and the new prefixes hold the Resolves.
                    next.reread = true;
                    next.reader.decision = None;
                    for p in 0..2 {
                        let h = state.reader.heads[p]?;
                        if unresolved(&state.logs[p][..h]) {
                            next.reader.heads[p] = Some(state.logs[p].len());
                        }
                    }
                }
            }
            Action::Serve => {
                if state.reader.served.is_some() {
                    return None;
                }
                let views = [self.view(state, P)?, self.view(state, Q)?];
                next.read_resolved_prepare |= (0..2).any(|p| {
                    views[p].1
                        && replay(&state.logs[p][..state.reader.heads[p].unwrap_or(0)])
                            .prepared
                            .is_some()
                });
                next.torn_read |= views[P].1 != views[Q].1;
                // A direct row is committed by its own record; a prepared row
                // only by a commit decision.
                let committed = state.txn.outcome == Some(true) || self.direct_txn();
                next.bad_read |= (0..2).any(|p| {
                    let prefix = &state.logs[p][..state.reader.heads[p].unwrap_or(0)];
                    let position = data_positions(prefix).into_iter().max().unwrap_or(0);
                    views[p].0 != source(p, position) || (views[p].1 && !committed)
                });
                next.reader.served = Some(views);
            }
        }
        (next != *state).then_some(next)
    }
    fn properties(&self) -> Vec<Property<Self>> {
        let mut properties: Vec<Property<Self>> = vec![
            Property::always(
                "I10 each partition applies each source change once",
                |_, s: &State| {
                    s.logs.iter().all(|log| {
                        data_positions(log)
                            .iter()
                            .enumerate()
                            .all(|(i, p)| *p == i + 1)
                    })
                },
            ),
            Property::always("I2 committed positions have their data", |_, s: &State| {
                s.logs.iter().all(|log| {
                    let data = data_positions(log);
                    (1..=committed_position(log)).all(|p| data.contains(&p))
                })
            }),
            Property::always(
                "no stale-generation commit accepted on any partition log",
                |_, s: &State| !s.stale,
            ),
            Property::always("I9 per-table sequence order", |_, s: &State| {
                s.logs.iter().all(|log| seq_ordered(log))
            }),
            Property::always(
                "live-row multiplicity matches the source",
                |_, s: &State| {
                    (0..2).all(|p| {
                        let table = replay(&s.logs[p]);
                        let position = data_positions(&s.logs[p]).into_iter().max().unwrap_or(0);
                        table.visible() == source(p, position) && table.txn_rows <= 1
                    })
                },
            ),
            Property::always("readers see only committed state", |_, s: &State| {
                !s.bad_read
            }),
            Property::always(
                "one outcome per cross-partition transaction",
                |_, s: &State| {
                    s.logs.iter().all(|log| {
                        log.iter().all(|r| match r {
                            Rec::Resolve { commit } => s.txn.outcome == Some(*commit),
                            _ => true,
                        })
                    })
                },
            ),
            Property::always(
                "cross-partition transaction atomic for resolving readers",
                |_, s: &State| !s.torn_read,
            ),
            Property::always("a takeover of P never blocks Q", |_, s: &State| {
                !s.q_blocked
            }),
            Property::eventually(
                "all partitions can finish their source prefix",
                |m, s: &State| m.finished(s),
            ),
            Property::sometimes("two partition writers both commit", |_, s: &State| {
                s.logs.iter().all(|log| committed_position(log) > 0)
            }),
            Property::sometimes("lost race retried unchanged", |_, s: &State| s.unchanged),
            Property::sometimes("fenced old owner refused", |_, s: &State| s.fenced),
            Property::sometimes(
                "Q commits after P takeover with zero lost races",
                |_, s: &State| {
                    s.took_over && s.writers[Q].committed_after_takeover && !s.q_lost_after_takeover
                },
            ),
            Property::sometimes("unknown CAS resolved from head", |_, s: &State| {
                s.resolved & 1 != 0
            }),
            Property::sometimes("unknown absent CAS resolved from head", |_, s: &State| {
                s.resolved & 2 != 0
            }),
            Property::sometimes("crash restart and source recovery", |_, s: &State| {
                s.recovered
            }),
            Property::sometimes(
                "cross-partition transaction committed in both partitions",
                |_, s: &State| s.logs.iter().all(|log| replay(log).txn_rows == 1),
            ),
            Property::sometimes(
                "takeover fences a Prepare and the transaction aborts",
                |_, s: &State| {
                    s.txn.prepared.contains(&Some(false))
                        && s.txn.outcome == Some(false)
                        && s.logs.iter().all(|log| !unresolved(log))
                },
            ),
            Property::sometimes(
                "crashed coordinator's transaction finished by another process",
                |_, s: &State| {
                    s.txn.crashed
                        && s.txn.outcome == Some(false)
                        && s.logs
                            .iter()
                            .any(|log| log.contains(&Rec::Resolve { commit: false }))
                        && s.logs.iter().all(|log| !unresolved(log))
                },
            ),
        ];
        if self.reads() {
            properties.extend([
                Property::sometimes("replica reads match", |_, s: &State| {
                    s.reader.served.is_some() && !s.bad_read && !s.torn_read
                }),
                Property::sometimes(
                    "reader resolves a pending Prepare from the decision",
                    |_, s: &State| s.read_resolved_prepare && !s.torn_read,
                ),
                Property::sometimes(
                    "reader reads a partition again to close over the transaction",
                    |_, s: &State| s.closed && s.reader.served.is_some() && !s.torn_read,
                ),
                Property::sometimes(
                    "reader reads again after the transaction's records are removed",
                    |_, s: &State| s.reread && s.reader.served.is_some(),
                ),
            ]);
        }
        if self.bound > 1 {
            properties.push(Property::sometimes(
                "replacement resumes committed partition position",
                |_, s: &State| {
                    let log = &s.logs[P];
                    log.iter().any(|r| {
                        matches!(
                            r,
                            Rec::Data {
                                generation: 1,
                                position: 1,
                                ..
                            }
                        )
                    }) && log.iter().any(|r| {
                        matches!(
                            r,
                            Rec::Data {
                                generation: 2,
                                position: 2,
                                ..
                            }
                        )
                    })
                },
            ));
        }
        properties
    }
    fn format_action(&self, action: &Action) -> String {
        match action {
            Action::Buffer(i) => {
                format!("instance {i} reads its log head and buffers the next source change")
            }
            Action::Publish(i, lost) => format!(
                "instance {i} exact-base CAS on its partition log{}: {}",
                if *lost { " (response lost)" } else { "" },
                if self.split_position() {
                    "data only"
                } else {
                    "data and source position"
                }
            ),
            Action::UnknownNotApplied(i) => {
                format!("instance {i} CAS response lost (not applied)")
            }
            Action::Resolve(i) => format!("instance {i} resolves its unknown CAS from the log"),
            Action::Retry(i) => {
                format!("instance {i} lost a race: reads the winners and retries or re-plans")
            }
            Action::Position(i) => {
                format!("instance {i} commits its source position in a separate record")
            }
            Action::Crash(i) => format!("instance {i} crashes"),
            Action::Restart(i) => {
                format!("instance {i} restarts and recovers from its partition log")
            }
            Action::Takeover => {
                if self.one_lease() {
                    "instance 2 takes the one lease for P: raises the generation in every partition log".into()
                } else {
                    "instance 2 takes P's lease: head commit on P's log raises P's generation"
                        .into()
                }
            }
            Action::Intent => "coordinator writes the intent naming each log's generation".into(),
            Action::Prepare(p) => format!("coordinator Prepares on {}'s log", name(*p)),
            Action::Direct(p) => format!(
                "coordinator commits the transaction's row on {}'s log, with no intent or decision",
                name(*p)
            ),
            Action::Decide => "coordinator creates the decision (create-if-absent)".into(),
            Action::CoordinatorCrash => "coordinator crashes".into(),
            Action::Deadline => "the transaction's deadline passes".into(),
            Action::AbortAfterDeadline => {
                "any process creates an abort decision after the deadline".into()
            }
            Action::ResolveTxn(p) => {
                format!("any process Resolves {}'s log from the decision", name(*p))
            }
            Action::RemoveIntent => "coordinator removes the intent".into(),
            Action::RemoveDecision => "coordinator removes the decision".into(),
            Action::ReadHead(p) => format!("replica reads {}'s log head", name(*p)),
            Action::Close(p) => format!(
                "replica reads {}'s log head again: the transaction shows in the other partition",
                name(*p)
            ),
            Action::ReadDecision => "reader reads the decision".into(),
            Action::ReadIntent => "reader reads the intent".into(),
            Action::Serve => {
                if self.resolving_reader() {
                    "reader serves, with pending Prepares resolved".into()
                } else {
                    "reader serves, ignoring pending Prepares".into()
                }
            }
        }
    }
    fn format_step(&self, before: &State, action: Action) -> Option<String> {
        let s = self.next_state(before, action)?;
        Some(crate::explorer::summary(&[
            format!(
                "heads: P {} g{}, Q {} g{}; committed positions P {} Q {}",
                s.logs[P].len(),
                generation(&s.logs[P]),
                s.logs[Q].len(),
                generation(&s.logs[Q]),
                committed_position(&s.logs[P]),
                committed_position(&s.logs[Q]),
            ),
            format!(
                "rows: P {:?} Q {:?}; transaction rows P {} Q {}",
                replay(&s.logs[P]).visible(),
                replay(&s.logs[Q]).visible(),
                replay(&s.logs[P]).txn_rows,
                replay(&s.logs[Q]).txn_rows,
            ),
            format!(
                "intent {:?}; decision {:?}; outcome {:?}",
                s.txn.intent, s.txn.decision, s.txn.outcome
            ),
            format!(
                "replica heads {:?}, decision {:?}, intent {:?}, served {:?}",
                s.reader.heads, s.reader.decision, s.reader.intent, s.reader.served
            ),
            crate::explorer::flags(&[
                ("stale commit", s.stale),
                ("Q blocked by takeover", s.q_blocked),
                ("torn read", s.torn_read),
                ("bad read", s.bad_read),
                ("old owner fenced", s.fenced),
                ("unchanged retry", s.unchanged),
                ("recovered", s.recovered),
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
            lines.push(format!(
                "rows {:?}; position {}",
                replay(log).visible(),
                committed_position(log)
            ));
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
                    format!("coordinator prepared {:?}", s.txn.prepared),
                ],
                Tone::Staged,
            ),
            (
                "REPLICA / READER".into(),
                vec![
                    format!("heads read {:?}", s.reader.heads),
                    format!(
                        "decision read {:?}; intent read {:?}",
                        s.reader.decision, s.reader.intent
                    ),
                    format!("served {:?}", s.reader.served),
                ],
                if s.torn_read || s.bad_read {
                    Tone::Bad
                } else {
                    Tone::Actor
                },
            ),
        ];
        let mut events = vec![];
        for (before, action, after) in steps(path) {
            let writer_log = |i: usize| 4 + before.writers[i].partition;
            let (lane, to) = match action {
                Action::Buffer(i)
                | Action::Publish(i, _)
                | Action::UnknownNotApplied(i)
                | Action::Resolve(i)
                | Action::Retry(i)
                | Action::Position(i)
                | Action::Restart(i) => (i, Some(writer_log(i))),
                Action::Crash(i) => (i, None),
                Action::Takeover => (2, Some(4)),
                Action::Prepare(p) | Action::Direct(p) | Action::ResolveTxn(p) => (3, Some(4 + p)),
                Action::Intent
                | Action::Decide
                | Action::CoordinatorCrash
                | Action::Deadline
                | Action::AbortAfterDeadline
                | Action::RemoveIntent
                | Action::RemoveDecision
                | Action::ReadDecision
                | Action::ReadIntent => (3, None),
                Action::ReadHead(p) | Action::Close(p) => (6, Some(4 + p)),
                Action::Serve => (6, None),
            };
            let reader_step = matches!(action, Action::ReadDecision | Action::ReadIntent);
            let label = format!(
                "{} [P {} -> {}, Q {} -> {}]",
                self.format_action(&action),
                before.logs[P].len(),
                after.logs[P].len(),
                before.logs[Q].len(),
                after.logs[Q].len()
            );
            let mut event = Event::on(if reader_step { 6 } else { lane }, label);
            if let Some(to) = to {
                event = event.to(to);
            }
            if matches!(action, Action::Crash(_) | Action::CoordinatorCrash) {
                event = event.tone(Tone::Bad);
            }
            events.push(event.breaking(&crate::explorer::broken(self, &before, &after)));
        }
        Some(state_and_trace(
            &boxes,
            &Timeline {
                lanes: vec![
                    "P owner".into(),
                    "Q owner".into(),
                    "P replacement".into(),
                    "coordinator".into(),
                    "P log".into(),
                    "Q log".into(),
                    "replica / reader".into(),
                ],
                events,
            },
        ))
    }
}
fn name(p: usize) -> &'static str {
    if p == P { "P" } else { "Q" }
}
