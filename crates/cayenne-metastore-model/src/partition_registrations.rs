// Copyright 2024-2026 The Spice.ai OSS Authors
// SPDX-License-Identifier: Apache-2.0

//! Partition registrations on the dataset log by partition writers that do
//! not hold the dataset log's lease. The dataset log D has one lease holder H
//! (instance 0, generation 1), which commits its own records by exact-base
//! CAS; H also writes partition Q at Q's generation 1, so its first record
//! registers Q. Instance 1 writes P at P's generation 1; instance 2 takes P or
//! Q over once at generation 2. A partition writer registers its partition by
//! following D, running the registration guard on the state it read (refused
//! below the partition's stored writer generation; same partition and folder
//! at the same or a higher generation is already registered), and appending
//! `AddPartition` at the head it read by exact-base CAS without changing D's
//! lease (`headlog::append`); a lost race follows again. Every writer derives
//! a partition's log folder from its values, so folders always agree and the
//! folder guard has nothing to refuse here.
//!
//! H's record that loses its base is classified as the head log does: `Fenced`
//! when the head's lease moved past H's, otherwise `Rejected`. On `Rejected`,
//! H reads the records that took its base; when each only registers
//! partitions and none registers a partition H's own record registers, H
//! applies them and commits the same record on top (`publish_buffers`); a
//! conflicting registration sends H to read its log back (`Unresolved`), and
//! any other winner steps H down as before. A lost response is resolved from
//! the log: an accepted record whose head has moved on applies the suffix
//! after it before H uses the head as a base (fixed in 4fa5e01974). H may
//! publish one checkpoint of its state at its head, crash once, and reopen from
//! the checkpoint plus the log after it. In `dataset-takeover` modes instance
//! 3 takes D over once (raising its lease) and commits one record of its own.
use stateright::{Model, Property};

const P: usize = 0;
const Q: usize = 1;
/// The dataset-log lease holder.
const H: usize = 0;
/// The registrants: P's first writer, and the instance that takes P or Q over.
const A: usize = 1;
const B: usize = 2;

#[derive(Clone, Debug)]
pub(crate) struct Protocol {
    mode: String,
    bound: usize,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
enum Rec {
    /// A partition writer's registration, appended without D's lease.
    Reg { partition: usize, generation: usize },
    /// A record of D's lease holder `by` (H, or the instance that took D
    /// over): `k`-th record, drawing `seq` on the parent table, optionally
    /// registering a partition it writes.
    Own {
        by: usize,
        k: usize,
        seq: usize,
        reg: Option<(usize, usize)>,
    },
    /// D's lease taken over: the head's lease rises to 2.
    Takeover,
}
fn rec_label(r: Rec) -> String {
    match r {
        Rec::Reg {
            partition,
            generation,
        } => format!("AddPartition {} g{generation} (appended)", name(partition)),
        Rec::Own { by, k, seq, reg } => format!(
            "instance {by} record #{k} seq {seq}{}",
            reg.map_or(String::new(), |(p, g)| format!(
                " + AddPartition {} g{g}",
                name(p)
            ))
        ),
        Rec::Takeover => "dataset lease takeover -> g2".into(),
    }
}
fn lease(log: &[Rec]) -> usize {
    if log.contains(&Rec::Takeover) { 2 } else { 1 }
}
/// The dataset state a prefix of D replays to.
#[derive(Clone, Debug, Default, PartialEq, Eq, Hash)]
struct DState {
    /// Each partition's registered writer generation.
    regs: [Option<usize>; 2],
    /// The parent table's sequence high.
    high: usize,
    /// Records of the lease holders that applied, as (by, k).
    accepted: Vec<(usize, usize)>,
    /// A registration applied below the partition's registered generation.
    below: bool,
}
impl DState {
    fn admits_reg(&self, guard: bool, partition: usize, generation: usize) -> bool {
        !guard || self.regs[partition].is_none_or(|g| generation >= g)
    }
    fn register(&mut self, partition: usize, generation: usize) {
        self.below |= self.regs[partition].is_some_and(|g| generation < g);
        self.regs[partition] = Some(self.regs[partition].map_or(generation, |g| g.max(generation)));
    }
    /// Apply one record as replay does: a record whose guard fails is
    /// refused whole and leaves the state as it was.
    fn apply(&mut self, guard: bool, r: Rec) {
        match r {
            Rec::Reg {
                partition,
                generation,
            } => {
                if self.admits_reg(guard, partition, generation) {
                    self.register(partition, generation);
                }
            }
            Rec::Own { by, k, seq, reg } => {
                if seq <= self.high || reg.is_some_and(|(p, g)| !self.admits_reg(guard, p, g)) {
                    return;
                }
                self.high = seq;
                if let Some((p, g)) = reg {
                    self.register(p, g);
                }
                self.accepted.push((by, k));
            }
            Rec::Takeover => (),
        }
    }
}
fn replay(guard: bool, log: &[Rec]) -> DState {
    let mut s = DState::default();
    for r in log {
        s.apply(guard, *r);
    }
    s
}
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
enum Stop {
    Running,
    /// Stepped down: another writer's record took the base.
    Fenced,
    /// Reads its log back before accepting another change.
    Unresolved,
    Crashed,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
struct Pending {
    rec: Rec,
    base: usize,
    /// The response was lost: the outcome is read from the log.
    unknown: bool,
}
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct Holder {
    /// Its state, with its pending record already applied.
    state: DState,
    /// The head it last observed (the log length).
    base: usize,
    next: usize,
    pending: Option<Pending>,
    stop: Stop,
    acked: Vec<usize>,
}
/// What a registrant was told.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
enum Told {
    Registered,
    Refused,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
struct Registrant {
    partition: usize,
    generation: usize,
    /// The head it read and the state there.
    observed: Option<usize>,
    told: Option<Told>,
}
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
#[expect(
    clippy::struct_excessive_bools,
    reason = "Independent protocol facts, witnesses and violations"
)]
pub(crate) struct State {
    log: Vec<Rec>,
    /// Each partition's own lease generation.
    leases: [usize; 2],
    h: Holder,
    /// A registrant that has not started is `None`.
    registrants: [Option<Registrant>; 3],
    /// Instance 3: D taken over and its one record committed.
    dataset_took_over: bool,
    other_committed: bool,
    /// The checkpoint: the head it covers and the state it holds.
    checkpoint: Option<(usize, DState)>,
    crashed: bool,
    unknown_used: bool,
    /// Registrations missing from a reopened holder's state.
    lost_after_reopen: bool,
    fenced_by_registration: bool,
    stale_told_registered: bool,
    stale_appended: bool,
    rebased: bool,
    overtaken: bool,
    conflict_reopened: bool,
    reopened_from_checkpoint: bool,
    refused_stale: bool,
    /// P's first writer followed while it still held P at g1.
    followed_holding: bool,
    /// ... and was refused by the guard once a newer registration landed.
    refused_after_following: bool,
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Action {
    Plan,
    Publish(bool),
    UnknownNotApplied,
    ResolveUnknown,
    Checkpoint,
    Crash,
    Reopen,
    Start(usize),
    TakePartition(usize),
    Follow(usize),
    Decide(usize),
    Append(usize),
    TakeDataset,
    OtherCommit,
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
    fn guard(&self) -> bool {
        !self.has("no-registration-guard")
    }
    fn dataset_takeover(&self) -> bool {
        self.has("dataset-takeover") || self.has("any-lost-race")
    }
    fn stale_property(&self) -> bool {
        self.has("stale-owner-registers")
    }
    fn replay(&self, log: &[Rec]) -> DState {
        replay(self.guard(), log)
    }
    /// H's record lost its base (`Rejected`): rebase over registrations, read
    /// the log back on a conflicting one, or step down.
    fn lost_race(&self, s: &State, next: &mut State) {
        let Some(pending) = s.h.pending else {
            return;
        };
        let winners = &s.log[pending.base..];
        let registrations_only = winners.iter().all(|r| matches!(r, Rec::Reg { .. }));
        if self.has("no-rebase")
            || !(registrations_only || self.has("any-lost-race-registration-only"))
        {
            next.fenced_by_registration |= registrations_only;
            next.h.stop = Stop::Fenced;
            next.h.pending = None;
            return;
        }
        let Rec::Own { reg: ours, .. } = pending.rec else {
            return;
        };
        let conflict = winners.iter().any(|r| match (r, ours) {
            (Rec::Reg { partition, .. }, Some((p, _))) => *partition == p,
            _ => false,
        });
        if conflict && !self.has("no-conflict-check") {
            next.h.stop = Stop::Unresolved;
            next.h.pending = None;
            next.conflict_reopened = true;
            return;
        }
        if !self.has("rebase-without-applying") {
            for r in winners {
                next.h.state.apply(self.guard(), *r);
            }
        }
        next.rebased = true;
        next.h.base = s.log.len();
        if let Some(p) = next.h.pending.as_mut() {
            p.base = s.log.len();
        }
    }
    /// H's pending record is accepted at `at` of `log`: apply what landed
    /// after it before using the head as a base.
    fn accept(&self, log: &[Rec], next: &mut State, at: usize) {
        let Some(pending) = next.h.pending else {
            return;
        };
        let Rec::Own { k, .. } = pending.rec else {
            return;
        };
        next.h.pending = None;
        next.h.acked.push(k);
        next.h.next = k + 1;
        let suffix = &log[at + 1..];
        next.overtaken |= !suffix.is_empty();
        if suffix.iter().any(|r| !matches!(r, Rec::Reg { .. }))
            && !self.has("any-lost-race-registration-only")
        {
            // Only this writer commits anything else under its lease: read
            // the log back.
            next.h.stop = Stop::Unresolved;
            return;
        }
        if !self.has("accepted-without-suffix") {
            for r in suffix {
                next.h.state.apply(self.guard(), *r);
            }
        }
        next.h.base = log.len();
    }
}
impl Model for Protocol {
    type State = State;
    type Action = Action;
    fn init_states(&self) -> Vec<State> {
        vec![State {
            log: vec![],
            leases: [1, 1],
            h: Holder {
                state: DState::default(),
                base: 0,
                next: 1,
                pending: None,
                stop: Stop::Running,
                acked: vec![],
            },
            registrants: [None; 3],
            dataset_took_over: false,
            other_committed: false,
            checkpoint: None,
            crashed: false,
            unknown_used: false,
            lost_after_reopen: false,
            fenced_by_registration: false,
            stale_told_registered: false,
            stale_appended: false,
            rebased: false,
            overtaken: false,
            conflict_reopened: false,
            reopened_from_checkpoint: false,
            refused_stale: false,
            followed_holding: false,
            refused_after_following: false,
        }]
    }
    fn actions(&self, s: &State, actions: &mut Vec<Action>) {
        actions.extend([
            Action::Plan,
            Action::Publish(false),
            Action::Publish(true),
            Action::UnknownNotApplied,
            Action::ResolveUnknown,
            Action::Checkpoint,
            Action::Crash,
            Action::Reopen,
            Action::Start(A),
            Action::TakePartition(P),
            Action::TakePartition(Q),
        ]);
        for i in [A, B] {
            actions.extend([Action::Follow(i), Action::Decide(i), Action::Append(i)]);
        }
        if self.dataset_takeover() {
            actions.extend([Action::TakeDataset, Action::OtherCommit]);
        }
        crate::prune_for_simulation(self, s, actions);
    }
    #[expect(
        clippy::too_many_lines,
        reason = "One match arm per protocol step keeps the steps side by side"
    )]
    fn next_state(&self, s: &State, action: Action) -> Option<State> {
        let mut next = s.clone();
        let running = s.h.stop == Stop::Running;
        match action {
            Action::Plan => {
                if !running || s.h.pending.is_some() || s.h.next > self.bound {
                    return None;
                }
                // H writes Q at generation 1 until Q is taken over; its first
                // record registers Q unless Q is registered already.
                let reg = (s.h.next == 1 && s.leases[Q] == 1 && s.h.state.regs[Q].is_none())
                    .then_some((Q, 1));
                let rec = Rec::Own {
                    by: H,
                    k: s.h.next,
                    seq: s.h.state.high + 1,
                    reg,
                };
                next.h.state.apply(self.guard(), rec);
                next.h.pending = Some(Pending {
                    rec,
                    base: s.h.base,
                    unknown: false,
                });
            }
            Action::Publish(lost) => {
                let pending = s.h.pending?;
                if !running || pending.unknown || (lost && s.unknown_used) {
                    return None;
                }
                if lease(&s.log[..pending.base.min(s.log.len())]) > 1 {
                    // The head this record was prepared on names a newer
                    // lease: the head log refuses to prepare it.
                    next.h.stop = Stop::Fenced;
                    next.h.pending = None;
                } else if pending.base == s.log.len() {
                    next.log.push(pending.rec);
                    if lost {
                        next.unknown_used = true;
                        next.h.pending.as_mut()?.unknown = true;
                    } else {
                        let log = next.log.clone();
                        self.accept(&log, &mut next, pending.base);
                    }
                } else if lease(&s.log) > 1 {
                    next.h.stop = Stop::Fenced;
                    next.h.pending = None;
                } else {
                    self.lost_race(s, &mut next);
                }
            }
            Action::UnknownNotApplied => {
                let pending = s.h.pending?;
                if !running || pending.unknown || s.unknown_used || pending.base != s.log.len() {
                    return None;
                }
                next.unknown_used = true;
                next.h.pending.as_mut()?.unknown = true;
            }
            Action::ResolveUnknown => {
                let pending = s.h.pending?;
                if !running || !pending.unknown {
                    return None;
                }
                // Classified from the log: accepted takes precedence over a
                // moved lease, as `classify` does.
                if s.log.get(pending.base) == Some(&pending.rec) {
                    self.accept(&s.log, &mut next, pending.base);
                } else if s.log.len() == pending.base {
                    // Not landed and the base is still the head: the same
                    // bytes may be sent again.
                    next.h.pending.as_mut()?.unknown = false;
                } else if lease(&s.log) > 1 {
                    next.h.stop = Stop::Fenced;
                    next.h.pending = None;
                } else {
                    next.h.pending.as_mut()?.unknown = false;
                    self.lost_race(s, &mut next);
                }
            }
            Action::Checkpoint => {
                // Published with a head commit: only by the holder of the
                // current head, between records.
                if !running
                    || s.h.pending.is_some()
                    || s.checkpoint.is_some()
                    || s.h.base != s.log.len()
                    || lease(&s.log) > 1
                {
                    return None;
                }
                next.checkpoint = Some((s.h.base, s.h.state.clone()));
            }
            Action::Crash => {
                if s.crashed || s.h.stop == Stop::Crashed {
                    return None;
                }
                next.crashed = true;
                next.h.stop = Stop::Crashed;
                next.h.pending = None;
            }
            Action::Reopen => {
                if running || lease(&s.log) > 1 {
                    return None;
                }
                // From the checkpoint, then the log after it.
                let (from, mut state) = s.checkpoint.clone().unwrap_or((0, DState::default()));
                for r in &s.log[from..] {
                    state.apply(self.guard(), *r);
                }
                let full = self.replay(&s.log);
                next.lost_after_reopen |= (0..2).any(|p| state.regs[p] != full.regs[p]);
                next.reopened_from_checkpoint |= s.checkpoint.is_some();
                next.h.next = s
                    .log
                    .iter()
                    .filter_map(|r| match r {
                        Rec::Own { by: H, k, .. } => Some(*k + 1),
                        _ => None,
                    })
                    .max()
                    .unwrap_or(1)
                    .max(s.h.next);
                next.h.state = state;
                next.h.base = s.log.len();
                next.h.pending = None;
                next.h.stop = Stop::Running;
            }
            Action::Start(i) => {
                if i != A || s.registrants[A].is_some() {
                    return None;
                }
                next.registrants[A] = Some(Registrant {
                    partition: P,
                    generation: 1,
                    observed: None,
                    told: None,
                });
            }
            Action::TakePartition(p) => {
                if s.registrants[B].is_some() {
                    return None;
                }
                next.leases[p] = 2;
                next.registrants[B] = Some(Registrant {
                    partition: p,
                    generation: 2,
                    observed: None,
                    told: None,
                });
            }
            Action::Follow(i) => {
                let r = s.registrants[i]?;
                if r.told.is_some() || r.observed.is_some() {
                    return None;
                }
                if let Some(reg) = next.registrants[i].as_mut() {
                    reg.observed = Some(s.log.len());
                }
                next.followed_holding |= i == A && s.leases[P] == 1;
            }
            Action::Decide(i) => {
                let r = s.registrants[i]?;
                let observed = r.observed?;
                if r.told.is_some() {
                    return None;
                }
                let state = self.replay(&s.log[..observed]);
                let told = if !state.admits_reg(self.guard(), r.partition, r.generation) {
                    Told::Refused
                } else if state.regs[r.partition].is_some() {
                    Told::Registered
                } else {
                    return None;
                };
                // Told registered from a head that registers the partition
                // above this writer's generation: the partition was taken from it.
                next.stale_told_registered |= told == Told::Registered
                    && state.regs[r.partition].is_some_and(|g| g > r.generation);
                next.refused_stale |= told == Told::Refused;
                next.refused_after_following |=
                    told == Told::Refused && i == A && s.followed_holding;
                if let Some(reg) = next.registrants[i].as_mut() {
                    reg.told = Some(told);
                }
            }
            Action::Append(i) => {
                let r = s.registrants[i]?;
                let observed = r.observed?;
                if r.told.is_some() {
                    return None;
                }
                let state = self.replay(&s.log[..observed]);
                if !state.admits_reg(self.guard(), r.partition, r.generation)
                    || state.regs[r.partition].is_some()
                {
                    return None;
                }
                if observed == s.log.len() {
                    next.stale_appended |= r.generation < s.leases[r.partition];
                    next.log.push(Rec::Reg {
                        partition: r.partition,
                        generation: r.generation,
                    });
                    if let Some(reg) = next.registrants[i].as_mut() {
                        reg.told = Some(Told::Registered);
                    }
                } else if let Some(reg) = next.registrants[i].as_mut() {
                    // Rejected: follow the log again.
                    reg.observed = None;
                }
            }
            Action::TakeDataset => {
                if !self.dataset_takeover() || s.dataset_took_over {
                    return None;
                }
                next.dataset_took_over = true;
                next.log.push(Rec::Takeover);
            }
            Action::OtherCommit => {
                if !s.dataset_took_over || s.other_committed {
                    return None;
                }
                next.other_committed = true;
                let state = self.replay(&s.log);
                next.log.push(Rec::Own {
                    by: 3,
                    k: 1,
                    seq: state.high + 1,
                    reg: None,
                });
            }
        }
        (next != *s).then_some(next)
    }
    fn properties(&self) -> Vec<Property<Self>> {
        let mut properties: Vec<Property<Self>> = vec![
            Property::always(
                "no registration lost: a reopened holder holds every accepted registration",
                |_, s: &State| !s.lost_after_reopen,
            ),
            Property::always(
                "every checkpoint holds every record up to its base",
                |m: &Self, s: &State| {
                    s.checkpoint.as_ref().is_none_or(|(at, state)| {
                        let replayed = m.replay(&s.log[..*at]);
                        state.regs == replayed.regs && state.high == replayed.high
                    })
                },
            ),
            Property::always(
                "the holder's state is its log's state at its base",
                |m: &Self, s: &State| {
                    s.h.stop != Stop::Running || s.h.pending.is_some() || {
                        let replayed = m.replay(&s.log[..s.h.base.min(s.log.len())]);
                        s.h.state.regs == replayed.regs && s.h.state.high == replayed.high
                    }
                },
            ),
            Property::always(
                "every acknowledged holder record applies at replay",
                |m: &Self, s: &State| {
                    let replayed = m.replay(&s.log);
                    s.h.acked
                        .iter()
                        .all(|k| replayed.accepted.contains(&(H, *k)))
                },
            ),
            Property::always("I9 parent-table sequence order", |_, s: &State| {
                let seqs: Vec<usize> = s
                    .log
                    .iter()
                    .filter_map(|r| match r {
                        Rec::Own { seq, .. } => Some(*seq),
                        _ => None,
                    })
                    .collect();
                seqs.windows(2).all(|w| w[0] < w[1])
            }),
            Property::always(
                "the dataset holder is never fenced by a registration",
                |_, s: &State| !s.fenced_by_registration,
            ),
            Property::always(
                "no registration accepted below the partition's registered generation",
                |m: &Self, s: &State| !m.replay(&s.log).below,
            ),
            Property::always(
                "no stale owner told its registration holds",
                |_, s: &State| !s.stale_told_registered,
            ),
            Property::sometimes(
                "holder rebases over a registration and commits",
                |_, s: &State| s.rebased && !s.h.acked.is_empty(),
            ),
            Property::sometimes("both partitions registered by appends", |_, s: &State| {
                s.log
                    .iter()
                    .filter(|r| matches!(r, Rec::Reg { .. }))
                    .count()
                    >= 2
            }),
            Property::sometimes("stale owner refused", |_, s: &State| s.refused_stale),
            Property::sometimes(
                "a writer that followed holding its partition is refused by a newer registration",
                |_, s: &State| s.refused_after_following,
            ),
            Property::sometimes(
                "conflicting registration sends the holder to read its log back",
                |_, s: &State| s.conflict_reopened && s.h.stop == Stop::Running,
            ),
            Property::sometimes(
                "accepted record overtaken by a registration, then checkpointed",
                |_, s: &State| s.overtaken && s.checkpoint.is_some(),
            ),
            Property::sometimes("holder reopens from its checkpoint", |_, s: &State| {
                s.reopened_from_checkpoint
            }),
            Property::sometimes(
                "unknown outcome with a registration after it, reopened from a checkpoint",
                |_, s: &State| s.overtaken && s.reopened_from_checkpoint,
            ),
        ];
        if self.dataset_takeover() {
            properties.push(Property::sometimes(
                "holder fenced by a dataset takeover",
                |_, s: &State| s.h.stop == Stop::Fenced && s.dataset_took_over,
            ));
        }
        if self.stale_property() {
            properties.push(Property::always(
                "a registration is appended only while its writer holds the partition",
                |_, s: &State| !s.stale_appended,
            ));
        }
        properties
    }
    fn format_action(&self, action: &Action) -> String {
        match action {
            Action::Plan => "dataset holder buffers its next record, applied to its state".into(),
            Action::Publish(lost) => format!(
                "dataset holder exact-base CAS on the dataset log{}",
                if *lost { " (response lost)" } else { "" }
            ),
            Action::UnknownNotApplied => "dataset holder CAS response lost (not applied)".into(),
            Action::ResolveUnknown => "dataset holder resolves its unknown CAS from the log".into(),
            Action::Checkpoint => {
                "dataset holder publishes a checkpoint of its state at its head".into()
            }
            Action::Crash => "dataset holder crashes".into(),
            Action::Reopen => {
                "dataset holder reopens from its checkpoint and the log after it".into()
            }
            Action::Start(i) => format!("instance {i} starts registering P at g1"),
            Action::TakePartition(p) => {
                format!(
                    "instance {B} takes {}'s lease at g2 and registers it",
                    name(*p)
                )
            }
            Action::Follow(i) => format!("instance {i} follows the dataset log"),
            Action::Decide(i) => {
                format!("instance {i} runs the registration guard: registered, or refused")
            }
            Action::Append(i) => {
                format!("instance {i} appends AddPartition at the head it read (exact-base CAS)")
            }
            Action::TakeDataset => "instance 3 takes the dataset log's lease over".into(),
            Action::OtherCommit => "instance 3 commits a record of its own".into(),
        }
    }
    fn format_step(&self, before: &State, action: Action) -> Option<String> {
        let s = self.next_state(before, action)?;
        let replayed = self.replay(&s.log);
        Some(crate::explorer::summary(&[
            format!(
                "dataset log {} records, lease g{}; replayed registrations {:?}",
                s.log.len(),
                lease(&s.log),
                replayed.regs
            ),
            format!(
                "holder {:?} base {} registrations {:?} acked {:?}",
                s.h.stop, s.h.base, s.h.state.regs, s.h.acked
            ),
            format!(
                "partition leases {:?}; checkpoint {:?}",
                s.leases, s.checkpoint
            ),
            crate::explorer::flags(&[
                ("rebased", s.rebased),
                ("overtaken", s.overtaken),
                ("lost after reopen", s.lost_after_reopen),
                ("fenced by a registration", s.fenced_by_registration),
                ("stale told registered", s.stale_told_registered),
                ("stale refused", s.refused_stale),
            ]),
        ]))
    }
    fn as_svg(&self, path: stateright::Path<State, Action>) -> Option<String> {
        use crate::explorer::{Event, Timeline, Tone, state_and_trace, steps};
        let s = path.last_state().clone();
        let mut lines: Vec<String> = s
            .log
            .iter()
            .enumerate()
            .map(|(k, r)| format!("{}: {}", k + 1, rec_label(*r)))
            .collect();
        lines.push(format!(
            "replayed registrations {:?}",
            self.replay(&s.log).regs
        ));
        let boxes = vec![
            (
                format!("DATASET LOG head {} g{}", s.log.len(), lease(&s.log)),
                lines,
                Tone::Live,
            ),
            (
                "DATASET HOLDER".into(),
                vec![
                    format!("{:?} at base {}", s.h.stop, s.h.base),
                    format!("registrations {:?}", s.h.state.regs),
                    format!("pending {:?}", s.h.pending.map(|p| rec_label(p.rec))),
                ],
                if s.lost_after_reopen {
                    Tone::Bad
                } else {
                    Tone::Actor
                },
            ),
            (
                "CHECKPOINT".into(),
                vec![format!(
                    "{:?}",
                    s.checkpoint.as_ref().map(|(at, st)| (at, st.regs))
                )],
                Tone::Staged,
            ),
        ];
        let mut events = vec![];
        for (before, action, after) in steps(path) {
            let (lane, to) = match action {
                Action::Plan | Action::Crash | Action::Reopen => (0, None),
                Action::Publish(_)
                | Action::UnknownNotApplied
                | Action::ResolveUnknown
                | Action::Checkpoint => (0, Some(4)),
                Action::Start(i) | Action::Follow(i) | Action::Decide(i) | Action::Append(i) => {
                    (i, Some(4))
                }
                Action::TakePartition(_) => (B, None),
                Action::TakeDataset | Action::OtherCommit => (3, Some(4)),
            };
            let mut event = Event::on(lane, self.format_action(&action));
            if let Some(to) = to {
                event = event.to(to);
            }
            if matches!(action, Action::Crash) {
                event = event.tone(Tone::Bad);
            }
            events.push(event.breaking(&crate::explorer::broken(self, &before, &after)));
        }
        Some(state_and_trace(
            &boxes,
            &Timeline {
                lanes: vec![
                    "dataset holder".into(),
                    "P's writer".into(),
                    "replacement".into(),
                    "dataset takeover".into(),
                    "dataset log".into(),
                ],
                events,
            },
        ))
    }
}
fn name(p: usize) -> &'static str {
    if p == P { "P" } else { "Q" }
}

/// What one action of a trace leaves, as a replay through the real dataset
/// log compares it. Partitions are 0 (P) and 1 (Q); generations are the
/// model's (1, or 2 after a takeover).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Step {
    pub action: String,
    /// `Plan` buffered a record that registers Q (the holder's first record).
    pub planned_registration: bool,
    /// The holder after the action: `running`, `fenced`, `unresolved` or
    /// `crashed`.
    pub holder: &'static str,
    /// The holder's record in flight, if any, and whether its response is lost.
    pub pending: Option<bool>,
    /// The holder's record that landed in the dataset log with this action.
    pub landed: bool,
    /// The holder's acknowledged records.
    pub acked: Vec<usize>,
    /// A registration a partition writer appended with this action.
    pub appended: Option<(usize, usize)>,
    /// Each registrant: the partition and generation it registers, and what
    /// it was told (`true` registered, `false` refused).
    pub registrants: [Option<(usize, usize, Option<bool>)>; 3],
    /// Each partition's registered writer generation, replaying the dataset
    /// log whole.
    pub registered: [Option<usize>; 2],
    /// The registrations in the holder's own state.
    pub holder_registered: [Option<usize>; 2],
    /// After a `Reopen`: the registrations the reopened holder holds.
    pub reopened: Option<[Option<usize>; 2]>,
    /// A reopen lost an accepted registration (the controls' failure).
    pub lost_after_reopen: bool,
    /// The checkpoint's registrations, once one is published.
    pub checkpoint: Option<[Option<usize>; 2]>,
}

/// Step `actions` through the model in `mode`, or `None` when one is not
/// enabled where it occurs.
#[must_use]
pub fn steps(mode: &str, bound: usize, actions: &[String]) -> Option<Vec<Step>> {
    let protocol = Protocol::new(mode, bound);
    let stepped = crate::debug_steps(&protocol, actions)?;
    Some(
        stepped
            .into_iter()
            .zip(actions)
            .map(|((before, after), action)| {
                let holder = match after.h.stop {
                    Stop::Running => "running",
                    Stop::Fenced => "fenced",
                    Stop::Unresolved => "unresolved",
                    Stop::Crashed => "crashed",
                };
                let landed = after.log.len() > before.log.len()
                    && matches!(after.log.last(), Some(Rec::Own { by: H, .. }));
                let appended = (after.log.len() > before.log.len())
                    .then(|| match after.log.last() {
                        Some(Rec::Reg {
                            partition,
                            generation,
                        }) => Some((*partition, *generation)),
                        _ => None,
                    })
                    .flatten();
                let planned_registration = action == "Plan"
                    && matches!(
                        after.h.pending,
                        Some(Pending {
                            rec: Rec::Own { reg: Some(_), .. },
                            ..
                        })
                    );
                let told = |r: &Option<Registrant>| {
                    r.map(|r| {
                        (
                            r.partition,
                            r.generation,
                            r.told.map(|t| t == Told::Registered),
                        )
                    })
                };
                let reopened = (action == "Reopen").then_some(after.h.state.regs);
                Step {
                    action: action.clone(),
                    planned_registration,
                    holder,
                    pending: after.h.pending.map(|p| p.unknown),
                    landed,
                    acked: after.h.acked.clone(),
                    appended,
                    registrants: [
                        told(&after.registrants[0]),
                        told(&after.registrants[1]),
                        told(&after.registrants[2]),
                    ],
                    registered: protocol.replay(&after.log).regs,
                    holder_registered: after.h.state.regs,
                    reopened,
                    lost_after_reopen: after.lost_after_reopen,
                    checkpoint: after.checkpoint.as_ref().map(|(_, state)| state.regs),
                }
            })
            .collect(),
    )
}
