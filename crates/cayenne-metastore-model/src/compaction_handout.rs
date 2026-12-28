// Copyright 2024-2026 The Spice.ai OSS Authors
// SPDX-License-Identifier: Apache-2.0

//! The publisher of a dataset hands its compactions out to other instances and
//! commits what they send back.
//!
//! One table, one publisher at a time, two workers. The head holds the live
//! files, the deletion vectors (DVs) on them and the retired files. The
//! publisher's claims on files and its holds on unnamed objects are in its
//! memory only: a takeover starts without them.
//!
//! - The publisher hands a worker two live files that no claim covers, claims
//!   them, and the worker captures the files' DVs. The claim can expire at any
//!   time, also while its worker still runs.
//! - The worker uploads its output, the inputs' visible rows, under a name of
//!   its own, and sends the swap. It can send the identical swap again.
//!   A worker can crash; its messages stay in flight.
//! - The publisher receives a swap: it answers at once when the head names the
//!   output (committed) or the output's object is missing (refused), and
//!   otherwise holds the output against the orphan sweep. It then commits the
//!   swap as one `ReplaceFiles`, accepted when every input is live and the DVs
//!   on the inputs are exactly the ones the output applied. Whether the claim
//!   still stands is not checked. An answer may never arrive.
//! - A worker deletes its output on a refusal, and keeps it on no answer.
//! - The orphan sweep deletes an object the head does not name and nothing
//!   holds. The age floor is left out, so it can run at any step.
//! - Beside this, an append adds a file, a position delete adds a DV to a live
//!   file, and a full rewrite replaces every live file. A takeover drops the
//!   claims, the holds and the swaps received or in flight.
//!
//! The properties: the visible rows equal the serial history's after every
//! step, and every live file's object exists. `work` adds one about wasted
//! work, not safety: with no expiry, takeover or full rewrite, no swap is
//! refused because another worker's swap took its inputs.
//!
//! Controls: `no-claims` hands out files another worker holds, and the first
//! two properties hold (the claims are not a safety rule); `work-no-claims`
//! does the same and fails the third. `no-input-guard` and
//! `no-applied-deletes-guard` each drop one of the commit's guards.
//! `sweep-ignores-hold` lets the sweep take the output of a received swap.
//! `delete-on-no-answer` lets a worker delete its output while it does not know
//! the outcome. `resend-refused` answers a swap that already landed by its
//! input guard alone, and the worker deletes a live output.
//!
//! Not modelled: the publisher's own record of unknown outcome
//! (`replace-in-place`), key tombstones (`replace-in-place-keyed`), and a commit
//! by a publisher that lost its lease, which the head's fence refuses
//! (`commits`).
use stateright::{Model, Property};

const WORKERS: u8 = 2;
/// Live files at the start, each holding one row, its id.
const FILES: u8 = 4;
/// Times the publisher hands work out.
const HANDOUTS: u8 = 3;
const SENDS: u8 = 2;

#[derive(Clone, Debug)]
pub(crate) struct Protocol {
    mode: String,
    /// How many disturbances a path may hold: an append, a delete, a full
    /// rewrite, an expiry, a crash, a takeover or a second send, each at most
    /// once (a second send once per worker's job).
    bound: u8,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
struct File {
    id: u8,
    rows: Vec<u8>,
}

/// A captured compaction, and the swap that carries it.
#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
struct Swap {
    worker: u8,
    inputs: Vec<u8>,
    /// The DVs the output applied: (file, row).
    applied: Vec<(u8, u8)>,
    output: File,
    claim_expired: bool,
    /// The publisher's term that handed the work out.
    term: u8,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct Job {
    swap: Swap,
    uploaded: bool,
    sends: u8,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
enum Answer {
    Committed,
    Refused,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
#[expect(
    clippy::struct_excessive_bools,
    reason = "independent finite-state protocol witnesses"
)]
pub(crate) struct State {
    live: Vec<File>,
    dvs: Vec<(u8, u8)>,
    retired: Vec<u8>,
    /// Ids of the outputs whose objects exist.
    objects: Vec<u8>,
    expected: Vec<u8>,
    next_id: u8,
    term: u8,
    /// The publisher's memory: (output, inputs).
    claims: Vec<(u8, Vec<u8>)>,
    /// Swaps the publisher received and holds the outputs of.
    received: Vec<Swap>,
    jobs: [Option<Job>; WORKERS as usize],
    /// Swaps in flight to the publisher.
    swaps: Vec<Swap>,
    /// Answers in flight: (worker, output, answer).
    answers: Vec<(u8, u8, Answer)>,
    handouts: u8,
    appends: u8,
    deletes: u8,
    rewrites: u8,
    expiries: u8,
    crashes: u8,
    resends: u8,
    // Witnesses.
    wasted_without_fault: bool,
    both_landed: bool,
    landings: u8,
    landed_after_expiry: bool,
    landed_after_takeover: bool,
    refused_after_expiry: bool,
    refused_for_delete: bool,
    landed_over_append: bool,
    resend_answered_committed: bool,
    crashed_output_swept: bool,
    crashed: Vec<u8>,
    /// `work`: the outputs refused so far; a later copy of one wastes nothing.
    refused: Vec<u8>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Action {
    HandOut(u8, u8, u8),
    Expire(usize),
    Upload(u8),
    Send(u8),
    Receive(usize),
    Commit(usize),
    Answered(usize),
    DeleteOutput(u8),
    Crash(u8),
    Sweep(u8),
    TakeOver,
    Append,
    Delete(u8, u8),
    FullRewrite,
}

impl Protocol {
    pub(crate) fn new(mode: &str, bound: usize) -> Self {
        Self {
            mode: mode.into(),
            bound: u8::try_from(bound).unwrap_or(u8::MAX),
        }
    }
    fn has(&self, word: &str) -> bool {
        self.mode.contains(word)
    }
    fn visible(state: &State) -> Vec<u8> {
        let mut rows: Vec<u8> = state
            .live
            .iter()
            .flat_map(|file| Self::rows_left(state, file))
            .collect();
        rows.sort_unstable();
        rows
    }
    fn rows_left(state: &State, file: &File) -> Vec<u8> {
        file.rows
            .iter()
            .filter(|row| !state.dvs.contains(&(file.id, **row)))
            .copied()
            .collect()
    }
    fn is_live(state: &State, id: u8) -> bool {
        state.live.iter().any(|file| file.id == id)
    }
    fn named(state: &State, id: u8) -> bool {
        Self::is_live(state, id) || state.retired.contains(&id)
    }
    fn dvs_on(state: &State, inputs: &[u8]) -> Vec<(u8, u8)> {
        let mut dvs: Vec<(u8, u8)> = state
            .dvs
            .iter()
            .filter(|(file, _)| inputs.contains(file))
            .copied()
            .collect();
        dvs.sort_unstable();
        dvs
    }
    fn commit(&self, s: &State, next: &mut State, swap: &Swap) {
        let inputs_live = swap.inputs.iter().all(|id| Self::is_live(s, *id));
        let same_deletes = Self::dvs_on(s, &swap.inputs) == swap.applied;
        let expired = swap.claim_expired;
        if (inputs_live || self.has("no-input-guard"))
            && (same_deletes || self.has("no-applied-deletes-guard"))
        {
            next.live.retain(|file| !swap.inputs.contains(&file.id));
            next.dvs.retain(|(file, _)| !swap.inputs.contains(file));
            next.retired.extend(&swap.inputs);
            next.retired.sort_unstable();
            next.retired.dedup();
            next.live.push(swap.output.clone());
            next.landings += 1;
            next.both_landed |= next.landings > 1;
            next.landed_after_expiry |= expired;
            next.landed_after_takeover |= swap.term < s.term;
            next.landed_over_append |= s.appends > 0;
            next.answers
                .push((swap.worker, swap.output.id, Answer::Committed));
        } else {
            let fault = expired || s.expiries > 0 || s.term > 0 || s.rewrites > 0;
            let first_answer = !s.refused.contains(&swap.output.id);
            next.wasted_without_fault |= !inputs_live && !fault && first_answer;
            if self.has("work") && first_answer {
                next.refused.push(swap.output.id);
                next.refused.sort_unstable();
            }
            next.refused_after_expiry |= !inputs_live && expired;
            next.refused_for_delete |= inputs_live;
            next.answers
                .push((swap.worker, swap.output.id, Answer::Refused));
        }
    }
}

impl Model for Protocol {
    type State = State;
    type Action = Action;

    fn init_states(&self) -> Vec<Self::State> {
        vec![State {
            live: (0..FILES).map(|id| File { id, rows: vec![id] }).collect(),
            dvs: Vec::new(),
            retired: Vec::new(),
            objects: Vec::new(),
            expected: (0..FILES).collect(),
            next_id: FILES,
            term: 0,
            claims: Vec::new(),
            received: Vec::new(),
            jobs: [None, None],
            swaps: Vec::new(),
            answers: Vec::new(),
            handouts: 0,
            appends: 0,
            deletes: 0,
            rewrites: 0,
            expiries: 0,
            crashes: 0,
            resends: 0,
            wasted_without_fault: false,
            both_landed: false,
            landings: 0,
            landed_after_expiry: false,
            landed_after_takeover: false,
            refused_after_expiry: false,
            refused_for_delete: false,
            landed_over_append: false,
            resend_answered_committed: false,
            crashed_output_swept: false,
            crashed: Vec::new(),
            refused: Vec::new(),
        }]
    }

    fn actions(&self, s: &Self::State, actions: &mut Vec<Self::Action>) {
        let disturbances =
            s.appends + s.deletes + s.rewrites + s.expiries + s.crashes + s.term + s.resends;
        let calm = disturbances >= self.bound;
        let free: Vec<u8> = s
            .live
            .iter()
            .map(|file| file.id)
            .filter(|id| {
                self.has("no-claims") || !s.claims.iter().any(|(_, inputs)| inputs.contains(id))
            })
            .collect();
        for worker in 0..WORKERS {
            match &s.jobs[usize::from(worker)] {
                None if s.handouts < HANDOUTS => {
                    // The publisher picks in listing order.
                    if let [first, second, ..] = free[..] {
                        actions.push(Action::HandOut(worker, first, second));
                    }
                }
                None => {}
                Some(job) => {
                    if !job.uploaded {
                        actions.push(Action::Upload(worker));
                    } else if job.sends == 0 || (job.sends < SENDS && !calm) {
                        actions.push(Action::Send(worker));
                    }
                    if self.has("delete-on-no-answer") && job.sends > 0 {
                        actions.push(Action::DeleteOutput(worker));
                    }
                    if s.crashes < 1 && !calm {
                        actions.push(Action::Crash(worker));
                    }
                }
            }
        }
        if s.expiries < 1 && !calm {
            actions.extend((0..s.claims.len()).map(Action::Expire));
        }
        actions.extend((0..s.swaps.len()).map(Action::Receive));
        actions.extend((0..s.received.len()).map(Action::Commit));
        for i in 0..s.answers.len() {
            actions.push(Action::Answered(i));
        }
        for &id in &s.objects {
            let held = s.received.iter().any(|swap| swap.output.id == id);
            if !Self::named(s, id) && (!held || self.has("sweep-ignores-hold")) {
                actions.push(Action::Sweep(id));
            }
        }
        if calm {
            return;
        }
        if s.term < 1 {
            actions.push(Action::TakeOver);
        }
        if s.appends < 1 {
            actions.push(Action::Append);
        }
        if s.deletes < 1 {
            for file in &s.live {
                actions.extend(
                    Self::rows_left(s, file)
                        .into_iter()
                        .map(|row| Action::Delete(file.id, row)),
                );
            }
        }
        if s.rewrites < 1 {
            actions.push(Action::FullRewrite);
        }
    }

    fn next_state(&self, s: &Self::State, action: Self::Action) -> Option<Self::State> {
        let mut next = s.clone();
        match action {
            Action::HandOut(worker, first, second) => {
                let inputs = vec![first, second];
                let output = File {
                    id: s.next_id,
                    rows: s
                        .live
                        .iter()
                        .filter(|file| inputs.contains(&file.id))
                        .flat_map(|file| Self::rows_left(s, file))
                        .collect(),
                };
                next.next_id += 1;
                next.handouts += 1;
                next.claims.push((output.id, inputs.clone()));
                next.jobs[usize::from(worker)] = Some(Job {
                    swap: Swap {
                        worker,
                        applied: Self::dvs_on(s, &inputs),
                        inputs,
                        output,
                        claim_expired: false,
                        term: s.term,
                    },
                    uploaded: false,
                    sends: 0,
                });
            }
            Action::Expire(i) => {
                next.expiries += 1;
                let (output, _) = next.claims.remove(i);
                let jobs = next.jobs.iter_mut().flatten().map(|job| &mut job.swap);
                for swap in jobs.chain(&mut next.swaps).chain(&mut next.received) {
                    swap.claim_expired |= swap.output.id == output;
                }
            }
            Action::Upload(worker) => {
                let job = next.jobs[usize::from(worker)].as_mut()?;
                job.uploaded = true;
                next.objects.push(job.swap.output.id);
            }
            Action::Send(worker) => {
                let job = next.jobs[usize::from(worker)].as_mut()?;
                job.sends += 1;
                next.resends += u8::from(job.sends > 1);
                next.swaps.push(job.swap.clone());
            }
            Action::Receive(i) => {
                let swap = next.swaps.remove(i);
                let id = swap.output.id;
                if Self::named(s, id) && !self.has("resend-refused") {
                    next.resend_answered_committed = true;
                    next.answers.push((swap.worker, id, Answer::Committed));
                } else if !s.objects.contains(&id) {
                    next.answers.push((swap.worker, id, Answer::Refused));
                } else if s.received.contains(&swap) {
                    // The copy already received answers for both.
                } else {
                    next.received.push(swap);
                }
            }
            Action::Commit(i) => {
                let swap = next.received.remove(i);
                next.claims.retain(|(output, _)| *output != swap.output.id);
                self.commit(s, &mut next, &swap);
            }
            Action::Answered(i) => {
                let (worker, output, answer) = next.answers.remove(i);
                let job = &mut next.jobs[usize::from(worker)];
                if job.as_ref().is_some_and(|j| j.swap.output.id == output) {
                    *job = None;
                    if answer == Answer::Refused {
                        next.objects.retain(|id| *id != output);
                    }
                }
            }
            Action::DeleteOutput(worker) => {
                let job = next.jobs[usize::from(worker)].take()?;
                next.objects.retain(|id| *id != job.swap.output.id);
            }
            Action::Crash(worker) => {
                next.crashes += 1;
                let job = next.jobs[usize::from(worker)].take()?;
                next.crashed.push(job.swap.output.id);
            }
            Action::Sweep(id) => {
                next.objects.retain(|object| *object != id);
                next.crashed_output_swept |= s.crashed.contains(&id);
            }
            Action::TakeOver => {
                next.term += 1;
                next.claims.clear();
                next.received.clear();
                next.swaps.clear();
                next.answers.clear();
            }
            Action::Append => {
                next.appends += 1;
                let id = s.next_id;
                next.next_id += 1;
                next.live.push(File { id, rows: vec![id] });
                next.objects.push(id);
                next.expected.push(id);
                next.expected.sort_unstable();
            }
            Action::Delete(file, row) => {
                next.deletes += 1;
                next.dvs.push((file, row));
                next.expected.retain(|r| *r != row);
            }
            Action::FullRewrite => {
                next.rewrites += 1;
                let id = s.next_id;
                next.next_id += 1;
                next.retired.extend(s.live.iter().map(|file| file.id));
                next.retired.sort_unstable();
                next.live = vec![File {
                    id,
                    rows: Self::visible(s),
                }];
                next.dvs.clear();
                next.objects.push(id);
            }
        }
        next.claims.sort_unstable();
        next.received.sort_unstable();
        next.swaps.sort_unstable();
        next.answers.sort_unstable();
        next.answers.dedup();
        next.objects.sort_unstable();
        next.live.sort_unstable();
        (next != *s).then_some(next)
    }

    fn format_action(&self, action: &Action) -> String {
        match action {
            Action::HandOut(worker, first, second) => {
                format!("the publisher hands worker {worker} files {first} and {second}")
            }
            Action::Expire(i) => format!("claim {i} expires"),
            Action::Upload(worker) => format!("worker {worker} uploads its output"),
            Action::Send(worker) => format!("worker {worker} sends its swap"),
            Action::Receive(i) => format!("the publisher receives swap {i}"),
            Action::Commit(i) => format!("the publisher commits received swap {i}"),
            Action::Answered(i) => format!("answer {i} arrives"),
            Action::DeleteOutput(worker) => {
                format!("worker {worker} deletes its output without an answer")
            }
            Action::Crash(worker) => format!("worker {worker} crashes"),
            Action::Sweep(id) => format!("the orphan sweep deletes object {id}"),
            Action::TakeOver => "another instance becomes the publisher".into(),
            Action::Append => "append a file".into(),
            Action::Delete(file, row) => format!("delete row {row} of file {file}"),
            Action::FullRewrite => "a full rewrite replaces every live file".into(),
        }
    }

    fn properties(&self) -> Vec<Property<Self>> {
        let mut properties = vec![
            Property::always(
                "the visible rows equal the serial history's",
                |_, s: &State| Self::visible(s) == s.expected,
            ),
            Property::always("every live file's object exists", |_, s: &State| {
                s.live
                    .iter()
                    .all(|file| file.id < FILES || s.objects.contains(&file.id))
            }),
            Property::sometimes("two workers' swaps land", |_, s: &State| s.both_landed),
            Property::sometimes("a swap lands after its claim expired", |_, s: &State| {
                s.landed_after_expiry
            }),
            Property::sometimes(
                "a swap handed out by one publisher lands through the next",
                |_, s: &State| s.landed_after_takeover,
            ),
            Property::sometimes(
                "a swap whose claim expired is refused, its inputs taken",
                |_, s: &State| s.refused_after_expiry,
            ),
            Property::sometimes(
                "a swap is refused for a delete on its input",
                |_, s: &State| s.refused_for_delete,
            ),
            Property::sometimes(
                "a swap lands over an append made since the start",
                |_, s: &State| s.landed_over_append,
            ),
            Property::sometimes("a resent swap is answered as committed", |_, s: &State| {
                s.resend_answered_committed
            }),
            Property::sometimes(
                "the output of a crashed worker is reclaimed",
                |_, s: &State| s.crashed_output_swept,
            ),
        ];
        if self.has("work") {
            properties.push(Property::always(
                "no swap loses its inputs to another without a fault",
                |_, s: &State| !s.wasted_without_fault,
            ));
        }
        properties
    }
}
