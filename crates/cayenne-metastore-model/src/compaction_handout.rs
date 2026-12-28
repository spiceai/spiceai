// Copyright 2024-2026 The Spice.ai OSS Authors
// SPDX-License-Identifier: Apache-2.0

//! The publisher of a dataset hands its compactions out to other instances and
//! commits what they send back.
//!
//! One table, one publisher at a time, two workers. The head holds the live
//! files, the deletes on them, and the retired files. The publisher's claims on
//! files and its holds on unnamed objects are in its memory only: a takeover
//! starts without them.
//!
//! - The publisher hands a worker two live files that no claim covers and claims
//!   them. The claim can expire at any time, also while its worker still runs.
//! - The worker captures its inputs and the deletes on them in one read of the
//!   committed head, which may be newer than the hand-out, uploads its output,
//!   the inputs' visible rows, under a name of its own, and sends the swap. It
//!   can send the identical swap again. It never deletes an output. It can
//!   crash; its messages stay in flight.
//! - The publisher receives a swap. It answers at once when the output is live
//!   (committed), and when a copy of the swap is being committed, the output's
//!   object is missing, or the sweep already retired it (refused). Otherwise it
//!   holds the output against the orphan sweep, then commits the swap as one
//!   `ReplaceFiles`, accepted when every input is live, the output's name was never retired, and
//!   the deletion vectors on the inputs are exactly the ones the output applied.
//!   Whether the claim still stands is not checked.
//! - The orphan sweep judges an object the head does not name and nothing holds,
//!   then retires it in a record that the head refuses from a former publisher
//!   and that leaves out an object live or held by then. A retired orphan's
//!   object is deleted, and its name forgotten, in one later step. The age floor
//!   and the retention time are left out, so these run at any step; the engine
//!   gets the second look at the holds from its age limits.
//! - Beside this, an append adds a file, a delete removes a row, and a full
//!   rewrite replaces every live file. A takeover drops the claims, the holds and
//!   the swaps received; messages in flight reach the next publisher.
//!
//! `keyed` names deletes by key: a committed delete hides its row in every file,
//! so the commit does not compare deletes. A delete is first buffered by the
//! publisher, and a takeover drops it. A worker applies committed deletes only.
//!
//! The properties: the visible rows equal the serial history's after every
//! step, and every live file's object exists. `work` adds one about wasted
//! work, not safety: a swap is refused because an input was taken only after a
//! claim on one of its inputs expired, a takeover or a full rewrite. A merge
//! wasted by a delete on its input is not counted.
//!
//! `reached` also records what each path went through, and must reach every
//! witness; the other runs leave that out of the state, which lets them hold more
//! disturbances. Workers are interchangeable and a file's name does not depend on
//! the order of unrelated steps, so states that differ only in those are one.
//!
//! Controls: `no-claims` hands out files another worker holds, and the first
//! two properties hold (the claims are not a safety rule); `work-no-claims`
//! does the same and fails the third. `no-input-guard` and
//! `no-applied-deletes-guard` each drop one of the commit's guards.
//! `sweep-ignores-hold` retires the output of a received swap.
//! `holds-retired-output` holds an output the sweep already retired: the object
//! is deleted and its name forgotten before the swap commits.
//! `sweep-deletes-directly` deletes a judged object with no record, also from a
//! former publisher. `delete-on-refusal` lets a worker delete its output when a
//! swap is refused, also when the refusal answers a copy of a swap about to
//! land. `keyed-reads-buffered` lets a worker apply a delete that is not
//! committed, so its row is gone whether or not the delete ever commits.
//!
//! Not modelled: whether the work gets done (no property checks that a backlog
//! drains or that the writer takes over unclaimed work); the deletion of a
//! replaced file's object once its retention ends (`data-files-retire`); a commit of unknown
//! outcome (`replace-in-place`); a key written again after its delete, and the
//! bake (`replace-in-place-keyed`); merges of protected snapshots; a schema
//! change; and a commit by a former publisher, which the head's fence refuses
//! (`commits`).
use stateright::{Model, Property};

const WORKERS: usize = 2;
/// Live files at the start, each holding one row, its id.
const FILES: u8 = 4;
/// Times the publisher hands work out.
const HANDOUTS: u8 = 2;
const SENDS: u8 = 2;
const DELETES: u8 = 2;
/// The file a delete names when it names a key.
const ANY_FILE: u8 = u8::MAX;
/// Fixed names, so that the order of unrelated steps leaves no trace; hand-out
/// `n` writes file `FILES + n`.
const APPENDED: u8 = 20;
const REWRITTEN: u8 = 21;

#[derive(Clone, Debug)]
pub(crate) struct Protocol {
    mode: String,
    /// How many disturbances a path may hold: an append, deletes, a full
    /// rewrite, an expiry, a crash, a takeover and second sends, each also
    /// bounded alone.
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
    inputs: Vec<u8>,
    /// The deletes the output applied: (file, row).
    applied: Vec<(u8, u8)>,
    output: File,
    /// The publisher's term that handed the work out.
    term: u8,
    appends_at_capture: u8,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
enum Stage {
    HandedOut,
    Captured,
    Uploaded,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
struct Job {
    swap: Swap,
    stage: Stage,
    sends: u8,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
enum Answer {
    Committed,
    Refused,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Hash)]
#[expect(
    clippy::struct_excessive_bools,
    reason = "independent finite-state protocol witnesses"
)]
struct Seen {
    wasted_without_fault: bool,
    landed_beside_a_job: bool,
    landed_after_expiry: bool,
    landed_after_takeover: bool,
    landed_over_append: bool,
    landed_over_delete: bool,
    refused_after_expiry: bool,
    refused_partly_live: bool,
    refused_for_delete: bool,
    refused_while_committing: bool,
    resend_answered_committed: bool,
    crashed_output_deleted: bool,
    former_sweep_refused: bool,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub(crate) struct State {
    live: Vec<File>,
    deletes: Vec<(u8, u8)>,
    /// `keyed`: a delete the publisher has not committed.
    buffered: Option<u8>,
    retired: Vec<u8>,
    /// Unnamed objects the sweep retired and has not deleted.
    orphans: Vec<u8>,
    /// Objects a publisher's sweep judged unnamed and unheld: (object, term).
    judged: Vec<(u8, u8)>,
    /// Ids of the files whose objects exist.
    objects: Vec<u8>,
    expected: Vec<u8>,
    expiries: u8,
    term: u8,
    /// The publisher's memory: (output, inputs).
    claims: Vec<(u8, Vec<u8>)>,
    /// Swaps the publisher received and holds the outputs of.
    received: Vec<Swap>,
    /// The running jobs, one per busy worker. Workers are interchangeable, so
    /// a job is known by its output only.
    jobs: Vec<Job>,
    /// Swaps in flight to the publisher.
    swaps: Vec<Swap>,
    /// Answers in flight: (output, answer).
    answers: Vec<(u8, Answer)>,
    handouts: u8,
    appends: u8,
    deletes_made: u8,
    rewrites: u8,
    crashes: u8,
    resends: u8,
    /// The claims that expired: (output, inputs).
    expired: Vec<(u8, Vec<u8>)>,
    crashed: Vec<u8>,
    /// `work`: the outputs refused so far; a later copy of one wastes nothing.
    refused: Vec<u8>,
    seen: Seen,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Action {
    HandOut(u8, u8),
    Expire(usize),
    Capture(u8),
    Upload(u8),
    Send(u8),
    Receive(usize),
    Commit(usize),
    Answered(usize),
    Crash(u8),
    Judge(u8),
    RetireOrphan(usize),
    DeleteOrphan(u8),
    TakeOver,
    Append,
    Delete(u8, u8),
    BufferDelete(u8),
    CommitDelete,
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
    fn rows_left(state: &State, file: &File) -> Vec<u8> {
        file.rows
            .iter()
            .filter(|row| {
                !state.deletes.contains(&(file.id, **row))
                    && !state.deletes.contains(&(ANY_FILE, **row))
            })
            .copied()
            .collect()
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
    fn is_live(state: &State, id: u8) -> bool {
        state.live.iter().any(|file| file.id == id)
    }
    fn held(state: &State, id: u8) -> bool {
        state.received.iter().any(|swap| swap.output.id == id)
    }
    fn deletes_on(state: &State, inputs: &[u8]) -> Vec<(u8, u8)> {
        let mut deletes: Vec<(u8, u8)> = state
            .deletes
            .iter()
            .filter(|(file, _)| inputs.contains(file))
            .copied()
            .collect();
        deletes.sort_unstable();
        deletes
    }
    fn calm(&self, s: &State) -> bool {
        s.appends + s.deletes_made + s.rewrites + s.expiries + s.crashes + s.term + s.resends
            >= self.bound
    }
    fn commit(&self, s: &State, next: &mut State, swap: &Swap) {
        let id = swap.output.id;
        let live = swap
            .inputs
            .iter()
            .filter(|id| Self::is_live(s, **id))
            .count();
        let inputs_live = live == swap.inputs.len();
        let same_deletes = Self::deletes_on(s, &swap.inputs) == swap.applied;
        let name_is_new =
            !Self::is_live(s, id) && !s.retired.contains(&id) && !s.orphans.contains(&id);
        let expired = s.expired.iter().any(|(output, _)| *output == id);
        let accepted = (inputs_live || self.has("no-input-guard"))
            && (same_deletes || self.has("no-applied-deletes-guard"))
            && name_is_new;
        if accepted {
            next.live.retain(|file| !swap.inputs.contains(&file.id));
            next.deletes.retain(|(file, _)| !swap.inputs.contains(file));
            next.retired.extend(&swap.inputs);
            next.live.push(swap.output.clone());
            let seen = &mut next.seen;
            seen.landed_beside_a_job |= s.jobs.iter().any(|job| job.swap.output.id != id);
            seen.landed_after_expiry |= expired;
            seen.landed_after_takeover |= swap.term < s.term;
            seen.landed_over_append |= s.appends > swap.appends_at_capture;
            seen.landed_over_delete |= swap
                .output
                .rows
                .iter()
                .any(|row| s.deletes.contains(&(ANY_FILE, *row)));
            next.answers.push((id, Answer::Committed));
            return;
        }
        // A copy of a swap that landed, or was refused before, wastes nothing.
        let first_answer = !s.refused.contains(&id) && !s.retired.contains(&id);
        let fault = s.term > 0
            || s.rewrites > 0
            || s.expired
                .iter()
                .any(|(_, files)| files.iter().any(|file| swap.inputs.contains(file)));
        let seen = &mut next.seen;
        seen.wasted_without_fault |= !inputs_live && !fault && first_answer;
        seen.refused_after_expiry |= !inputs_live && expired;
        seen.refused_partly_live |= live > 0 && !inputs_live;
        seen.refused_for_delete |= inputs_live && !same_deletes;
        if self.has("work") && first_answer {
            next.refused.push(id);
        }
        next.answers.push((id, Answer::Refused));
    }
    fn receive(&self, s: &State, next: &mut State, i: usize) {
        let swap = next.swaps.remove(i);
        let id = swap.output.id;
        let answer = if Self::is_live(s, id) {
            next.seen.resend_answered_committed = true;
            Answer::Committed
        } else if Self::held(s, id) {
            next.seen.refused_while_committing = true;
            Answer::Refused
        } else if !s.objects.contains(&id)
            || (s.orphans.contains(&id) && !self.has("holds-retired-output"))
        {
            next.claims.retain(|(output, _)| *output != id);
            Answer::Refused
        } else {
            next.received.push(swap);
            return;
        };
        next.answers.push((id, answer));
    }
    fn job(state: &mut State, output: u8) -> Option<&mut Job> {
        state
            .jobs
            .iter_mut()
            .find(|job| job.swap.output.id == output)
    }
    /// The worker reads its inputs and their deletes at one head.
    fn capture(&self, s: &State, next: &mut State, output: u8) -> Option<()> {
        let job = Self::job(next, output)?;
        let swap = &mut job.swap;
        let files: Vec<&File> = s
            .live
            .iter()
            .filter(|file| swap.inputs.contains(&file.id))
            .collect();
        if files.len() < swap.inputs.len() {
            next.jobs.retain(|job| job.swap.output.id != output);
            return Some(());
        }
        swap.applied = Self::deletes_on(s, &swap.inputs);
        swap.appends_at_capture = s.appends;
        swap.output.rows = files
            .into_iter()
            .flat_map(|file| Self::rows_left(s, file))
            .filter(|row| !(self.has("reads-buffered") && s.buffered == Some(*row)))
            .collect();
        swap.output.rows.sort_unstable();
        job.stage = Stage::Captured;
        Some(())
    }
    /// Give states that differ in nothing the protocol can observe one form.
    fn normalize(&self, state: &mut State) {
        // Only an output's name and object are asked for once it is not live.
        let output = |id: &u8| (FILES..FILES + HANDOUTS).contains(id);
        state.retired.retain(output);
        let State { objects, live, .. } = state;
        objects.retain(|id| output(id) || live.iter().any(|file| file.id == *id));
        // An answer to no running job changes nothing.
        if !self.has("delete-on-refusal") {
            let State { answers, jobs, .. } = state;
            answers.retain(|(id, _)| jobs.iter().any(|job| job.swap.output.id == *id));
        }
        // Only the witnesses and the wasted-work property read these.
        if !self.has("reached") {
            state.seen = Seen {
                wasted_without_fault: state.seen.wasted_without_fault && self.has("work"),
                ..Seen::default()
            };
            state.crashed.clear();
            let jobs = state.jobs.iter_mut().map(|job| &mut job.swap);
            for swap in jobs.chain(&mut state.swaps).chain(&mut state.received) {
                swap.term = 0;
                swap.appends_at_capture = 0;
            }
            if !self.has("work") {
                state.expired.clear();
            }
        }
        for ids in [
            &mut state.retired,
            &mut state.orphans,
            &mut state.objects,
            &mut state.expected,
            &mut state.refused,
        ] {
            ids.sort_unstable();
            ids.dedup();
        }
        state.live.sort_unstable();
        state.deletes.sort_unstable();
        state.judged.sort_unstable();
        state.claims.sort_unstable();
        state.received.sort_unstable();
        state.swaps.sort_unstable();
        state.answers.sort_unstable();
        state.answers.dedup();
        state.jobs.sort_unstable();
    }
    fn worker_actions(&self, s: &State, actions: &mut Vec<Action>) {
        let calm = self.calm(s);
        let free: Vec<u8> = s
            .live
            .iter()
            .map(|file| file.id)
            .filter(|id| {
                self.has("no-claims") || !s.claims.iter().any(|(_, inputs)| inputs.contains(id))
            })
            .collect();
        // Two neighbours of the first three free files, so that two hand-outs can
        // share one file.
        if s.jobs.len() < WORKERS && s.handouts < HANDOUTS {
            actions.extend(
                free.windows(2)
                    .take(2)
                    .map(|pair| Action::HandOut(pair[0], pair[1])),
            );
        }
        for job in &s.jobs {
            let output = job.swap.output.id;
            match job.stage {
                Stage::HandedOut => actions.push(Action::Capture(output)),
                Stage::Captured => actions.push(Action::Upload(output)),
                Stage::Uploaded if job.sends == 0 || (job.sends < SENDS && !calm) => {
                    actions.push(Action::Send(output));
                }
                Stage::Uploaded => {}
            }
            if s.crashes < 1 && !calm {
                actions.push(Action::Crash(output));
            }
        }
    }
    fn sweep_actions(s: &State, actions: &mut Vec<Action>) {
        for &id in &s.objects {
            let named = Self::is_live(s, id) || s.retired.contains(&id) || s.orphans.contains(&id);
            let judged = s.judged.iter().any(|(object, _)| *object == id);
            if !named && !judged && !Self::held(s, id) {
                actions.push(Action::Judge(id));
            }
        }
        actions.extend((0..s.judged.len()).map(Action::RetireOrphan));
        actions.extend(s.orphans.iter().copied().map(Action::DeleteOrphan));
    }
}

impl Model for Protocol {
    type State = State;
    type Action = Action;

    fn init_states(&self) -> Vec<Self::State> {
        vec![State {
            live: (0..FILES).map(|id| File { id, rows: vec![id] }).collect(),
            deletes: Vec::new(),
            buffered: None,
            retired: Vec::new(),
            orphans: Vec::new(),
            judged: Vec::new(),
            objects: (0..FILES).collect(),
            expected: (0..FILES).collect(),
            expiries: 0,
            term: 0,
            claims: Vec::new(),
            received: Vec::new(),
            jobs: Vec::new(),
            swaps: Vec::new(),
            answers: Vec::new(),
            handouts: 0,
            appends: 0,
            deletes_made: 0,
            rewrites: 0,
            crashes: 0,
            resends: 0,
            expired: Vec::new(),
            crashed: Vec::new(),
            refused: Vec::new(),
            seen: Seen::default(),
        }]
    }

    fn actions(&self, s: &Self::State, actions: &mut Vec<Self::Action>) {
        self.worker_actions(s, actions);
        Self::sweep_actions(s, actions);
        actions.extend((0..s.swaps.len()).map(Action::Receive));
        actions.extend((0..s.received.len()).map(Action::Commit));
        actions.extend((0..s.answers.len()).map(Action::Answered));
        if s.buffered.is_some() {
            actions.push(Action::CommitDelete);
        }
        if self.calm(s) {
            return;
        }
        if s.expiries < 1 {
            actions.extend((0..s.claims.len()).map(Action::Expire));
        }
        if s.term < 1 {
            actions.push(Action::TakeOver);
        }
        if s.appends < 1 {
            actions.push(Action::Append);
        }
        if s.rewrites < 1 {
            actions.push(Action::FullRewrite);
        }
        if s.deletes_made < DELETES && s.buffered.is_none() {
            for file in &s.live {
                for row in Self::rows_left(s, file) {
                    actions.push(if self.has("keyed") {
                        Action::BufferDelete(row)
                    } else {
                        Action::Delete(file.id, row)
                    });
                }
            }
        }
    }

    fn next_state(&self, s: &Self::State, action: Self::Action) -> Option<Self::State> {
        let mut next = s.clone();
        match action {
            Action::HandOut(first, second) => {
                let inputs = vec![first, second];
                let id = FILES + s.handouts;
                next.handouts += 1;
                next.claims.push((id, inputs.clone()));
                next.jobs.push(Job {
                    swap: Swap {
                        inputs,
                        applied: Vec::new(),
                        output: File {
                            id,
                            rows: Vec::new(),
                        },
                        term: s.term,
                        appends_at_capture: 0,
                    },
                    stage: Stage::HandedOut,
                    sends: 0,
                });
            }
            Action::Expire(i) => {
                next.expiries += 1;
                let claim = next.claims.remove(i);
                next.expired.push(claim);
            }
            Action::Capture(output) => self.capture(s, &mut next, output)?,
            Action::Upload(output) => {
                let job = Self::job(&mut next, output)?;
                job.stage = Stage::Uploaded;
                next.objects.push(output);
            }
            Action::Send(output) => {
                let job = Self::job(&mut next, output)?;
                job.sends += 1;
                let (again, swap) = (job.sends > 1, job.swap.clone());
                next.resends += u8::from(again);
                next.swaps.push(swap);
            }
            Action::Receive(i) => self.receive(s, &mut next, i),
            Action::Commit(i) => {
                let swap = next.received.remove(i);
                next.claims.retain(|(output, _)| *output != swap.output.id);
                self.commit(s, &mut next, &swap);
            }
            Action::Answered(i) => {
                let (output, answer) = next.answers.remove(i);
                next.jobs.retain(|job| job.swap.output.id != output);
                if answer == Answer::Refused && self.has("delete-on-refusal") {
                    next.objects.retain(|id| *id != output);
                }
            }
            Action::Crash(output) => {
                next.crashes += 1;
                next.jobs.retain(|job| job.swap.output.id != output);
                next.crashed.push(output);
            }
            Action::Judge(id) => next.judged.push((id, s.term)),
            Action::RetireOrphan(i) => {
                let (id, term) = next.judged.remove(i);
                if self.has("sweep-deletes-directly") {
                    next.objects.retain(|object| *object != id);
                } else if term < s.term {
                    next.seen.former_sweep_refused = true;
                } else if !Self::is_live(s, id)
                    && !s.retired.contains(&id)
                    && (!Self::held(s, id) || self.has("sweep-ignores-hold"))
                {
                    next.orphans.push(id);
                }
            }
            Action::DeleteOrphan(id) => {
                next.orphans.retain(|orphan| *orphan != id);
                next.objects.retain(|object| *object != id);
                next.seen.crashed_output_deleted |= s.crashed.contains(&id);
            }
            Action::TakeOver => {
                next.term += 1;
                next.claims.clear();
                next.received.clear();
                next.buffered = None;
            }
            Action::Append => {
                next.appends += 1;
                let id = APPENDED;
                next.live.push(File { id, rows: vec![id] });
                next.objects.push(id);
                next.expected.push(id);
            }
            Action::Delete(file, row) => {
                next.deletes_made += 1;
                next.deletes.push((file, row));
                next.expected.retain(|r| *r != row);
            }
            Action::BufferDelete(row) => {
                next.deletes_made += 1;
                next.buffered = Some(row);
            }
            Action::CommitDelete => {
                let row = next.buffered.take()?;
                next.deletes.push((ANY_FILE, row));
                next.expected.retain(|r| *r != row);
            }
            Action::FullRewrite => {
                next.rewrites += 1;
                let id = REWRITTEN;
                next.retired.extend(s.live.iter().map(|file| file.id));
                next.live = vec![File {
                    id,
                    rows: Self::visible(s),
                }];
                next.deletes.retain(|(file, _)| *file == ANY_FILE);
                next.objects.push(id);
            }
        }
        self.normalize(&mut next);
        (next != *s).then_some(next)
    }

    fn format_action(&self, action: &Action) -> String {
        match action {
            Action::HandOut(first, second) => {
                format!("the publisher hands a worker files {first} and {second}")
            }
            Action::Expire(i) => format!("claim {i} expires"),
            Action::Capture(output) => {
                format!("the worker of output {output} captures its inputs and their deletes")
            }
            Action::Upload(output) => format!("the worker of output {output} uploads its output"),
            Action::Send(output) => format!("the worker of output {output} sends its swap"),
            Action::Receive(i) => format!("the publisher receives swap {i}"),
            Action::Commit(i) => format!("the publisher commits received swap {i}"),
            Action::Answered(i) => format!("answer {i} arrives"),
            Action::Crash(output) => format!("the worker of output {output} crashes"),
            Action::Judge(id) => format!("the orphan sweep judges object {id}"),
            Action::RetireOrphan(i) => format!("the sweep sends its record for judged object {i}"),
            Action::DeleteOrphan(id) => format!("retired orphan {id} is deleted and forgotten"),
            Action::TakeOver => "another instance becomes the publisher".into(),
            Action::Append => "append a file".into(),
            Action::Delete(file, row) => format!("delete row {row} of file {file}"),
            Action::BufferDelete(row) => format!("the publisher buffers a delete of key {row}"),
            Action::CommitDelete => "the buffered delete commits".into(),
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
                s.live.iter().all(|file| s.objects.contains(&file.id))
            }),
            Property::sometimes("a swap lands", |_, s: &State| {
                s.live
                    .iter()
                    .any(|file| (FILES..FILES + HANDOUTS).contains(&file.id))
            }),
        ];
        if self.has("reached") {
            properties.extend(self.witnesses());
        }
        if self.has("work") {
            properties.push(Property::always(
                "no swap loses its inputs to another without a fault",
                |_, s: &State| !s.seen.wasted_without_fault,
            ));
        }
        properties
    }
}

impl Protocol {
    fn witnesses(&self) -> Vec<Property<Self>> {
        vec![
            Property::sometimes(
                "a swap lands while another worker merges",
                |_, s: &State| s.seen.landed_beside_a_job,
            ),
            Property::sometimes("a swap lands after its claim expired", |_, s: &State| {
                s.seen.landed_after_expiry
            }),
            Property::sometimes(
                "a swap handed out by one publisher lands through the next",
                |_, s: &State| s.seen.landed_after_takeover,
            ),
            Property::sometimes(
                "a swap lands over an append committed after its capture",
                |_, s: &State| s.seen.landed_over_append,
            ),
            Property::sometimes(
                "a swap whose claim expired is refused, its inputs taken",
                |_, s: &State| s.seen.refused_after_expiry,
            ),
            Property::sometimes(
                "a swap with one live and one taken input is refused",
                |_, s: &State| s.seen.refused_partly_live,
            ),
            Property::sometimes(
                "a second copy is refused while the first commits",
                |_, s: &State| s.seen.refused_while_committing,
            ),
            Property::sometimes("a resent swap is answered as committed", |_, s: &State| {
                s.seen.resend_answered_committed
            }),
            Property::sometimes(
                "the output of a crashed worker is deleted",
                |_, s: &State| s.seen.crashed_output_deleted,
            ),
            Property::sometimes("a former publisher's sweep is refused", |_, s: &State| {
                s.seen.former_sweep_refused
            }),
            if self.has("keyed") {
                Property::sometimes(
                    "a swap lands over a delete of a row its output holds",
                    |_, s: &State| s.seen.landed_over_delete,
                )
            } else {
                Property::sometimes(
                    "a swap is refused for a delete on its input",
                    |_, s: &State| s.seen.refused_for_delete,
                )
            },
        ]
    }
}
