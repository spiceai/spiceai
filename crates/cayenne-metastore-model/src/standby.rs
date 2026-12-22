// Copyright 2024-2026 The Spice.ai OSS Authors
// SPDX-License-Identifier: Apache-2.0

//! Instances running the same Spicepod on one location: a lease object with an
//! expiry on a discrete clock, renewal by the holder, crash, pause and resume,
//! and takeover by a head commit that raises the writer generation. Only the
//! generation in the head fences writers; lease timing decides availability.
//!
//! The lease grants the generation the head checks: every head takeover is at
//! the generation of the lease its taker holds. In the `handoff` runs a holder
//! hands its lease to the other instance at a commit boundary: it stops its
//! data writes, then names that instance in the lease, which takes it over at
//! once, without waiting for a lapse. A data write outside a commit (an upload,
//! a delete) is made only while the writer's gate is open: it holds a
//! generation and its own lease timer has not run out. The `release-first`
//! control names the target before stopping its data writes; the `unnamed`
//! control stops renewing without naming anyone, so the target waits for the
//! lease to lapse.
//!
//! In the `retake` runs a holder
//! also takes its head over again (after a commit whose outcome it could not
//! learn, or a takeover that failed): it first moves its own lease to the next
//! generation, then takes the head over at it. The `split` control keeps two
//! generations instead, as a takeover at the head's next generation whatever
//! the lease holds, and the head's generation then drifts from the lease's.
//!
//! Every instance serves reads, and only committed rows: a writer from its
//! local table up to its last commit, and any other instance from the
//! committed head. A writer still holds the changes it applied but has not
//! committed, and discards them the moment it is demoted. The `serves-buffer`
//! control serves that buffer from the writer's table too, the visibility
//! #16238 removed; `keeps-buffer` also keeps it after demotion.
//!
//! In the `slow-load` runs a new holder loads its logs between acquiring the
//! lease and taking the head over, for as many ticks as that takes, and renews
//! its lease meanwhile. The `slow-load-renew-after-load` control renews only
//! once it has taken the head over, so a load that outlasts the lease lets it
//! lapse.
//!
//! In the `restart` runs an instance that restarts takes over, at once, a live
//! lease that names its own identity, the first time it sees it, rather than
//! wait for the lease to lapse (#17298). Each instance has its own identity, so
//! only a restarted holder does; in the `dup` runs every instance shares one,
//! as two live processes misconfigured with one instance ID would, so a
//! restarted instance takes a live holder's lease over too. The
//! `dup-no-generation` control fences by the lease object only.
//!
//! The `partition` modes cut one instance off from the location but not from
//! the source: it cannot renew or commit, and it keeps the source's single
//! exclusive consumer (a replication slot is active for one connection), which
//! an instance needs to ingest. An instance releases the consumer when it
//! crashes, when contact with the location tells it it was fenced, and, under
//! the design rule, when its own lease has expired by its own clock while it
//! cannot renew (self-fencing).
//!
//! The consumer property checks that the new lease holder is not blocked from
//! the consumer, not that it makes ingestion progress. A paused (frozen)
//! partitioned holder is excluded: source-side consumer timeout is not modeled.
use stateright::{Model, Property};

pub(crate) mod reads;

/// Ticks a lease lasts after acquisition or renewal.
const DURATION: usize = 3;
/// Source changes available to ingest.
const CHANGES: usize = 2;
/// Lease acquisitions are bounded so churning controls stay finite. Safe runs
/// never reach it: each acquisition there follows a crash or a pause.
const EPOCHS: usize = 4;
/// Ticks a new lease holder may wait for the source consumer once it is the
/// ingester. The model's clocks do not drift, so the design never waits a tick;
/// the grace stands for the clock skew a real deployment allows.
const CONSUMER_GRACE: usize = 1;
#[derive(Clone, Debug)]
pub(crate) struct Protocol {
    mode: String,
    instances: usize,
}
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
struct Head {
    generation: usize,
    pos: usize,
}
/// A prepared ingest CAS: the base it was read against and the generation the
/// writer believed it held when it read the change.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
struct Commit {
    base: Head,
    generation: usize,
    change: usize,
}
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
enum Status {
    #[default]
    Running,
    Paused,
    Crashed,
}
#[derive(Clone, Debug, Default, PartialEq, Eq, Hash)]
#[expect(
    clippy::struct_excessive_bools,
    reason = "Independent finite-state facts about one instance"
)]
struct Instance {
    status: Status,
    /// Lease epoch this instance believes it holds; 0 means none.
    epoch: usize,
    /// Ticks left on its own lease by its local timer.
    left: usize,
    /// Generation it took over with; 0 means it serves reads only.
    generation: usize,
    /// The head after its takeover or its last accepted commit.
    base: Option<Head>,
    pending: Option<Commit>,
    to_ack: Option<usize>,
    /// Paused and resumed since it last acquired the lease.
    resumed: bool,
    /// Changes it applied to its local table but has not committed.
    buffer: Vec<usize>,
    /// It discarded a nonempty uncommitted buffer when it was demoted.
    discarded: bool,
    /// Cut off from the location (head and lease object) but not the source.
    partitioned: bool,
    /// Generation at partition time, only if it held the source consumer.
    partitioned_consumer_generation: Option<usize>,
    /// Restarted and not yet taken a lease: its first sight of a lease under
    /// its own identity, in the `restart` runs.
    restarted: bool,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
struct Lease {
    holder: usize,
    epoch: usize,
    /// Ticks until expiry; 0 means expired.
    left: usize,
    /// How the holder failed since it acquired or renewed: 0 none, 1 crash, 2
    /// pause, 3 let go on purpose (a handoff).
    lost: u8,
    /// `lost` of the previous holder when this lease was acquired.
    cause: u8,
    /// The instance the holder handed the lease to, which may take it over
    /// before it lapses.
    handoff: Option<usize>,
}
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
#[expect(
    clippy::struct_excessive_bools,
    reason = "Independent finite-state protocol facts and witness flags"
)]
pub(crate) struct State {
    head: Head,
    rows: Vec<usize>,
    acknowledged: usize,
    lease: Lease,
    /// Generation of the latest completed takeover.
    fenced: usize,
    instances: Vec<Instance>,
    /// (head generation, instance) of each accepted ingest commit.
    committers: Vec<(usize, usize)>,
    /// Ticks since the latest holder failure during which some instance ran
    /// and none was ingesting.
    waiting: usize,
    crashes: u8,
    pauses: u8,
    stale: bool,
    churn: bool,
    crash_takeover: bool,
    fenced_resume: bool,
    standby_read: bool,
    bad_read: bool,
    /// (change, instance) of each committed data file left on the committing
    /// instance's local disk; only the local-files control records any.
    local_files: Vec<(usize, usize)>,
    /// The lease generation its taker held when the head was last taken over.
    head_epoch: usize,
    /// Retakes so far; at most one, to keep the runs finite.
    retakes: u8,
    /// Handoffs so far; at most one.
    handoffs: u8,
    /// Ticks since a handoff whose running target has not taken the lease.
    handoff_wait: Option<usize>,
    /// A data write was made under a generation older than the head's.
    stale_data: bool,
    /// A handed-over lease was taken by the instance it names.
    handed_over: bool,
    /// Data writes so far; at most two, so each is a step of the trace.
    data_writes: u8,
    /// The instance a lease was handed to wrote data under it.
    handed_write: bool,
    /// A standby read or a takeover needed a file on another instance's disk.
    unreadable_file: bool,
    /// A read showed a row twice or rows that are not a source prefix.
    duplicate_read: bool,
    /// An instance without a writer generation read rows not in the head.
    uncommitted_read: bool,
    /// A read showed rows beyond the committed head.
    served_uncommitted: bool,
    /// A writer served committed rows from its local table.
    writer_served: bool,
    /// A writer read its own uncommitted change.
    writer_read: bool,
    /// An instance that discarded its buffer at demotion served a read.
    demoted_read: bool,
    /// Partition modes: the instance holding the source's exclusive consumer.
    consumer: Option<usize>,
    /// Ticks during which the ingester could not attach the source consumer.
    blocked: usize,
    partitions: u8,
    /// A partitioned writer released the consumer at its own lease expiry.
    self_fenced: bool,
    /// A new writer committed while the old one was partitioned.
    partition_commit: bool,
    /// A restarted instance took a live lease under its identity over.
    restart_takeover: bool,
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Action {
    Tick,
    Acquire(usize),
    Renew(usize),
    Takeover(usize),
    /// A holder that writes the head takes it over again: under the next
    /// generation of its own lease, or, in the `split` control, at the head's
    /// next generation with the lease left as it is.
    Retake(usize),
    /// The holder hands its lease to the next instance.
    Handoff(usize),
    /// In the `release-first` control: the holder, which named the target
    /// while still writing, stops writing.
    StopWriting(usize),
    /// A data write outside a commit (an upload, a delete).
    DataWrite(usize),
    Read(usize),
    Commit(usize),
    Ack(usize),
    Crash(usize),
    Restart(usize),
    Pause(usize),
    Resume(usize),
    Serve(usize),
    Partition(usize),
    Heal(usize),
    SelfFence(usize),
}
impl Protocol {
    pub(crate) fn new(mode: &str) -> Self {
        Self {
            mode: mode.into(),
            instances: if mode.contains("three") { 3 } else { 2 },
        }
    }
    fn has(&self, t: &str) -> bool {
        self.mode.contains(t)
    }
    /// Lease exclusivity, churn and availability depend on lease timing; the
    /// early-acquisition safety run checks that safety does not.
    fn timed(&self) -> bool {
        !self.has("early-safety") && !self.has("dup")
    }
    /// Whether instance `i` takes the live lease over at its first sight of
    /// it after a restart: the lease names `i`'s identity (every instance's,
    /// in the `dup` runs) and was not handed to another instance.
    fn restart_takeover(&self, s: &State, i: usize) -> bool {
        self.has("restart")
            && s.instances[i].restarted
            && (s.lease.holder == i || self.has("dup"))
            && s.lease.handoff.is_none_or(|to| to == i)
    }
    fn ingester(s: &State, i: usize) -> bool {
        let n = &s.instances[i];
        n.status == Status::Running && n.generation != 0 && n.generation == s.fenced && n.left > 0
    }
    /// An ingester that can commit and can attach the source consumer.
    /// Outside the partition modes no instance is partitioned and no consumer
    /// is held, so this is any ingester.
    fn ingesting(s: &State) -> bool {
        (0..s.instances.len()).any(|i| {
            Self::ingester(s, i) && !s.instances[i].partitioned && s.consumer.is_none_or(|c| c == i)
        })
    }
    /// Whether instance `n` renews its lease only once it has taken the head
    /// over, in the `slow-load-renew-after-load` control.
    fn renews_after_load(&self, n: &Instance) -> bool {
        self.has("renew-after-load") && n.generation == 0
    }
    /// Whether instance `i` releases the consumer at its own lease expiry.
    fn self_fences(&self, s: &State, i: usize) -> bool {
        let n = &s.instances[i];
        !self.has("no-self-fence")
            && n.status == Status::Running
            && n.partitioned
            && n.epoch > 0
            && n.left == 0
    }
    /// What instance `i` serves: a writer its local table up to its last
    /// commit; any other instance the committed head. `serves-buffer` adds a
    /// writer's uncommitted buffer, and `keeps-buffer` the buffer a demoted
    /// writer kept.
    fn view(&self, s: &State, i: usize) -> Vec<usize> {
        let n = &s.instances[i];
        let demoted = n.generation == 0 || n.base.is_none();
        let mut v = match n.base {
            Some(b) if n.generation != 0 => s.rows.get(..b.pos).unwrap_or(&s.rows).to_vec(),
            _ => s.rows.clone(),
        };
        if self.has("serves-buffer") || self.has("keeps-buffer") && demoted {
            v.extend(&n.buffer);
        }
        v
    }
    /// An action no tick may overtake: a due renewal, an acquisition of an
    /// expired lease, or a takeover commit after acquisition, unless the
    /// holder loads its logs first (`slow-load`).
    /// A partitioned instance can do none of these; under the design rule its
    /// self-fencing at expiry is urgent instead.
    fn urgent(&self, s: &State) -> bool {
        s.instances.iter().enumerate().any(|(i, n)| {
            self.self_fences(s, i)
                || n.status == Status::Running
                    && !n.partitioned
                    && (n.epoch > 0
                        && n.left <= 1
                        && !self.has("no-renew")
                        && !self.renews_after_load(n)
                        || n.epoch > 0 && n.generation == 0 && !self.has("slow-load")
                        || s.lease.handoff == Some(i) && n.epoch != s.lease.epoch
                        || s.lease.left == 0 && n.epoch != s.lease.epoch && s.lease.epoch < EPOCHS)
        })
    }
    /// Instance `i` stops writing: it forgets its lease and generation,
    /// discards its uncommitted buffer (the current-code control keeps it),
    /// and releases the source consumer.
    fn step_down(&self, s: &mut State, i: usize) {
        let n = &mut s.instances[i];
        n.epoch = 0;
        n.left = 0;
        n.generation = 0;
        n.base = None;
        if !self.has("keeps-buffer") && !n.buffer.is_empty() {
            n.buffer.clear();
            n.discarded = true;
        }
        Self::release(s, i);
    }
    /// Instance `i` detaches the source consumer; an acknowledgement it still
    /// owed is lost with it, and the next consumer resumes from the source's
    /// acknowledged position.
    fn release(s: &mut State, i: usize) {
        if s.consumer == Some(i) {
            s.consumer = None;
            s.instances[i].to_ack = None;
        }
    }
    /// Reads, resumption and the partition steps of `next_state`, applied to
    /// `next`; `None` when `action` is disabled in `s`.
    fn serve_or_partition(&self, s: &State, next: &mut State, action: &Action) -> Option<()> {
        match *action {
            Action::Resume(i) => {
                if s.instances[i].status != Status::Paused {
                    return None;
                }
                next.instances[i].status = Status::Running;
                next.instances[i].resumed = true;
            }
            Action::Serve(i) => {
                let n = &s.instances[i];
                // A writer serves its local table; any other instance reads the head.
                let from_head = n.generation == 0 || n.base.is_none();
                if s.instances[i].status != Status::Running || from_head && n.partitioned {
                    return None;
                }
                let v = self.view(s, i);
                if !Self::ingester(s, i) && Self::ingesting(s) {
                    next.standby_read = true;
                }
                next.bad_read |= s.rows != (1..=s.head.pos).collect::<Vec<_>>();
                next.duplicate_read |= v != (1..=v.len()).collect::<Vec<_>>();
                next.uncommitted_read |= from_head && v.len() > s.head.pos;
                next.served_uncommitted |= v.len() > s.head.pos;
                next.writer_served |= !from_head && !v.is_empty();
                next.writer_read |= !from_head && v.len() > s.head.pos;
                next.demoted_read |= from_head && n.discarded;
                if from_head {
                    next.unreadable_file |= s.local_files.iter().any(|&(_, o)| o != i);
                }
            }
            Action::Partition(i) => {
                if s.instances[i].status != Status::Running
                    || s.instances[i].partitioned
                    || s.partitions >= 1
                {
                    return None;
                }
                if s.lease.holder == i && s.lease.epoch == s.instances[i].epoch {
                    next.lease.lost = 3;
                    next.waiting = 0;
                }
                next.partitions += 1;
                next.instances[i].partitioned = true;
                next.instances[i].partitioned_consumer_generation =
                    (s.consumer == Some(i)).then_some(s.instances[i].generation);
            }
            Action::Heal(i) => {
                let n = &s.instances[i];
                if !n.partitioned {
                    return None;
                }
                next.instances[i].partitioned = false;
                // Contact with the location: a lease or head generation that
                // moved on tells the instance it was fenced.
                if n.epoch != 0
                    && (s.lease.epoch != n.epoch
                        || n.generation != 0 && s.head.generation > n.generation)
                {
                    self.step_down(next, i);
                }
            }
            Action::SelfFence(i) => {
                if !self.self_fences(s, i) {
                    return None;
                }
                next.self_fenced |= s.consumer == Some(i);
                self.step_down(next, i);
            }
            _ => return None,
        }
        Some(())
    }
}
impl Model for Protocol {
    type State = State;
    type Action = Action;
    fn init_states(&self) -> Vec<State> {
        let head = Head {
            generation: 1,
            pos: 0,
        };
        // In the `dup` runs every other instance starts as a new process of
        // the holder's identity, whose first sight of the live lease lets it
        // take the lease over, as a duplicate started beside it does.
        let mut instances = vec![
            Instance {
                restarted: self.has("restart-dup"),
                ..Instance::default()
            };
            self.instances
        ];
        instances[0] = Instance {
            epoch: 1,
            left: DURATION,
            generation: 1,
            base: Some(head),
            ..Instance::default()
        };
        vec![State {
            head,
            rows: vec![],
            acknowledged: 0,
            lease: Lease {
                holder: 0,
                epoch: 1,
                left: DURATION,
                lost: 0,
                cause: 0,
                handoff: None,
            },
            fenced: 1,
            instances,
            committers: vec![],
            waiting: 0,
            crashes: 0,
            pauses: 0,
            stale: false,
            churn: false,
            crash_takeover: false,
            fenced_resume: false,
            standby_read: false,
            bad_read: false,
            local_files: vec![],
            unreadable_file: false,
            head_epoch: 1,
            retakes: 0,
            handoffs: 0,
            handoff_wait: None,
            stale_data: false,
            handed_over: false,
            data_writes: 0,
            handed_write: false,
            duplicate_read: false,
            uncommitted_read: false,
            served_uncommitted: false,
            writer_served: false,
            writer_read: false,
            demoted_read: false,
            consumer: None,
            blocked: 0,
            partitions: 0,
            self_fenced: false,
            partition_commit: false,
            restart_takeover: false,
        }]
    }
    fn actions(&self, s: &State, a: &mut Vec<Action>) {
        a.push(Action::Tick);
        for i in 0..self.instances {
            a.extend([
                Action::Acquire(i),
                Action::Renew(i),
                Action::Takeover(i),
                Action::Retake(i),
                Action::Handoff(i),
                Action::StopWriting(i),
                Action::DataWrite(i),
                Action::Read(i),
                Action::Commit(i),
                Action::Ack(i),
                Action::Crash(i),
                Action::Restart(i),
                Action::Pause(i),
                Action::Resume(i),
                Action::Serve(i),
            ]);
            if self.has("partition") {
                a.extend([Action::Partition(i), Action::Heal(i), Action::SelfFence(i)]);
            }
        }
        crate::prune_for_simulation(self, s, a);
    }
    fn next_state(&self, s: &State, action: Action) -> Option<State> {
        let mut next = s.clone();
        let running = |i: usize| s.instances[i].status == Status::Running;
        match action {
            Action::Tick => {
                if self.urgent(s) {
                    return None;
                }
                // Availability needs an instance that runs and reaches the location.
                if !Self::ingesting(s)
                    && (0..self.instances).any(|i| running(i) && !s.instances[i].partitioned)
                {
                    next.waiting = (s.waiting + 1).min(DURATION + 1);
                }
                let blocked = (0..self.instances).any(|i| {
                    Self::ingester(s, i)
                        && !s.instances[i].partitioned
                        && s.consumer.is_some_and(|c| c != i)
                });
                next.blocked = if blocked {
                    (s.blocked + 1).min(CONSUMER_GRACE + 1)
                } else {
                    0
                };
                next.lease.left = s.lease.left.saturating_sub(1);
                for n in &mut next.instances {
                    n.left = n.left.saturating_sub(1);
                }
                // The wait counts only while the target runs: a handoff to an
                // instance that stopped falls back to a lapse, as designed.
                let target_runs = s
                    .lease
                    .handoff
                    .is_some_and(|to| s.instances[to].status == Status::Running);
                next.handoff_wait = s
                    .handoff_wait
                    .filter(|_| target_runs || self.has("unnamed"))
                    .map(|w| (w + 1).min(DURATION + 1));
            }
            Action::Acquire(i) => {
                let n = &s.instances[i];
                // The lease object's conditional write admits one acquirer per
                // epoch, and only after expiry.
                let handed = s.lease.handoff == Some(i);
                if !running(i)
                    || n.partitioned
                    || n.epoch == s.lease.epoch
                    || s.lease.epoch >= EPOCHS
                    || s.lease.left > 0
                        && !self.has("early")
                        && !handed
                        && !self.restart_takeover(s, i)
                {
                    return None;
                }
                next.restart_takeover |= s.lease.left > 0 && self.restart_takeover(s, i);
                // A lease handed over, or let go on purpose, is not churn.
                next.churn |= s.lease.lost == 0 && !handed;
                next.handed_over |= handed;
                next.handoff_wait = None;
                next.lease = Lease {
                    holder: i,
                    epoch: s.lease.epoch + 1,
                    left: DURATION,
                    lost: 0,
                    cause: s.lease.lost,
                    handoff: None,
                };
                self.step_down(&mut next, i);
                let m = &mut next.instances[i];
                m.epoch = s.lease.epoch + 1;
                m.left = DURATION;
                m.resumed = false;
                m.restarted = false;
            }
            Action::Renew(i) => {
                let n = &s.instances[i];
                if !running(i)
                    || n.partitioned
                    || n.epoch == 0
                    || n.left >= DURATION
                    || self.has("no-renew")
                    || self.renews_after_load(n)
                {
                    return None;
                }
                if s.lease.epoch == n.epoch && s.lease.handoff.is_none_or(|to| to == i) {
                    next.lease.left = DURATION;
                    next.lease.lost = 0;
                    next.instances[i].left = DURATION;
                } else {
                    // The conditional renewal fails: another instance holds the lease.
                    self.step_down(&mut next, i);
                }
            }
            Action::Takeover(i) => {
                let n = &s.instances[i];
                if !running(i) || n.partitioned || n.epoch == 0 || n.generation != 0 {
                    return None;
                }
                let generation = if self.has("no-generation") {
                    // Fencing by the lease object only: the head is read, not written.
                    n.epoch
                } else if self.has("split") {
                    // Two generations: the head's next, whatever the lease holds.
                    next.head.generation = s.head.generation + 1;
                    next.head.generation
                } else if s.head.generation >= n.epoch {
                    // The takeover CAS requires a lower generation in the head.
                    self.step_down(&mut next, i);
                    return Some(next);
                } else {
                    next.head.generation = n.epoch;
                    n.epoch
                };
                if !self.has("no-generation") {
                    next.head_epoch = n.epoch;
                }
                next.crash_takeover |= s.lease.epoch == n.epoch && s.lease.cause == 1;
                next.unreadable_file |= s.local_files.iter().any(|&(_, o)| o != i);
                next.fenced = generation;
                let m = &mut next.instances[i];
                m.generation = generation;
                m.base = Some(next.head);
            }
            Action::Retake(i) => {
                let n = &s.instances[i];
                if !self.has("retake")
                    || !running(i)
                    || s.retakes >= 1
                    || n.generation == 0
                    || n.left == 0
                    || s.lease.epoch != n.epoch
                {
                    return None;
                }
                next.retakes += 1;
                if !self.has("split") {
                    // The holder moves its own lease to the next generation:
                    // a conditional write on the version it wrote.
                    if s.lease.epoch >= EPOCHS {
                        return None;
                    }
                    next.lease.epoch = s.lease.epoch + 1;
                    next.lease.left = DURATION;
                    next.lease.lost = 0;
                    next.instances[i].epoch = next.lease.epoch;
                    next.instances[i].left = DURATION;
                }
                // It takes the head over next; a commit it sent before stays in
                // flight. It reads back the committed state first, so it
                // discards what it buffered but never committed, as a demoted
                // writer does (the current-code control keeps it).
                let keeps_buffer = self.has("keeps-buffer");
                let m = &mut next.instances[i];
                m.generation = 0;
                m.base = None;
                if !keeps_buffer && !m.buffer.is_empty() {
                    m.buffer.clear();
                    m.discarded = true;
                }
            }
            Action::Handoff(i) => {
                let n = &s.instances[i];
                let to = (i + 1) % self.instances;
                // At a commit boundary: nothing prepared, nothing to acknowledge.
                if !self.has("handoff")
                    || !running(i)
                    || !running(to)
                    || s.handoffs >= 1
                    || n.generation == 0
                    || n.left == 0
                    || s.lease.epoch != n.epoch
                    || n.pending.is_some()
                    || n.to_ack.is_some()
                {
                    return None;
                }
                next.handoffs += 1;
                next.handoff_wait = Some(0);
                if self.has("unnamed") {
                    // Stops writing and renewing, naming no one: the lease is
                    // let go (not lost) and lapses after its duration.
                    next.lease.lost = 3;
                    self.step_down(&mut next, i);
                } else if self.has("release-first") {
                    // Names the target while its own writes are still open.
                    next.lease.handoff = Some(to);
                    next.lease.lost = 3;
                } else {
                    // Stops its data writes, then names the target. The lease
                    // is let go, not lost: if the target stops before taking
                    // it, it lapses and anyone may take it.
                    self.step_down(&mut next, i);
                    next.lease.handoff = Some(to);
                    next.lease.lost = 3;
                }
            }
            Action::StopWriting(i) => {
                let n = &s.instances[i];
                if !self.has("release-first")
                    || !running(i)
                    || n.generation == 0
                    || s.lease.handoff.is_none_or(|to| to == i)
                {
                    return None;
                }
                self.step_down(&mut next, i);
            }
            Action::DataWrite(i) => {
                let n = &s.instances[i];
                // The gate: a generation held and the instance's own lease
                // timer still running.
                if !self.has("handoff")
                    || !running(i)
                    || n.generation == 0
                    || n.left == 0
                    || s.data_writes >= 2
                {
                    return None;
                }
                next.data_writes += 1;
                next.stale_data |= n.generation < s.head.generation;
                next.handed_write |= s.handed_over && n.generation >= 2;
            }
            Action::Read(i) => {
                let n = &s.instances[i];
                let base = n.base?;
                if !running(i)
                    || n.generation == 0
                    || n.left == 0
                    || n.pending.is_some()
                    || n.to_ack.is_some()
                    || base.pos >= CHANGES
                {
                    return None;
                }
                if self.has("partition") {
                    // Ingesting needs the source's single exclusive consumer.
                    if s.consumer.is_some_and(|c| c != i) {
                        return None;
                    }
                    next.consumer = Some(i);
                }
                next.instances[i].pending = Some(Commit {
                    base,
                    generation: n.generation,
                    change: base.pos + 1,
                });
                // The change is applied to the local table before it commits.
                next.instances[i].buffer.push(base.pos + 1);
            }
            Action::Commit(i) => {
                let c = s.instances[i].pending?;
                if !running(i) || s.instances[i].partitioned {
                    return None;
                }
                next.instances[i].pending = None;
                if s.head == c.base {
                    next.head.pos += 1;
                    next.rows.push(c.change);
                    if self.has("local-files") {
                        // Data files stay on the committing instance's disk.
                        next.local_files.push((c.change, i));
                    }
                    if !next.committers.contains(&(s.head.generation, i)) {
                        next.committers.push((s.head.generation, i));
                        next.committers.sort_unstable();
                    }
                    next.stale |= c.generation < s.fenced;
                    next.partition_commit |= s.instances.iter().any(|n| {
                        n.partitioned
                            && n.partitioned_consumer_generation
                                .is_some_and(|generation| c.generation > generation)
                    });
                    // An instance acknowledges only through the consumer it reads with.
                    let owes = !self.has("partition") || s.consumer == Some(i);
                    let m = &mut next.instances[i];
                    m.base = Some(next.head);
                    m.to_ack = owes.then_some(c.change);
                    m.buffer.retain(|&b| b != c.change);
                } else if s.head.generation == c.generation
                    && s.instances[i].generation == c.generation
                {
                    // Same generation: rebase on the current head and re-read.
                    next.instances[i].base = Some(s.head);
                    next.instances[i].buffer.clear();
                } else if s.instances[i].generation == c.generation {
                    // A newer generation is in the head: this writer is fenced.
                    next.fenced_resume |= s.instances[i].resumed;
                    self.step_down(&mut next, i);
                }
                // Otherwise the request predates the instance's current lease;
                // its rejection says nothing about that lease.
            }
            Action::Ack(i) => {
                let c = s.instances[i].to_ack?;
                if !running(i) || self.has("partition") && s.consumer != Some(i) {
                    return None;
                }
                next.acknowledged = s.acknowledged.max(c);
                next.instances[i].to_ack = None;
            }
            Action::Crash(i) => {
                if s.instances[i].status == Status::Crashed || s.crashes >= 1 {
                    return None;
                }
                if s.lease.holder == i && s.lease.epoch == s.instances[i].epoch {
                    next.lease.lost = 1;
                    next.waiting = 0;
                }
                next.crashes += 1;
                Self::release(&mut next, i);
                next.instances[i] = Instance {
                    status: Status::Crashed,
                    ..Instance::default()
                };
            }
            Action::Restart(i) => {
                if s.instances[i].status != Status::Crashed {
                    return None;
                }
                next.instances[i].status = Status::Running;
                next.instances[i].restarted = true;
            }
            Action::Pause(i) => {
                // A paused process cannot release the consumer; the partition
                // modes leave the source's own timeout of a silent consumer out.
                if !running(i) || s.pauses >= 1 || self.has("partition") {
                    return None;
                }
                if s.lease.holder == i && s.lease.epoch == s.instances[i].epoch {
                    next.lease.lost = 2;
                    next.waiting = 0;
                }
                next.pauses += 1;
                next.instances[i].status = Status::Paused;
            }
            Action::Resume(_)
            | Action::Serve(_)
            | Action::Partition(_)
            | Action::Heal(_)
            | Action::SelfFence(_) => {
                self.serve_or_partition(s, &mut next, &action)?;
            }
        }
        if Self::ingesting(&next) {
            next.waiting = 0;
        }
        (next != *s).then_some(next)
    }
    fn format_action(&self, action: &Action) -> String {
        match action {
            Action::Tick => "the clock ticks".into(),
            Action::Acquire(i) => format!("instance {i} acquires the expired lease"),
            Action::Renew(i) => format!("instance {i} renews its lease"),
            Action::Takeover(i) if self.has("no-generation") => {
                format!(
                    "instance {i} takes over (lease object only; the head generation is not raised)"
                )
            }
            Action::Takeover(i) if self.has("split") => {
                format!("instance {i} takes over the head at its next generation")
            }
            Action::Takeover(i) => {
                format!("instance {i} takes over the head (raises its generation)")
            }
            Action::Retake(i) if self.has("split") => {
                format!("instance {i} takes its head over again (lease unchanged)")
            }
            Action::Retake(i) => {
                format!(
                    "instance {i} moves its lease to the next generation to take its head over again"
                )
            }
            Action::Handoff(i) if self.has("unnamed") => {
                format!("instance {i} stops writing and renewing, naming no successor")
            }
            Action::Handoff(i) if self.has("release-first") => format!(
                "instance {i} names instance {} in the lease while still writing",
                (i + 1) % self.instances
            ),
            Action::Handoff(i) => format!(
                "instance {i} stops writing, then hands its lease to instance {}",
                (i + 1) % self.instances
            ),
            Action::StopWriting(i) => format!("instance {i} stops writing"),
            Action::DataWrite(i) => format!("instance {i} writes a data object"),
            Action::Read(i) => format!("instance {i} reads a source change and prepares a commit"),
            Action::Commit(i) => format!("instance {i}'s commit CAS arrives at the head"),
            Action::Ack(i) => format!("instance {i} acknowledges the source"),
            Action::Crash(i) => format!("instance {i} crashes"),
            Action::Restart(i) => format!("instance {i} restarts"),
            Action::Pause(i) => format!("instance {i} pauses (GC pause, VM freeze)"),
            Action::Resume(i) => format!("instance {i} resumes"),
            Action::Serve(i) => format!("instance {i} serves a read"),
            Action::Partition(i) => {
                format!("instance {i} is cut off from the location (it still reaches the source)")
            }
            Action::Heal(i) => format!("instance {i} reaches the location again"),
            Action::SelfFence(i) => format!(
                "instance {i}'s own lease expired while cut off: it releases the source consumer"
            ),
        }
    }
    fn format_step(&self, last_state: &State, action: Action) -> Option<String> {
        let s = self.next_state(last_state, action)?;
        let committers: Vec<String> = s
            .committers
            .iter()
            .map(|(g, i)| format!("i{i}@gen{g}"))
            .collect();
        Some(crate::explorer::summary(&[
            format!(
                "head: generation {}, {} changes committed {:?}; acknowledged {}",
                s.head.generation, s.head.pos, s.rows, s.acknowledged
            ),
            format!(
                "commits by (instance, generation): {}",
                committers.join(" ")
            ),
            format!(
                "ticks with no ingester since the last holder failure: {}",
                s.waiting
            ),
            format!(
                "lease generation {}; head taken over under lease generation {}",
                s.lease.epoch, s.head_epoch
            ),
            format!(
                "uncommitted buffers {:?}; source consumer {:?} (ingester blocked {} ticks)",
                s.instances
                    .iter()
                    .map(|n| n.buffer.clone())
                    .collect::<Vec<_>>(),
                s.consumer,
                s.blocked
            ),
            crate::explorer::flags(&[
                ("stale commit attempted", s.stale),
                ("lease churn", s.churn),
                ("takeover after crash", s.crash_takeover),
                ("paused writer resumed and was fenced", s.fenced_resume),
                ("standby served a read", s.standby_read),
                ("BAD read", s.bad_read),
                ("BAD read: duplicate or non-prefix rows", s.duplicate_read),
                (
                    "BAD read: uncommitted rows off the head",
                    s.uncommitted_read,
                ),
                ("writer read its uncommitted change", s.writer_read),
                ("demoted writer served committed rows", s.demoted_read),
                ("partitioned writer self-fenced", s.self_fenced),
                (
                    "committed while the old writer was partitioned",
                    s.partition_commit,
                ),
                ("file unreadable from another instance", s.unreadable_file),
            ]),
        ]))
    }
    fn as_svg(&self, path: stateright::Path<State, Action>) -> Option<String> {
        use crate::explorer::{Event, Timeline, Tone, state_and_trace, steps};
        let last = path.last_state().clone();
        let n = last.instances.len();
        let (lease, head) = (n, n + 1);
        let mut lane_names: Vec<String> = (0..n).map(|i| format!("instance {i}")).collect();
        lane_names.push("lease object".into());
        lane_names.push("head".into());
        let mut events = vec![];
        for (before, action, after) in steps(path) {
            let ev = match action {
                Action::Tick => Event::on(lease, format!("tick (lease {} left)", after.lease.left))
                    .tone(Tone::Gone),
                Action::Acquire(i) => {
                    Event::on(i, format!("acquire lease epoch {}", after.lease.epoch)).to(lease)
                }
                Action::Renew(i) => Event::on(i, "renew").to(lease),
                Action::Takeover(i) => {
                    // A takeover succeeds when the instance becomes the ingester; with
                    // fencing by the lease object alone the head generation stays put.
                    let ok = after.instances[i].generation != 0;
                    Event::on(
                        i,
                        if ok {
                            format!(
                                "takeover: ingester at generation {}",
                                after.instances[i].generation
                            )
                        } else {
                            "takeover rejected".into()
                        },
                    )
                    .to(head)
                    .tone(if ok { Tone::Live } else { Tone::Gone })
                }
                Action::Retake(i) => {
                    Event::on(i, format!("retake (lease epoch {})", after.lease.epoch)).to(lease)
                }
                Action::Handoff(i) => Event::on(i, "hand over").to(lease),
                Action::StopWriting(i) => Event::on(i, "stop writing"),
                Action::DataWrite(i) => Event::on(i, "data write").tone(if after.stale_data {
                    Tone::Bad
                } else {
                    Tone::Staged
                }),
                Action::Read(i) => Event::on(i, "read a change, prepare commit").tone(Tone::Staged),
                Action::Commit(i) => {
                    let ok = after.head.pos > before.head.pos;
                    Event::on(
                        i,
                        if ok {
                            format!("commit lands: change {}", after.head.pos)
                        } else {
                            "commit rejected (head moved or fenced)".into()
                        },
                    )
                    .to(head)
                    .tone(if ok { Tone::Live } else { Tone::Gone })
                }
                Action::Ack(i) => Event::on(i, "acknowledge source").tone(Tone::Actor),
                Action::Crash(i) => Event::on(i, "CRASH").tone(Tone::Bad),
                Action::Restart(i) => Event::on(i, "restart"),
                Action::Pause(i) => Event::on(i, "PAUSE").tone(Tone::Bad),
                Action::Resume(i) => Event::on(i, "resume"),
                Action::Serve(i) if before.instances[i].generation != 0 => {
                    Event::on(i, format!("serve local rows {:?}", self.view(&before, i)))
                        .tone(Tone::Actor)
                }
                Action::Serve(i) => Event::on(
                    head,
                    format!("instance {i} serves {:?}", self.view(&before, i)),
                )
                .to(i)
                .tone(Tone::Actor),
                Action::Partition(i) => Event::on(i, "CUT OFF from the location").tone(Tone::Bad),
                Action::Heal(i) => {
                    let fenced = after.instances[i].epoch == 0 && before.instances[i].epoch != 0;
                    Event::on(
                        i,
                        if fenced {
                            "reaches the location: fenced, steps down"
                        } else {
                            "reaches the location"
                        },
                    )
                    .to(lease)
                }
                Action::SelfFence(i) => {
                    Event::on(i, "own lease expired: release source consumer").tone(Tone::Gone)
                }
            };
            events.push(ev.breaking(&crate::explorer::broken(self, &before, &after)));
        }
        let mut boxes: Vec<(String, Vec<String>, Tone)> = last
            .instances
            .iter()
            .enumerate()
            .map(|(i, inst)| {
                let status = match inst.status {
                    Status::Running => "running",
                    Status::Paused => "PAUSED",
                    Status::Crashed => "CRASHED",
                };
                let mut lines = vec![
                    status.to_string(),
                    format!(
                        "believes lease epoch {} ({} ticks left)",
                        inst.epoch, inst.left
                    ),
                    if inst.generation == 0 {
                        "standby: serves reads".into()
                    } else {
                        format!("ingester at generation {}", inst.generation)
                    },
                ];
                if inst.partitioned {
                    lines.push("CUT OFF from the location".into());
                }
                if last.consumer == Some(i) {
                    lines.push("holds the source consumer".into());
                }
                if !inst.buffer.is_empty() {
                    lines.push(format!("uncommitted local rows {:?}", inst.buffer));
                }
                if let Some(c) = inst.pending {
                    lines.push(format!(
                        "prepared commit of change {} on (gen {}, pos {})",
                        c.change, c.base.generation, c.base.pos
                    ));
                }
                let tone = match inst.status {
                    Status::Running => Tone::Actor,
                    _ => Tone::Gone,
                };
                (format!("INSTANCE {i}"), lines, tone)
            })
            .collect();
        boxes.push((
            "LEASE OBJECT".into(),
            vec![
                format!("holder instance {}", last.lease.holder),
                format!("epoch {}", last.lease.epoch),
                format!("{} ticks to expiry", last.lease.left),
            ],
            if last.lease.left > 0 {
                Tone::Live
            } else {
                Tone::Gone
            },
        ));
        boxes.push((
            "HEAD".into(),
            vec![
                format!("generation {}", last.head.generation),
                format!("changes committed: {}", last.head.pos),
                format!("acknowledged: {}", last.acknowledged),
            ],
            Tone::Live,
        ));
        Some(state_and_trace(
            &boxes,
            &Timeline {
                lanes: lane_names,
                events,
            },
        ))
    }
    fn properties(&self) -> Vec<Property<Self>> {
        let mut p = vec![
            Property::always("source change applied at most once", |_, s: &State| {
                s.rows
                    .iter()
                    .enumerate()
                    .all(|(i, c)| !s.rows[..i].contains(c))
            }),
            Property::always("head rows are the source prefix", |_, s: &State| {
                s.rows.len() == s.head.pos && s.rows == (1..=s.rows.len()).collect::<Vec<_>>()
            }),
            Property::always("acknowledged source changes committed", |_, s: &State| {
                s.acknowledged <= s.head.pos
            }),
            Property::always("no stale-generation commit accepted", |_, s: &State| {
                !s.stale
            }),
            Property::always("one ingesting instance per generation", |_, s: &State| {
                s.committers.windows(2).all(|w| w[0].0 != w[1].0)
            }),
            Property::always("standby reads a committed prefix", |_, s: &State| {
                !s.bad_read
            }),
            Property::always(
                "every instance reads a source prefix, with no row twice",
                |_, s: &State| !s.duplicate_read,
            ),
            Property::always(
                "an instance reading the head reads no row beyond it",
                |_, s: &State| !s.uncommitted_read,
            ),
            Property::always(
                "standbys and new owners read every committed file",
                |_, s: &State| !s.unreadable_file,
            ),
            Property::sometimes("takeover after holder crash", |_, s: &State| {
                s.crash_takeover
            }),
            // The lease grants the generation the head checks.
            Property::always(
                "a head takeover carries its lease's generation",
                |_, s: &State| s.head_epoch == 0 || s.head.generation == s.head_epoch,
            ),
            Property::sometimes(
                "standby serves reads while another ingests",
                |_, s: &State| s.standby_read,
            ),
            Property::sometimes(
                "all source changes acknowledged across a takeover",
                |_, s: &State| s.acknowledged == CHANGES && s.fenced >= 2,
            ),
            Property::sometimes(
                "demoted writer discards its buffer and serves committed rows",
                |_, s: &State| s.demoted_read,
            ),
        ];
        p.push(Property::always(
            "every instance reads only committed rows",
            |_, s: &State| !s.served_uncommitted,
        ));
        p.push(Property::sometimes(
            "writer serves committed rows from its table",
            |_, s: &State| s.writer_served,
        ));
        // The control that serves a writer's buffer must reach the read it
        // breaks.
        if self.has("serves-buffer") {
            p.push(Property::sometimes(
                "writer reads its uncommitted change",
                |_, s: &State| s.writer_read,
            ));
        }
        if self.has("handoff") {
            p.extend([
                Property::always(
                    "no data write below the head's generation",
                    |_, s: &State| !s.stale_data,
                ),
                Property::always(
                    "a handed-over lease is taken without a lapse",
                    |_, s: &State| s.handoff_wait.is_none_or(|wait| wait == 0),
                ),
                Property::sometimes(
                    "the instance handed the lease writes data under it",
                    |_, s: &State| s.handed_write,
                ),
                Property::sometimes(
                    "a handoff completes and the new holder commits",
                    |_, s: &State| {
                        (s.handed_over || s.handoffs > 0 && s.fenced >= 2)
                            && s.committers.iter().any(|&(g, _)| g >= 2)
                    },
                ),
            ]);
        }
        if self.has("restart") {
            p.push(Property::sometimes(
                "a restarted instance takes its live lease over and commits",
                |_, s: &State| s.restart_takeover && s.committers.iter().any(|&(g, _)| g >= 2),
            ));
        }
        if self.has("retake") {
            p.push(Property::sometimes(
                "a holder takes its head over again and commits",
                |_, s: &State| {
                    s.retakes > 0
                        && s.committers
                            .iter()
                            .any(|&(g, _)| g == s.head.generation && g >= 2)
                },
            ));
        }
        if self.has("partition") {
            p.extend([
                Property::always(
                    "new lease holder not blocked from the source consumer",
                    |_, s: &State| s.blocked <= CONSUMER_GRACE,
                ),
                Property::sometimes(
                    "partitioned writer releases the consumer at its lease expiry",
                    |_, s: &State| s.self_fenced,
                ),
                Property::sometimes(
                    "new writer commits while the old one is partitioned",
                    |_, s: &State| s.partition_commit,
                ),
            ]);
        } else {
            // Pausing is outside the partition graphs.
            p.push(Property::sometimes(
                "paused writer resumes and is fenced",
                |_, s: &State| s.fenced_resume,
            ));
        }
        if self.timed() {
            p.extend([
                Property::always("lease exclusive until expiry", |_, s: &State| {
                    s.instances
                        .iter()
                        .filter(|n| n.status != Status::Crashed && n.epoch > 0 && n.left > 0)
                        .count()
                        <= 1
                }),
                Property::always("healthy holder keeps its lease", |_, s: &State| !s.churn),
                Property::sometimes("outage lasts the full lease duration", |_, s: &State| {
                    s.waiting == DURATION
                }),
            ]);
            // A holder that loads its logs ingests once they load, however
            // long that takes.
            if !self.has("slow-load") {
                p.push(Property::always(
                    "ingesting again within the lease duration",
                    |_, s: &State| s.waiting <= DURATION,
                ));
            }
        } else {
            p.push(Property::sometimes(
                "two instances ingest on unexpired leases",
                |_, s: &State| {
                    s.instances
                        .iter()
                        .filter(|n| n.status == Status::Running && n.generation > 0 && n.left > 0)
                        .count()
                        >= 2
                },
            ));
        }
        p
    }
}

/// What one action of a standby trace did, as a replay checks it against the
/// implementation.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum StepKind {
    Tick,
    /// The instance acquired the lease at this generation.
    Acquire {
        instance: usize,
        epoch: usize,
    },
    /// The instance renewed its lease, or (`renewed: false`) found another
    /// instance holds it and stepped down.
    Renew {
        instance: usize,
        renewed: bool,
    },
    /// The instance took the head over at `generation`, or was refused.
    Takeover {
        instance: usize,
        accepted: bool,
        generation: usize,
    },
    /// The instance takes its head over again: under lease generation
    /// `epoch` (`None` in the `split` control, which leaves the lease as is).
    Retake {
        instance: usize,
        epoch: Option<usize>,
    },
    /// The holder handed its lease over: to `to`, or (`None`, the `unnamed`
    /// control) to no one.
    Handoff {
        instance: usize,
        to: Option<usize>,
    },
    /// The holder stopped writing (the `release-first` control).
    StopWriting {
        instance: usize,
    },
    /// The instance wrote a data object outside a commit.
    DataWrite {
        instance: usize,
    },
    /// The instance prepared a commit of source change `change`.
    Read {
        instance: usize,
        change: usize,
    },
    /// The instance's prepared commit reached the head.
    Commit {
        instance: usize,
        outcome: CommitOutcome,
    },
    Ack {
        instance: usize,
    },
    Crash {
        instance: usize,
    },
    Restart {
        instance: usize,
    },
    Pause {
        instance: usize,
    },
    Resume {
        instance: usize,
    },
    Serve {
        instance: usize,
    },
}

/// How a prepared commit fared at the head.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CommitOutcome {
    Accepted,
    /// Refused because the head moved under the same generation; the writer
    /// reads the head again.
    Rebase,
    /// Refused by a newer generation; the writer steps down.
    Fenced,
    /// Refused after the instance had already moved on from the generation
    /// that prepared it.
    Stale,
}

/// One step of a standby trace: what the action did and the state after it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Step {
    pub kind: StepKind,
    pub lease_epoch: usize,
    pub head_generation: usize,
    pub rows: Vec<usize>,
}

fn parse(text: &str) -> Option<Action> {
    let (name, arg) = match text.split_once('(') {
        Some((name, rest)) => (name, Some(rest.strip_suffix(')')?.trim().parse().ok()?)),
        None => (text, None),
    };
    Some(match (name, arg) {
        ("Tick", None) => Action::Tick,
        ("Acquire", Some(i)) => Action::Acquire(i),
        ("Renew", Some(i)) => Action::Renew(i),
        ("Takeover", Some(i)) => Action::Takeover(i),
        ("Retake", Some(i)) => Action::Retake(i),
        ("Handoff", Some(i)) => Action::Handoff(i),
        ("StopWriting", Some(i)) => Action::StopWriting(i),
        ("DataWrite", Some(i)) => Action::DataWrite(i),
        ("Read", Some(i)) => Action::Read(i),
        ("Commit", Some(i)) => Action::Commit(i),
        ("Ack", Some(i)) => Action::Ack(i),
        ("Crash", Some(i)) => Action::Crash(i),
        ("Restart", Some(i)) => Action::Restart(i),
        ("Pause", Some(i)) => Action::Pause(i),
        ("Resume", Some(i)) => Action::Resume(i),
        ("Serve", Some(i)) => Action::Serve(i),
        _ => return None,
    })
}

/// Step the model through `actions` (as a trace prints them) and say what
/// each did. `None` when an action does not parse or is not enabled, or is
/// a partition step.
#[must_use]
pub fn steps(mode: &str, actions: &[String]) -> Option<Vec<Step>> {
    let protocol = Protocol::new(mode);
    let mut state = protocol.init_states().pop()?;
    let mut out = Vec::with_capacity(actions.len());
    for text in actions {
        let action = parse(text)?;
        let next = protocol.next_state(&state, action.clone())?;
        let kind = match action {
            Action::Tick => StepKind::Tick,
            Action::Acquire(i) => StepKind::Acquire {
                instance: i,
                epoch: next.lease.epoch,
            },
            Action::Renew(i) => StepKind::Renew {
                instance: i,
                renewed: next.instances[i].epoch != 0,
            },
            Action::Takeover(i) => StepKind::Takeover {
                instance: i,
                accepted: next.instances[i].generation != 0,
                generation: next.instances[i].generation,
            },
            Action::Retake(i) => StepKind::Retake {
                instance: i,
                epoch: (!protocol.has("split")).then_some(next.lease.epoch),
            },
            Action::Handoff(i) => StepKind::Handoff {
                instance: i,
                to: next.lease.handoff,
            },
            Action::StopWriting(i) => StepKind::StopWriting { instance: i },
            Action::DataWrite(i) => StepKind::DataWrite { instance: i },
            Action::Read(i) => StepKind::Read {
                instance: i,
                change: next.instances[i].pending?.change,
            },
            Action::Commit(i) => StepKind::Commit {
                instance: i,
                outcome: if next.head.pos > state.head.pos {
                    CommitOutcome::Accepted
                } else if next.instances[i].generation == 0 && state.instances[i].generation != 0 {
                    CommitOutcome::Fenced
                } else if next.instances[i].base != state.instances[i].base {
                    CommitOutcome::Rebase
                } else {
                    CommitOutcome::Stale
                },
            },
            Action::Ack(i) => StepKind::Ack { instance: i },
            Action::Crash(i) => StepKind::Crash { instance: i },
            Action::Restart(i) => StepKind::Restart { instance: i },
            Action::Pause(i) => StepKind::Pause { instance: i },
            Action::Resume(i) => StepKind::Resume { instance: i },
            Action::Serve(i) => StepKind::Serve { instance: i },
            // The partition steps have no counterpart a replay drives (`parse`
            // reads none of them), so a trace naming one is not replayed.
            Action::Partition(_) | Action::Heal(_) | Action::SelfFence(_) => return None,
        };
        out.push(Step {
            kind,
            lease_epoch: next.lease.epoch,
            head_generation: next.head.generation,
            rows: next.rows.clone(),
        });
        state = next;
    }
    Some(out)
}

#[cfg(test)]
mod explorer_tests {
    use super::{Action, Protocol, State};
    use stateright::{Model, Path};
    use std::collections::{HashMap, HashSet, VecDeque};

    /// The takeover label follows the mode: only with head fencing does it
    /// raise the generation.
    #[test]
    fn takeover_label_follows_the_mode() {
        assert_eq!(
            Protocol::new("standby").format_action(&Action::Takeover(1)),
            "instance 1 takes over the head (raises its generation)"
        );
        assert_eq!(
            Protocol::new("standby-no-generation").format_action(&Action::Takeover(1)),
            "instance 1 takes over (lease object only; the head generation is not raised)"
        );
    }

    /// With fencing by the lease object alone, a takeover succeeds without
    /// raising the head's generation; the timeline must still call it a
    /// takeover.
    #[test]
    fn lease_only_takeover_is_drawn_as_a_takeover() {
        let model = Protocol::new("standby-no-generation");
        let init = model.init_states().remove(0);
        let mut parent: HashMap<State, (State, Action)> = HashMap::new();
        let mut seen = HashSet::from([init.clone()]);
        let mut queue = VecDeque::from([init.clone()]);
        let mut found = None;
        'search: while let Some(state) = queue.pop_front() {
            let mut candidates = vec![];
            model.actions(&state, &mut candidates);
            for action in candidates {
                let Some(next) = model.next_state(&state, action.clone()) else {
                    continue;
                };
                if let Action::Takeover(i) = action
                    && next.instances[i].generation != 0
                {
                    let mut actions = vec![action];
                    let mut at = state;
                    while let Some((before, a)) = parent.get(&at) {
                        actions.push(a.clone());
                        at = before.clone();
                    }
                    actions.reverse();
                    found = Some(actions);
                    break 'search;
                }
                if seen.insert(next.clone()) {
                    parent.insert(next.clone(), (state.clone(), action));
                    queue.push_back(next);
                }
            }
        }
        let actions = found.expect("a successful takeover");
        let path = Path::from_actions(&model, init, &actions).expect("the path replays");
        let svg = model.as_svg(path).expect("standby draws");
        assert!(!svg.contains("takeover rejected"), "{actions:?}");
        assert!(
            svg.contains("takeover: ingester at generation"),
            "{actions:?}"
        );
    }
}
