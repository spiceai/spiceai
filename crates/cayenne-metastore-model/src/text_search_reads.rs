// Copyright 2024-2026 The Spice.ai OSS Authors
// SPDX-License-Identifier: Apache-2.0

//! A native full-text search over a scan view. The view captures the live
//! data files, and the search reads them through the full-text runs that
//! cover them: a file a search reads with no run in its view fails the
//! search. Object-native readers do not register with the writer, so the only
//! thing that keeps the objects a view names in storage is time: the writer
//! deletes a retired data file, or the object of an unregistered run, only
//! after the retention from when it retired it, and a search starts no read
//! past the retention after its view was last confirmed current. A
//! confirmation re-reads the head: it extends the view's deadline only while
//! the head still names the view's files and runs.
//!
//! Data files f0 and f1 are live and covered by run A. File fz was retired
//! before the reader started, and run Z covers it. A compaction retires f0
//! and f1 and makes f2 live with its run B, in one commit. A run is
//! unregistered (its object retired) once none of its files is live, the
//! earliest a retirement may take it; the writer deletes retired objects after
//! the retention.
//!
//! Controls: `runs-at-read` captures the files with the view and takes the
//! runs from the head when the search reads, as a search that reads the
//! catalog after its capture does; `no-deadline` reads however long after the
//! capture; `confirm-ignores-runs` extends the deadline when the head names
//! the view's files, whatever runs it names.
use stateright::{Model, Property};

/// Ticks a retired object stays in storage.
const RETENTION: u8 = 2;
/// The last tick of the clock.
const CLOCK: u8 = RETENTION + 3;

const F0: usize = 0;
const F1: usize = 1;
const F2: usize = 2;
const FZ: usize = 3;
const FILES: usize = 4;
const RUN_A: usize = 0;
const RUN_B: usize = 1;
const RUN_Z: usize = 2;
const RUNS: usize = 3;

/// The files run `run` covers, as a bit set.
fn covers(run: usize) -> u8 {
    match run {
        RUN_A => (1 << F0) | (1 << F1),
        RUN_B => 1 << F2,
        _ => 1 << FZ,
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
enum File {
    Absent,
    Live,
    /// Retired at this tick, still in storage.
    Retired(u8),
    Deleted,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
enum Run {
    Absent,
    Registered,
    /// Unregistered, and its object retired, at this tick.
    Unregistered(u8),
    Deleted,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
enum Phase {
    Idle,
    /// Holds a captured view and has not read it yet.
    Holding,
    Read,
    /// Stopped at its read deadline.
    Stopped,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
struct Reader {
    phase: Phase,
    /// The captured files, as a bit set.
    files: u8,
    /// The captured runs, as a bit set.
    runs: u8,
    captured_at: u8,
    /// When the view was last known current.
    current_at: u8,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Rule {
    Protocol,
    RunsAtRead,
    NoDeadline,
    ConfirmIgnoresRuns,
}

#[derive(Clone, Debug)]
pub(crate) struct Protocol {
    rule: Rule,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
#[expect(
    clippy::struct_excessive_bools,
    reason = "Independent finite-state protocol facts and witness flags"
)]
pub(crate) struct State {
    now: u8,
    files: [File; FILES],
    runs: [Run; RUNS],
    reader: Reader,
    /// A search read a file that no run of its view covers.
    uncovered: bool,
    /// A search read a deleted object.
    missing: bool,
    /// A search read after a run of its view was unregistered.
    read_after_unregister: bool,
    /// A search read past the deadline of its capture, kept by a confirmation.
    read_after_confirmation: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Action {
    Capture,
    Confirm,
    Read,
    Stop,
    Compact,
    Unregister(usize),
    DeleteFile(usize),
    DeleteRun(usize),
    Tick,
}

impl Protocol {
    pub(crate) fn new(mode: &str) -> Self {
        let rule = if mode.contains("runs-at-read") {
            Rule::RunsAtRead
        } else if mode.contains("no-deadline") {
            Rule::NoDeadline
        } else if mode.contains("confirm-ignores-runs") {
            Rule::ConfirmIgnoresRuns
        } else {
            Rule::Protocol
        };
        Self { rule }
    }

    fn live(s: &State) -> u8 {
        (0..FILES)
            .filter(|&f| s.files[f] == File::Live)
            .fold(0, |set, f| set | (1 << f))
    }

    fn registered(s: &State) -> u8 {
        (0..RUNS)
            .filter(|&r| s.runs[r] == Run::Registered)
            .fold(0, |set, r| set | (1 << r))
    }

    fn passed(s: &State) -> bool {
        s.now >= s.reader.current_at + RETENTION
    }

    /// Whether a head read now finds the reader's view current.
    fn confirms(&self, s: &State) -> bool {
        s.reader.files == Self::live(s)
            && match self.rule {
                Rule::Protocol | Rule::NoDeadline => s.reader.runs == Self::registered(s),
                Rule::RunsAtRead | Rule::ConfirmIgnoresRuns => true,
            }
    }

    fn enabled(&self, s: &State, action: Action) -> bool {
        let holding = s.reader.phase == Phase::Holding;
        match action {
            Action::Capture => s.reader.phase == Phase::Idle,
            Action::Confirm => holding && self.confirms(s),
            Action::Read => holding && (self.rule == Rule::NoDeadline || !Self::passed(s)),
            Action::Stop => holding && self.rule != Rule::NoDeadline && Self::passed(s),
            Action::Compact => {
                s.files[F0] == File::Live
                    && s.files[F1] == File::Live
                    && s.files[F2] == File::Absent
            }
            Action::Unregister(r) => s.runs[r] == Run::Registered && covers(r) & Self::live(s) == 0,
            Action::DeleteFile(f) => {
                matches!(s.files[f], File::Retired(at) if s.now > at + RETENTION)
            }
            Action::DeleteRun(r) => {
                matches!(s.runs[r], Run::Unregistered(at) if s.now > at + RETENTION)
            }
            Action::Tick => s.now < CLOCK,
        }
    }
}

impl Model for Protocol {
    type State = State;
    type Action = Action;

    fn init_states(&self) -> Vec<State> {
        let mut files = [File::Absent; FILES];
        files[F0] = File::Live;
        files[F1] = File::Live;
        files[FZ] = File::Retired(0);
        let mut runs = [Run::Absent; RUNS];
        runs[RUN_A] = Run::Registered;
        runs[RUN_Z] = Run::Registered;
        vec![State {
            now: 0,
            files,
            runs,
            reader: Reader {
                phase: Phase::Idle,
                files: 0,
                runs: 0,
                captured_at: 0,
                current_at: 0,
            },
            uncovered: false,
            missing: false,
            read_after_unregister: false,
            read_after_confirmation: false,
        }]
    }

    fn actions(&self, s: &State, a: &mut Vec<Action>) {
        a.extend([
            Action::Capture,
            Action::Confirm,
            Action::Read,
            Action::Stop,
            Action::Compact,
            Action::Tick,
        ]);
        for r in 0..RUNS {
            a.extend([Action::Unregister(r), Action::DeleteRun(r)]);
        }
        a.extend((0..FILES).map(Action::DeleteFile));
        a.retain(|&action| self.enabled(s, action));
        crate::prune_for_simulation(self, s, a);
    }

    fn next_state(&self, s: &State, action: Action) -> Option<State> {
        if !self.enabled(s, action) {
            return None;
        }
        let mut next = s.clone();
        match action {
            Action::Capture => {
                next.reader = Reader {
                    phase: Phase::Holding,
                    files: Self::live(s),
                    runs: if self.rule == Rule::RunsAtRead {
                        0
                    } else {
                        Self::registered(s)
                    },
                    captured_at: s.now,
                    current_at: s.now,
                };
            }
            Action::Confirm => next.reader.current_at = s.now,
            Action::Read => {
                let runs = if self.rule == Rule::RunsAtRead {
                    Self::registered(s)
                } else {
                    s.reader.runs
                };
                let covered = (0..RUNS)
                    .filter(|&r| runs & (1 << r) != 0)
                    .fold(0, |set, r| set | covers(r));
                next.uncovered |= s.reader.files & !covered != 0;
                next.missing |= (0..FILES)
                    .any(|f| s.reader.files & (1 << f) != 0 && s.files[f] == File::Deleted)
                    || (0..RUNS).any(|r| runs & (1 << r) != 0 && s.runs[r] == Run::Deleted);
                next.read_after_unregister |= (0..RUNS)
                    .any(|r| s.reader.runs & (1 << r) != 0 && s.runs[r] != Run::Registered);
                next.read_after_confirmation |= s.now >= s.reader.captured_at + RETENTION;
                next.reader.phase = Phase::Read;
            }
            Action::Stop => next.reader.phase = Phase::Stopped,
            Action::Compact => {
                next.files[F0] = File::Retired(s.now);
                next.files[F1] = File::Retired(s.now);
                next.files[F2] = File::Live;
                next.runs[RUN_B] = Run::Registered;
            }
            Action::Unregister(r) => next.runs[r] = Run::Unregistered(s.now),
            Action::DeleteFile(f) => next.files[f] = File::Deleted,
            Action::DeleteRun(r) => next.runs[r] = Run::Deleted,
            Action::Tick => next.now += 1,
        }
        (next != *s).then_some(next)
    }

    fn format_action(&self, action: &Action) -> String {
        let file = |f: usize| ["f0", "f1", "f2", "fz"][f];
        let run = |r: usize| ["A", "B", "Z"][r];
        match *action {
            Action::Capture => "a text search captures its scan view".to_string(),
            Action::Confirm => "a head read finds the search's view current".to_string(),
            Action::Read => "the search reads its view's files and runs".to_string(),
            Action::Stop => "the search stops at its read deadline".to_string(),
            Action::Compact => {
                "a compaction retires f0 and f1 and commits f2 with run B".to_string()
            }
            Action::Unregister(r) => format!("a commit unregisters run {}", run(r)),
            Action::DeleteFile(f) => format!("the writer deletes data file {}", file(f)),
            Action::DeleteRun(r) => format!("the writer deletes the object of run {}", run(r)),
            Action::Tick => "the clock ticks".to_string(),
        }
    }

    fn properties(&self) -> Vec<Property<Self>> {
        vec![
            Property::always(
                "every file a text search reads has a run in its view",
                |_, s: &State| !s.uncovered,
            ),
            Property::always(
                "a text search reads only objects that exist",
                |_, s: &State| !s.missing,
            ),
            Property::sometimes(
                "a text search reads after a run of its view is unregistered",
                |_, s: &State| s.read_after_unregister,
            ),
            Property::sometimes(
                "a text search stops at its read deadline",
                |_, s: &State| s.reader.phase == Phase::Stopped,
            ),
            Property::sometimes(
                "a confirmation keeps a text search reading past its first deadline",
                |_, s: &State| s.read_after_confirmation,
            ),
        ]
    }
}
