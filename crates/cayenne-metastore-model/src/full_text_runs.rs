// Copyright 2024-2026 The Spice.ai OSS Authors
// SPDX-License-Identifier: Apache-2.0

//! Full-text index runs and their retirement. A full-text run indexes the data
//! files of one commit, so it can span several files: here run A covers data
//! files d0 and d1, written by one append, and run B covers d2, the output of
//! a compaction. The commit that makes a run's files live registers the run,
//! with the files it covers. A compaction can replace a subset of a run's
//! files (d0 alone) or all of them (d0 and d1). A protected snapshot can keep
//! files the current snapshot no longer names.
//!
//! A data file is readable while the current snapshot or a protected snapshot
//! names it, while a write holds it uncommitted, and while it is retired and
//! not yet forgotten. A retired file is deleted and forgotten once its
//! retention has passed: a tick of the retention clock makes everything
//! retired before it due. A restart starts every retention again.
//!
//! The protocol: one commit unregisters a registered run and retires its
//! object once no covered file is readable. The orphan sweep retires a run
//! object no run is registered for once no covered file is readable. The
//! retirement sweep deletes a retired run object once its retention has
//! passed, then forgets it. A run registered by a log written before coverage
//! was recorded has no coverage, and is never retired until a sweep records
//! its coverage, read from the run's header. A scan captures the registered
//! runs and reads them until its deadline, the next tick. Each retirement is
//! in the log, so a restart replays it.
//!
//! Controls: `retire-one-gone` retires a run once one covered file is gone,
//! the lookup-index rule; `ignores-protected` does not count a protected
//! snapshot's files as readable; `delete-before-reclaim` deletes a retired run
//! object before its retention has passed; `orphan-ignores-in-flight` does not
//! count a file a write holds as readable in the orphan sweep;
//! `retire-unlogged` retires a run without logging it, so a restart registers
//! it again.
use stateright::{Model, Property};

const D0: u8 = 1;
const D1: u8 = 1 << 1;
const D2: u8 = 1 << 2;
const A: u8 = 1;
const B: u8 = 1 << 1;
const TICKS: u8 = 3;
const SCANS: u8 = 2;
const RESTARTS: u8 = 1;

/// The data files run `run` covers.
fn covers(run: u8) -> u8 {
    if run == A { D0 | D1 } else { D2 }
}
/// The run that covers data file `file`.
fn run_of(file: u8) -> u8 {
    if file == D2 { B } else { A }
}
fn bits(set: u8) -> impl Iterator<Item = u8> {
    (0..8_u8)
        .map(|i| 1_u8 << i)
        .filter(move |bit| set & bit != 0)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Rule {
    Protocol,
    RetireOneGone,
    IgnoresProtected,
    DeleteBeforeReclaim,
    OrphanIgnoresInFlight,
    RetireUnlogged,
}

#[derive(Clone, Debug)]
pub(crate) struct Protocol {
    rule: Rule,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
struct Scan {
    epoch: u8,
    runs: u8,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
#[expect(
    clippy::struct_excessive_bools,
    reason = "Independent finite-state protocol facts and witness flags"
)]
pub(crate) struct State {
    /// Data files the current snapshot names.
    current: u8,
    /// Data files a protected snapshot names.
    protected: u8,
    /// Data files a write holds uncommitted.
    uploaded: u8,
    /// Data files a write left behind uncommitted, not yet retired.
    orphan_data: u8,
    /// Retired data files not yet forgotten.
    retired: u8,
    /// Retired data files whose retention has passed.
    data_due: u8,
    /// Deleted and forgotten data files.
    gone: u8,
    appended: bool,
    protect_used: bool,
    /// The inputs of the compaction in flight.
    compaction: Option<u8>,
    compacted: bool,
    /// Run objects in the store.
    store: u8,
    /// Registered runs.
    registered: u8,
    /// Registered runs whose coverage is recorded.
    known: u8,
    /// Retired run objects not yet forgotten.
    run_retired: u8,
    /// Retired run objects whose retention has passed.
    run_due: u8,
    /// Runs retired by a commit that was not logged (control only).
    unlogged: u8,
    epoch: u8,
    restarts: u8,
    scan: Option<Scan>,
    scans: u8,
    /// Run A was registered by a log written before coverage was recorded.
    old_layout: bool,
    /// Runs the last retirement sweep left registered with no readable file.
    swept_dead: u8,
    /// A run was unregistered and retired by the sweep.
    retired_by_sweep: bool,
    /// A retired run object was deleted.
    reclaimed: bool,
    /// An unregistered run object was retired by the orphan sweep.
    orphan_retired: bool,
    /// A run registered without coverage was retired after its coverage was recorded.
    old_layout_retired: bool,
    /// A scan captured a run of which no file is readable.
    captured_unreadable: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Action {
    Append,
    Protect,
    Unprotect,
    CompactStart(u8),
    CompactCommit,
    CompactAbort,
    OrphanDataRetire,
    Tick,
    DataForget(u8),
    RecordCoverage,
    RetireRuns,
    RetireOrphans,
    RunDelete(u8),
    RunForget(u8),
    Restart,
    ScanCapture,
}

impl Protocol {
    pub(crate) fn new(mode: &str) -> Self {
        let rule = if mode.contains("retire-one-gone") {
            Rule::RetireOneGone
        } else if mode.contains("ignores-protected") {
            Rule::IgnoresProtected
        } else if mode.contains("delete-before-reclaim") {
            Rule::DeleteBeforeReclaim
        } else if mode.contains("orphan-ignores-in-flight") {
            Rule::OrphanIgnoresInFlight
        } else if mode.contains("retire-unlogged") {
            Rule::RetireUnlogged
        } else {
            Rule::Protocol
        };
        Self { rule }
    }
    /// The data files the protocol counts as readable.
    fn readable(s: &State) -> u8 {
        s.current | s.protected | s.uploaded | s.retired
    }
    /// The data files the registered-run sweep counts as readable under this rule.
    fn readable_for_sweep(&self, s: &State) -> u8 {
        if self.rule == Rule::IgnoresProtected {
            s.current | s.uploaded | s.retired
        } else {
            Self::readable(s)
        }
    }
    /// The data files the orphan sweep counts as readable under this rule.
    fn readable_for_orphans(&self, s: &State) -> u8 {
        if self.rule == Rule::OrphanIgnoresInFlight {
            s.current | s.protected | s.retired
        } else {
            Self::readable(s)
        }
    }
    /// The registered runs, with coverage, the sweep retires.
    fn sweep_retires(&self, s: &State) -> u8 {
        let readable = self.readable_for_sweep(s);
        bits(s.registered & s.known)
            .filter(|&run| {
                if self.rule == Rule::RetireOneGone {
                    covers(run) & !readable != 0
                } else {
                    covers(run) & readable == 0
                }
            })
            .fold(0, |set, run| set | run)
    }
    /// The unregistered run objects the orphan sweep retires.
    fn orphans(&self, s: &State) -> u8 {
        let readable = self.readable_for_orphans(s);
        bits(s.store & !s.registered & !s.run_retired)
            .filter(|&run| covers(run) & readable == 0)
            .fold(0, |set, run| set | run)
    }
    fn retire_data(next: &mut State, files: u8) {
        next.retired |= files;
        next.data_due &= !files;
    }
}

impl Model for Protocol {
    type State = State;
    type Action = Action;
    fn init_states(&self) -> Vec<State> {
        let fresh = State {
            current: 0,
            protected: 0,
            uploaded: 0,
            orphan_data: 0,
            retired: 0,
            data_due: 0,
            gone: 0,
            appended: false,
            protect_used: false,
            compaction: None,
            compacted: false,
            store: 0,
            registered: 0,
            known: 0,
            run_retired: 0,
            run_due: 0,
            unlogged: 0,
            epoch: 0,
            restarts: 0,
            scan: None,
            scans: 0,
            old_layout: false,
            swept_dead: 0,
            retired_by_sweep: false,
            reclaimed: false,
            orphan_retired: false,
            old_layout_retired: false,
            captured_unreadable: false,
        };
        let old_layout = State {
            current: D0 | D1,
            appended: true,
            store: A,
            registered: A,
            old_layout: true,
            ..fresh.clone()
        };
        vec![fresh, old_layout]
    }
    fn actions(&self, s: &State, a: &mut Vec<Action>) {
        a.extend([
            Action::Append,
            Action::Protect,
            Action::Unprotect,
            Action::CompactStart(D0),
            Action::CompactStart(D0 | D1),
            Action::CompactCommit,
            Action::CompactAbort,
            Action::OrphanDataRetire,
            Action::Tick,
            Action::RecordCoverage,
            Action::RetireRuns,
            Action::RetireOrphans,
            Action::Restart,
            Action::ScanCapture,
        ]);
        a.extend(bits(D0 | D1 | D2).map(Action::DataForget));
        for run in bits(A | B) {
            a.extend([Action::RunDelete(run), Action::RunForget(run)]);
        }
        a.retain(|action| self.enabled(s, action));
        crate::prune_for_simulation(self, s, a);
    }
    fn next_state(&self, s: &State, action: Action) -> Option<State> {
        if !self.enabled(s, &action) {
            return None;
        }
        let mut next = s.clone();
        match action {
            Action::Append => {
                next.appended = true;
                next.current |= D0 | D1;
                next.store |= A;
                next.registered |= A;
                next.known |= A;
            }
            Action::Protect => {
                next.protect_used = true;
                next.protected = s.current;
            }
            Action::Unprotect => {
                next.protected = 0;
                Self::retire_data(&mut next, s.protected & !s.current);
            }
            Action::CompactStart(inputs) => {
                next.compacted = true;
                next.compaction = Some(inputs);
                next.uploaded |= D2;
                next.store |= B;
            }
            Action::CompactCommit => {
                let inputs = s.compaction?;
                next.compaction = None;
                next.current = (s.current & !inputs) | D2;
                next.uploaded &= !D2;
                next.registered |= B;
                next.known |= B;
                Self::retire_data(&mut next, inputs & !s.protected);
            }
            Action::CompactAbort => {
                next.compaction = None;
                next.uploaded &= !D2;
                next.orphan_data |= D2;
            }
            Action::OrphanDataRetire => {
                next.orphan_data &= !D2;
                Self::retire_data(&mut next, D2);
            }
            Action::Tick => {
                next.epoch += 1;
                next.data_due = s.retired;
                next.run_due = s.run_retired;
            }
            Action::DataForget(file) => {
                next.retired &= !file;
                next.data_due &= !file;
                next.gone |= file;
            }
            Action::RecordCoverage => next.known |= s.registered & s.store,
            Action::RetireRuns => {
                let retiring = self.sweep_retires(s);
                next.registered &= !retiring;
                next.run_retired |= retiring;
                next.run_due &= !retiring;
                if self.rule == Rule::RetireUnlogged {
                    next.unlogged |= retiring;
                }
                next.retired_by_sweep |= retiring != 0;
                next.old_layout_retired |= s.old_layout && retiring & A != 0;
                let readable = Self::readable(&next);
                next.swept_dead = bits(next.registered & next.known)
                    .filter(|&run| covers(run) & readable == 0)
                    .fold(0, |set, run| set | run);
            }
            Action::RetireOrphans => {
                let orphans = self.orphans(s);
                next.run_retired |= orphans;
                next.run_due &= !orphans;
                next.orphan_retired |= orphans != 0;
            }
            Action::RunDelete(run) => {
                next.store &= !run;
                next.reclaimed = true;
            }
            Action::RunForget(run) => next.run_retired &= !run,
            Action::Restart => {
                next.restarts += 1;
                if s.compaction.is_some() {
                    next.compaction = None;
                    next.uploaded &= !D2;
                    next.orphan_data |= D2;
                }
                next.data_due = 0;
                next.run_due = 0;
                next.scan = None;
                // An unlogged retirement is lost: the run is registered again.
                next.registered |= s.unlogged & s.run_retired;
                next.run_retired &= !s.unlogged;
                next.unlogged = 0;
            }
            Action::ScanCapture => {
                next.scans += 1;
                next.scan = Some(Scan {
                    epoch: s.epoch,
                    runs: s.registered,
                });
                let readable = Self::readable(s);
                next.captured_unreadable |=
                    bits(s.registered).any(|run| covers(run) & readable == 0);
            }
        }
        (next != *s).then_some(next)
    }
    fn format_action(&self, action: &Action) -> String {
        let files = |set: u8| {
            bits(set)
                .map(|file| format!("d{}", file.trailing_zeros()))
                .collect::<Vec<_>>()
                .join("+")
        };
        let run = |run: u8| if run == A { "A" } else { "B" };
        match *action {
            Action::Append => "an append writes d0+d1 and registers run A over them".into(),
            Action::Protect => "a protected snapshot keeps the current files".into(),
            Action::Unprotect => "the protected snapshot is removed".into(),
            Action::CompactStart(inputs) => {
                format!("a compaction of {} uploads d2 and its run B", files(inputs))
            }
            Action::CompactCommit => "the compaction commits d2 and registers run B".into(),
            Action::CompactAbort => "the compaction aborts, leaving d2 and run B".into(),
            Action::OrphanDataRetire => "the orphan sweep retires data file d2".into(),
            Action::Tick => "the retention passes".into(),
            Action::DataForget(file) => {
                format!("data file {} is deleted and forgotten", files(file))
            }
            Action::RecordCoverage => "a sweep records coverage read from run headers".into(),
            Action::RetireRuns => {
                "the sweep unregisters and retires runs with no readable file".into()
            }
            Action::RetireOrphans => {
                "the orphan sweep retires unregistered runs with no readable file".into()
            }
            Action::RunDelete(r) => format!("the retirement sweep deletes run {}", run(r)),
            Action::RunForget(r) => format!("the retirement sweep forgets run {}", run(r)),
            Action::Restart => "the writer restarts".into(),
            Action::ScanCapture => "a scan captures the registered runs".into(),
        }
    }
    fn properties(&self) -> Vec<Property<Self>> {
        let mut properties = vec![
            Property::always(
                "a file a scan can read has a registered run",
                |_, s: &State| {
                    bits(s.current | s.protected).all(|file| s.registered & run_of(file) != 0)
                },
            ),
            Property::always("registered run's object exists", |_, s: &State| {
                s.registered & !s.store == 0
            }),
            Property::always(
                "a run a scan captured exists while the scan may read",
                |_, s: &State| {
                    s.scan
                        .is_none_or(|scan| scan.epoch != s.epoch || scan.runs & !s.store == 0)
                },
            ),
            Property::always(
                "the sweep leaves no registered run without a readable file",
                |_, s: &State| s.swept_dead == 0,
            ),
            Property::sometimes("a retired run's object is deleted", |_, s: &State| {
                s.reclaimed
            }),
        ];
        if self.rule == Rule::Protocol {
            properties.extend([
                Property::sometimes(
                    "a run stays registered while part of its files is live",
                    |_, s: &State| s.registered & A != 0 && s.gone & D0 != 0 && s.current & D1 != 0,
                ),
                Property::sometimes(
                    "a protected snapshot keeps a replaced run registered",
                    |_, s: &State| {
                        s.registered & A != 0
                            && s.protected & (D0 | D1) != 0
                            && s.current & (D0 | D1) == 0
                    },
                ),
                Property::sometimes(
                    "a run is unregistered and retired once its files are gone",
                    |_, s: &State| s.retired_by_sweep,
                ),
                Property::sometimes(
                    "an aborted compaction's run is retired as an orphan",
                    |_, s: &State| s.orphan_retired,
                ),
                Property::sometimes(
                    "a run registered without coverage is retired once its coverage is recorded",
                    |_, s: &State| s.old_layout_retired,
                ),
                Property::sometimes(
                    "a scan captures a run of which no file is readable",
                    |_, s: &State| s.captured_unreadable,
                ),
            ]);
        }
        properties
    }
}

impl Protocol {
    fn enabled(&self, s: &State, action: &Action) -> bool {
        match *action {
            Action::Append => !s.appended,
            Action::Protect => !s.protect_used && s.current != 0,
            Action::Unprotect => s.protected != 0,
            Action::CompactStart(inputs) => {
                !s.compacted && s.compaction.is_none() && s.current & inputs == inputs
            }
            Action::CompactCommit | Action::CompactAbort => s.compaction.is_some(),
            Action::OrphanDataRetire => s.orphan_data & D2 != 0,
            Action::Tick => {
                s.epoch < TICKS && ((s.retired | s.run_retired) != 0 || s.scan.is_some())
            }
            Action::DataForget(file) => s.data_due & file != 0,
            Action::RecordCoverage => s.registered & s.store & !s.known != 0,
            Action::RetireRuns => self.sweep_retires(s) != 0,
            Action::RetireOrphans => self.orphans(s) != 0,
            Action::RunDelete(run) => {
                s.run_retired & s.store & run != 0
                    && (s.run_due & run != 0 || self.rule == Rule::DeleteBeforeReclaim)
            }
            Action::RunForget(run) => s.run_retired & run != 0 && s.store & run == 0,
            Action::Restart => s.restarts < RESTARTS,
            Action::ScanCapture => {
                s.scans < SCANS && s.scan.is_none_or(|scan| scan.epoch != s.epoch)
            }
        }
    }
}
