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
//! names it, or a write holds it uncommitted. A file that leaves them is
//! retired by the same commit, and is deleted and forgotten once its retention
//! has passed: a tick of the retention clock makes everything retired before
//! it due. A restart starts every retention again.
//!
//! The protocol: one commit unregisters a registered run and retires its
//! object once no covered file is readable, so in the commit that retires its
//! last covered file or a later one. The orphan sweep retires a run object no
//! run is registered for once no covered file is readable. The retirement
//! sweep deletes a retired run object once its retention has passed, then
//! forgets it. A run's retention starts no earlier than its files', so a run
//! is deleted only after every file it covers can be deleted. A commit that
//! would register a retired run, or retire a registered run's object, is
//! refused; a compaction refused this way aborts. A run registered by a log
//! written before coverage was recorded has no coverage, and is never retired
//! until a sweep records its coverage, read from the run's header. A scan
//! captures the registered runs and reads them until its deadline, the next
//! tick. Each retirement is in the log, so a restart replays it.
//!
//! Controls: `retire-one-gone` retires a run once one covered file is gone,
//! the lookup-index rule; `ignores-protected` does not count a protected
//! snapshot's files as readable; `delete-before-reclaim` deletes a retired run
//! object before its retention has passed; `run-clock-first` starts a run's
//! retention when it is retired as if it had started with its first covered
//! file's departure, before the files it covers are due;
//! `orphan-ignores-in-flight` does not count a file a write holds as readable
//! in the orphan sweep, and `no-register-guard` also lets the commit register
//! a retired run; `orphan-stale-registry` judges a run unregistered from a
//! view taken before its registration, and `no-retire-guard` also lets that
//! retirement commit; `retire-unlogged` retires a run without logging it, so a
//! restart registers it again.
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

/// What a run removes from, or adds to, the protocol.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[expect(
    clippy::struct_excessive_bools,
    reason = "Independent rules a run removes or faults it adds"
)]
struct Rules {
    retire_one_gone: bool,
    ignores_protected: bool,
    delete_before_reclaim: bool,
    run_clock_first: bool,
    orphan_ignores_in_flight: bool,
    no_register_guard: bool,
    orphan_stale_registry: bool,
    no_retire_guard: bool,
    retire_unlogged: bool,
}

#[derive(Clone, Debug)]
pub(crate) struct Protocol {
    rules: Rules,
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
    /// Data files a snapshot has named.
    committed: u8,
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
    /// The registered runs as the orphan sweep last read them.
    registry_view: u8,
    epoch: u8,
    restarts: u8,
    scan: Option<Scan>,
    scans: u8,
    /// Run A was registered by a log written before coverage was recorded.
    old_layout: bool,
    /// Runs the last retirement sweep left registered with no readable file.
    swept_dead: u8,
    /// A run object was deleted while a file it covers could not be deleted yet.
    deleted_early: bool,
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
    /// A commit that would register a retired run was refused.
    register_refused: bool,
    /// A retirement of a registered run's object was refused.
    retire_refused: bool,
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
    OrphanList,
    RetireOrphans,
    RunDelete(u8),
    RunForget(u8),
    Restart,
    ScanCapture,
}

impl Protocol {
    pub(crate) fn new(mode: &str) -> Self {
        Self {
            rules: Rules {
                retire_one_gone: mode.contains("retire-one-gone"),
                ignores_protected: mode.contains("ignores-protected"),
                delete_before_reclaim: mode.contains("delete-before-reclaim"),
                run_clock_first: mode.contains("run-clock-first"),
                orphan_ignores_in_flight: mode.contains("orphan-ignores-in-flight"),
                no_register_guard: mode.contains("no-register-guard"),
                orphan_stale_registry: mode.contains("orphan-stale-registry"),
                no_retire_guard: mode.contains("no-retire-guard"),
                retire_unlogged: mode.contains("retire-unlogged"),
            },
        }
    }
    fn is_protocol(&self) -> bool {
        self.rules == Rules::default()
    }
    /// The data files the protocol counts as readable.
    fn readable(s: &State) -> u8 {
        s.current | s.protected | s.uploaded
    }
    /// The data files the registered-run sweep counts as readable under this rule.
    fn readable_for_sweep(&self, s: &State) -> u8 {
        if self.rules.ignores_protected {
            s.current | s.uploaded
        } else {
            Self::readable(s)
        }
    }
    /// The data files the orphan sweep counts as readable under this rule.
    fn readable_for_orphans(&self, s: &State) -> u8 {
        if self.rules.orphan_ignores_in_flight {
            s.current | s.protected
        } else {
            Self::readable(s)
        }
    }
    /// The registered runs, with coverage, the sweep retires.
    fn sweep_retires(&self, s: &State) -> u8 {
        let readable = self.readable_for_sweep(s);
        bits(s.registered & s.known)
            .filter(|&run| {
                if self.rules.retire_one_gone {
                    covers(run) & !readable & (s.retired | s.gone) != 0
                } else {
                    covers(run) & readable == 0
                }
            })
            .fold(0, |set, run| set | run)
    }
    /// The run objects the orphan sweep judges unregistered and retires,
    /// before the commit's guard.
    fn orphans(&self, s: &State) -> u8 {
        let readable = self.readable_for_orphans(s);
        let registered = if self.rules.orphan_stale_registry {
            s.registry_view
        } else {
            s.registered
        };
        bits(s.store & !registered & !s.run_retired)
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
            committed: 0,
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
            registry_view: 0,
            epoch: 0,
            restarts: 0,
            scan: None,
            scans: 0,
            old_layout: false,
            swept_dead: 0,
            deleted_early: false,
            retired_by_sweep: false,
            reclaimed: false,
            orphan_retired: false,
            old_layout_retired: false,
            captured_unreadable: false,
            register_refused: false,
            retire_refused: false,
        };
        let old_layout = State {
            current: D0 | D1,
            committed: D0 | D1,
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
            Action::OrphanList,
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
                next.committed |= D0 | D1;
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
                next.uploaded &= !D2;
                if s.run_retired & B != 0 && !self.rules.no_register_guard {
                    // Refused: the compaction aborts, leaving its output.
                    next.orphan_data |= D2;
                    next.register_refused = true;
                } else {
                    next.current = (s.current & !inputs) | D2;
                    next.committed |= D2;
                    next.registered |= B;
                    next.known |= B;
                    Self::retire_data(&mut next, inputs & !s.protected);
                }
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
                if self.rules.run_clock_first {
                    next.run_due |= retiring;
                }
                if self.rules.retire_unlogged {
                    next.unlogged |= retiring;
                }
                next.retired_by_sweep |= retiring != 0;
                next.old_layout_retired |= s.old_layout && retiring & A != 0;
                let readable = Self::readable(&next);
                next.swept_dead = bits(next.registered & next.known)
                    .filter(|&run| covers(run) & readable == 0)
                    .fold(0, |set, run| set | run);
            }
            Action::OrphanList => next.registry_view = s.registered,
            Action::RetireOrphans => {
                let judged = self.orphans(s);
                let refused = if self.rules.no_retire_guard {
                    0
                } else {
                    judged & s.registered
                };
                let orphans = judged & !refused;
                next.run_retired |= orphans;
                next.run_due &= !orphans;
                next.orphan_retired |= orphans != 0;
                next.retire_refused |= refused != 0;
            }
            Action::RunDelete(run) => {
                next.store &= !run;
                next.reclaimed = true;
                // Each committed file it covers is gone or due.
                next.deleted_early |= bits(covers(run) & s.committed).any(|file| {
                    (s.current | s.protected | s.uploaded) & file != 0
                        || s.retired & !s.data_due & file != 0
                });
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
            Action::CompactCommit => {
                "the compaction commits d2 and registers run B, unless B is retired".into()
            }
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
            Action::OrphanList => "the orphan sweep reads the registered runs".into(),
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
                "no run is registered and retired at once",
                |_, s: &State| s.registered & s.run_retired == 0,
            ),
            Property::always(
                "a run is deleted only after every file it covers",
                |_, s: &State| !s.deleted_early,
            ),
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
        if self.rules.orphan_ignores_in_flight && !self.rules.no_register_guard {
            properties.push(Property::sometimes(
                "a commit that would register a retired run is refused",
                |_, s: &State| s.register_refused,
            ));
        }
        if self.rules.orphan_stale_registry && !self.rules.no_retire_guard {
            properties.push(Property::sometimes(
                "a retirement of a registered run is refused",
                |_, s: &State| s.retire_refused,
            ));
        }
        if self.is_protocol() {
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
            Action::OrphanList => {
                self.rules.orphan_stale_registry && s.registry_view != s.registered
            }
            Action::RetireOrphans => self.orphans(s) != 0,
            Action::RunDelete(run) => {
                s.run_retired & s.store & run != 0
                    && (s.run_due & run != 0 || self.rules.delete_before_reclaim)
            }
            Action::RunForget(run) => s.run_retired & run != 0 && s.store & run == 0,
            Action::Restart => s.restarts < RESTARTS,
            Action::ScanCapture => {
                s.scans < SCANS && s.scan.is_none_or(|scan| scan.epoch != s.epoch)
            }
        }
    }
}
