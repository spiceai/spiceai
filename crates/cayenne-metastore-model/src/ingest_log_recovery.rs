// Copyright 2024-2026 The Spice.ai OSS Authors
// SPDX-License-Identifier: Apache-2.0

//! Two positions in a local ingest log after one damaged position is explicitly
//! discarded. The kept copy seals its original bytes and records the last
//! discardable position; the position file binds a log identity. The separate
//! capacity and ambiguous-write actions check the same recovery boundary.

use stateright::{Model, Property};

#[derive(Clone, Debug)]
pub struct Protocol {
    mode: &'static str,
    bound: usize,
}

impl Protocol {
    pub fn new(mode: &'static str, bound: usize) -> Self {
        Self { mode, bound }
    }
}

#[derive(Clone, Debug, Default, Eq, Hash, PartialEq)]
#[expect(
    clippy::struct_excessive_bools,
    reason = "each field is an independent durable fact or an observed protocol outcome"
)]
pub struct State {
    adopted: bool,
    later_acked: bool,
    copied_prefix_intact: bool,
    copied_prefix_committed: bool,
    later_intact: bool,
    foreign_segment: bool,
    read_attempted: bool,
    readied: bool,
    read_suffix: bool,
    released: bool,
    rolled: bool,
    append_attempted: bool,
    append_completed: bool,
    partial_write: bool,
    failure_reported: bool,
    reported_not_stored: bool,
    cleanup_started: bool,
    cleanup_interrupted: bool,
    cleanup_attempted: bool,
    cleanup_completed: bool,
    clear_marker: bool,
    recovered_append: bool,
    recovered_idle: bool,
    recovered_witness: bool,
    recovered_damage: bool,
    recovered_inspected: bool,
    recovered_reported: bool,
    recopy_attempted: bool,
    recopy_created: bool,
    adopted_removed: bool,
    intact_copied_lost: bool,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Action {
    AdoptKeptCopy,
    AppendLater,
    DamageCopiedPrefix,
    CheckpointCopiedPrefix,
    DamageLater,
    ReplaceWithForeignSegment,
    Read,
    Release,
    RollIdleWitness,
    AppendAfterRoll,
    PartialWrite,
    ReportWriteFailure,
    StartClear,
    InterruptClear,
    RecoverClear,
    RecoverUnwitnessedAppend,
    IdleRecoveredAppend,
    DamageRecoveredAppend,
    InspectDamagedAppend,
    TryRecopyAdopted,
    RemoveAdopted,
}

impl Model for Protocol {
    type State = State;
    type Action = Action;

    fn init_states(&self) -> Vec<State> {
        vec![State {
            copied_prefix_intact: true,
            later_intact: true,
            ..State::default()
        }]
    }

    fn actions(&self, state: &State, actions: &mut Vec<Action>) {
        if !state.adopted {
            actions.push(Action::AdoptKeptCopy);
            return;
        }
        if !state.later_acked && self.bound >= 2 {
            actions.push(Action::AppendLater);
        }
        if state.copied_prefix_intact {
            actions.push(Action::DamageCopiedPrefix);
        }
        if !state.copied_prefix_committed {
            actions.push(Action::CheckpointCopiedPrefix);
        }
        if state.later_acked && state.later_intact {
            actions.push(Action::DamageLater);
        }
        if state.later_acked && !state.later_intact && !state.recopy_attempted {
            actions.push(Action::TryRecopyAdopted);
        }
        if state.recopy_created && !state.adopted_removed {
            actions.push(Action::RemoveAdopted);
        }
        if !state.foreign_segment {
            actions.push(Action::ReplaceWithForeignSegment);
        }
        if !state.read_attempted {
            actions.push(Action::Read);
        }
        if state.later_acked && !state.released {
            actions.push(Action::Release);
        }
        if state.released && !state.rolled {
            actions.push(Action::RollIdleWitness);
        }
        if state.rolled && !state.append_attempted {
            actions.push(Action::AppendAfterRoll);
        }
        if !state.partial_write {
            actions.push(Action::PartialWrite);
        }
        if state.partial_write && !state.failure_reported {
            actions.push(Action::ReportWriteFailure);
        }
        if state.released && !state.cleanup_started {
            actions.push(Action::StartClear);
        }
        if state.cleanup_started && !state.cleanup_interrupted {
            actions.push(Action::InterruptClear);
        }
        if state.cleanup_interrupted && !state.cleanup_attempted {
            actions.push(Action::RecoverClear);
        }
        if !state.recovered_append && self.bound >= 2 {
            actions.push(Action::RecoverUnwitnessedAppend);
        }
        if state.recovered_append && !state.recovered_idle {
            actions.push(Action::IdleRecoveredAppend);
        }
        if state.recovered_idle && !state.recovered_damage {
            actions.push(Action::DamageRecoveredAppend);
        }
        if state.recovered_damage && !state.recovered_inspected {
            actions.push(Action::InspectDamagedAppend);
        }
    }

    fn next_state(&self, state: &State, action: Action) -> Option<State> {
        let mut next = state.clone();
        match action {
            Action::AdoptKeptCopy => next.adopted = true,
            Action::AppendLater => {
                next.later_acked = true;
                next.read_attempted = false;
                next.readied = false;
                next.read_suffix = false;
            }
            Action::DamageCopiedPrefix => {
                next.copied_prefix_intact = false;
                next.read_attempted = false;
                next.readied = false;
                next.read_suffix = false;
            }
            Action::CheckpointCopiedPrefix => {
                next.copied_prefix_committed = true;
                next.read_attempted = false;
                next.readied = false;
                next.read_suffix = false;
            }
            Action::DamageLater => {
                next.later_intact = false;
                next.read_attempted = false;
                next.readied = false;
                next.read_suffix = false;
            }
            Action::ReplaceWithForeignSegment => {
                next.foreign_segment = true;
                next.read_attempted = false;
                next.readied = false;
                next.read_suffix = false;
            }
            Action::Read => {
                next.read_attempted = true;
                next.readied = (next.recopy_created && next.adopted_removed)
                    || (self.mode != "recovery-refuse-read"
                        && (next.copied_prefix_intact
                            || self.mode == "recovery-no-prefix-hash"
                            || (next.copied_prefix_committed
                                && self.mode != "recovery-verify-released-prefix"))
                        && (next.later_intact || self.mode == "recovery-unbounded-adoption")
                        && (!next.foreign_segment || self.mode == "recovery-unbound-identity"));
                next.read_suffix = next.readied && next.later_acked && next.later_intact;
                next.intact_copied_lost = next.recopy_created
                    && next.adopted_removed
                    && next.copied_prefix_intact
                    && !next.copied_prefix_committed;
            }
            Action::Release => next.released = true,
            Action::RollIdleWitness => next.rolled = true,
            Action::AppendAfterRoll => {
                next.append_attempted = true;
                next.append_completed = self.mode != "recovery-forget-release";
            }
            Action::PartialWrite => next.partial_write = true,
            Action::ReportWriteFailure => {
                next.failure_reported = true;
                next.reported_not_stored = self.mode == "recovery-definite-error";
            }
            Action::StartClear => {
                next.cleanup_started = true;
                next.clear_marker = self.mode != "recovery-no-clear-marker";
            }
            Action::InterruptClear => next.cleanup_interrupted = true,
            Action::RecoverClear => {
                next.cleanup_attempted = true;
                next.cleanup_completed = next.clear_marker;
            }
            Action::RecoverUnwitnessedAppend => next.recovered_append = true,
            Action::IdleRecoveredAppend => {
                next.recovered_idle = true;
                next.recovered_witness = self.mode != "recovery-forget-recovered-witness";
            }
            Action::DamageRecoveredAppend => next.recovered_damage = true,
            Action::InspectDamagedAppend => {
                next.recovered_inspected = true;
                next.recovered_reported = next.recovered_witness;
            }
            Action::TryRecopyAdopted => {
                next.recopy_attempted = true;
                next.recopy_created = self.mode == "recovery-recopy-adopted";
                next.read_attempted = false;
            }
            Action::RemoveAdopted => {
                next.adopted_removed = true;
                next.read_attempted = false;
            }
        }
        Some(next)
    }

    fn properties(&self) -> Vec<Property<Self>> {
        vec![
            Property::always(
                "an intact copied export is not discarded by a second kept copy",
                |_, state: &State| !state.intact_copied_lost,
            ),
            Property::always(
                "a changed adopted prefix cannot be readied",
                |_, state: &State| {
                    !state.readied || state.copied_prefix_intact || state.copied_prefix_committed
                },
            ),
            Property::always(
                "a committed copied prefix cannot block the intact suffix",
                |_, state: &State| {
                    !state.read_attempted
                        || !state.copied_prefix_committed
                        || state.copied_prefix_intact
                        || !state.later_acked
                        || !state.later_intact
                        || state.foreign_segment
                        || state.read_suffix
                },
            ),
            Property::always(
                "an intact adopted copy can be readied",
                |_, state: &State| {
                    !state.read_attempted
                        || !state.copied_prefix_intact
                        || !state.later_intact
                        || state.foreign_segment
                        || state.readied
                },
            ),
            Property::always(
                "post-adoption damage cannot be discarded",
                |_, state: &State| !state.readied || state.later_intact,
            ),
            Property::always("a foreign segment cannot be readied", |_, state: &State| {
                !state.readied || !state.foreign_segment
            }),
            Property::always(
                "an idle roll retains released capacity",
                |_, state: &State| !state.append_attempted || state.append_completed,
            ),
            Property::always(
                "an ambiguous write is not reported unstored",
                |_, state: &State| !state.failure_reported || !state.reported_not_stored,
            ),
            Property::always("an interrupted clear can resume", |_, state: &State| {
                !state.cleanup_attempted || state.cleanup_completed
            }),
            Property::always(
                "post-adoption damage after idle is reported",
                |_, state: &State| !state.recovered_inspected || state.recovered_reported,
            ),
            Property::sometimes("an intact adopted copy is readied", |_, state: &State| {
                state.read_attempted && state.readied
            }),
            Property::sometimes(
                "an adopted copy is damaged after another acknowledgement",
                |_, state: &State| state.adopted && state.later_acked && !state.later_intact,
            ),
            Property::sometimes(
                "a foreign segment is presented for recovery",
                |_, state: &State| state.foreign_segment,
            ),
            Property::sometimes(
                "a release precedes an idle roll and another append",
                |_, state: &State| state.released && state.rolled && state.append_attempted,
            ),
            Property::sometimes(
                "a partial write has an answered failure",
                |_, state: &State| state.partial_write && state.failure_reported,
            ),
            Property::sometimes("an interrupted clear is recovered", |_, state: &State| {
                state.cleanup_interrupted && state.cleanup_completed
            }),
            Property::sometimes(
                "a damaged committed prefix leaves the suffix readable",
                |_, state: &State| {
                    state.copied_prefix_committed
                        && !state.copied_prefix_intact
                        && state.later_acked
                        && state.later_intact
                        && state.read_attempted
                        && state.read_suffix
                },
            ),
            Property::sometimes("post-adoption damage is inspected", |_, state: &State| {
                state.recovered_damage && state.recovered_inspected
            }),
            Property::sometimes(
                "a damaged adopted segment is considered for recopy",
                |_, state: &State| state.recopy_attempted,
            ),
        ]
    }
}
