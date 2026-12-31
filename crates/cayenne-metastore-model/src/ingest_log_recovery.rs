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

    /// Evaluate a staged commit against the installed writer's replay grant
    /// and the durable source checkpoint. The controls remove one check each.
    fn accepts_replay(&self, state: &State, generation: u8, after: u8, through: u8) -> bool {
        if self.mode == "recovery-staged-unfenced" {
            return true;
        }
        state.inspected
            && state.checkpoint_position == after
            && (self.mode == "recovery-staged-no-owner" || generation == state.grant_generation)
            && (self.mode == "recovery-staged-no-bound" || through <= state.grant_through)
            && (self.mode != "recovery-staged-require-contiguous" || !state.skipped || through == 1)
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
    follower_staged: bool,
    promoted: bool,
    inspected: bool,
    follower_sent: bool,
    former_committed: bool,
    skipped: bool,
    owner_staged: bool,
    owner_first_sent: bool,
    owner_first_committed: bool,
    owner_sent: bool,
    owner_committed: bool,
    outside_sent: bool,
    past_verified_committed: bool,
    repair_waited: bool,
    repaired: bool,
    writer_generation: u8,
    grant_generation: u8,
    grant_through: u8,
    checkpoint_position: u8,
    verified_rows: u8,
    staged_rows: u8,
    committed_rows: u8,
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
    StageFollower,
    Promote,
    InspectDamage,
    SendFollower,
    SkipVerifiedRecord,
    StageOwner,
    SendOwnerFirst,
    SendOwner,
    SendOutsideVerified,
    WaitForRepair,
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
        if self.mode.starts_with("recovery-staged-") {
            if !state.follower_staged {
                actions.push(Action::StageFollower);
            }
            if state.follower_staged && !state.promoted {
                actions.push(Action::Promote);
            }
            if state.promoted && !state.inspected {
                actions.push(Action::InspectDamage);
            }
            if state.promoted && !state.follower_sent {
                actions.push(Action::SendFollower);
            }
            if state.inspected && !state.owner_staged && !state.skipped {
                actions.push(Action::SkipVerifiedRecord);
            }
            if state.inspected && !state.owner_staged {
                actions.push(Action::StageOwner);
            }
            if state.owner_staged && !state.owner_sent {
                actions.push(Action::SendOwner);
            }
            if state.owner_staged && !state.owner_first_sent && !state.owner_sent {
                actions.push(Action::SendOwnerFirst);
            }
            if state.inspected && !state.outside_sent {
                actions.push(Action::SendOutsideVerified);
            }
            if state.owner_sent && !state.repair_waited {
                actions.push(Action::WaitForRepair);
            }
            return;
        }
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
            Action::StageFollower => next.follower_staged = true,
            Action::Promote => {
                next.promoted = true;
                next.writer_generation = 2;
            }
            Action::InspectDamage => {
                next.inspected = true;
                next.grant_generation = next.writer_generation;
                next.grant_through = 3;
                next.verified_rows = 0b111;
            }
            Action::SendFollower => {
                next.follower_sent = true;
                if self.accepts_replay(&next, 1, 0, 1) {
                    next.former_committed = true;
                    next.checkpoint_position = 1;
                    next.committed_rows |= 0b001;
                }
            }
            Action::SkipVerifiedRecord => {
                next.skipped = true;
                next.verified_rows &= !0b010;
            }
            Action::StageOwner => {
                next.owner_staged = true;
                next.staged_rows = next.verified_rows;
                if self.mode == "recovery-staged-omit-readable" {
                    next.staged_rows &= !0b100;
                }
            }
            Action::SendOwnerFirst => {
                next.owner_first_sent = true;
                if self.accepts_replay(&next, 2, 0, 1) {
                    next.owner_first_committed = true;
                    next.checkpoint_position = 1;
                    next.committed_rows |= next.staged_rows & 0b001;
                }
            }
            Action::SendOwner => {
                next.owner_sent = true;
                let after = u8::from(next.owner_first_sent);
                if self.accepts_replay(&next, 2, after, 3) {
                    next.owner_committed = true;
                    next.checkpoint_position = 3;
                    next.committed_rows |= if next.owner_first_sent {
                        next.staged_rows & !0b001
                    } else {
                        next.staged_rows
                    };
                }
            }
            Action::SendOutsideVerified => {
                next.outside_sent = true;
                if self.accepts_replay(&next, 2, 0, 4) {
                    next.past_verified_committed = true;
                    next.checkpoint_position = 4;
                }
            }
            Action::WaitForRepair => {
                next.repair_waited = true;
                next.repaired =
                    next.checkpoint_position >= next.grant_through && !next.past_verified_committed;
            }
        }
        Some(next)
    }

    fn properties(&self) -> Vec<Property<Self>> {
        if self.mode.starts_with("recovery-staged-") {
            return vec![
                Property::always(
                    "a former writer cannot commit during recovery",
                    |_, state: &State| !state.former_committed,
                ),
                Property::always(
                    "a commit cannot pass the verified log prefix",
                    |_, state: &State| !state.past_verified_committed,
                ),
                Property::always(
                    "a committed prefix keeps every verified row",
                    |_, state: &State| {
                        !state.owner_committed || state.committed_rows == state.verified_rows
                    },
                ),
                Property::always(
                    "a verified skipped prefix can complete repair",
                    |_, state: &State| !state.repair_waited || !state.skipped || state.repaired,
                ),
                Property::sometimes(
                    "a delayed follower batch reaches the new writer",
                    |_, state: &State| state.promoted && state.follower_sent,
                ),
                Property::sometimes(
                    "the verified prefix commits with a skipped record",
                    |_, state: &State| state.skipped && state.owner_committed,
                ),
                Property::sometimes(
                    "split replay commits across a skipped record",
                    |_, state: &State| {
                        state.skipped && state.owner_first_committed && state.owner_committed
                    },
                ),
            ];
        }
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
