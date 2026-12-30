// Copyright 2024-2026 The Spice.ai OSS Authors
// SPDX-License-Identifier: Apache-2.0

//! A single local ingest log, two staged records and a delayed publication.
//! Each synced record represents one export. A declaration can be retried
//! under a new slice after the first send has reached the publisher. The
//! commit reply is deliberately absent. Recovery has only the durable log
//! and the checkpoint published with the rows.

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

#[derive(Clone, Copy, Debug, Default, Eq, Hash, PartialEq)]
enum Role {
    #[default]
    Closed,
    Writer,
    Follower,
}

#[derive(Clone, Debug, Default, Eq, Hash, PartialEq)]
pub struct State {
    // Durable state. A record's id is its one-based position.
    synced: usize,
    rows: Vec<usize>,
    checkpoint: usize,
    marked: bool,
    // Receiver state is lost on restart. A send can outlive its receiver.
    role: Role,
    visible: usize,
    replayed: bool,
    // Another process registered while the receiver held the exclusive
    // lock. Keep its original checkpoint across the receiver's crash.
    following_from: Option<usize>,
    // A live reader pins the committed rows, samples the synced cursor and
    // visits the suffix. Neither a publish nor later syncs modify that view.
    query: Option<ReplicaRead>,
    // The inactive follower holds the shared log lock during startup.
    // A queued publication can still advance the catalog checkpoint.
    inspecting: Option<usize>,
    reopened: bool,
    sent: Option<(usize, usize)>,
    retry: Option<(usize, usize)>,
}

#[derive(Clone, Debug, Eq, Hash, PartialEq)]
struct ReplicaRead {
    through: usize,
    next: usize,
    rows: Vec<usize>,
    complete: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Action {
    Open,
    Inspect,
    StartFollowing,
    CaptureQuery,
    ReadQuery,
    ReopenFollower,
    ReadNext,
    InstallFollower,
    SyncAndAcknowledge,
    Send,
    Retry,
    DeliverOriginal,
    DeliverRetry,
    Restart,
    Close,
}

impl Model for Protocol {
    type State = State;
    type Action = Action;

    fn init_states(&self) -> Vec<State> {
        vec![State::default()]
    }

    fn actions(&self, s: &State, actions: &mut Vec<Action>) {
        // Once the prefix invariant fails, further publications cannot repair it.
        if !s.rows.iter().copied().eq(1..=s.checkpoint) {
            return;
        }
        if s.query.as_ref().is_some_and(|query| !query.complete) {
            actions.push(Action::ReadQuery);
        } else if s.following_from.is_some() && s.role == Role::Writer {
            actions.push(Action::CaptureQuery);
        }
        if let Some(cursor) = s.inspecting {
            if cursor < s.synced && !(s.reopened && self.mode == "stale-follower") {
                actions.push(Action::ReadNext);
            } else {
                actions.push(Action::InstallFollower);
            }
        } else if s.role == Role::Follower {
            // Only the writer opens for append. Pending sends from before
            // the crash can still commit while the follower is reading.
            actions.push(Action::Open);
            actions.push(Action::Restart);
        } else if s.role == Role::Writer {
            if s.marked && s.following_from.is_none() {
                actions.push(Action::StartFollowing);
            }
            if s.synced < self.bound {
                actions.push(Action::SyncAndAcknowledge);
            }
            if s.checkpoint < s.synced && s.sent.is_none() {
                actions.push(Action::Send);
            }
            if s.sent.is_some() && s.retry.is_none() && s.checkpoint < s.synced {
                actions.push(Action::Retry);
            }
            actions.push(Action::Restart);
            if s.checkpoint == s.synced || self.mode == "early-downgrade" {
                actions.push(Action::Close);
            }
        } else {
            actions.push(Action::Open);
            if s.marked {
                actions.push(Action::Inspect);
                if s.following_from.is_some() {
                    actions.push(Action::ReopenFollower);
                }
            }
        }
        if s.sent.is_some() {
            actions.push(Action::DeliverOriginal);
        }
        if s.retry.is_some() {
            actions.push(Action::DeliverRetry);
        }
    }

    fn next_state(&self, last: &State, action: Action) -> Option<State> {
        let mut s = last.clone();
        match action {
            Action::CaptureQuery => {
                s.query = Some(ReplicaRead {
                    through: s.synced,
                    next: s.checkpoint + 1,
                    rows: s.rows.clone(),
                    complete: false,
                });
            }
            Action::ReadQuery => {
                let query = s.query.as_mut()?;
                if query.next <= query.through && self.mode != "miss-live" {
                    query.rows.push(query.next);
                    query.next += 1;
                } else {
                    query.complete = true;
                }
            }
            Action::StartFollowing => s.following_from = Some(s.checkpoint),
            Action::ReopenFollower | Action::Inspect => {
                s.reopened = matches!(action, Action::ReopenFollower);
                s.inspecting = Some(s.checkpoint);
            }
            Action::ReadNext => {
                let next = s.inspecting? + 1;
                s.inspecting = Some(next);
            }
            Action::InstallFollower => {
                s.visible = s.inspecting.take()?;
                s.role = Role::Follower;
            }
            Action::Open => {
                s.following_from = None;
                s.reopened = false;
                s.replayed = s.synced > s.checkpoint;
                s.marked = true;
                s.visible = s.synced;
                s.role = Role::Writer;
            }
            Action::SyncAndAcknowledge => {
                s.synced += 1;
                s.visible = s.synced;
            }
            Action::Send => s.sent = Some((s.checkpoint, s.checkpoint + 1)),
            Action::Retry => {
                // A later stage failed with an earlier send still unresolved.
                // Rebatch one record at a time from the observed checkpoint.
                s.retry = Some((
                    s.checkpoint,
                    if self.mode == "unordered-retry" {
                        s.synced
                    } else {
                        s.checkpoint + 1
                    },
                ));
            }
            Action::DeliverOriginal | Action::DeliverRetry => {
                let (after, record) = if matches!(action, Action::DeliverOriginal) {
                    s.sent.take()?
                } else {
                    s.retry.take()?
                };
                // The compare and publication are a single conditional commit.
                // The unordered control counts the last id as the end of a
                // range that started at the observed checkpoint.
                if after == s.checkpoint || self.mode == "stale-retry" {
                    s.rows.push(record);
                    s.checkpoint = record;
                }
            }
            Action::Restart | Action::Close => {
                if s.role == Role::Follower || matches!(action, Action::Close) {
                    s.following_from = None;
                }
                s.reopened = false;
                s.replayed = false;
                s.visible = 0;
                s.role = if matches!(action, Action::Restart) && self.mode == "early-ready" {
                    Role::Writer
                } else {
                    Role::Closed
                };
                if matches!(action, Action::Close) {
                    s.marked = false;
                }
            }
        }
        Some(s)
    }

    fn properties(&self) -> Vec<Property<Self>> {
        vec![
            Property::always("checkpoint covers the exact log prefix", |_, s: &State| {
                s.rows.iter().copied().eq(1..=s.checkpoint)
            }),
            Property::always(
                "ready reads include acknowledged records",
                |_, s: &State| s.role == Role::Closed || s.visible.max(s.checkpoint) == s.synced,
            ),
            Property::always(
                "a live query covers its captured prefix exactly once",
                |_, s: &State| {
                    s.query.as_ref().is_none_or(|query| {
                        !query.complete || query.rows.iter().copied().eq(1..=query.through)
                    })
                },
            ),
            Property::sometimes(
                "a live reader sees an acknowledged suffix before the writer exits",
                |_, s: &State| {
                    s.role == Role::Writer
                        && s.query.as_ref().is_some_and(|query| {
                            query.complete
                                && query.through > s.checkpoint
                                && query.through < s.synced
                        })
                },
            ),
            Property::always("downgrade requires a drained log", |_, s: &State| {
                s.marked || s.checkpoint == s.synced
            }),
            Property::sometimes(
                "a running follower is waiting to reopen while the log has uncommitted exports",
                |_, s: &State| {
                    s.role == Role::Closed && s.following_from.is_some() && s.checkpoint < s.synced
                },
            ),
            Property::sometimes("an unresolved send races a retry", |_, s: &State| {
                s.sent.is_some() && s.retry.is_some()
            }),
            Property::sometimes(
                "a follower sees the suffix before takeover",
                |_, s: &State| {
                    s.role == Role::Follower && s.visible > s.checkpoint && s.sent.is_some()
                },
            ),
            Property::sometimes(
                "a running follower reopens after a checkpoint advance and an uncommitted export",
                |_, s: &State| {
                    s.reopened
                        && s.role == Role::Follower
                        && s.following_from.is_some_and(|p| p < s.checkpoint)
                        && s.visible > s.checkpoint
                },
            ),
            Property::sometimes("a restart replays a pending suffix", |_, s: &State| {
                s.replayed && s.role == Role::Writer && s.visible > s.checkpoint
            }),
        ]
    }
}
