/*
Copyright 2024-2026 The Spice.ai OSS Authors

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

     https://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

//! How a write makes state kept outside a table visible with the table's rows.
//!
//! A write to an accelerated table can feed state the table does not hold, such
//! as a full-text index that fills as the write's rows stream past it. A reader
//! must never see the table's new rows before that state: a search would miss
//! rows SQL already returns. The table owns the moment its rows become visible
//! (its visibility flip), so the table publishes the rest at that moment:
//!
//! 1. Whoever drives the write attaches the write's participants to the table's
//!    [`PublicationSlot`] before the write runs, and drops the returned
//!    [`Attached`] guard after the write returns.
//! 2. Once the write's input has ended, and before the table commits the write,
//!    the table calls [`PublicationSlot::prepare`]. Each participant does its
//!    slow work there (flushing, syncing) and answers with a
//!    [`PreparedPublication`], or `None` when it has nothing to publish. A
//!    failure fails the write before anything commits.
//! 3. After the commit, inside the flip and before any reader can observe the
//!    new rows, the table calls [`PreparedSet::publish`].
//! 4. If the write does not commit, the table drops the [`PreparedSet`].
//!    Dropping a [`PreparedPublication`] abandons it.
//!
//! A write prepares its participants at most once: the first
//! [`PublicationSlot::prepare`] takes them from the slot. A write that commits
//! more than once (an append committed segment by segment) holds a
//! [`Suspended`] guard instead, so its participants publish after the write, as
//! they would with no slot.

use std::fmt::Debug;
use std::sync::Arc;

use async_trait::async_trait;

/// The error a participant reports.
pub type BoxError = Box<dyn std::error::Error + Send + Sync>;

/// State a write fills outside the table, published with the table's rows.
#[async_trait]
pub trait PublicationParticipant: Send + Sync + Debug {
    /// The participant's name, for diagnostics.
    fn name(&self) -> &'static str;

    /// Makes everything this write gave the participant ready to become
    /// visible, without making it visible.
    ///
    /// Called once the write's input has ended, before the table commits the
    /// write and before it takes the locks its readers wait on, so this is
    /// where slow work belongs. Answers `None` when there is nothing to
    /// publish: the participant made its entries visible as it received them,
    /// or received none.
    ///
    /// # Errors
    ///
    /// A failure fails the write before the table commits it.
    async fn prepare(&self) -> Result<Option<Box<dyn PreparedPublication>>, BoxError>;
}

/// A participant's prepared state, waiting for the table's commit.
///
/// Dropping it without calling [`PreparedPublication::publish`] abandons it:
/// the table did not commit the write, so the state must never become visible.
///
/// `Sync` because a table holds it in the state it keeps across its commit,
/// which its write tasks borrow across `.await`s.
#[async_trait]
pub trait PreparedPublication: Send + Sync {
    /// The participant's name, for diagnostics.
    fn name(&self) -> &'static str;

    /// Makes the prepared state visible.
    ///
    /// Called inside the table's visibility flip, after the write committed
    /// and before any reader can observe its rows, so it must be short. The
    /// table waits for it: a reader that sees the rows sees this state.
    ///
    /// # Errors
    ///
    /// The write has committed, so a failure cannot undo it. The participant
    /// keeps what it needs to report the failure through its own write
    /// lifecycle, where the caller of the write sees it.
    async fn publish(self: Box<Self>) -> Result<(), BoxError>;
}

/// Several prepared publications as one, published in order.
///
/// Answers `None` for an empty list, and the only entry for a list of one.
#[must_use]
pub fn combine(
    name: &'static str,
    mut prepared: Vec<Box<dyn PreparedPublication>>,
) -> Option<Box<dyn PreparedPublication>> {
    match prepared.len() {
        0 => None,
        1 => prepared.pop(),
        _ => Some(Box::new(Combined { name, prepared })),
    }
}

struct Combined {
    name: &'static str,
    prepared: Vec<Box<dyn PreparedPublication>>,
}

#[async_trait]
#[deny(clippy::missing_trait_methods)]
impl PreparedPublication for Combined {
    fn name(&self) -> &'static str {
        self.name
    }

    /// Publishes every entry, even after one fails: the write has committed,
    /// and every entry that can still become visible with it should. Reports
    /// the first failure.
    async fn publish(self: Box<Self>) -> Result<(), BoxError> {
        let mut first_failure = None;
        for prepared in self.prepared {
            if let Err(error) = prepared.publish().await {
                first_failure.get_or_insert(error);
            }
        }
        first_failure.map_or(Ok(()), Err)
    }
}

/// The participants of the write in progress on one table.
///
/// The table holds one slot, shared by every handle on the table, and calls
/// [`Self::prepare`] at each commit a write can publish through. Each method
/// holds the slot's lock only to read or swap its state, never across an
/// `.await`.
#[derive(Debug, Default)]
pub struct PublicationSlot {
    state: parking_lot::Mutex<SlotState>,
}

#[derive(Debug, Default)]
struct SlotState {
    /// Identifies each attachment, so a guard only ever detaches its own.
    last_attachment: u64,
    attached: Option<Attachment>,
    /// How many [`Suspended`] guards are alive.
    suspended: usize,
    /// The table's followers, by the name each was registered under.
    followers: Vec<(&'static str, Arc<dyn VersionFollower>)>,
}

#[derive(Debug)]
struct Attachment {
    id: u64,
    /// Emptied by the first [`PublicationSlot::prepare`].
    participants: Vec<Arc<dyn PublicationParticipant>>,
}

impl PublicationSlot {
    /// Attaches a write's participants, until the returned guard drops.
    ///
    /// Answers `None`, attaching nothing, when there are no participants or
    /// another write's participants are attached: that write owns the table's
    /// next commit, so these participants publish after their write instead.
    #[must_use = "the participants are detached when the guard drops"]
    pub fn attach(
        self: &Arc<Self>,
        participants: Vec<Arc<dyn PublicationParticipant>>,
    ) -> Option<Attached> {
        if participants.is_empty() {
            return None;
        }
        let mut state = self.state.lock();
        if state.attached.is_some() {
            return None;
        }
        state.last_attachment = state.last_attachment.wrapping_add(1);
        let id = state.last_attachment;
        state.attached = Some(Attachment { id, participants });
        Some(Attached {
            slot: Arc::clone(self),
            id,
        })
    }

    /// Keeps [`Self::prepare`] from preparing anything until the returned
    /// guard drops.
    ///
    /// For a write that commits more than once: its first commit would
    /// otherwise publish entries for rows a later commit adds, and a later
    /// commit that fails would leave them visible for rows that never
    /// committed.
    #[must_use = "the slot resumes when the guard drops"]
    pub fn suspend(self: &Arc<Self>) -> Suspended {
        self.state.lock().suspended += 1;
        Suspended {
            slot: Arc::clone(self),
        }
    }

    /// Prepares the attached participants for the commit about to happen.
    ///
    /// Takes the participants: a later commit in the same write prepares
    /// nothing, and the participants publish after the write. Answers an empty
    /// set when nothing is attached or the slot is suspended.
    ///
    /// # Errors
    ///
    /// Stops at the first participant that fails, and abandons the ones it
    /// already prepared.
    pub async fn prepare(&self) -> Result<PreparedSet, PrepareError> {
        let participants = {
            let mut state = self.state.lock();
            if state.suspended > 0 {
                return Ok(PreparedSet::default());
            }
            state
                .attached
                .as_mut()
                .map_or_default(|attachment| std::mem::take(&mut attachment.participants))
        };
        let mut prepared = Vec::with_capacity(participants.len());
        for participant in &participants {
            match participant.prepare().await {
                Ok(Some(entry)) => prepared.push(entry),
                Ok(None) => {}
                Err(source) => {
                    // `prepared` drops here, abandoning every entry prepared so far.
                    return Err(PrepareError {
                        participant: participant.name(),
                        source,
                    });
                }
            }
        }
        Ok(PreparedSet { prepared })
    }

    fn detach(&self, id: u64) {
        let mut state = self.state.lock();
        if state
            .attached
            .as_ref()
            .is_some_and(|attachment| attachment.id == id)
        {
            state.attached = None;
        }
    }

    fn resume(&self) {
        let mut state = self.state.lock();
        state.suspended = state.suspended.saturating_sub(1);
    }
}

/// State an instance keeps outside a table about what the table shows, such as a
/// cache of answers read from it.
///
/// A write's participants cover the instance that writes a table. An instance
/// that follows the table instead (a replica) makes no write: its copy of the
/// table switches to each version the writer committed. The table tells its
/// followers of every such switch, so a reader that sees a followed version finds
/// their state already moved.
pub trait VersionFollower: Send + Sync + Debug {
    /// The table is about to show another committed version. The table holds the
    /// answer from before its readers can see that version until they can, or
    /// until the switch has failed, and drops it then.
    fn switching(&self) -> Box<dyn Send + Sync>;
}

/// What a table's followers answered for one version switch. The table drops it
/// when the switch ends.
#[must_use = "the followers take the switch as ended when this drops"]
pub struct VersionSwitch {
    _held: Vec<Box<dyn Send + Sync>>,
}

impl PublicationSlot {
    /// Registers `follower` under `name` for the table's life, in place of the one
    /// registered under that name before.
    pub fn follow(&self, name: &'static str, follower: Arc<dyn VersionFollower>) {
        let mut state = self.state.lock();
        state
            .followers
            .retain(|(registered, _)| *registered != name);
        state.followers.push((name, follower));
    }

    /// Tells every follower that the table is about to show another committed
    /// version. Hold the answer until the table shows it or the switch has failed.
    pub fn switching(&self) -> VersionSwitch {
        let followers: Vec<Arc<dyn VersionFollower>> = self
            .state
            .lock()
            .followers
            .iter()
            .map(|(_, follower)| Arc::clone(follower))
            .collect();
        VersionSwitch {
            _held: followers
                .iter()
                .map(|follower| follower.switching())
                .collect(),
        }
    }
}

/// Keeps a write's participants attached to a table's [`PublicationSlot`].
#[derive(Debug)]
pub struct Attached {
    slot: Arc<PublicationSlot>,
    id: u64,
}

impl Drop for Attached {
    fn drop(&mut self) {
        self.slot.detach(self.id);
    }
}

/// Keeps a table's [`PublicationSlot`] from preparing anything.
#[derive(Debug)]
pub struct Suspended {
    slot: Arc<PublicationSlot>,
}

impl Drop for Suspended {
    fn drop(&mut self) {
        self.slot.resume();
    }
}

/// The participants prepared for one commit.
///
/// Dropping it without calling [`Self::publish`] abandons every entry.
#[derive(Default)]
#[must_use = "dropping a prepared set abandons it"]
pub struct PreparedSet {
    prepared: Vec<Box<dyn PreparedPublication>>,
}

impl Debug for PreparedSet {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_list()
            .entries(self.prepared.iter().map(|entry| entry.name()))
            .finish()
    }
}

impl PreparedSet {
    /// Whether no participant has anything to publish.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.prepared.is_empty()
    }

    /// Publishes every prepared participant, in the order they were attached.
    ///
    /// Publishes every one even after one fails, because the write has
    /// committed and every participant that can still become visible with it
    /// should. Answers the failures.
    pub async fn publish(self) -> Vec<PublishFailure> {
        let mut failures = Vec::new();
        for entry in self.prepared {
            let participant = entry.name();
            if let Err(source) = entry.publish().await {
                failures.push(PublishFailure {
                    participant,
                    source,
                });
            }
        }
        failures
    }
}

/// A participant that could not prepare, so the write must not commit.
#[derive(Debug)]
pub struct PrepareError {
    pub participant: &'static str,
    pub source: BoxError,
}

impl std::fmt::Display for PrepareError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "'{}' could not prepare the write's entries: {}",
            self.participant, self.source
        )
    }
}

impl std::error::Error for PrepareError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(self.source.as_ref())
    }
}

/// A participant that could not publish a committed write.
#[derive(Debug)]
pub struct PublishFailure {
    pub participant: &'static str,
    pub source: BoxError,
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use super::*;

    /// What every recording participant did, in order.
    #[derive(Debug, Default)]
    struct Log(parking_lot::Mutex<Vec<String>>);

    impl Log {
        fn push(&self, entry: String) {
            self.0.lock().push(entry);
        }

        fn entries(&self) -> Vec<String> {
            self.0.lock().clone()
        }
    }

    #[derive(Debug)]
    enum Prepares {
        Entry,
        Nothing,
        Fails,
    }

    #[derive(Debug)]
    struct Recording {
        name: &'static str,
        prepares: Prepares,
        publish_fails: bool,
        log: Arc<Log>,
        prepare_calls: AtomicUsize,
    }

    impl Recording {
        fn new(
            name: &'static str,
            prepares: Prepares,
            publish_fails: bool,
            log: &Arc<Log>,
        ) -> Arc<Self> {
            Arc::new(Self {
                name,
                prepares,
                publish_fails,
                log: Arc::clone(log),
                prepare_calls: AtomicUsize::new(0),
            })
        }
    }

    #[async_trait]
    impl PublicationParticipant for Recording {
        fn name(&self) -> &'static str {
            self.name
        }

        async fn prepare(&self) -> Result<Option<Box<dyn PreparedPublication>>, BoxError> {
            self.prepare_calls.fetch_add(1, Ordering::SeqCst);
            self.log.push(format!("prepare {}", self.name));
            match self.prepares {
                Prepares::Entry => Ok(Some(Box::new(RecordingEntry {
                    name: self.name,
                    fails: self.publish_fails,
                    log: Arc::clone(&self.log),
                    published: false,
                }))),
                Prepares::Nothing => Ok(None),
                Prepares::Fails => Err(format!("{} cannot prepare", self.name).into()),
            }
        }
    }

    struct RecordingEntry {
        name: &'static str,
        fails: bool,
        log: Arc<Log>,
        published: bool,
    }

    #[async_trait]
    impl PreparedPublication for RecordingEntry {
        fn name(&self) -> &'static str {
            self.name
        }

        async fn publish(self: Box<Self>) -> Result<(), BoxError> {
            let mut entry = self;
            entry.published = true;
            entry.log.push(format!("publish {}", entry.name));
            if entry.fails {
                Err(format!("{} cannot publish", entry.name).into())
            } else {
                Ok(())
            }
        }
    }

    impl Drop for RecordingEntry {
        fn drop(&mut self) {
            if !self.published {
                self.log.push(format!("abandon {}", self.name));
            }
        }
    }

    fn participants(entries: &[&Arc<Recording>]) -> Vec<Arc<dyn PublicationParticipant>> {
        entries
            .iter()
            .map(|entry| Arc::clone(entry) as Arc<dyn PublicationParticipant>)
            .collect()
    }

    #[tokio::test]
    async fn publishes_each_prepared_participant_once_in_attach_order() {
        let log = Arc::new(Log::default());
        let first = Recording::new("first", Prepares::Entry, false, &log);
        let idle = Recording::new("idle", Prepares::Nothing, false, &log);
        let second = Recording::new("second", Prepares::Entry, false, &log);
        let slot = Arc::new(PublicationSlot::default());
        let _attached = slot
            .attach(participants(&[&first, &idle, &second]))
            .expect("an idle slot accepts a write's participants");

        let prepared = slot.prepare().await.expect("every participant prepares");
        assert!(!prepared.is_empty());
        let failures = prepared.publish().await;
        assert!(failures.is_empty(), "no participant fails: {failures:?}");

        // A second commit in the same write finds the participants taken.
        let again = slot.prepare().await.expect("nothing left to prepare");
        assert!(again.is_empty());

        assert_eq!(
            log.entries(),
            [
                "prepare first",
                "prepare idle",
                "prepare second",
                "publish first",
                "publish second",
            ]
        );
        assert_eq!(first.prepare_calls.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn a_failed_prepare_abandons_the_participants_prepared_before_it() {
        let log = Arc::new(Log::default());
        let first = Recording::new("first", Prepares::Entry, false, &log);
        let failing = Recording::new("failing", Prepares::Fails, false, &log);
        let never = Recording::new("never", Prepares::Entry, false, &log);
        let slot = Arc::new(PublicationSlot::default());
        let _attached = slot
            .attach(participants(&[&first, &failing, &never]))
            .expect("an idle slot accepts a write's participants");

        let error = slot
            .prepare()
            .await
            .expect_err("the failing participant fails the prepare");
        assert_eq!(error.participant, "failing");
        assert_eq!(
            error.to_string(),
            "'failing' could not prepare the write's entries: failing cannot prepare"
        );
        assert_eq!(
            log.entries(),
            ["prepare first", "prepare failing", "abandon first"]
        );
        assert_eq!(never.prepare_calls.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn dropping_a_prepared_set_abandons_every_entry() {
        let log = Arc::new(Log::default());
        let first = Recording::new("first", Prepares::Entry, false, &log);
        let second = Recording::new("second", Prepares::Entry, false, &log);
        let slot = Arc::new(PublicationSlot::default());
        let _attached = slot
            .attach(participants(&[&first, &second]))
            .expect("an idle slot accepts a write's participants");

        let prepared = slot.prepare().await.expect("every participant prepares");
        drop(prepared);

        assert_eq!(
            log.entries(),
            [
                "prepare first",
                "prepare second",
                "abandon first",
                "abandon second",
            ]
        );
    }

    #[tokio::test]
    async fn a_failed_publish_does_not_stop_the_others() {
        let log = Arc::new(Log::default());
        let failing = Recording::new("failing", Prepares::Entry, true, &log);
        let after = Recording::new("after", Prepares::Entry, false, &log);
        let slot = Arc::new(PublicationSlot::default());
        let _attached = slot
            .attach(participants(&[&failing, &after]))
            .expect("an idle slot accepts a write's participants");

        let failures = slot
            .prepare()
            .await
            .expect("every participant prepares")
            .publish()
            .await;

        let failed: Vec<_> = failures.iter().map(|failure| failure.participant).collect();
        assert_eq!(failed, ["failing"]);
        assert_eq!(
            log.entries(),
            [
                "prepare failing",
                "prepare after",
                "publish failing",
                "publish after",
            ]
        );
    }

    #[tokio::test]
    async fn a_suspended_slot_prepares_nothing_until_resumed() {
        let log = Arc::new(Log::default());
        let first = Recording::new("first", Prepares::Entry, false, &log);
        let slot = Arc::new(PublicationSlot::default());
        let _attached = slot
            .attach(participants(&[&first]))
            .expect("an idle slot accepts a write's participants");

        let suspended = slot.suspend();
        let nested = slot.suspend();
        assert!(slot.prepare().await.expect("suspended").is_empty());
        drop(nested);
        assert!(slot.prepare().await.expect("still suspended").is_empty());
        drop(suspended);

        let prepared = slot.prepare().await.expect("resumed");
        assert!(!prepared.is_empty());
        assert!(prepared.publish().await.is_empty());
        assert_eq!(log.entries(), ["prepare first", "publish first"]);
    }

    #[tokio::test]
    async fn a_slot_holds_one_write_at_a_time() {
        let log = Arc::new(Log::default());
        let first = Recording::new("first", Prepares::Entry, false, &log);
        let second = Recording::new("second", Prepares::Entry, false, &log);
        let slot = Arc::new(PublicationSlot::default());

        assert!(
            slot.attach(Vec::new()).is_none(),
            "no participants, nothing to attach"
        );
        let attached = slot
            .attach(participants(&[&first]))
            .expect("an idle slot accepts a write's participants");
        assert!(
            slot.attach(participants(&[&second])).is_none(),
            "a second write cannot attach while the first is attached"
        );
        drop(attached);

        let replacement = slot
            .attach(participants(&[&second]))
            .expect("the slot is idle again");
        let prepared = slot.prepare().await.expect("prepares the second write");
        assert!(prepared.publish().await.is_empty());
        drop(replacement);

        assert!(slot.prepare().await.expect("detached").is_empty());
        assert_eq!(log.entries(), ["prepare second", "publish second"]);
        assert_eq!(first.prepare_calls.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn combine_publishes_every_entry_and_reports_the_first_failure() {
        let log = Arc::new(Log::default());
        let entry = |name: &'static str, fails: bool| -> Box<dyn PreparedPublication> {
            Box::new(RecordingEntry {
                name,
                fails,
                log: Arc::clone(&log),
                published: false,
            })
        };

        assert!(combine("none", Vec::new()).is_none());
        let single = combine("single", vec![entry("only", false)]).expect("one entry");
        assert_eq!(single.name(), "only", "a single entry is passed through");
        single.publish().await.expect("publishes");

        let combined = combine(
            "pair",
            vec![entry("a", true), entry("b", true), entry("c", false)],
        )
        .expect("three entries");
        assert_eq!(combined.name(), "pair");
        let error = combined
            .publish()
            .await
            .expect_err("two entries fail to publish");
        assert_eq!(error.to_string(), "a cannot publish");
        assert_eq!(
            log.entries(),
            ["publish only", "publish a", "publish b", "publish c"]
        );
    }

    /// A follower that records when a switch begins and when its answer is dropped.
    #[derive(Debug)]
    struct Following {
        name: &'static str,
        log: Arc<Log>,
    }

    struct Switching {
        name: &'static str,
        log: Arc<Log>,
    }

    impl Drop for Switching {
        fn drop(&mut self) {
            self.log.push(format!("switched {}", self.name));
        }
    }

    impl VersionFollower for Following {
        fn switching(&self) -> Box<dyn Send + Sync> {
            self.log.push(format!("switching {}", self.name));
            Box::new(Switching {
                name: self.name,
                log: Arc::clone(&self.log),
            })
        }
    }

    /// Every follower is told before a switch and holds its answer until the switch
    /// ends; one registered again under a name replaces the earlier one; and a slot
    /// with no follower answers nothing.
    #[test]
    fn a_switch_holds_every_followers_answer_until_it_ends() {
        let log = Arc::new(Log::default());
        let follower = |name| {
            Arc::new(Following {
                name,
                log: Arc::clone(&log),
            })
        };
        let slot = PublicationSlot::default();
        drop(slot.switching());
        assert_eq!(log.entries(), Vec::<String>::new(), "no follower");

        slot.follow("caches", follower("old caches"));
        slot.follow("index", follower("index"));
        slot.follow("caches", follower("caches"));
        let switch = slot.switching();
        log.push("the table shows the version".to_string());
        drop(switch);
        assert_eq!(
            log.entries(),
            [
                "switching index",
                "switching caches",
                "the table shows the version",
                "switched index",
                "switched caches",
            ]
        );
    }
}
