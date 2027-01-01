// Copyright 2026 The Spice.ai OSS Authors
// SPDX-License-Identifier: Apache-2.0

//! Inline head log. Acceptance is exclusively the head CAS.
//!
//! Persist [`PreparedAttempt`] before calling [`Writer::commit`]. After an error,
//! retain it and call [`Writer::resolve`]; never replace an undecided logical write.
//! A [`Collector`] deletes the batches, spilled payloads and checkpoints below
//! the floor once no reader can still need them; it never reads payloads, so
//! objects a caller's payloads refer to are the caller's to collect.
//! Checkpoints keep attempt evidence only for [`Writer::set_attempt_horizon`]:
//! past it, resolution reports `Unresolved`, never `Rejected`.

mod collect;
mod format;
mod pack;
mod reader;

use std::collections::HashMap;
use std::sync::{Arc, OnceLock};

use bytes::Bytes;
use object_store::{ObjectStore, ObjectStoreExt, PutResult, UpdateVersion, path::Path};
use prost::Message;
use serde::{Deserialize, Serialize};
use snafu::Snafu;

use crate::{Expected, conditional_put, probe_conditional_writes_with_error};
pub use collect::{Collected, Collector, DEFAULT_RETENTION};
use format::{Batch, Checkpoint, PackRef, decode_record, verified_payload};
pub use format::{Group, Head, HeadLogConfig, Record, Spilled, WindowRecord};
use futures::{StreamExt, TryStreamExt, stream::FuturesUnordered};
pub use reader::{DEFAULT_READ_CONCURRENCY, Opened, Poll, Reader, RecordWithCommit};

/// A protocol, transport, or encoding error. An error never implies rejection.
#[derive(Debug, Snafu)]
pub enum Error {
    #[snafu(display("Invalid head log: {reason}"))]
    Invalid { reason: String },
    /// An object that is written once is there with other bytes, so writing it
    /// again cannot succeed.
    #[snafu(display("Invalid head log: immutable object already exists with different bytes"))]
    DifferentBytes,
    /// The store does not enforce conditional writes, so no log is kept in it.
    /// `reason` says what the probe found.
    #[snafu(display("{reason}"))]
    UnsuitableStore { reason: String },
    /// A request failed before the probe could tell whether the store enforces
    /// conditional writes. `reason` says so, with the text of `source`, which tells
    /// a caller whether trying again can help.
    #[snafu(display("{reason}"))]
    UnconfirmedStore {
        reason: String,
        source: object_store::Error,
    },
    /// A head on a replicated copy lists an object that has not arrived yet.
    #[snafu(display("Head log object has not arrived: {source}"))]
    NotArrived { source: object_store::Error },
    #[snafu(display("Head log storage error: {source}"))]
    Storage { source: object_store::Error },
    #[snafu(display("Head log conditional write error: {source}"))]
    Conditional {
        source: crate::ConditionalWriteError,
    },
    #[snafu(display("Head log decoding error: {source}"))]
    Decode { source: prost::DecodeError },
    #[snafu(display(
        "Identical CAS retry budget exhausted; retain the prepared attempt and resolve again"
    ))]
    RetryExhausted,
    #[snafu(display("The store did not return the head within {} s", wait.as_secs()))]
    HeadUnanswered { wait: std::time::Duration },
}

impl From<object_store::Error> for Error {
    fn from(source: object_store::Error) -> Self {
        Self::Storage { source }
    }
}
impl From<prost::DecodeError> for Error {
    fn from(source: prost::DecodeError) -> Self {
        Self::Decode { source }
    }
}
impl From<crate::ConditionalWriteError> for Error {
    fn from(source: crate::ConditionalWriteError) -> Self {
        Self::Conditional { source }
    }
}

pub type Result<T> = std::result::Result<T, Error>;

/// A persisted exact CAS, bound to one log incarnation and base version.
/// Fields are private so callers cannot accidentally change the retry bytes.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PreparedAttempt {
    prefix: String,
    incarnation: Vec<u8>,
    base_commit: u64,
    generation: u64,
    attempt_id: Vec<u8>,
    e_tag: Option<String>,
    version: Option<String>,
    head_bytes: Bytes,
}

impl PreparedAttempt {
    #[must_use]
    pub fn attempt_id(&self) -> &[u8] {
        &self.attempt_id
    }

    fn expected(&self) -> Expected {
        Expected::Version(UpdateVersion {
            e_tag: self.e_tag.clone(),
            version: self.version.clone(),
        })
    }
}

/// The outcome of one exact attempt. Only `Rejected` permits a new logical attempt.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Outcome {
    Accepted { commit: u64 },
    Rejected,
    Unresolved,
    Fenced { head_lease: u64 },
}

/// A decoded head together with the exact conditional-write version.
#[derive(Clone, Debug)]
pub struct HeadState {
    pub head: Head,
    pub version: UpdateVersion,
}

/// Creates an empty log; does not take writer ownership.
pub struct HeadLog;

impl HeadLog {
    /// # Errors
    /// Returns an error for invalid budgets, an existing head, or storage failure.
    pub async fn create(
        store: Arc<dyn ObjectStore>,
        prefix: Path,
        config: HeadLogConfig,
    ) -> Result<Head> {
        config.validate()?;
        ensure_store(store.as_ref(), &prefix).await?;
        let head = Head {
            format: 1,
            incarnation: uuid::Uuid::new_v4().as_bytes().to_vec(),
            ..Head::default()
        };
        let bytes = head.encode_to_vec();
        check_budget(bytes.len(), config)?;
        conditional_put(
            store.as_ref(),
            &prefix.clone().join("head"),
            bytes.into(),
            &Expected::Absent,
        )
        .await?;
        Ok(head)
    }
}

/// One serial writer. `&mut self` serializes prepare/commit/checkpoint operations.
/// Lease arbitration is external; the head generation supplies fencing.
pub struct Writer {
    store: Arc<dyn ObjectStore>,
    prefix: Path,
    config: HeadLogConfig,
    generation: u64,
    state: HeadState,
    pending: Option<Vec<u8>>,
    checkpoint: Option<u64>,
    /// The digest of the recorded checkpoint's object, which its floor
    /// publishes with.
    checkpoint_digest: Vec<u8>,
    /// The last checkpoint this writer staged. Only it may be recorded, only
    /// while the floor it was staged on is still the head's (a checkpoint
    /// keeps pages the floor uses, and the collector keeps only the objects
    /// the floor lists), and only once its upload has landed.
    staged: Option<Staged>,
    /// The indexes of the packs the last staged checkpoint lists, by commit
    /// and index digest, so the next one reads only the floor's object.
    indexes: PackIndexes,
    sealing_error: Option<Error>,
    /// The newest batch this writer has created or confirmed, as its first
    /// commit number. Its records can be dropped without another request.
    sealed: Option<u64>,
    /// At most one batch copy runs beside the writer, off the acknowledgement.
    sealing: Option<(u64, tokio::task::JoinHandle<Result<()>>)>,
    /// The write of the object of the payload the head this writer last
    /// prepared holds ([`Head::newest_payload`]).
    payload_write: Option<PayloadWrite>,
    /// How long checkpoints keep an accepted attempt id, on the store time of
    /// the batch each checkpoint ends at.
    attempt_horizon: std::time::Duration,
    /// The features the application asked to be listed or not ([`Self::set_feature`]), which
    /// every head this writer prepares follows.
    features: Vec<(&'static str, bool)>,
}

/// The write of a spilled payload's object beside the head that holds the
/// payload, named by the commit and the attempt of the payload's record.
struct PayloadWrite {
    commit: u64,
    attempt_id: Vec<u8>,
    write: tokio::task::JoinHandle<Result<()>>,
}

/// Dropping the handle stops a write nothing will wait for: that of an attempt
/// no head committed, or of a writer that is gone, whose successor writes the
/// object from the head's copy.
impl Drop for PayloadWrite {
    fn drop(&mut self) {
        self.write.abort();
    }
}

/// The attempt-evidence horizon a writer starts with. It must outlast every
/// writer's resolution window; any value is safe, since evidence past it
/// resolves as `Unresolved`.
pub const DEFAULT_ATTEMPT_HORIZON: std::time::Duration = std::time::Duration::from_secs(3600);

/// How many times a takeover reads the head again after the writer it replaces
/// changed it first, before its caller gets the conflict.
pub const TAKEOVER_REREADS: usize = 4;

/// How long [`Writer::commit`] waits for the store to answer a head write
/// before it reads the head back and sends the same write again beside it.
/// [`Writer::resolve`] waits for as long as the store's client does.
const HEAD_WRITE_WAIT: std::time::Duration = std::time::Duration::from_secs(2);

/// How long [`Writer::commit`] waits for one read of the head.
const HEAD_READ_WAIT: std::time::Duration = std::time::Duration::from_secs(5);

/// How many times one call sends an attempt.
const HEAD_WRITES: usize = 3;

/// The first of `writes` to succeed, or `None` once every one has failed.
async fn first_success<E>(
    writes: &mut FuturesUnordered<impl Future<Output = std::result::Result<PutResult, E>>>,
) -> Option<PutResult> {
    while let Some(answer) = writes.next().await {
        if let Ok(result) = answer {
            return Some(result);
        }
    }
    None
}

impl Writer {
    /// Acquire the head with a strictly larger generation. A head the writer
    /// this one replaces changed after it was read is read again, up to
    /// [`TAKEOVER_REREADS`] times, and taken over from there.
    /// # Errors
    /// Returns an error on a concurrent takeover, invalid generation, or storage failure.
    pub async fn take_over(
        store: Arc<dyn ObjectStore>,
        prefix: Path,
        config: HeadLogConfig,
        new_generation: u64,
    ) -> Result<Self> {
        config.validate()?;
        ensure_store(store.as_ref(), &prefix).await?;
        let mut state = read_head(store.as_ref(), &prefix).await?;
        if state.head.lease >= new_generation {
            return invalid("takeover generation must exceed head lease");
        }
        let mut overtaken = 0;
        let version = loop {
            // The head this one replaces may be the only place its newest
            // record's payload is stored: the writer that committed it may have
            // stopped before the payload's own object was written.
            store_newest_payload(store.as_ref(), &prefix, &state.head).await?;
            state.head.newest_payload = None;
            state.head.lease = new_generation;
            let bytes = state.head.encode_to_vec();
            check_budget(bytes.len(), config)?;
            let refused = match conditional_put(
                store.as_ref(),
                &prefix.clone().join("head"),
                bytes.into(),
                &Expected::Version(state.version),
            )
            .await
            {
                Ok(result) => break UpdateVersion::from(result),
                Err(refused) if refused.is_conflict() && overtaken < TAKEOVER_REREADS => refused,
                Err(error) => return Err(error.into()),
            };
            // The writer this one replaces may have committed after the head
            // was read: storing a payload's object leaves it the time. Its head
            // has a smaller lease, which this takeover cannot have written, so
            // the takeover is made again from that head. A head at or past
            // this generation is not guessed at: this write may have landed
            // behind a lost response, or another candidate may have used the
            // generation. The caller must arbitrate and resume.
            let newer = read_head(store.as_ref(), &prefix).await?;
            if newer.head.lease >= new_generation {
                return Err(refused.into());
            }
            state = newer;
            overtaken += 1;
        };
        ensure_version(&version)?;
        Ok(Self {
            store,
            prefix,
            config,
            generation: new_generation,
            state: HeadState {
                head: state.head,
                version,
            },
            pending: None,
            checkpoint: None,
            checkpoint_digest: Vec::new(),
            staged: None,
            indexes: PackIndexes::default(),
            sealing_error: None,
            sealed: None,
            sealing: None,
            payload_write: None,
            attempt_horizon: DEFAULT_ATTEMPT_HORIZON,
            features: Vec::new(),
        })
    }

    /// Recover an externally arbitrated generation after restart. If a newer
    /// owner exists, this handle permits historical resolution but cannot prepare
    /// or upload. Resolve persisted attempts before preparing another write.
    /// # Errors
    /// Returns an error for a generation never acquired, or a failed read.
    pub async fn resume(
        store: Arc<dyn ObjectStore>,
        prefix: Path,
        config: HeadLogConfig,
        generation: u64,
    ) -> Result<Self> {
        config.validate()?;
        ensure_store(store.as_ref(), &prefix).await?;
        let state = read_head(store.as_ref(), &prefix).await?;
        if generation == 0 || state.head.lease < generation {
            return invalid("generation has not acquired the head");
        }
        Ok(Self {
            store,
            prefix,
            config,
            generation,
            state,
            pending: None,
            checkpoint: None,
            checkpoint_digest: Vec::new(),
            staged: None,
            indexes: PackIndexes::default(),
            sealing_error: None,
            sealed: None,
            sealing: None,
            payload_write: None,
            attempt_horizon: DEFAULT_ATTEMPT_HORIZON,
            features: Vec::new(),
        })
    }

    /// Keep accepted attempt ids in checkpoints for `horizon` of store time
    /// after the first checkpoint that lists them, measured on the batch each
    /// checkpoint ends at.
    pub fn set_attempt_horizon(&mut self, horizon: std::time::Duration) {
        self.attempt_horizon = horizon;
    }

    /// Lists `feature` in the head from this writer's next commit on, or stops listing it. A
    /// build that does not know a listed feature refuses the log, so the application lists a
    /// feature before the state it guards exists, and stops only once that state is gone. The
    /// change is durable with the next commit, not before.
    ///
    /// # Errors
    ///
    /// Returns an error for a feature this version does not read, and for one the log sets
    /// itself.
    pub fn set_feature(&mut self, feature: &'static str, listed: bool) -> Result<()> {
        if feature == NEWEST_PAYLOAD || !KNOWN_FEATURES.contains(&feature) {
            return invalid("not a feature the application sets");
        }
        self.features.retain(|(name, _)| *name != feature);
        self.features.push((feature, listed));
        Ok(())
    }

    #[must_use]
    pub fn state(&self) -> &HeadState {
        &self.state
    }

    /// The generation this writer took the head over at. Unlike the lease in
    /// [`Self::state`], which records the last head read and may be a later
    /// writer's, it never changes.
    #[must_use]
    pub fn generation(&self) -> u64 {
        self.generation
    }

    /// Read the shared head again: `None` while it is still the head this
    /// writer last published or read, otherwise the head there now, as after a
    /// takeover. One conditional GET, which transfers no head while it is
    /// unchanged on a store that reports entity tags.
    /// # Errors
    /// Returns an error on a transport failure or a head that does not decode.
    pub async fn changed_head(&self) -> Result<Option<Head>> {
        let options = object_store::GetOptions {
            if_none_match: self.state.version.e_tag.clone(),
            ..object_store::GetOptions::default()
        };
        let result = match crate::immutable::get_durable_opts(
            self.store.as_ref(),
            &self.prefix.clone().join("head"),
            options,
        )
        .await
        {
            Ok(result) => result,
            Err(object_store::Error::NotModified { .. }) => return Ok(None),
            Err(error) => return Err(error.into()),
        };
        let latest = decode_head(result).await?;
        Ok((latest.head != self.state.head).then_some(latest.head))
    }

    /// A failure of background sealing after acceptance, observed when the copy
    /// is collected. Commit still returns Accepted; a later prepare retries the
    /// immutable copy before dropping.
    #[must_use]
    pub fn sealing_error(&self) -> Option<&Error> {
        self.sealing_error.as_ref()
    }

    /// Wait for the background batch copy, if any, and record its outcome.
    pub async fn wait_for_sealing(&mut self) {
        if let Some((start, task)) = self.sealing.take() {
            let result = match task.await {
                Ok(result) => result,
                Err(error) => invalid(&format!("batch copy task failed: {error}")),
            };
            self.record_sealing(start, result);
        }
    }

    fn record_sealing(&mut self, start: u64, result: Result<()>) {
        match result {
            Ok(()) => {
                self.sealed = Some(start);
                self.sealing_error = None;
            }
            Err(error) => self.sealing_error = Some(error),
        }
    }

    /// Start copying the oldest final batch beside the writer, unless it is
    /// already copied or a copy is running. A finished copy is collected first.
    fn start_sealing(&mut self) {
        if let Some((start, task)) = self.sealing.take_if(|(_, task)| task.is_finished()) {
            let result = match futures::FutureExt::now_or_never(task) {
                Some(Ok(result)) => result,
                Some(Err(error)) => invalid(&format!("batch copy task failed: {error}")),
                None => invalid("finished batch copy did not complete"),
            };
            self.record_sealing(start, result);
        }
        if self.sealing.is_some() {
            return;
        }
        let Ok(Some((start, _, bytes))) = self.plan_seal() else {
            return;
        };
        if self.sealed == Some(start) {
            return;
        }
        let store = Arc::clone(&self.store);
        let path = numbered(&self.prefix, BATCHES, start);
        self.sealing = Some((
            start,
            tokio::spawn(async move { immutable(store.as_ref(), &path, bytes).await }),
        ));
    }

    /// Construct and return the EXACT CAS to persist before sending. Required
    /// immutable copies are made from the writer's observed, published head.
    /// # Errors
    /// Returns an error if another attempt is pending, a bound is exceeded, or copying fails.
    pub async fn prepare(&mut self, payload: Bytes) -> Result<PreparedAttempt> {
        if self.state.head.lease != self.generation {
            return invalid("writer is fenced");
        }
        if self.pending.is_some() {
            return invalid("resolve the pending attempt before preparing another");
        }
        // The head this attempt replaces drops the payload it holds, so that
        // payload's own object has to exist first.
        self.settle_newest_payload().await?;
        let attempt_id = uuid::Uuid::new_v4().as_bytes().to_vec();
        let mut record = Record {
            attempt_id: attempt_id.clone(),
            generation: self.generation,
            payload,
            spilled: None,
        };
        let mut encoded = record.encode_to_vec();
        // A large record would let a few records fill a batch; its payload
        // goes to an immutable object, and the window keeps only the
        // reference. A payload within `newest_payload_max_bytes` also rides
        // in this head, and its object is written beside the CAS; a larger
        // one is written before the CAS.
        let mut newest_payload = None;
        if encoded.len() > self.config.spill_above_bytes
            && self.config.spill_above_bytes < self.config.max_record_bytes
        {
            let digest = blake3::hash(&record.payload);
            let spilled = Spilled {
                digest: digest.as_bytes().to_vec(),
                len: record.payload.len() as u64,
            };
            let payload = std::mem::take(&mut record.payload);
            let bound = self.config.newest_payload_max_bytes;
            if bound != 0 && payload.len() <= bound {
                newest_payload = Some(payload);
            } else {
                let commit = self.state.head.commit + 1;
                immutable(
                    self.store.as_ref(),
                    &spilled_path(&self.prefix, commit, &attempt_id),
                    payload,
                )
                .await?;
            }
            record.spilled = Some(spilled);
            encoded = record.encode_to_vec();
        }
        if encoded.len() > self.config.max_record_bytes {
            return invalid("encoded record exceeds max_record_bytes");
        }
        let observed_start = self.state.head.window_start();
        let mut head = self.state.head.clone();
        head.newest_payload = None;
        for (feature, listed) in &self.features {
            let at = head.features.iter().position(|name| name == feature);
            match (at, listed) {
                (None, true) => head.features.push((*feature).into()),
                (Some(at), false) => {
                    head.features.remove(at);
                }
                (Some(_), true) | (None, false) => {}
            }
        }
        if newest_payload.is_some() && !head.features.iter().any(|f| f == NEWEST_PAYLOAD) {
            head.features.push(NEWEST_PAYLOAD.into());
        }
        if let Some(floor) = self.checkpoint {
            head.floor = floor;
            head.batches.retain(|end| *end > floor);
            head.floor_checkpoint.clone_from(&self.checkpoint_digest);
        }
        head.commit = head.commit.checked_add(1).ok_or_else(|| Error::Invalid {
            reason: "commit overflow".into(),
        })?;
        head.window.push(WindowRecord { encoded });
        if head.window.len() > self.config.batch_max_records
            || head.encoded_len() > self.config.head_budget_bytes
        {
            let count = self.seal_oldest().await?.ok_or_else(|| Error::Invalid {
                reason:
                    "head budget exhausted without a final batch; checkpoint or increase budgets"
                        .into(),
            })?;
            let end = observed_start + count as u64 - 1;
            head.window.drain(..count);
            head.batches.push(end);
            if head.batches.len() > self.config.max_listed_batches {
                return invalid("batch index is full; publish a checkpoint before committing");
            }
        }
        // The budget bounds the head without the payload it holds for this
        // one commit.
        check_budget(head.encoded_len(), self.config)?;
        head.newest_payload.clone_from(&newest_payload);
        head.validate()?;
        let head_bytes = Bytes::from(head.encode_to_vec());
        let observed = &self.state.head;
        let attempt = PreparedAttempt {
            prefix: self.prefix.to_string(),
            incarnation: observed.incarnation.clone(),
            base_commit: observed.commit,
            generation: self.generation,
            attempt_id,
            e_tag: self.state.version.e_tag.clone(),
            version: self.state.version.version.clone(),
            head_bytes,
        };
        // Nothing after this point fails, so the object is written only for
        // an attempt that is returned.
        if let Some(payload) = newest_payload {
            let store = Arc::clone(&self.store);
            let path = spilled_path(&self.prefix, head.commit, &attempt.attempt_id);
            self.payload_write = Some(PayloadWrite {
                commit: head.commit,
                attempt_id: attempt.attempt_id.clone(),
                write: tokio::spawn(async move { immutable(store.as_ref(), &path, payload).await }),
            });
        }
        self.pending = Some(attempt.attempt_id.clone());
        Ok(attempt)
    }

    /// Fold a queue into one opaque protobuf repeated-bytes payload. The returned
    /// receipt must be persisted before calling commit, just like prepare.
    /// # Errors
    /// Returns the same errors as [`Self::prepare`].
    pub async fn prepare_group(&mut self, payloads: Vec<Bytes>) -> Result<PreparedAttempt> {
        self.prepare(Group { payloads }.encode_to_vec().into())
            .await
    }

    /// Fold a queue into one record and invoke the caller's durable receipt
    /// persistence callback BEFORE sending. The callback must sync its receipt.
    /// # Errors
    /// Returns preparation, persistence, transport, or undecided-retry errors.
    pub async fn commit_group(
        &mut self,
        payloads: Vec<Bytes>,
        persist: impl FnOnce(&PreparedAttempt) -> Result<()>,
    ) -> Result<Outcome> {
        let attempt = self.prepare_group(payloads).await?;
        persist(&attempt)?;
        self.commit(&attempt).await
    }

    /// Send the original bytes and condition. All failures, including 412, are
    /// resolved before retrying. Success advances memory without re-reading the head.
    ///
    /// A write the store does not answer within [`HEAD_WRITE_WAIT`] stays in
    /// flight while the head is read back and the same write is sent again.
    /// Every copy carries the same bytes under the same condition, so at most
    /// one lands, and one that arrives after the head moved is refused.
    /// # Errors
    /// On error retain the receipt: acceptance may be unknown.
    pub async fn commit(&mut self, attempt: &PreparedAttempt) -> Result<Outcome> {
        self.validate_attempt(attempt)?;
        // Recovered receipts are pending before any I/O, including a head read
        // that may fail. An undecided logical write cannot be replaced.
        self.pending = Some(attempt.attempt_id.clone());
        self.send(attempt, Some(HEAD_WRITE_WAIT), Some(HEAD_READ_WAIT))
            .await
    }

    /// Send `attempt` until its outcome is known, up to [`HEAD_WRITES`] times.
    /// Each write and each read of the head has the given time to be answered,
    /// or as long as the store's client waits.
    async fn send(
        &mut self,
        attempt: &PreparedAttempt,
        write_wait: Option<std::time::Duration>,
        read_wait: Option<std::time::Duration>,
    ) -> Result<Outcome> {
        let store = Arc::clone(&self.store);
        let path = self.prefix.clone().join("head");
        let expected = attempt.expected();
        let mut in_flight = FuturesUnordered::new();
        for _ in 0..HEAD_WRITES {
            in_flight.push(conditional_put(
                store.as_ref(),
                &path,
                attempt.head_bytes.clone().into(),
                &expected,
            ));
            let landed = first_success(&mut in_flight);
            let landed = match write_wait {
                Some(wait) => tokio::time::timeout(wait, landed).await.unwrap_or(None),
                None => landed.await,
            };
            if let Some(result) = landed {
                return self.accept(attempt, result);
            }
            // A write still in flight can succeed while the head is read. That
            // settles the commit even when the read fails at the same time.
            let state = tokio::select! {
                biased;
                Some(result) = first_success(&mut in_flight) => {
                    return self.accept(attempt, result);
                }
                state = self.read_head_back(read_wait) => state?,
            };
            if let Some(outcome) = self.classify(attempt, state).await? {
                return Ok(outcome);
            }
        }
        Err(Error::RetryExhausted)
    }

    /// Advance to the head `attempt` wrote, which the store accepted.
    fn accept(&mut self, attempt: &PreparedAttempt, result: PutResult) -> Result<Outcome> {
        let head = Head::decode(attempt.head_bytes.clone())?;
        let version = UpdateVersion::from(result);
        ensure_version(&version)?;
        self.state = HeadState { head, version };
        self.pending = None;
        self.checkpoint = None;
        // Acceptance cannot be undone by a maintenance failure. The copy runs
        // beside the writer; the head drops records only after their batch
        // exists.
        self.start_sealing();
        Ok(Outcome::Accepted {
            commit: attempt.base_commit + 1,
        })
    }

    /// Read the head to learn an attempt's outcome, for at most `wait`.
    async fn read_head_back(&self, wait: Option<std::time::Duration>) -> Result<HeadState> {
        let read = read_head(self.store.as_ref(), &self.prefix);
        match wait {
            Some(wait) => tokio::time::timeout(wait, read)
                .await
                .unwrap_or(Err(Error::HeadUnanswered { wait })),
            None => read.await,
        }
    }

    /// Learn `attempt`'s outcome from the head without sending it again: `Some`
    /// once the head settles it, `None` while the head is still at the version
    /// the attempt replaces, so it may yet land. A caller that will not resend
    /// it (its own caller was already told the outcome is unknown) fences it
    /// instead by taking the log over at a new generation, which moves the head
    /// off that version.
    /// # Errors
    /// An unreadable head or missing referenced object returns an error; nothing is written.
    pub async fn observe(&mut self, attempt: &PreparedAttempt) -> Result<Option<Outcome>> {
        self.validate_attempt(attempt)?;
        self.pending = Some(attempt.attempt_id.clone());
        let state = self.read_head_back(None).await?;
        self.classify(attempt, state).await
    }

    /// Resolve from retained history; if the base version still exists, retry
    /// ONLY the saved bytes with the saved condition. Each request waits for as
    /// long as the store's client does, so a caller that counts its retries
    /// does not use them up while the store answers nothing.
    /// # Errors
    /// An unreadable head or missing referenced object returns an error; no CAS is sent.
    pub async fn resolve(&mut self, attempt: &PreparedAttempt) -> Result<Outcome> {
        self.validate_attempt(attempt)?;
        // Recovered receipts are pending before any I/O, including a head read
        // that may fail. An undecided logical write cannot be replaced.
        self.pending = Some(attempt.attempt_id.clone());
        let state = self.read_head_back(None).await?;
        match self.classify(attempt, state).await? {
            Some(outcome) => Ok(outcome),
            None => self.send(attempt, None, None).await,
        }
    }

    fn validate_attempt(&self, attempt: &PreparedAttempt) -> Result<()> {
        if self
            .pending
            .as_ref()
            .is_some_and(|id| id != &attempt.attempt_id)
        {
            return invalid("another attempt is still pending");
        }
        if attempt.prefix != self.prefix.as_ref()
            || attempt.incarnation != self.state.head.incarnation
            || attempt.generation != self.generation
        {
            return invalid("attempt belongs to another log or writer generation");
        }
        ensure_version(&UpdateVersion {
            e_tag: attempt.e_tag.clone(),
            version: attempt.version.clone(),
        })?;
        let head = Head::decode(attempt.head_bytes.clone())?;
        head.validate()?;
        let last = head.window.last().ok_or_else(|| Error::Invalid {
            reason: "prepared head has no record".into(),
        })?;
        let record = decode_record(&last.encoded)?;
        if head.incarnation != attempt.incarnation
            || head.commit.checked_sub(1) != Some(attempt.base_commit)
            || head.lease != attempt.generation
            || record.attempt_id != attempt.attempt_id
            || record.generation != attempt.generation
        {
            return invalid("inconsistent prepared receipt");
        }
        Ok(())
    }

    async fn classify(
        &mut self,
        attempt: &PreparedAttempt,
        state: HeadState,
    ) -> Result<Option<Outcome>> {
        let head = &state.head;
        if head.incarnation != attempt.incarnation {
            return invalid("log incarnation changed");
        }
        let target = attempt.base_commit + 1;
        let outcome = if target <= head.floor {
            let checkpoint = load_checkpoint(self.store.as_ref(), &self.prefix, head).await?;
            if checkpoint.attempts.contains(&attempt.attempt_id) {
                Some(Outcome::Accepted { commit: target })
            } else {
                Some(Outcome::Unresolved)
            }
        } else if head.commit >= target {
            let records = reader::records_since(
                self.store.as_ref(),
                &self.prefix,
                head,
                target - 1,
                reader::DEFAULT_READ_CONCURRENCY,
            )
            .await?;
            let record = records.first().ok_or_else(|| Error::Invalid {
                reason: "resolution record missing".into(),
            })?;
            Some(if record.record.attempt_id == attempt.attempt_id {
                Outcome::Accepted { commit: target }
            } else {
                Outcome::Rejected
            })
        } else if head.commit == attempt.base_commit
            && state.version
                == match attempt.expected() {
                    Expected::Version(v) => v,
                    Expected::Absent => unreachable!(),
                }
        {
            None
        } else {
            Some(Outcome::Rejected)
        };
        let outcome = match outcome {
            Some(Outcome::Accepted { commit }) => Some(Outcome::Accepted { commit }),
            _ if head.lease > self.generation => Some(Outcome::Fenced {
                head_lease: head.lease,
            }),
            other => other,
        };
        self.state = state;
        if matches!(
            outcome,
            Some(Outcome::Accepted { .. } | Outcome::Rejected | Outcome::Fenced { .. })
        ) {
            self.pending = None;
            self.checkpoint = None;
        }
        Ok(outcome)
    }

    /// Make sure the payload the observed head holds for its newest record
    /// is in that record's own object, where every later head refers to it:
    /// wait for the write this writer started beside that head, or, when it
    /// failed or another writer committed that head, write the object from
    /// the head's copy.
    async fn settle_newest_payload(&mut self) -> Result<()> {
        let started = self.payload_write.take();
        let head = &self.state.head;
        if head.newest_payload.is_none() {
            return Ok(());
        }
        if let Some(mut started) = started
            && started.commit == head.commit
            && head
                .window
                .last()
                .map(|newest| decode_record(&newest.encoded))
                .transpose()?
                .is_some_and(|newest| newest.attempt_id == started.attempt_id)
            && matches!((&mut started.write).await, Ok(Ok(())))
        {
            return Ok(());
        }
        store_newest_payload(self.store.as_ref(), &self.prefix, &self.state.head).await
    }

    /// Make sure the deterministic FINAL prefix of the observed head exists as
    /// a batch, with one create per batch. Returns its size.
    async fn seal_oldest(&mut self) -> Result<Option<usize>> {
        let Some((start, count, bytes)) = self.plan_seal()? else {
            return Ok(None);
        };
        if self
            .sealing
            .as_ref()
            .is_some_and(|(running, _)| *running == start)
        {
            self.wait_for_sealing().await;
        }
        if self.sealed != Some(start) {
            immutable(
                self.store.as_ref(),
                &numbered(&self.prefix, BATCHES, start),
                bytes,
            )
            .await?;
            self.sealed = Some(start);
            self.sealing_error = None;
        }
        Ok(Some(count))
    }

    /// The oldest final batch of the observed head: its first commit, record
    /// count and encoding. The prefix depends only on the oldest records.
    fn plan_seal(&self) -> Result<Option<(u64, usize, Bytes)>> {
        let head = &self.state.head;
        let mut size = 0usize;
        let mut count = 0;
        for entry in head.window.iter().take(self.config.batch_max_records) {
            if entry.encoded.len() > self.config.batch_budget_bytes {
                return invalid("observed record exceeds batch budget");
            }
            if entry.encoded.len() > self.config.batch_budget_bytes - size {
                break;
            }
            size += entry.encoded.len();
            count += 1;
        }
        if count == 0 || (count == head.window.len() && count < self.config.batch_max_records) {
            return Ok(None);
        }
        let batch = Batch {
            records: head.window[..count]
                .iter()
                .map(|entry| entry.encoded.clone())
                .collect(),
        };
        Ok(Some((
            head.window_start(),
            count,
            batch.encode_to_vec().into(),
        )))
    }

    /// Upload immutable caller data into this writer's generation. The
    /// [`Collector`] never deletes uploads: objects a caller's payloads refer to
    /// are the caller's to collect.
    /// # Errors
    /// Returns an error on an invalid name, different existing bytes, or storage failure.
    pub async fn upload(&mut self, name: &str, bytes: Bytes) -> Result<ObjectRef> {
        if self.state.head.lease != self.generation {
            return invalid("writer is fenced");
        }
        let name = Path::parse(name).map_err(|e| Error::Invalid {
            reason: e.to_string(),
        })?;
        if name.as_ref().is_empty() {
            return invalid("empty object name");
        }
        let path = Path::parse(format!(
            "{}/objects/{:020}/{}",
            self.prefix, self.generation, name
        ))
        .map_err(|e| Error::Invalid {
            reason: e.to_string(),
        })?;
        immutable(self.store.as_ref(), &path, bytes.clone()).await?;
        Ok(ObjectRef {
            path,
            digest: *blake3::hash(&bytes).as_bytes(),
        })
    }

    /// Stage a caller checkpoint and evidence; the NEXT commit publishes its floor.
    /// Accepted attempt ids up to `at` are kept until they are older than the
    /// attempt horizon, measured on the store time of the batch that ends at
    /// `at`. The checkpoint's bytes depend only on the log up to `at`, `root`
    /// and which packs [`pack::plan`] keeps, so staging it again, by this writer
    /// or a later one of a version that keeps the same, after one that landed
    /// without being recorded, finds the same object. A version that keeps
    /// others is refused there ([`Error::DifferentBytes`]) each time: its caller
    /// checkpoints at a later batch end.
    /// # Errors
    /// Returns an error for a non-boundary commit, a pending attempt, or storage failure.
    pub async fn publish_checkpoint(&mut self, at: u64, root: Bytes) -> Result<()> {
        self.stage_checkpoint(at, root)?.await?;
        self.record_checkpoint(at)
    }

    /// The upload of the checkpoint at `at` with `root`, which needs nothing
    /// from this writer once made, so it can run beside later commits. Its bytes
    /// depend on nothing a later commit changes ([`Self::publish_checkpoint`]),
    /// so it may land after other commits, or after this writer stops. [`Self::record_checkpoint`] then
    /// publishes its floor with the next commit. The root is one page
    /// ([`Self::stage_checkpoint_pages`]).
    /// # Errors
    /// Returns an error for a non-boundary commit or a pending attempt.
    pub fn stage_checkpoint(
        &mut self,
        at: u64,
        root: Bytes,
    ) -> Result<impl std::future::Future<Output = Result<()>> + Send + 'static> {
        let staged = self.stage_checkpoint_pages(at, move || vec![PageOut::new(root)])?;
        Ok(async move { staged.await.map(|_| ()) })
    }

    /// [`Self::stage_checkpoint`] with the root as pages, from `encode`: the
    /// root is their concatenation. The checkpoint object packs the pages it
    /// writes, after an index of them ([`pack`]). A page the floor's
    /// checkpoint uses, by digest and length, is kept where it is; every other
    /// page is written into the new object, from its bytes. A page the floor
    /// uses may be given without its bytes ([`PageOut::listed`]).
    ///
    /// A kept page's object stays while the floor lists it, so the checkpoint
    /// writes again the pages it keeps from an object it would use less than
    /// half of, and, when it would list more than [`MAX_PACKS`] objects, its
    /// own included, those from the smallest; a reader then makes at most
    /// [`MAX_PACKS`] reads.
    ///
    /// `encode` runs on the rayon pool, off the caller's task.
    /// # Errors
    /// Returns an error for a non-boundary commit or a pending attempt.
    pub fn stage_checkpoint_pages(
        &mut self,
        at: u64,
        encode: impl FnOnce() -> Vec<PageOut> + Send + 'static,
    ) -> Result<impl std::future::Future<Output = Result<CheckpointUpload>> + Send + 'static> {
        let landed = self.note_staged(at)?;
        Ok(self.stage_checkpoint_body(at, landed, encode))
    }

    /// Check that a checkpoint at `at` may be staged now, and remember it as
    /// the one [`Self::record_checkpoint`] may record. Returns where its upload
    /// leaves the digest of the object that landed.
    fn note_staged(&mut self, at: u64) -> Result<Arc<OnceLock<Vec<u8>>>> {
        if self.pending.is_some() {
            return invalid("cannot checkpoint with a pending attempt");
        }
        self.ensure_checkpoint_boundary(at)?;
        let landed = Arc::new(OnceLock::new());
        self.staged = Some(Staged {
            at,
            floor: self.state.head.floor,
            landed: Arc::clone(&landed),
        });
        Ok(landed)
    }

    fn stage_checkpoint_body(
        &self,
        at: u64,
        landed: Arc<OnceLock<Vec<u8>>>,
        encode: impl FnOnce() -> Vec<PageOut> + Send + 'static,
    ) -> impl std::future::Future<Output = Result<CheckpointUpload>> + Send + 'static {
        let store = Arc::clone(&self.store);
        let prefix = self.prefix.clone();
        // The upload reads the head's index, never its newest record's payload.
        let head = Head {
            newest_payload: None,
            ..self.state.head.clone()
        };
        let attempt_horizon = self.attempt_horizon;
        let indexes = self.indexes.clone();
        async move {
            let head = &head;
            let started = std::time::Instant::now();
            // Encoding is CPU-bound: it runs on the rayon pool, and a panic in
            // it fails this upload rather than the process.
            let (send, receive) = tokio::sync::oneshot::channel();
            rayon::spawn(move || {
                let _ = send.send(std::panic::catch_unwind(std::panic::AssertUnwindSafe(
                    encode,
                )));
            });
            let Ok(Ok(pages)) = receive.await else {
                return invalid("checkpoint encoding panicked");
            };
            let mut upload = CheckpointUpload {
                encode_us: started.elapsed().as_micros(),
                ..CheckpointUpload::default()
            };
            let started = std::time::Instant::now();
            // The time is the store time of the batch that ends at `at`. That batch
            // was copied from a published head, so it was created after every commit
            // up to `at` was accepted, and its time bounds their acceptance from
            // above. It is created once and never rewritten, and nothing below
            // collects a batch above the floor, so every attempt at `at`, by any
            // writer that keeps the same packs, reads the same time and writes the
            // same bytes: a checkpoint that landed without being recorded is then
            // found equal, not refused.
            let start = head
                .batches
                .iter()
                .copied()
                .take_while(|end| *end < at)
                .last()
                .unwrap_or(head.floor)
                + 1;
            let now = u64::try_from(
                store
                    .head(&numbered(&prefix, BATCHES, start))
                    .await?
                    .last_modified
                    .timestamp_millis(),
            )
            .unwrap_or_default();
            let horizon = u64::try_from(attempt_horizon.as_millis()).unwrap_or(u64::MAX);
            let (mut attempts, mut seen_ms) = (Vec::new(), Vec::new());
            // The packs the floor's checkpoint lists, with their indexes and
            // the positions it uses, and the floor's own object.
            let mut floor_packs: Vec<(PackRef, Arc<pack::Parsed>, roaring::RoaringBitmap)> =
                Vec::new();
            let mut floor_object = Bytes::new();
            let index_reads = Arc::new(std::sync::atomic::AtomicUsize::new(0));
            if head.floor > 0 {
                let (previous, object) =
                    load_checkpoint_object(store.as_ref(), &prefix, head).await?;
                let parsed = indexes
                    .load(
                        store.as_ref(),
                        &prefix,
                        (head.floor, &object),
                        &previous.packs,
                        &index_reads,
                    )
                    .await?;
                for (pack, parsed) in previous.packs.into_iter().zip(parsed) {
                    let live = pack::live(&pack, parsed.count())?;
                    floor_packs.push((pack, parsed, live));
                }
                floor_object = object;
                // A checkpoint without times keeps all of its evidence, as if seen now.
                let times = previous
                    .seen_ms
                    .iter()
                    .copied()
                    .chain(std::iter::repeat(now));
                for (id, seen) in previous.attempts.into_iter().zip(times) {
                    if now.saturating_sub(seen) < horizon {
                        attempts.push(id);
                        seen_ms.push(seen);
                    }
                }
            }
            for entry in reader::records_since(
                store.as_ref(),
                &prefix,
                head,
                head.floor,
                reader::DEFAULT_READ_CONCURRENCY,
            )
            .await?
            .into_iter()
            .filter(|entry| entry.commit <= at)
            {
                attempts.push(entry.record.attempt_id);
                seen_ms.push(now);
            }
            upload.index_reads = index_reads.load(std::sync::atomic::Ordering::Relaxed);
            upload.floor_us = started.elapsed().as_micros();
            let started = std::time::Instant::now();
            let floor_view: Vec<pack::FloorPack<'_>> = floor_packs
                .iter()
                .map(|(pack, parsed, live)| pack::FloorPack {
                    pack,
                    parsed,
                    live: live.clone(),
                })
                .collect();
            let wanted: Vec<pack::Wanted<'_>> = pages
                .iter()
                .map(|page| pack::Wanted {
                    digest: &page.digest,
                    len: page.len,
                    has_bytes: page.bytes.is_some(),
                })
                .collect();
            let sources = pack::plan(&floor_view, &wanted)?;
            let reread = read_repacked(
                store.as_ref(),
                &prefix,
                (head.floor, &floor_object),
                &floor_view,
                &pages,
                &sources,
            )
            .await?;
            let mut own = Vec::new();
            let mut own_entries = Vec::new();
            for (page, source) in pages.iter().zip(&sources) {
                upload.pages += 1;
                upload.bytes += page.len;
                let bytes = match *source {
                    pack::Source::Keep { .. } => continue,
                    pack::Source::Fresh => page.bytes.clone(),
                    pack::Source::Repack {
                        slot,
                        position,
                        reason,
                    } => {
                        upload.repacked_pages += 1;
                        upload.repacked_bytes += page.len;
                        match reason {
                            pack::Repack::Sparse => upload.repacked_sparse += 1,
                            pack::Repack::BeyondMaxPacks => upload.repacked_beyond_max_packs += 1,
                            pack::Repack::OrderBreak => upload.repacked_order_break += 1,
                        }
                        // A page the root lists twice is read once.
                        page.bytes
                            .clone()
                            .or_else(|| reread.get(&(slot, position)).cloned())
                    }
                };
                let Some(bytes) = bytes else {
                    return invalid("a checkpoint page to write has no bytes");
                };
                if bytes.len() as u64 != page.len {
                    return invalid("a checkpoint page's bytes differ from its length");
                }
                upload.uploaded_pages += 1;
                upload.uploaded_bytes += page.len;
                // Each page's digest is its bytes': `PageOut::new` hashed
                // them, and a page read again was checked against it.
                own_entries.push((page.digest.clone(), page.len));
                own.push(bytes);
            }
            let own_index = pack::encode_index_of(own_entries.into_iter());
            let (packs, runs) = pack::reference(at, &floor_view, &sources, &own, &own_index)?;
            upload.packs = packs.len();
            upload.runs = runs.len();
            drop(floor_view);
            drop(floor_packs);
            // Only the pages kept from the floor's own object needed it.
            drop(floor_object);
            upload.pages_us = started.elapsed().as_micros();
            let started = std::time::Instant::now();
            let checkpoint = Checkpoint {
                attempts,
                incarnation: head.incarnation.clone(),
                commit: at,
                seen_ms,
                packs,
                runs,
            };
            let object = Bytes::from(pack::encode_object(&own_index, &own, &checkpoint));
            drop(own);
            upload.checkpoint_bytes = object.len() as u64 - upload.uploaded_bytes;
            let digest = blake3::hash(&object).as_bytes().to_vec();
            immutable(
                store.as_ref(),
                &numbered(&prefix, CHECKPOINTS, at),
                object.clone(),
            )
            .await?;
            upload.cached_index_pages = indexes.keep(&checkpoint.packs, at, &object)?;
            // `immutable` succeeds only when the object holds these bytes.
            let _ = landed.set(digest);
            upload.root_us = started.elapsed().as_micros();
            Ok(upload)
        }
    }

    /// Publish the floor of a checkpoint [`Self::stage_checkpoint`] uploaded
    /// with the next commit.
    /// # Errors
    /// Returns an error for a pending attempt, when `at` is no longer a
    /// published batch boundary above the floor, or when `at` is not the
    /// checkpoint this writer last staged on the current floor.
    pub fn record_checkpoint(&mut self, at: u64) -> Result<()> {
        if self.pending.is_some() {
            return invalid("cannot checkpoint with a pending attempt");
        }
        self.ensure_checkpoint_boundary(at)?;
        let Some(staged) = &self.staged else {
            return invalid("only a checkpoint this writer staged can be recorded");
        };
        if staged.at != at || staged.floor != self.state.head.floor {
            return invalid(
                "only the checkpoint this writer last staged, on the current floor, can be recorded",
            );
        }
        let Some(digest) = staged.landed.get() else {
            return invalid("a checkpoint can be recorded only once its upload has landed");
        };
        self.checkpoint_digest.clone_from(digest);
        self.checkpoint = Some(at);
        Ok(())
    }

    fn ensure_checkpoint_boundary(&self, at: u64) -> Result<()> {
        let head = &self.state.head;
        if at == 0
            || at <= head.floor
            || (at != head.window_start() - 1 && !head.batches.contains(&at))
        {
            return invalid("checkpoint must advance to a published batch boundary");
        }
        Ok(())
    }
}

/// An immutable upload's location and content digest.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ObjectRef {
    pub path: Path,
    pub digest: [u8; 32],
}

fn invalid<T>(reason: &str) -> Result<T> {
    Err(Error::Invalid {
        reason: reason.into(),
    })
}
/// `encoded_len` is the encoded length of a head without the payload of its
/// newest record ([`Head::newest_payload`]).
fn check_budget(encoded_len: usize, config: HeadLogConfig) -> Result<()> {
    if encoded_len > config.head_budget_bytes {
        return invalid("encoded head exceeds head_budget_bytes; checkpoint required");
    }
    Ok(())
}
/// Write the payload `head` holds for its newest record to that record's own
/// object, once the payload is shown to be the one the record refers to. The
/// object is created only if absent, and one already there must hold the same
/// bytes.
async fn store_newest_payload(store: &dyn ObjectStore, prefix: &Path, head: &Head) -> Result<()> {
    let Some(payload) = &head.newest_payload else {
        return Ok(());
    };
    let newest = head.window.last().ok_or_else(|| Error::Invalid {
        reason: "head holds a payload without a record".into(),
    })?;
    let newest = decode_record(&newest.encoded)?;
    let spilled = newest.spilled.as_ref().ok_or_else(|| Error::Invalid {
        reason: "head holds a payload its newest record does not refer to".into(),
    })?;
    let payload = verified_payload(spilled, payload.clone())?;
    immutable(
        store,
        &spilled_path(prefix, head.commit, &newest.attempt_id),
        payload,
    )
    .await
}
fn ensure_version(version: &UpdateVersion) -> Result<()> {
    if version.e_tag.is_none() {
        return invalid("head store must return an ETag for conditional polling and CAS");
    }
    Ok(())
}
/// A spilled payload is named by the commit its record proposes and the
/// attempt that proposed it, so every record has its own object and the
/// collector can tell from the name alone whether it is below a floor.
fn spilled_path(prefix: &Path, commit: u64, attempt_id: &[u8]) -> Path {
    let attempt =
        attempt_id
            .iter()
            .fold(String::with_capacity(2 * attempt_id.len()), |mut hex, b| {
                use std::fmt::Write;
                let _ = write!(hex, "{b:02x}");
                hex
            });
    prefix
        .clone()
        .join(SPILLED)
        .join(format!("{commit:020}-{attempt}"))
}
/// The directories of a log's immutable objects, below its head.
const BATCHES: &str = "wal";
const CHECKPOINTS: &str = "checkpoints";

/// The most packed objects a checkpoint lists pages in, its own included. A
/// reader reads each with one ranged request; to list no more, a checkpoint
/// writes the pages of the smallest again.
pub const MAX_PACKS: usize = 16;

/// The head feature of a log whose heads may hold the payload of their
/// newest record ([`Head::newest_payload`]).
pub const NEWEST_PAYLOAD: &str = "newest-payload";

/// Listed by the application above the log ([`Writer::set_feature`]) while the dataset keeps an
/// ingest write-ahead log that may hold acknowledged writes its committed state does not hold.
/// A build that does not know that log refuses the head, and so does not serve the dataset
/// without those writes.
pub const INGEST_LOG: &str = "ingest-log";

/// Every feature this version reads. A head that lists another is refused.
pub const KNOWN_FEATURES: &[&str] = &[NEWEST_PAYLOAD, INGEST_LOG];

/// What a checkpoint upload wrote, and how long each of its steps took.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct CheckpointUpload {
    /// Pages the root has, and their bytes.
    pub pages: usize,
    pub bytes: u64,
    /// Pages written into the checkpoint's object: those the floor's
    /// checkpoint does not use, and those it wrote again from an older one.
    pub uploaded_pages: usize,
    pub uploaded_bytes: u64,
    /// The rest of the checkpoint's object: its header, index, checkpoint
    /// and trailer.
    pub checkpoint_bytes: u64,
    /// Of the uploaded pages, those the floor's checkpoint uses, written
    /// again from an older object, and their bytes.
    pub repacked_pages: usize,
    pub repacked_bytes: u64,
    /// Of the repacked pages, those written again because their object would
    /// keep fewer than half its pages, because it is one of the smallest of
    /// more than [`MAX_PACKS`]` - 1` kept, or because the root takes them in
    /// another order than their object holds them.
    pub repacked_sparse: usize,
    pub repacked_beyond_max_packs: usize,
    pub repacked_order_break: usize,
    /// Checkpoint objects the checkpoint lists, its own included, and the
    /// runs that order its pages.
    pub packs: usize,
    pub runs: usize,
    /// Older objects' indexes read from the store, rather than the writer's
    /// cache, and the pages the cache indexes once the checkpoint lands.
    pub index_reads: usize,
    pub cached_index_pages: usize,
    /// Microseconds spent encoding the root, reading the floor's checkpoint
    /// and the records since it, writing pages, and writing the checkpoint.
    pub encode_us: u128,
    pub floor_us: u128,
    pub pages_us: u128,
    pub root_us: u128,
}

/// A page of a checkpoint's root: its BLAKE3 digest and length, and its bytes
/// unless the floor's checkpoint lists it.
#[derive(Clone, Debug)]
pub struct PageOut {
    digest: Vec<u8>,
    len: u64,
    bytes: Option<Bytes>,
}

impl PageOut {
    /// A page with its bytes, named by their digest.
    #[must_use]
    pub fn new(bytes: Bytes) -> Self {
        Self {
            digest: blake3::hash(&bytes).as_bytes().to_vec(),
            len: bytes.len() as u64,
            bytes: Some(bytes),
        }
    }

    /// A page the floor's checkpoint lists, by its digest and length, without
    /// its bytes: staging fails if the floor does not list it.
    #[must_use]
    pub fn listed(digest: Vec<u8>, len: u64) -> Self {
        Self {
            digest,
            len,
            bytes: None,
        }
    }
}

/// A checkpoint a writer staged: its commit, the floor it was staged on,
/// and, once its upload lands, its object's digest.
struct Staged {
    at: u64,
    floor: u64,
    landed: Arc<OnceLock<Vec<u8>>>,
}
const SPILLED: &str = "records";
fn numbered(prefix: &Path, directory: &str, number: u64) -> Path {
    prefix.clone().join(directory).join(format!("{number:020}"))
}
/// The generation of the writer that last took the log at `prefix` over, or
/// `None` when it has no head yet. A writer lease grants each takeover a
/// generation above this one.
/// # Errors
/// Returns an error when the head cannot be read or decoded.
pub async fn head_generation(store: &dyn ObjectStore, prefix: &Path) -> Result<Option<u64>> {
    match read_head(store, prefix).await {
        Ok(state) => Ok(Some(state.head.lease)),
        Err(Error::Storage {
            source: object_store::Error::NotFound { .. },
        }) => Ok(None),
        Err(error) => Err(error),
    }
}
async fn read_head(store: &dyn ObjectStore, prefix: &Path) -> Result<HeadState> {
    let result = crate::immutable::get_durable(store, &prefix.clone().join("head")).await?;
    decode_head(result).await
}
/// The head and its store time (`LastModified`, Unix milliseconds).
async fn read_head_at(store: &dyn ObjectStore, prefix: &Path) -> Result<(HeadState, u64)> {
    let result = crate::immutable::get_durable(store, &prefix.clone().join("head")).await?;
    let modified = u64::try_from(result.meta.last_modified.timestamp_millis()).unwrap_or_default();
    Ok((decode_head(result).await?, modified))
}
async fn decode_head(result: object_store::GetResult) -> Result<HeadState> {
    let version = UpdateVersion {
        e_tag: result.meta.e_tag.clone(),
        version: result.meta.version.clone(),
    };
    ensure_version(&version)?;
    let head = Head::decode(result.bytes().await?)?;
    head.validate()?;
    Ok(HeadState { head, version })
}
async fn immutable(store: &dyn ObjectStore, path: &Path, bytes: Bytes) -> Result<()> {
    match crate::put_immutable(store, path, bytes).await {
        Ok(()) => Ok(()),
        Err(object_store::Error::AlreadyExists { .. }) => Err(Error::DifferentBytes),
        Err(error) => Err(error.into()),
    }
}
async fn load_checkpoint(
    store: &dyn ObjectStore,
    prefix: &Path,
    head: &Head,
) -> Result<Checkpoint> {
    Ok(load_checkpoint_object(store, prefix, head).await?.0)
}

/// The checkpoint the head names, and the object that holds it.
async fn load_checkpoint_object(
    store: &dyn ObjectStore,
    prefix: &Path,
    head: &Head,
) -> Result<(Checkpoint, Bytes)> {
    let bytes = store
        .get(&numbered(prefix, CHECKPOINTS, head.floor))
        .await?
        .bytes()
        .await?;
    // A head that names the floor's checkpoint by digest is trusted only
    // with that object: a fenced writer may have created it again.
    if !head.floor_checkpoint.is_empty()
        && blake3::hash(&bytes).as_bytes()[..] != head.floor_checkpoint[..]
    {
        return invalid("checkpoint does not match head");
    }
    let checkpoint = pack::decode_checkpoint(&bytes)?;
    if checkpoint.incarnation != head.incarnation || checkpoint.commit != head.floor {
        return invalid("checkpoint does not match head");
    }
    Ok((checkpoint, bytes))
}

/// The checkpoint the head names, and its root: the pages its runs take from
/// the packs it lists, each pack read with one request (the floor's own from
/// its object), each page checked against the length and digest its pack's
/// index lists. At most `concurrency` requests run at once (at least one).
async fn load_checkpoint_root(
    store: &dyn ObjectStore,
    prefix: &Path,
    head: &Head,
    concurrency: usize,
) -> Result<(Checkpoint, Bytes)> {
    let (checkpoint, object) = load_checkpoint_object(store, prefix, head).await?;
    let mut reads = Vec::with_capacity(checkpoint.packs.len());
    for pack in &checkpoint.packs {
        reads.push(read_pack(store, prefix, (head.floor, &object), pack));
    }
    let objects: Vec<Bytes> = futures::stream::iter(reads)
        .buffered(concurrency.max(1))
        .try_collect()
        .await?;
    let mut parsed = Vec::with_capacity(objects.len());
    let mut live = Vec::with_capacity(objects.len());
    for (pack, object) in checkpoint.packs.iter().zip(&objects) {
        let index = pack::parse_index(object, pack)?;
        if (object.len() as u64) < index.end() {
            return invalid("checkpoint pack is shorter than its checkpoint lists");
        }
        live.push(pack::live(pack, index.count())?);
        parsed.push(index);
    }
    let order = pack::order(&live, &checkpoint.runs)?;
    let mut root = Vec::with_capacity(
        order
            .iter()
            .map(|&(slot, position)| page_len(&parsed[slot], position))
            .sum(),
    );
    for (slot, position) in order {
        root.extend_from_slice(&page_bytes(&objects[slot], &parsed[slot], position)?);
    }
    Ok((checkpoint, root.into()))
}

/// The pack `pack` names, from its object's start: the floor's from `object`,
/// any other with one ranged read.
async fn read_pack(
    store: &dyn ObjectStore,
    prefix: &Path,
    (floor, object): (u64, &Bytes),
    pack: &PackRef,
) -> Result<Bytes> {
    if pack.at == floor {
        return Ok(object.clone());
    }
    let end = pack::pack_end(pack)?;
    let bytes = store
        .get_range(&numbered(prefix, CHECKPOINTS, pack.at), 0..end)
        .await?;
    if bytes.len() as u64 != end {
        return invalid("checkpoint pack is shorter than its checkpoint lists");
    }
    Ok(bytes)
}

fn page_len(parsed: &pack::Parsed, position: u32) -> usize {
    parsed
        .page(position)
        .and_then(|(_, range)| usize::try_from(range.end - range.start).ok())
        .unwrap_or_default()
}

/// The page at `position` of the pack `parsed` indexes, from `object`, which
/// holds the pack from its start, checked against its length and digest.
fn page_bytes(object: &Bytes, parsed: &pack::Parsed, position: u32) -> Result<Bytes> {
    let Some((digest, range)) = parsed.page(position) else {
        return invalid("checkpoint page lies outside its pack");
    };
    let (Ok(start), Ok(end)) = (usize::try_from(range.start), usize::try_from(range.end)) else {
        return invalid("checkpoint page lies outside its pack");
    };
    if end > object.len() {
        return invalid("checkpoint page lies outside its pack");
    }
    let bytes = object.slice(start..end);
    if blake3::hash(&bytes).as_bytes() != digest {
        return invalid("checkpoint page does not match its digest");
    }
    Ok(bytes)
}

/// The pages `plan` repacks that the caller gave no bytes for, by slot and
/// position in the floor's packs: from the floor's own object, `object`, or
/// with ranged reads of the others, each checked against its index.
///
/// Each read is one run of adjacent wanted pages, so no byte between them is
/// read, and at most `MAX_PACKS` reads run at once across all packs: on a
/// local directory that is at most as many blocking tasks, and reads need no
/// flush, so they never queue behind a commit's writes.
async fn read_repacked(
    store: &dyn ObjectStore,
    prefix: &Path,
    (floor, object): (u64, &Bytes),
    packs: &[pack::FloorPack<'_>],
    pages: &[PageOut],
    sources: &[pack::Source],
) -> Result<HashMap<(usize, u32), Bytes>> {
    let mut wanted: std::collections::BTreeMap<usize, std::collections::BTreeSet<u32>> =
        std::collections::BTreeMap::new();
    for (page, source) in pages.iter().zip(sources) {
        if let pack::Source::Repack { slot, position, .. } = *source
            && page.bytes.is_none()
        {
            wanted.entry(slot).or_default().insert(position);
        }
    }
    let mut read = HashMap::new();
    // (slot, the run's first position, how many pages, its byte range)
    let mut requests: Vec<(usize, u32, u32, std::ops::Range<u64>)> = Vec::new();
    for (slot, positions) in wanted {
        let parsed = packs[slot].parsed;
        if packs[slot].pack.at == floor {
            for position in positions {
                read.insert((slot, position), page_bytes(object, parsed, position)?);
            }
            continue;
        }
        for position in positions {
            let Some((digest, range)) = parsed.page(position) else {
                return invalid("checkpoint page lies outside its pack");
            };
            // A page of no bytes needs no read, and a store refuses an
            // empty range.
            if range.is_empty() {
                if blake3::hash(b"").as_bytes() != digest {
                    return invalid("checkpoint page does not match its digest");
                }
                read.insert((slot, position), Bytes::new());
                continue;
            }
            match requests.last_mut() {
                Some((last_slot, first, count, bytes))
                    if *last_slot == slot
                        && u64::from(*first) + u64::from(*count) == u64::from(position)
                        && bytes.end == range.start =>
                {
                    *count += 1;
                    bytes.end = range.end;
                }
                _ => requests.push((slot, position, 1, range.clone())),
            }
        }
    }
    let fetched: Vec<_> = futures::stream::iter(requests)
        .map(|(slot, first, count, range)| async move {
            let path = numbered(prefix, CHECKPOINTS, packs[slot].pack.at);
            let bytes = store.get_range(&path, range).await?;
            Ok::<_, Error>((slot, first, count, bytes))
        })
        .buffer_unordered(MAX_PACKS)
        .try_collect()
        .await?;
    for (slot, first, count, bytes) in fetched {
        let parsed = packs[slot].parsed;
        let mut offset = 0_usize;
        for position in first..first + count {
            let Some((digest, range)) = parsed.page(position) else {
                return invalid("checkpoint page lies outside its pack");
            };
            let Ok(len) = usize::try_from(range.end - range.start) else {
                return invalid("checkpoint page lies outside its pack");
            };
            let Some(end) = offset.checked_add(len).filter(|end| *end <= bytes.len()) else {
                return invalid("checkpoint page read returned too few bytes");
            };
            let page = bytes.slice(offset..end);
            if blake3::hash(&page).as_bytes() != digest {
                return invalid("checkpoint page does not match its digest");
            }
            read.insert((slot, position), page);
            offset = end;
        }
        if offset != bytes.len() {
            return invalid("checkpoint page read returned too many bytes");
        }
    }
    Ok(read)
}

/// The indexes of packs a writer's checkpoints list, by commit and index
/// digest. Each was checked against its digest when read, so a hit is the
/// index the next checkpoint would read.
#[derive(Clone, Default)]
struct PackIndexes(Arc<parking_lot::Mutex<HashMap<PackKey, Arc<pack::Parsed>>>>);

/// A pack by the commit of its object and the digest of its index.
type PackKey = (u64, Vec<u8>);

impl PackIndexes {
    /// The index of each of `packs`, which the checkpoint in the object
    /// `object` at `floor` lists: the floor's own from `object`, the others
    /// from this cache or, on a miss, one ranged read each.
    async fn load(
        &self,
        store: &dyn ObjectStore,
        prefix: &Path,
        (floor, object): (u64, &Bytes),
        packs: &[PackRef],
        reads: &std::sync::atomic::AtomicUsize,
    ) -> Result<Vec<Arc<pack::Parsed>>> {
        // Built in a loop: a closure over borrowed packs makes the staging
        // future's `Send` bound fail to resolve.
        let mut loads = Vec::with_capacity(packs.len());
        for pack in packs {
            loads.push(self.load_one(store, prefix, (floor, object), pack, reads));
        }
        futures::stream::iter(loads)
            .buffered(MAX_PACKS)
            .try_collect()
            .await
    }

    async fn load_one(
        &self,
        store: &dyn ObjectStore,
        prefix: &Path,
        (floor, object): (u64, &Bytes),
        pack: &PackRef,
        reads: &std::sync::atomic::AtomicUsize,
    ) -> Result<Arc<pack::Parsed>> {
        if pack.at == floor {
            return pack::parse_index(object, pack).map(Arc::new);
        }
        let key = (pack.at, pack.index_digest.clone());
        let cached = self.0.lock().get(&key).cloned();
        if let Some(parsed) = cached {
            return Ok(parsed);
        }
        let end = pack::index_end(pack)?;
        reads.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let bytes = store
            .get_range(&numbered(prefix, CHECKPOINTS, pack.at), 0..end)
            .await?;
        let parsed = Arc::new(pack::parse_index(&bytes, pack)?);
        self.0.lock().insert(key, Arc::clone(&parsed));
        Ok(parsed)
    }

    /// Keep the indexes of `packs`, which the checkpoint at `at` in `object`
    /// lists, and drop the rest. So the cache holds at most [`MAX_PACKS`]
    /// indexes, of at most twice the root's pages (each older object kept
    /// has at least half its pages used), at 48 bytes a page. Returns the
    /// pages it indexes.
    fn keep(&self, packs: &[PackRef], at: u64, object: &Bytes) -> Result<usize> {
        let own = match packs.last() {
            Some(pack) if pack.at == at => Some((
                (pack.at, pack.index_digest.clone()),
                Arc::new(pack::parse_index(object, pack)?),
            )),
            _ => None,
        };
        let mut cache = self.0.lock();
        cache.retain(|(at, digest), _| {
            packs
                .iter()
                .any(|pack| pack.at == *at && pack.index_digest == *digest)
        });
        if let Some((key, parsed)) = own {
            cache.insert(key, parsed);
        }
        Ok(cache.values().map(|parsed| parsed.count()).sum())
    }
}

async fn ensure_store(store: &dyn ObjectStore, prefix: &Path) -> Result<()> {
    let (support, error) = probe_conditional_writes_with_error(store, prefix).await;
    if support.is_enforced() {
        return Ok(());
    }
    let reason = unsuitable_store_reason(&support);
    Err(match error {
        Some(source) if support.refusal_reason().is_none() => {
            Error::UnconfirmedStore { reason, source }
        }
        _ => Error::UnsuitableStore { reason },
    })
}

/// Why a store whose probe found `support` keeps no log, worded as a cause clause.
fn unsuitable_store_reason(support: &crate::ConditionalWriteSupport) -> String {
    if let Some(refusal) = support.refusal_reason() {
        format!("the store {refusal}, and shared state needs conditional writes it enforces")
    } else if let Some(reason) = support.inconclusive_reason() {
        format!("could not confirm that the store enforces conditional writes: {reason}")
    } else {
        "the store does not enforce conditional writes".to_string()
    }
}

#[cfg(test)]
mod tests {
    use super::unsuitable_store_reason;
    use crate::{ConditionalWriteSupport, Enforcement};

    /// The refusal of a store says what the probe found, without the probe's debug value.
    #[test]
    fn unsuitable_store_reason_is_a_cause_clause() {
        let unknown = |reason: &str| Enforcement::Unknown(reason.to_string());
        for (support, expected) in [
            (
                ConditionalWriteSupport {
                    create: unknown("could not write a probe object: bucket missing"),
                    update: unknown("could not write a probe object: bucket missing"),
                },
                "could not confirm that the store enforces conditional writes: could not write a probe object: bucket missing",
            ),
            (
                ConditionalWriteSupport {
                    create: Enforcement::Enforced,
                    update: Enforcement::Ignored,
                },
                "the store accepted a write whose If-None-Match or If-Match condition did not hold, and shared state needs conditional writes it enforces",
            ),
            (
                ConditionalWriteSupport {
                    create: Enforcement::Unsupported,
                    update: Enforcement::Enforced,
                },
                "the store does not support conditional writes, and shared state needs conditional writes it enforces",
            ),
        ] {
            assert_eq!(unsuitable_store_reason(&support), expected);
        }
    }
}
