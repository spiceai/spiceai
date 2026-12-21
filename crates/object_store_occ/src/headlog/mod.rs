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
mod reader;

use std::collections::HashSet;
use std::sync::{Arc, OnceLock};

use bytes::Bytes;
use object_store::{ObjectStore, ObjectStoreExt, UpdateVersion, path::Path};
use prost::Message;
use serde::{Deserialize, Serialize};
use snafu::Snafu;

use crate::{Expected, conditional_put, probe_conditional_writes};
pub use collect::{Collected, Collector, DEFAULT_RETENTION};
use format::{Batch, Checkpoint, decode_checkpoint, decode_record, encode_packed};
pub use format::{Group, Head, HeadLogConfig, Pack, Page, Record, Spilled, WindowRecord};
use futures::{StreamExt, TryStreamExt};
pub use reader::{DEFAULT_READ_CONCURRENCY, Opened, Poll, Reader, RecordWithCommit};

/// A protocol, transport, or encoding error. An error never implies rejection.
#[derive(Debug, Snafu)]
pub enum Error {
    #[snafu(display("Invalid head log: {reason}"))]
    Invalid { reason: String },
    /// The store was not shown to enforce conditional writes, so no log is kept in it.
    /// `reason` says what the probe found, or why it could not tell.
    #[snafu(display("{reason}"))]
    UnsuitableStore { reason: String },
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
        check_budget(&bytes, config)?;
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
    /// The form of the recorded checkpoint: a paged floor publishes with
    /// [`PAGED_CHECKPOINTS`] in the head's features, and a packed one with
    /// [`PACKED_CHECKPOINTS`] too.
    checkpoint_form: Form,
    /// The digest of the recorded checkpoint's object, which its floor
    /// publishes with.
    checkpoint_digest: Vec<u8>,
    /// The last checkpoint this writer staged. Only it may be recorded, only
    /// while the floor it was staged on is still the head's (a paged checkpoint
    /// reuses the floor's pages, and the collector keeps only what the floor
    /// lists), and only once its upload has landed.
    staged: Option<Staged>,
    sealing_error: Option<Error>,
    /// The newest batch this writer has created or confirmed, as its first
    /// commit number. Its records can be dropped without another request.
    sealed: Option<u64>,
    /// At most one batch copy runs beside the writer, off the acknowledgement.
    sealing: Option<(u64, tokio::task::JoinHandle<Result<()>>)>,
    /// How long checkpoints keep an accepted attempt id, on the store time of
    /// the batch each checkpoint ends at.
    attempt_horizon: std::time::Duration,
}

/// The attempt-evidence horizon a writer starts with. It must outlast every
/// writer's resolution window; any value is safe, since evidence past it
/// resolves as `Unresolved`.
pub const DEFAULT_ATTEMPT_HORIZON: std::time::Duration = std::time::Duration::from_secs(3600);

/// How many pages of a paged checkpoint upload at once on a store that takes
/// writes in parallel, as an object store does.
pub const DEFAULT_PAGE_UPLOADS: usize = 32;

impl Writer {
    /// Acquire the head with a strictly larger generation.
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
        state.head.lease = new_generation;
        let bytes = state.head.encode_to_vec();
        check_budget(&bytes, config)?;
        let result = conditional_put(
            store.as_ref(),
            &prefix.clone().join("head"),
            bytes.into(),
            &Expected::Version(state.version),
        )
        .await;
        // A lost takeover response is not guessed from the generation: another
        // candidate might have used it. The caller must arbitrate and resume.
        let version = UpdateVersion::from(result?);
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
            checkpoint_form: Form::Whole,
            checkpoint_digest: Vec::new(),
            staged: None,
            sealing_error: None,
            sealed: None,
            sealing: None,
            attempt_horizon: DEFAULT_ATTEMPT_HORIZON,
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
            checkpoint_form: Form::Whole,
            checkpoint_digest: Vec::new(),
            staged: None,
            sealing_error: None,
            sealed: None,
            sealing: None,
            attempt_horizon: DEFAULT_ATTEMPT_HORIZON,
        })
    }

    /// Keep accepted attempt ids in checkpoints for `horizon` of store time
    /// after the first checkpoint that lists them, measured on the batch each
    /// checkpoint ends at.
    pub fn set_attempt_horizon(&mut self, horizon: std::time::Duration) {
        self.attempt_horizon = horizon;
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
        let attempt_id = uuid::Uuid::new_v4().as_bytes().to_vec();
        let mut record = Record {
            attempt_id: attempt_id.clone(),
            generation: self.generation,
            payload,
            spilled: None,
        };
        let mut encoded = record.encode_to_vec();
        // A large record would let a few records fill a batch; its payload
        // goes to an immutable object before the CAS, and the window keeps
        // only the reference.
        if encoded.len() > self.config.spill_above_bytes
            && self.config.spill_above_bytes < self.config.max_record_bytes
        {
            let digest = blake3::hash(&record.payload);
            let spilled = Spilled {
                digest: digest.as_bytes().to_vec(),
                len: record.payload.len() as u64,
            };
            let commit = self.state.head.commit + 1;
            immutable(
                self.store.as_ref(),
                &spilled_path(&self.prefix, commit, &attempt_id),
                std::mem::take(&mut record.payload),
            )
            .await?;
            record.spilled = Some(spilled);
            encoded = record.encode_to_vec();
        }
        if encoded.len() > self.config.max_record_bytes {
            return invalid("encoded record exceeds max_record_bytes");
        }
        let observed_start = self.state.head.window_start();
        let mut head = self.state.head.clone();
        if let Some(floor) = self.checkpoint {
            head.floor = floor;
            head.batches.retain(|end| *end > floor);
            head.floor_checkpoint.clone_from(&self.checkpoint_digest);
            let features: &[&str] = match self.checkpoint_form {
                Form::Whole => &[],
                Form::Paged => &[PAGED_CHECKPOINTS],
                Form::Packed => &[PAGED_CHECKPOINTS, PACKED_CHECKPOINTS],
            };
            for feature in features {
                if !head.features.iter().any(|f| f == feature) {
                    head.features.push((*feature).into());
                }
            }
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
        head.validate()?;
        let head_bytes = Bytes::from(head.encode_to_vec());
        check_budget(&head_bytes, self.config)?;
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
    /// # Errors
    /// On error retain the receipt: acceptance may be unknown.
    pub async fn commit(&mut self, attempt: &PreparedAttempt) -> Result<Outcome> {
        self.validate_attempt(attempt)?;
        // Recovered receipts are pending before any I/O, including a head read
        // that may fail. An undecided logical write cannot be replaced.
        self.pending = Some(attempt.attempt_id.clone());
        for _ in 0..3 {
            if let Ok(result) = conditional_put(
                self.store.as_ref(),
                &self.prefix.clone().join("head"),
                attempt.head_bytes.clone().into(),
                &attempt.expected(),
            )
            .await
            {
                let head = Head::decode(attempt.head_bytes.clone())?;
                let version = UpdateVersion::from(result);
                ensure_version(&version)?;
                self.state = HeadState { head, version };
                self.pending = None;
                self.checkpoint = None;
                // Acceptance cannot be undone by a maintenance failure. The
                // copy runs beside the writer; the head drops records only
                // after their batch exists.
                self.start_sealing();
                return Ok(Outcome::Accepted {
                    commit: attempt.base_commit + 1,
                });
            }
            let state = read_head(self.store.as_ref(), &self.prefix).await?;
            if let Some(outcome) = self.classify(attempt, state).await? {
                return Ok(outcome);
            }
        }
        Err(Error::RetryExhausted)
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
        let state = read_head(self.store.as_ref(), &self.prefix).await?;
        self.classify(attempt, state).await
    }

    /// Resolve from retained history; if the base version still exists, retry
    /// ONLY the saved bytes with the saved condition.
    /// # Errors
    /// An unreadable head or missing referenced object returns an error; no CAS is sent.
    pub async fn resolve(&mut self, attempt: &PreparedAttempt) -> Result<Outcome> {
        self.validate_attempt(attempt)?;
        // Recovered receipts are pending before any I/O, including a head read
        // that may fail. An undecided logical write cannot be replaced.
        self.pending = Some(attempt.attempt_id.clone());
        let state = read_head(self.store.as_ref(), &self.prefix).await?;
        match self.classify(attempt, state).await? {
            Some(outcome) => Ok(outcome),
            None => self.commit(attempt).await,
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
    /// `at`. The checkpoint's bytes depend only on the log up to `at` and
    /// `root`, so staging it again, by this writer or a later one, after one
    /// that landed without being recorded, finds the same object.
    /// # Errors
    /// Returns an error for a non-boundary commit, a pending attempt, or storage failure.
    pub async fn publish_checkpoint(&mut self, at: u64, root: Bytes) -> Result<()> {
        self.stage_checkpoint(at, root)?.await?;
        self.record_checkpoint(at)
    }

    /// The upload of the checkpoint at `at` with `root`, which needs nothing
    /// from this writer once made, so it can run beside later commits. Its bytes
    /// depend only on the log up to `at` and `root`, so it may land after other
    /// commits, or after this writer stops. [`Self::record_checkpoint`] then
    /// publishes its floor with the next commit. On a packed log (see
    /// [`Self::stage_packed_checkpoint`]) the checkpoint is staged packed.
    /// # Errors
    /// Returns an error for a non-boundary commit or a pending attempt.
    pub fn stage_checkpoint(
        &mut self,
        at: u64,
        root: Bytes,
    ) -> Result<impl std::future::Future<Output = Result<()>> + Send + 'static> {
        let (form, landed) = self.note_staged(at, Form::Whole)?;
        // A whole root has no pages to upload.
        let staged =
            self.stage_checkpoint_body(at, form, landed, DEFAULT_PAGE_UPLOADS, move || {
                CheckpointBody::Root(root)
            });
        Ok(async move { staged.await.map(|_| ()) })
    }

    /// [`Self::stage_checkpoint`] with the root as the pages `encode` returns,
    /// encoded on the rayon pool inside the upload so a large state's
    /// encoding never holds up the commits beside it. The root is the pages'
    /// concatenation. A page the floor's checkpoint lists is listed again by
    /// reference; any other is written to `pages/<at>-<blake3 hex>`, so no
    /// checkpoint relies on an object it did not write or find listed by the
    /// floor: an object merely found present may be one a [`Collector`] is
    /// deleting. A page without bytes must be listed by the floor, or the
    /// upload fails. The floor publishes with [`PAGED_CHECKPOINTS`] in the
    /// head's features, so a reader that cannot assemble pages refuses the log
    /// rather than read an empty root. Unlike a whole root, its bytes depend on
    /// the floor it was staged on: staging it again on another floor, after an
    /// attempt that landed, fails the upload rather than accept the object the
    /// store holds, whose pages that floor may not list and a collector may
    /// delete.
    ///
    /// At most `page_uploads` pages upload at once (at least one). The upload
    /// runs beside the commits on the same store, so on a store that takes its
    /// durable writes one at a time, many at once form a queue the next commit's
    /// own writes wait behind.
    ///
    /// On a packed log (see [`Self::stage_packed_checkpoint`]) the checkpoint
    /// is staged packed instead: its new pages go into its own object, and
    /// `page_uploads` bounds the pages read again.
    /// # Errors
    /// Returns an error for a non-boundary commit or a pending attempt.
    pub fn stage_paged_checkpoint(
        &mut self,
        at: u64,
        page_uploads: usize,
        encode: impl FnOnce() -> Vec<PageOut> + Send + 'static,
    ) -> Result<impl std::future::Future<Output = Result<CheckpointUpload>> + Send + 'static> {
        let (form, landed) = self.note_staged(at, Form::Paged)?;
        Ok(
            self.stage_checkpoint_body(at, form, landed, page_uploads, move || {
                CheckpointBody::Pages(encode())
            }),
        )
    }

    /// [`Self::stage_paged_checkpoint`] with the pages this checkpoint writes
    /// packed into its own object, `checkpoints/<at>`, before the checkpoint
    /// itself, rather than one object each: one upload, whatever the number of
    /// pages. A later checkpoint lists a page by the object it is in and its
    /// offset there, and a reader fetches the pages of one object with ranged
    /// reads. A collector keeps every checkpoint object below the floor that
    /// the floor's checkpoint lists a page in. A page the floor lists from an
    /// object most of whose pages no longer count, or from beyond the last
    /// [`MAX_PACKS`] objects, or from its own `pages/` object, is read and
    /// written again, so an object's pages are not kept for the sake of a
    /// few. The floor publishes with [`PACKED_CHECKPOINTS`] in the head's
    /// features; once it has, every checkpoint of the log is packed.
    ///
    /// `page_uploads` bounds the pages read at once to write again (at least
    /// one).
    /// # Errors
    /// Returns an error for a non-boundary commit or a pending attempt.
    pub fn stage_packed_checkpoint(
        &mut self,
        at: u64,
        page_uploads: usize,
        encode: impl FnOnce() -> Vec<PageOut> + Send + 'static,
    ) -> Result<impl std::future::Future<Output = Result<CheckpointUpload>> + Send + 'static> {
        let (form, landed) = self.note_staged(at, Form::Packed)?;
        Ok(
            self.stage_checkpoint_body(at, form, landed, page_uploads, move || {
                CheckpointBody::Pages(encode())
            }),
        )
    }

    /// Check that a checkpoint at `at` may be staged now, and remember it as
    /// the one [`Self::record_checkpoint`] may record. Returns where its upload
    /// leaves the digest of the object that landed.
    fn note_staged(&mut self, at: u64, form: Form) -> Result<(Form, Arc<OnceLock<Vec<u8>>>)> {
        if self.pending.is_some() {
            return invalid("cannot checkpoint with a pending attempt");
        }
        self.ensure_checkpoint_boundary(at)?;
        // A head that lists packed checkpoints reads its floor's object as
        // packed, so once it does every checkpoint is.
        let form = if self.packed() { Form::Packed } else { form };
        // Restaging a commit in the other form would record its floor with the
        // wrong feature for the checkpoint the store may already hold.
        if matches!(&self.staged, Some(staged) if staged.at == at && staged.form != form) {
            return invalid("a checkpoint at this commit is already staged in the other form");
        }
        let landed = Arc::new(OnceLock::new());
        self.staged = Some(Staged {
            at,
            floor: self.state.head.floor,
            form,
            landed: Arc::clone(&landed),
        });
        Ok((form, landed))
    }

    /// Whether the log's checkpoints are packed: the head lists
    /// [`PACKED_CHECKPOINTS`], or the next commit publishes a packed floor.
    fn packed(&self) -> bool {
        is_packed(&self.state.head)
            || (self.checkpoint.is_some() && self.checkpoint_form == Form::Packed)
    }

    fn stage_checkpoint_body(
        &self,
        at: u64,
        form: Form,
        landed: Arc<OnceLock<Vec<u8>>>,
        page_uploads: usize,
        encode: impl FnOnce() -> CheckpointBody + Send + 'static,
    ) -> impl std::future::Future<Output = Result<CheckpointUpload>> + Send + 'static {
        let store = Arc::clone(&self.store);
        let prefix = self.prefix.clone();
        let head = self.state.head.clone();
        let attempt_horizon = self.attempt_horizon;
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
            let Ok(Ok(body)) = receive.await else {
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
            // writer, reads the same time and writes the same bytes: a checkpoint
            // that landed without being recorded is then found equal, not refused.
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
            // Each page the floor's checkpoint lists, by digest, and the
            // length of each packed object it lists pages in.
            let mut listed: std::collections::HashMap<Vec<u8>, Page> =
                std::collections::HashMap::new();
            let mut packs: std::collections::HashMap<u64, u64> = std::collections::HashMap::new();
            let mut floor_object = Bytes::new();
            if head.floor > 0 {
                let (previous, object) =
                    load_checkpoint_object(store.as_ref(), &prefix, head).await?;
                floor_object = object;
                packs.extend(previous.packs.iter().map(|pack| (pack.at, pack.body_len)));
                listed.extend(
                    previous
                        .pages
                        .iter()
                        .map(|page| (page.digest.clone(), page.clone())),
                );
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
            upload.floor_us = started.elapsed().as_micros();
            let started = std::time::Instant::now();
            let (root, pages, packed) = match (body, form) {
                (CheckpointBody::Root(root), Form::Packed) => {
                    (root, Vec::new(), Some((Vec::new(), Vec::new())))
                }
                (CheckpointBody::Root(root), _) => (root, Vec::new(), None),
                (CheckpointBody::Pages(pages), Form::Packed) => {
                    let (refs, body, packs) = pack_pages(
                        store.as_ref(),
                        &prefix,
                        at,
                        &listed,
                        &packs,
                        (head.floor, &floor_object),
                        pages,
                        page_uploads,
                        &mut upload,
                    )
                    .await?;
                    (Bytes::new(), refs, Some((body, packs)))
                }
                (CheckpointBody::Pages(pages), _) => {
                    let mut refs = Vec::with_capacity(pages.len());
                    let mut fresh: Vec<(Vec<u8>, Bytes)> = Vec::new();
                    let mut written_fresh: HashSet<Vec<u8>> = HashSet::new();
                    for page in pages {
                        upload.pages += 1;
                        upload.bytes += page.len;
                        let written = match (listed.get(&page.digest), page.bytes) {
                            (Some(listed), _)
                                if listed.len == page.len && listed.offset.is_none() =>
                            {
                                listed.at
                            }
                            (_, Some(bytes)) => {
                                if written_fresh.insert(page.digest.clone()) {
                                    fresh.push((page.digest.clone(), bytes));
                                }
                                at
                            }
                            (_, None) => {
                                return invalid(
                                    "a checkpoint page without bytes is not listed by the floor",
                                );
                            }
                        };
                        refs.push(Page {
                            digest: page.digest,
                            len: page.len,
                            at: written,
                            offset: None,
                        });
                    }
                    upload.uploaded_pages = fresh.len();
                    upload.uploaded_bytes = fresh.iter().map(|(_, p)| p.len() as u64).sum();
                    futures::stream::iter(fresh.into_iter().map(|(digest, page)| {
                        let store = Arc::clone(&store);
                        let path = page_path(&prefix, at, &digest);
                        async move { immutable(store.as_ref(), &path, page).await }
                    }))
                    .buffer_unordered(page_uploads.max(1))
                    .try_collect::<Vec<()>>()
                    .await?;
                    (Bytes::new(), refs, None)
                }
            };
            // Only the pages kept from the floor's own object needed it.
            drop(floor_object);
            upload.pages_us = started.elapsed().as_micros();
            let started = std::time::Instant::now();
            let (body, packs) = packed.unwrap_or_default();
            let body_len = body.len() as u64;
            let checkpoint = Checkpoint {
                root,
                attempts,
                incarnation: head.incarnation.clone(),
                commit: at,
                seen_ms,
                pages,
                packs,
            };
            let encoded = if form == Form::Packed {
                encode_packed(body, &checkpoint)
            } else {
                checkpoint.encode_to_vec()
            };
            upload.checkpoint_bytes = encoded.len() as u64 - body_len;
            let digest = blake3::hash(&encoded).as_bytes().to_vec();
            immutable(
                store.as_ref(),
                &numbered(&prefix, CHECKPOINTS, at),
                encoded.into(),
            )
            .await?;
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
        self.checkpoint_form = staged.form;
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
fn check_budget(bytes: &[u8], config: HeadLogConfig) -> Result<()> {
    if bytes.len() > config.head_budget_bytes {
        return invalid("encoded head exceeds head_budget_bytes; checkpoint required");
    }
    Ok(())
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
const PAGES: &str = "pages";

/// The head feature of a log whose floor checkpoint may list its root as
/// pages rather than carry it.
pub const PAGED_CHECKPOINTS: &str = "paged-checkpoints";

/// The head feature of a log whose floor checkpoint is a packed object: the
/// pages it writes, then the checkpoint ([`format::encode_packed`]). Its pages
/// may be in older checkpoint objects, at offsets it lists.
pub const PACKED_CHECKPOINTS: &str = "packed-checkpoints";

/// The most packed objects a packed checkpoint lists pages in, its own
/// included. A reader reads each with its own ranged request; pages beyond
/// the newest are written again.
pub const MAX_PACKS: usize = 16;

/// Whether `head` names its floor's checkpoint as a packed object.
fn is_packed(head: &Head) -> bool {
    head.features.iter().any(|f| f == PACKED_CHECKPOINTS)
}

/// How a checkpoint holds its root.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Form {
    /// In the checkpoint object.
    Whole,
    /// As pages, each its own object.
    Paged,
    /// As pages in packed checkpoint objects.
    Packed,
}

/// The object of a checkpoint page the checkpoint at `at` wrote.
fn page_path(prefix: &Path, at: u64, digest: &[u8]) -> Path {
    let hex = digest
        .iter()
        .fold(String::with_capacity(2 * digest.len()), |mut hex, b| {
            use std::fmt::Write;
            let _ = write!(hex, "{b:02x}");
            hex
        });
    prefix.clone().join(PAGES).join(format!("{at:020}-{hex}"))
}

/// What a checkpoint upload wrote, and how long each of its steps took.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct CheckpointUpload {
    /// Pages the root has, and their bytes.
    pub pages: usize,
    pub bytes: u64,
    /// Pages uploaded: those the floor's checkpoint did not list, and, for a
    /// packed checkpoint, those it wrote again from an older object.
    pub uploaded_pages: usize,
    pub uploaded_bytes: u64,
    /// The checkpoint's encoding: the checkpoint object, or, for a packed
    /// one, the object less the pages it holds (`uploaded_bytes`).
    pub checkpoint_bytes: u64,
    /// Of the uploaded pages, those a packed checkpoint wrote again from an
    /// older object, and their bytes.
    pub repacked_pages: usize,
    pub repacked_bytes: u64,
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
/// its form, and, once its upload lands, its object's digest.
struct Staged {
    at: u64,
    floor: u64,
    form: Form,
    landed: Arc<OnceLock<Vec<u8>>>,
}

enum CheckpointBody {
    Root(Bytes),
    Pages(Vec<PageOut>),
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
        Err(object_store::Error::AlreadyExists { .. }) => {
            invalid("immutable object already exists with different bytes")
        }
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
    // A checkpoint that a collection deleted and a fenced writer created
    // again has other bytes than the one the head published with its floor.
    if !head.floor_checkpoint.is_empty()
        && blake3::hash(&bytes).as_bytes()[..] != head.floor_checkpoint[..]
    {
        return invalid("checkpoint does not match head");
    }
    let checkpoint = decode_checkpoint(bytes.clone(), is_packed(head))?;
    if checkpoint.incarnation != head.incarnation || checkpoint.commit != head.floor {
        return invalid("checkpoint does not match head");
    }
    Ok((checkpoint, bytes))
}

/// The checkpoint the head names with its root assembled: a paged root is
/// fetched page by page, a packed one object by object, each page checked
/// against its digest and length.
async fn load_checkpoint_root(
    store: &dyn ObjectStore,
    prefix: &Path,
    head: &Head,
    concurrency: usize,
) -> Result<Checkpoint> {
    let (mut checkpoint, object) = load_checkpoint_object(store, prefix, head).await?;
    if checkpoint.pages.is_empty() {
        return Ok(checkpoint);
    }
    let pages = fetch_pages(
        store,
        prefix,
        (head.floor, &object),
        &checkpoint.pages,
        concurrency,
    )
    .await?;
    let mut root = Vec::with_capacity(pages.iter().map(Bytes::len).sum());
    for page in &pages {
        root.extend_from_slice(page);
    }
    checkpoint.root = root.into();
    Ok(checkpoint)
}

/// The bytes of `pages`, in order, each checked against its digest and
/// length: a page without an offset from its own object, a page in the
/// checkpoint object `floor` from `object`, which holds it, and the pages of
/// any other packed object with one ranged read of it. At most `concurrency`
/// requests run at once (at least one).
async fn fetch_pages(
    store: &dyn ObjectStore,
    prefix: &Path,
    (floor, object): (u64, &Bytes),
    pages: &[Page],
    concurrency: usize,
) -> Result<Vec<Bytes>> {
    let range = |page: &Page| -> Result<std::ops::Range<u64>> {
        let offset = page.offset.unwrap_or_default();
        let end = offset.checked_add(page.len).ok_or_else(|| Error::Invalid {
            reason: "checkpoint page range overflows".into(),
        })?;
        Ok(offset..end)
    };
    let mut fetched: Vec<Option<Bytes>> = vec![None; pages.len()];
    // Requests: a page's own object, or the pages in one packed object.
    let mut singles = Vec::new();
    let mut packed: std::collections::BTreeMap<u64, Vec<usize>> = std::collections::BTreeMap::new();
    for (index, page) in pages.iter().enumerate() {
        match page.offset {
            None => singles.push(index),
            Some(_) if page.at == floor => {
                let range = range(page)?;
                let (Ok(start), Ok(end)) =
                    (usize::try_from(range.start), usize::try_from(range.end))
                else {
                    return invalid("checkpoint page lies outside its object");
                };
                if end > object.len() {
                    return invalid("checkpoint page lies outside its object");
                }
                fetched[index] = Some(object.slice(start..end));
            }
            Some(_) => packed.entry(page.at).or_default().push(index),
        }
    }
    // A packed object's pages are read in one request spanning them when
    // that reads at most twice their bytes, as for every object a checkpoint
    // keeps (it keeps one only while at least half of it is pages it lists).
    // Otherwise, as when a sparse object's pages are written again, each is
    // read alone, so no gap between them is read.
    let mut requests: Vec<(Option<u64>, Vec<usize>)> = singles
        .into_iter()
        .map(|index| (None, vec![index]))
        .collect();
    for (at, indices) in packed {
        let ranges = indices
            .iter()
            .map(|&index| range(&pages[index]).map(|r| (r.start, r.end)))
            .collect::<Result<std::collections::BTreeSet<_>>>()?;
        // Saturating: a malformed listing only costs reads, which every page's
        // digest check still guards.
        let listed = ranges
            .iter()
            .fold(0_u64, |sum, (start, end)| sum.saturating_add(end - start));
        let start = ranges.iter().map(|r| r.0).min().unwrap_or_default();
        let end = ranges.iter().map(|r| r.1).max().unwrap_or_default();
        if end - start <= listed.saturating_mul(2) {
            requests.push((Some(at), indices));
        } else {
            requests.extend(indices.into_iter().map(|index| (Some(at), vec![index])));
        }
    }
    let results: Vec<(Vec<usize>, Vec<Bytes>)> = futures::stream::iter(requests)
        .map(|(at, indices)| async move {
            let bytes = match at {
                None => {
                    let page = &pages[indices[0]];
                    vec![
                        store
                            .get(&page_path(prefix, page.at, &page.digest))
                            .await?
                            .bytes()
                            .await?,
                    ]
                }
                Some(at) => {
                    // The span from the request's first page to its last.
                    let ranges = indices
                        .iter()
                        .map(|&index| range(&pages[index]))
                        .collect::<Result<Vec<_>>>()?;
                    let start = ranges.iter().map(|r| r.start).min().unwrap_or_default();
                    let end = ranges.iter().map(|r| r.end).max().unwrap_or_default();
                    // Pages of no bytes need no read; a store refuses an
                    // empty range.
                    let span = if end == start {
                        Bytes::new()
                    } else {
                        store
                            .get_range(&numbered(prefix, CHECKPOINTS, at), start..end)
                            .await?
                    };
                    if span.len() as u64 != end - start {
                        return invalid("checkpoint page lies outside its object");
                    }
                    ranges
                        .iter()
                        .map(|r| -> Result<Bytes> {
                            let (Ok(from), Ok(to)) = (
                                usize::try_from(r.start - start),
                                usize::try_from(r.end - start),
                            ) else {
                                return invalid("checkpoint page lies outside its object");
                            };
                            Ok(span.slice(from..to))
                        })
                        .collect::<Result<Vec<_>>>()?
                }
            };
            Ok::<_, Error>((indices, bytes))
        })
        .buffer_unordered(concurrency.max(1))
        .try_collect()
        .await?;
    for (indices, bytes) in results {
        if indices.len() != bytes.len() {
            return invalid("checkpoint page read returned another number of ranges");
        }
        for (index, bytes) in indices.into_iter().zip(bytes) {
            fetched[index] = Some(bytes);
        }
    }
    pages
        .iter()
        .zip(fetched)
        .map(|(page, bytes)| match bytes {
            Some(bytes)
                if bytes.len() as u64 == page.len
                    && blake3::hash(&bytes).as_bytes()[..] == page.digest[..] =>
            {
                Ok(bytes)
            }
            _ => invalid("checkpoint page does not match its digest"),
        })
        .collect()
}

/// The pages of a packed checkpoint at `at`, its body, and the packed objects
/// they are in. A page the floor lists in a packed object that stays is
/// listed again by reference; a fresh page is appended to the body once; a
/// page the floor lists elsewhere (its own `pages/` object, or a packed object
/// that goes, see [`sparse_packs`]) is read, checked and appended, so this
/// checkpoint lists pages only in objects the floor lists or in its own.
#[expect(
    clippy::too_many_arguments,
    reason = "one call site, inside the upload"
)]
async fn pack_pages(
    store: &dyn ObjectStore,
    prefix: &Path,
    at: u64,
    listed: &std::collections::HashMap<Vec<u8>, Page>,
    packs: &std::collections::HashMap<u64, u64>,
    floor: (u64, &Bytes),
    pages: Vec<PageOut>,
    page_uploads: usize,
    upload: &mut CheckpointUpload,
) -> Result<(Vec<Page>, Vec<u8>, Vec<Pack>)> {
    enum Source {
        Fresh(Bytes),
        Listed(Page),
    }
    let mut sources = Vec::with_capacity(pages.len());
    // Bytes this checkpoint reads from each packed object it may keep.
    let mut live: std::collections::HashMap<u64, u64> = std::collections::HashMap::new();
    let mut counted: HashSet<Vec<u8>> = HashSet::new();
    for page in pages {
        upload.pages += 1;
        upload.bytes += page.len;
        let source = match (listed.get(&page.digest), page.bytes) {
            (Some(listed), _) if listed.len == page.len => {
                if listed.offset.is_some() && counted.insert(page.digest.clone()) {
                    *live.entry(listed.at).or_default() += listed.len;
                }
                Source::Listed(listed.clone())
            }
            (_, Some(bytes)) => Source::Fresh(bytes),
            (_, None) => {
                return invalid("a checkpoint page without bytes is not listed by the floor");
            }
        };
        sources.push((page.digest, page.len, source));
    }
    let sparse = sparse_packs(&live, packs);
    // Pages to read again: listed ones without an offset or in a sparse object.
    let reread: Vec<Page> = {
        let mut seen = HashSet::new();
        sources
            .iter()
            .filter_map(|(_, _, source)| match source {
                Source::Listed(page)
                    if (page.offset.is_none() || sparse.contains(&page.at))
                        && seen.insert(page.digest.clone()) =>
                {
                    Some(page.clone())
                }
                _ => None,
            })
            .collect()
    };
    let reread_bytes = fetch_pages(store, prefix, floor, &reread, page_uploads).await?;
    let mut reread: std::collections::HashMap<Vec<u8>, Bytes> = reread
        .into_iter()
        .zip(reread_bytes)
        .map(|(page, bytes)| (page.digest, bytes))
        .collect();
    let mut body = Vec::new();
    let mut written: std::collections::HashMap<Vec<u8>, u64> = std::collections::HashMap::new();
    let mut kept: std::collections::BTreeSet<u64> = std::collections::BTreeSet::new();
    let mut refs = Vec::with_capacity(sources.len());
    for (digest, len, source) in sources {
        let bytes = match source {
            Source::Listed(page) => match reread.remove(&page.digest) {
                Some(bytes) => {
                    upload.repacked_pages += 1;
                    upload.repacked_bytes += len;
                    Some(bytes)
                }
                None if written.contains_key(&page.digest) => None,
                None => {
                    kept.insert(page.at);
                    refs.push(page);
                    continue;
                }
            },
            Source::Fresh(bytes) => Some(bytes),
        };
        let offset = match (written.get(&digest), bytes) {
            (Some(&offset), _) => offset,
            (None, Some(bytes)) => {
                let offset = body.len() as u64;
                body.extend_from_slice(&bytes);
                written.insert(digest.clone(), offset);
                upload.uploaded_pages += 1;
                upload.uploaded_bytes += len;
                offset
            }
            (None, None) => return invalid("a checkpoint page was read again without its bytes"),
        };
        refs.push(Page {
            digest,
            len,
            at,
            offset: Some(offset),
        });
    }
    let mut packs: Vec<Pack> = kept
        .into_iter()
        .map(|kept| Pack {
            at: kept,
            body_len: packs.get(&kept).copied().unwrap_or_default(),
        })
        .collect();
    if !body.is_empty() {
        packs.push(Pack {
            at,
            body_len: body.len() as u64,
        });
    }
    Ok((refs, body, packs))
}

/// The packed objects whose pages a checkpoint writes again rather than keep
/// the object for them: those it reads less than half of (or whose length the
/// floor does not list), and, beyond the newest [`MAX_PACKS`]` - 1` of the
/// rest, the older ones, leaving room for its own. `live` is the bytes it
/// reads from each, `packs` each one's length.
fn sparse_packs(
    live: &std::collections::HashMap<u64, u64>,
    packs: &std::collections::HashMap<u64, u64>,
) -> HashSet<u64> {
    let mut sparse = HashSet::new();
    let mut dense = Vec::new();
    for (&at, &bytes) in live {
        match packs.get(&at) {
            Some(&len) if bytes.saturating_mul(2) >= len => dense.push(at),
            _ => {
                sparse.insert(at);
            }
        }
    }
    dense.sort_unstable_by(|a, b| b.cmp(a));
    sparse.extend(dense.into_iter().skip(MAX_PACKS - 1));
    sparse
}

async fn ensure_store(store: &dyn ObjectStore, prefix: &Path) -> Result<()> {
    let support = probe_conditional_writes(store, prefix).await;
    if support.is_enforced() {
        return Ok(());
    }
    Err(Error::UnsuitableStore {
        reason: unsuitable_store_reason(&support),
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
