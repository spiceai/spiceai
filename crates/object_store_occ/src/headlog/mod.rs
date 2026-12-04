// Copyright 2026 The Spice.ai OSS Authors
// SPDX-License-Identifier: Apache-2.0

//! Prototype inline head log. Acceptance is exclusively the head CAS.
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

use std::sync::Arc;

use bytes::Bytes;
use object_store::{ObjectStore, ObjectStoreExt, UpdateVersion, path::Path};
use prost::Message;
use serde::{Deserialize, Serialize};
use snafu::Snafu;

use crate::{Expected, conditional_put, probe_conditional_writes};
pub use collect::{Collected, Collector, DEFAULT_RETENTION};
use format::{Batch, Checkpoint, decode_record};
pub use format::{Group, Head, HeadLogConfig, Record, Spilled, WindowRecord};
pub use reader::{DEFAULT_READ_CONCURRENCY, Opened, Poll, Reader, RecordWithCommit};

/// A protocol, transport, or encoding error. An error never implies rejection.
#[derive(Debug, Snafu)]
pub enum Error {
    #[snafu(display("Invalid head log: {reason}"))]
    Invalid { reason: String },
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

/// What [`Writer::poll_appended`] found at the head.
#[derive(Debug)]
pub enum Appended {
    /// The head is as this writer last observed it.
    Unchanged,
    /// The records appended under this writer's lease since it last observed
    /// the head, in commit order; empty when only the head's version moved.
    Records(Vec<RecordWithCommit>),
    /// A later writer took the head over; this writer's state is unchanged.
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
        let result = match self
            .store
            .get_opts(&self.prefix.clone().join("head"), options)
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
        let outcome = classify_attempt(self.store.as_ref(), &self.prefix, attempt, &state).await?;
        let head = &state.head;
        let outcome = match outcome {
            Some(Outcome::Accepted { commit }) => Some(Outcome::Accepted { commit }),
            _ if head.lease > self.generation => Some(Outcome::Fenced {
                head_lease: head.lease,
            }),
            other => other,
        };
        // A record another process appended under this writer's lease
        // ([`append`]) leaves the batch index as it was, or sealed further: a
        // staged checkpoint at a boundary it still lists still publishes with
        // the next commit.
        let keep_checkpoint = matches!(outcome, Some(Outcome::Rejected))
            && self.checkpoint.is_some_and(|at| {
                at > head.floor && (head.batches.contains(&at) || at == head.window_start() - 1)
            });
        self.state = state;
        if matches!(
            outcome,
            Some(Outcome::Accepted { .. } | Outcome::Rejected | Outcome::Fenced { .. })
        ) {
            self.pending = None;
            if !keep_checkpoint {
                self.checkpoint = None;
            }
        }
        Ok(outcome)
    }

    /// Read the head again with one conditional read and take in the records
    /// other processes appended under this writer's lease ([`append`]) since
    /// this writer last observed it: they are returned in commit order, and
    /// this writer's next attempt commits on top of them. A staged checkpoint
    /// at a boundary the newer head still lists still publishes, as after a
    /// `Rejected` outcome.
    /// # Errors
    /// Returns an error while an attempt is pending, on a replaced or
    /// regressing head, or when the head or a record cannot be read.
    pub async fn poll_appended(&mut self) -> Result<Appended> {
        if self.pending.is_some() {
            return invalid("resolve the pending attempt before reading the head again");
        }
        let options = object_store::GetOptions {
            if_none_match: self.state.version.e_tag.clone(),
            ..object_store::GetOptions::default()
        };
        let result = match self
            .store
            .get_opts(&self.prefix.clone().join("head"), options)
            .await
        {
            Ok(result) => result,
            Err(object_store::Error::NotModified { .. }) => return Ok(Appended::Unchanged),
            Err(error) => return Err(error.into()),
        };
        let state = decode_head(result).await?;
        let observed = &self.state.head;
        if state.head.incarnation != observed.incarnation || state.head.commit < observed.commit {
            return invalid("writer observed a replaced or regressing log");
        }
        if state.head.lease > self.generation {
            return Ok(Appended::Fenced {
                head_lease: state.head.lease,
            });
        }
        if state.head.lease != self.generation || state.head.floor > observed.commit {
            return invalid("writer observed a head it did not write under its lease");
        }
        let records = reader::records_since(
            self.store.as_ref(),
            &self.prefix,
            &state.head,
            observed.commit,
            reader::DEFAULT_READ_CONCURRENCY,
        )
        .await?;
        let records = reader::resolve_spilled(
            self.store.as_ref(),
            &self.prefix,
            records,
            reader::DEFAULT_READ_CONCURRENCY,
        )
        .await?;
        let head = &state.head;
        if !self.checkpoint.is_some_and(|at| {
            at > head.floor && (head.batches.contains(&at) || at == head.window_start() - 1)
        }) {
            self.checkpoint = None;
        }
        self.state = state;
        Ok(Appended::Records(records))
    }

    /// The records committed after `after`, as of the head this writer last
    /// observed: after a `Rejected` outcome, the records that took its base.
    /// # Errors
    /// Returns an error when `after` is below the head's floor, or a listed
    /// object cannot be read.
    pub async fn records_after(&self, after: u64) -> Result<Vec<RecordWithCommit>> {
        let head = &self.state.head;
        if after < head.floor {
            return invalid("records below the floor are no longer listed");
        }
        let records = reader::records_since(
            self.store.as_ref(),
            &self.prefix,
            head,
            after,
            reader::DEFAULT_READ_CONCURRENCY,
        )
        .await?;
        reader::resolve_spilled(
            self.store.as_ref(),
            &self.prefix,
            records,
            reader::DEFAULT_READ_CONCURRENCY,
        )
        .await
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
        plan_seal(&self.state.head, self.config)
    }

    /// Upload immutable caller data into this writer's generation. No garbage
    /// collection runs in this prototype, so pending uploads cannot be retired.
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
        if self.pending.is_some() {
            return invalid("cannot checkpoint with a pending attempt");
        }
        let head = &self.state.head;
        if at == 0
            || at <= head.floor
            || (at != head.window_start() - 1 && !head.batches.contains(&at))
        {
            return invalid("checkpoint must advance to a published batch boundary");
        }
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
            self.store
                .head(&numbered(&self.prefix, BATCHES, start))
                .await?
                .last_modified
                .timestamp_millis(),
        )
        .unwrap_or_default();
        let horizon = u64::try_from(self.attempt_horizon.as_millis()).unwrap_or(u64::MAX);
        let (mut attempts, mut seen_ms) = (Vec::new(), Vec::new());
        if head.floor > 0 {
            let previous = load_checkpoint(self.store.as_ref(), &self.prefix, head).await?;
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
            self.store.as_ref(),
            &self.prefix,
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
        let checkpoint = Checkpoint {
            root,
            attempts,
            incarnation: head.incarnation.clone(),
            commit: at,
            seen_ms,
        };
        immutable(
            self.store.as_ref(),
            &numbered(&self.prefix, CHECKPOINTS, at),
            checkpoint.encode_to_vec().into(),
        )
        .await?;
        self.checkpoint = Some(at);
        Ok(())
    }
}

/// The oldest final batch of `head`: its first commit, record count and
/// encoding. The prefix depends only on the oldest records, so every process
/// that seals it writes the same bytes.
fn plan_seal(head: &Head, config: HeadLogConfig) -> Result<Option<(u64, usize, Bytes)>> {
    let mut size = 0usize;
    let mut count = 0;
    for entry in head.window.iter().take(config.batch_max_records) {
        if entry.encoded.len() > config.batch_budget_bytes {
            return invalid("observed record exceeds batch budget");
        }
        if entry.encoded.len() > config.batch_budget_bytes - size {
            break;
        }
        size += entry.encoded.len();
        count += 1;
    }
    if count == 0 || (count == head.window.len() && count < config.batch_max_records) {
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

/// Whether `attempt` was accepted, from the head `state` read after it was
/// sent: `None` while its base is still the head, so the same bytes may be
/// sent again. A writer's lease is not considered here.
async fn classify_attempt(
    store: &dyn ObjectStore,
    prefix: &Path,
    attempt: &PreparedAttempt,
    state: &HeadState,
) -> Result<Option<Outcome>> {
    let head = &state.head;
    if head.incarnation != attempt.incarnation {
        return invalid("log incarnation changed");
    }
    let target = attempt.base_commit + 1;
    Ok(if target <= head.floor {
        let checkpoint = load_checkpoint(store, prefix, head).await?;
        if checkpoint.attempts.contains(&attempt.attempt_id) {
            Some(Outcome::Accepted { commit: target })
        } else {
            Some(Outcome::Unresolved)
        }
    } else if head.commit >= target {
        let records = reader::records_since(
            store,
            prefix,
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
        && Expected::Version(state.version.clone()) == attempt.expected()
    {
        None
    } else {
        Some(Outcome::Rejected)
    })
}

/// Append one record to the log at `prefix` without its writer lease, on
/// exactly the head `observed`: for a record that is not the writer's to
/// make but is guarded by state of its own (a partition's registration in its
/// dataset's log, guarded by the partition's own lease). The record carries
/// the head's lease generation, which it leaves as it is, so the writer keeps
/// writing: its next commit loses its base to this record and reports
/// `Rejected`, never `Fenced`.
///
/// Returns `Accepted` once the record is the head's next commit, `Rejected`
/// when another commit took the base first, and `Unresolved` when neither can
/// be told yet. The caller decides on the state at the newer head whether to
/// append the record again; an append never retries on another base.
/// # Errors
/// Returns an error when a bound is exceeded or the location cannot be read.
pub async fn append(
    store: &dyn ObjectStore,
    prefix: &Path,
    config: HeadLogConfig,
    observed: &HeadState,
    payload: Bytes,
) -> Result<Outcome> {
    config.validate()?;
    ensure_version(&observed.version)?;
    let generation = observed.head.lease;
    let attempt_id = uuid::Uuid::new_v4().as_bytes().to_vec();
    let mut record = Record {
        attempt_id: attempt_id.clone(),
        generation,
        payload,
        spilled: None,
    };
    let mut encoded = record.encode_to_vec();
    if encoded.len() > config.spill_above_bytes
        && config.spill_above_bytes < config.max_record_bytes
    {
        let digest = blake3::hash(&record.payload);
        let spilled = Spilled {
            digest: digest.as_bytes().to_vec(),
            len: record.payload.len() as u64,
        };
        immutable(
            store,
            &spilled_path(prefix, observed.head.commit + 1, &attempt_id),
            std::mem::take(&mut record.payload),
        )
        .await?;
        record.spilled = Some(spilled);
        encoded = record.encode_to_vec();
    }
    if encoded.len() > config.max_record_bytes {
        return invalid("encoded record exceeds max_record_bytes");
    }
    let observed_start = observed.head.window_start();
    let mut head = observed.head.clone();
    head.commit = head.commit.checked_add(1).ok_or_else(|| Error::Invalid {
        reason: "commit overflow".into(),
    })?;
    head.window.push(WindowRecord { encoded });
    if head.window.len() > config.batch_max_records || head.encoded_len() > config.head_budget_bytes
    {
        let (start, count, bytes) =
            plan_seal(&observed.head, config)?.ok_or_else(|| Error::Invalid {
                reason:
                    "head budget exhausted without a final batch; checkpoint or increase budgets"
                        .into(),
            })?;
        immutable(store, &numbered(prefix, BATCHES, start), bytes).await?;
        head.window.drain(..count);
        head.batches.push(observed_start + count as u64 - 1);
        if head.batches.len() > config.max_listed_batches {
            return invalid("batch index is full; publish a checkpoint before committing");
        }
    }
    head.validate()?;
    let head_bytes = Bytes::from(head.encode_to_vec());
    check_budget(&head_bytes, config)?;
    let attempt = PreparedAttempt {
        prefix: prefix.to_string(),
        incarnation: observed.head.incarnation.clone(),
        base_commit: observed.head.commit,
        generation,
        attempt_id,
        e_tag: observed.version.e_tag.clone(),
        version: observed.version.version.clone(),
        head_bytes,
    };
    for _ in 0..3 {
        if conditional_put(
            store,
            &prefix.clone().join("head"),
            attempt.head_bytes.clone().into(),
            &attempt.expected(),
        )
        .await
        .is_ok()
        {
            return Ok(Outcome::Accepted {
                commit: attempt.base_commit + 1,
            });
        }
        let state = read_head(store, prefix).await?;
        if let Some(outcome) = classify_attempt(store, prefix, &attempt, &state).await? {
            return Ok(outcome);
        }
    }
    Ok(Outcome::Unresolved)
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
    let result = store.get(&prefix.clone().join("head")).await?;
    decode_head(result).await
}
/// The head and its store time (`LastModified`, Unix milliseconds).
async fn read_head_at(store: &dyn ObjectStore, prefix: &Path) -> Result<(HeadState, u64)> {
    let result = store.get(&prefix.clone().join("head")).await?;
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
    match conditional_put(store, path, bytes.clone().into(), &Expected::Absent).await {
        Ok(_) => Ok(()),
        Err(error) => {
            // Even a transport error may mean the create landed.
            match store.get(path).await {
                Ok(result) => {
                    if result.bytes().await? == bytes {
                        Ok(())
                    } else {
                        invalid("immutable object already exists with different bytes")
                    }
                }
                Err(object_store::Error::NotFound { .. }) => Err(error.into()),
                Err(error) => Err(error.into()),
            }
        }
    }
}
async fn load_checkpoint(
    store: &dyn ObjectStore,
    prefix: &Path,
    head: &Head,
) -> Result<Checkpoint> {
    let bytes = store
        .get(&numbered(prefix, CHECKPOINTS, head.floor))
        .await?
        .bytes()
        .await?;
    let checkpoint = Checkpoint::decode(bytes)?;
    if checkpoint.incarnation != head.incarnation || checkpoint.commit != head.floor {
        return invalid("checkpoint does not match head");
    }
    Ok(checkpoint)
}

async fn ensure_store(store: &dyn ObjectStore, prefix: &Path) -> Result<()> {
    let support = probe_conditional_writes(store, prefix).await;
    if !support.is_enforced() {
        return invalid(&format!(
            "conditional write probe refused store: {support:?}"
        ));
    }
    Ok(())
}
