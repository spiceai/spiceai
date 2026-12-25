// Copyright 2026 The Spice.ai OSS Authors
// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use bytes::Bytes;
use futures::{StreamExt, TryStreamExt};
use object_store::{GetOptions, ObjectStore, ObjectStoreExt, path::Path};
use prost::Message;

use super::{
    Batch, Error, Head, HeadState, PreparedAttempt, Result, decode_head, decode_record, invalid,
    load_checkpoint_root, numbered, read_head_at, spilled_path, verified_payload,
};

/// Default bound on a reader's concurrent GETs (batches and spilled payloads).
pub const DEFAULT_READ_CONCURRENCY: usize = 32;

/// One accepted record with its dense commit number.
#[derive(Clone, Debug, PartialEq)]
pub struct RecordWithCommit {
    pub commit: u64,
    pub record: super::Record,
}

/// Replay starts at the root (if any), then applies these records in order.
#[derive(Debug)]
pub struct Opened {
    /// The head this history was fetched from, with its version.
    pub state: HeadState,
    pub checkpoint_root: Option<Bytes>,
    /// The attempts the checkpoint lists as accepted at or below the floor.
    pub checkpoint_attempts: Vec<Vec<u8>>,
    pub floor: u64,
    pub records: Vec<RecordWithCommit>,
}

#[derive(Debug, PartialEq)]
pub enum Poll {
    Unchanged,
    /// A referenced object on a copy has not arrived. The cursor did not move.
    NotArrived,
    Records(Vec<RecordWithCommit>),
    /// The current floor passed this reader. Call open again; never skip replay.
    Reopen,
}

/// A conditional-polling reader. A failed poll never advances its cursor.
#[derive(Clone, Debug)]
pub struct Reader {
    store: Arc<dyn ObjectStore>,
    prefix: Path,
    state: HeadState,
    concurrency: usize,
    allow_late_arrival: bool,
    /// When the head this reader is at was written, as Unix milliseconds on
    /// the store's clock (its `LastModified`).
    published_ms: u64,
}

impl Reader {
    /// GET head, then fetch the checkpoint and the listed batches, at most
    /// [`DEFAULT_READ_CONCURRENCY`] GETs at a time. When a listed object was
    /// collected under a newer floor meanwhile, opens from the newer head.
    /// # Errors
    /// Missing referenced objects, malformed history, and transport failures are errors.
    pub async fn open(store: Arc<dyn ObjectStore>, prefix: Path) -> Result<(Self, Opened)> {
        Self::open_with_concurrency(store, prefix, DEFAULT_READ_CONCURRENCY).await
    }

    /// [`Self::open`] with an explicit bound on concurrent GETs.
    /// # Errors
    /// Missing referenced objects, malformed history, and transport failures are errors.
    pub async fn open_with_concurrency(
        store: Arc<dyn ObjectStore>,
        prefix: Path,
        concurrency: usize,
    ) -> Result<(Self, Opened)> {
        Self::open_with_mode(store, prefix, concurrency, false).await
    }

    /// Open a log whose objects can arrive after the head that lists them, as
    /// in a replicated copy. Missing objects listed by this head return
    /// [`Error::NotArrived`] without fetching a second head.
    ///
    /// # Errors
    /// Returns an error if the head or its history cannot be read.
    pub async fn open_with_late_arrival(
        store: Arc<dyn ObjectStore>,
        prefix: Path,
    ) -> Result<(Self, Opened)> {
        Self::open_with_mode(store, prefix, DEFAULT_READ_CONCURRENCY, true).await
    }

    async fn open_with_mode(
        store: Arc<dyn ObjectStore>,
        prefix: Path,
        concurrency: usize,
        allow_late_arrival: bool,
    ) -> Result<(Self, Opened)> {
        if concurrency == 0 {
            return invalid("read concurrency must be at least 1");
        }
        let (mut state, mut published_ms) = read_head_at(store.as_ref(), &prefix).await?;
        let mut retries = 0;
        loop {
            match load(store.as_ref(), &prefix, &state, concurrency).await {
                Ok(opened) => {
                    return Ok((
                        Self {
                            store,
                            prefix,
                            state,
                            concurrency,
                            allow_late_arrival,
                            published_ms,
                        },
                        opened,
                    ));
                }
                Err(Error::Storage {
                    source: source @ object_store::Error::NotFound { .. },
                }) if allow_late_arrival => {
                    return Err(Error::NotArrived { source });
                }
                // An object the head lists is gone. If the floor has moved
                // since, a collector deleted it below the newer floor: open
                // from the newer head. Otherwise it is missing, an error.
                Err(error) if retries < OPEN_RETRIES && is_not_found(&error) => {
                    let (latest, latest_published_ms) =
                        read_head_at(store.as_ref(), &prefix).await?;
                    if latest.head.incarnation != state.head.incarnation
                        || latest.head.floor <= state.head.floor
                    {
                        return Err(error);
                    }
                    state = latest;
                    published_ms = latest_published_ms;
                    retries += 1;
                }
                Err(error) => return Err(error),
            }
        }
    }

    #[must_use]
    pub fn state(&self) -> &HeadState {
        &self.state
    }

    /// Whether `attempt` landed, read from `opened`, a history this reader
    /// fetched when it opened, and the head it was fetched from, whether or not
    /// the reader has polled since, without reading the store again, by the rules
    /// [`super::Writer::commit`] settles an attempt by: `Some(true)` when the
    /// record at the commit the attempt targeted is its own, or the checkpoint
    /// past that commit lists it; `Some(false)` when another record holds that
    /// commit, or the head it was fetched from had moved off the version the
    /// attempt replaces without it; `None` while that head was still at that
    /// version, so the attempt could yet land, and below the floor when the
    /// checkpoint does not list it (past the attempt horizon, where the log no
    /// longer holds the evidence). A caller that replaced that version after
    /// this reader opened, as a takeover does, knows such an attempt can no
    /// longer land.
    /// # Errors
    /// An attempt prepared for another log or for a log of another
    /// incarnation, and a history without the record at the commit the attempt
    /// targeted, return an error.
    pub fn attempt_landed_in(
        &self,
        opened: &Opened,
        attempt: &PreparedAttempt,
    ) -> Result<Option<bool>> {
        if attempt.prefix != self.prefix.as_ref() {
            return invalid("attempt belongs to another log");
        }
        let head = &opened.state.head;
        if head.incarnation != attempt.incarnation {
            return invalid("log incarnation changed");
        }
        let Some(target) = attempt.base_commit.checked_add(1) else {
            return invalid("attempt targets no commit");
        };
        if target <= head.floor {
            return Ok(opened
                .checkpoint_attempts
                .contains(&attempt.attempt_id)
                .then_some(true));
        }
        if head.commit >= target {
            let record = opened
                .records
                .iter()
                .find(|entry| entry.commit == target)
                .ok_or_else(|| Error::Invalid {
                    reason: "resolution record missing".into(),
                })?;
            return Ok(Some(record.record.attempt_id == attempt.attempt_id));
        }
        let replaced = attempt.e_tag != opened.state.version.e_tag
            || attempt.version != opened.state.version.version;
        Ok((replaced || head.commit != attempt.base_commit).then_some(false))
    }

    /// When the head this reader is at was written, as Unix milliseconds on
    /// the store's clock: the publication time of the newest commit it has read.
    #[must_use]
    pub fn published_ms(&self) -> u64 {
        self.published_ms
    }

    /// Conditional GET; fetch batches only if the cursor is behind the window.
    /// # Errors
    /// Returns an error on missing objects, changed incarnation, or invalid history.
    pub async fn poll(&mut self) -> Result<Poll> {
        self.poll_from(self.state.head.commit).await
    }

    /// Poll while the caller still serves `served`. A floor past that commit
    /// requires a reopen even when this reader has already read further.
    ///
    /// # Errors
    /// Returns an error if the head or its history cannot be read.
    pub async fn poll_from(&mut self, served: u64) -> Result<Poll> {
        let Some((state, published_ms)) = self.read_changed_head().await? else {
            return Ok(Poll::Unchanged);
        };
        if state.head.commit < self.state.head.commit || state.head.floor < self.state.head.floor {
            return if self.allow_late_arrival {
                Ok(Poll::Unchanged)
            } else {
                invalid("reader observed a replaced or regressing log")
            };
        }
        if state.head.floor > served.min(self.state.head.commit) {
            return Ok(Poll::Reopen);
        }
        let result = self.load_records(&state.head).await;
        let records = match result {
            Err(error) if self.allow_late_arrival && is_not_found(&error) => {
                return Ok(Poll::NotArrived);
            }
            result => result?,
        };
        self.state = state;
        self.published_ms = published_ms;
        Ok(Poll::Records(records))
    }

    async fn read_changed_head(&self) -> Result<Option<(HeadState, u64)>> {
        let options = GetOptions {
            if_none_match: self.state.version.e_tag.clone(),
            ..GetOptions::default()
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
        let published_ms =
            u64::try_from(result.meta.last_modified.timestamp_millis()).unwrap_or_default();
        let state = decode_head(result).await?;
        if state.head.incarnation != self.state.head.incarnation {
            return invalid("reader observed a replaced or regressing log");
        }
        Ok(Some((state, published_ms)))
    }

    async fn load_records(&self, head: &Head) -> Result<Vec<RecordWithCommit>> {
        let records = records_since(
            self.store.as_ref(),
            &self.prefix,
            head,
            self.state.head.commit,
            self.concurrency,
        )
        .await?;
        resolve_spilled(
            self.store.as_ref(),
            &self.prefix,
            head,
            records,
            self.concurrency,
        )
        .await
    }
}

/// How many times a cold open starts over from a newer head after a listed
/// object was collected under it.
const OPEN_RETRIES: usize = 3;

fn is_not_found(error: &super::Error) -> bool {
    matches!(
        error,
        super::Error::Storage {
            source: object_store::Error::NotFound { .. }
        }
    )
}

/// Fetch what `state` lists: its checkpoint and the records after its floor.
async fn load(
    store: &dyn ObjectStore,
    prefix: &Path,
    state: &HeadState,
    concurrency: usize,
) -> Result<Opened> {
    let head = &state.head;
    let checkpoint = async {
        if head.floor == 0 {
            Ok(None)
        } else {
            load_checkpoint_root(store, prefix, head, concurrency)
                .await
                .map(|(checkpoint, root)| Some((root, checkpoint.attempts)))
        }
    };
    let records = async {
        let records = records_since(store, prefix, head, head.floor, concurrency).await?;
        resolve_spilled(store, prefix, head, records, concurrency).await
    };
    let (checkpoint, records) = futures::try_join!(checkpoint, records)?;
    let (checkpoint_root, checkpoint_attempts) = checkpoint
        .map_or((None, Vec::new()), |(root, attempts)| {
            (Some(root), attempts)
        });
    Ok(Opened {
        state: state.clone(),
        checkpoint_root,
        checkpoint_attempts,
        floor: head.floor,
        records,
    })
}

pub(super) async fn records_since(
    store: &dyn ObjectStore,
    prefix: &Path,
    head: &Head,
    after: u64,
    concurrency: usize,
) -> Result<Vec<RecordWithCommit>> {
    let mut first = head.floor + 1;
    let mut reads = Vec::new();
    for &last in &head.batches {
        let start = first;
        first = last + 1;
        if last <= after {
            continue;
        }
        reads.push(async move {
            let bytes = store
                .get(&numbered(prefix, super::BATCHES, start))
                .await?
                .bytes()
                .await?;
            let batch = Batch::decode(bytes)?;
            if batch.records.len() as u64 != last - start + 1 {
                return invalid("batch length disagrees with head index");
            }
            batch
                .records
                .iter()
                .enumerate()
                .map(|(index, encoded)| {
                    let record = decode_record(encoded)?;
                    if record.generation > head.lease {
                        return invalid("batch record newer than head lease");
                    }
                    Ok(RecordWithCommit {
                        commit: start + index as u64,
                        record,
                    })
                })
                .collect::<Result<Vec<_>>>()
        });
    }
    let mut records = futures::stream::iter(reads)
        .buffered(concurrency)
        .try_collect::<Vec<_>>()
        .await?
        .into_iter()
        .flatten()
        .filter(|entry| entry.commit > after)
        .collect::<Vec<_>>();
    for (index, entry) in head.window.iter().enumerate() {
        let commit = head.window_start() + index as u64;
        if commit > after {
            records.push(RecordWithCommit {
                commit,
                record: decode_record(&entry.encoded)?,
            });
        }
    }
    if records.len() as u64 != head.commit.saturating_sub(after) {
        return invalid("replay does not cover requested commit range");
    }
    Ok(records)
}

/// Replace each spilled reference with its payload, verified by length and
/// BLAKE3 digest. Order is preserved. The payload of `head`'s newest record
/// is taken from `head` when it holds it: that payload's own object may not
/// exist yet.
async fn resolve_spilled(
    store: &dyn ObjectStore,
    prefix: &Path,
    head: &Head,
    records: Vec<RecordWithCommit>,
    concurrency: usize,
) -> Result<Vec<RecordWithCommit>> {
    futures::stream::iter(records.into_iter().map(|mut entry| async move {
        if let Some(spilled) = entry.record.spilled.take() {
            let bytes = match &head.newest_payload {
                Some(payload) if entry.commit == head.commit => payload.clone(),
                _ => {
                    let path = spilled_path(prefix, entry.commit, &entry.record.attempt_id);
                    store.get(&path).await?.bytes().await?
                }
            };
            entry.record.payload = verified_payload(&spilled, bytes)?;
        }
        Ok(entry)
    }))
    .buffered(concurrency)
    .try_collect()
    .await
}
