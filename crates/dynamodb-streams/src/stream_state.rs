/*
Copyright 2025 The Spice.ai OSS Authors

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
use crate::checkpoint::{Checkpoint, CheckpointPosition, ShardCheckpoint};
use crate::client_sdk::{ApiShard, SDKClient};
use crate::{Error, MissingStaringSequenceNumberSnafu, Result};
use aws_sdk_dynamodbstreams::primitives::DateTime;
use aws_sdk_dynamodbstreams::types::{Record, ShardIteratorType};
use snafu::OptionExt;
use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

#[derive(Debug, PartialEq, Clone)]
pub struct ActiveShard {
    pub shard_id: String,
    pub parent_shard_id: Option<String>,
    pub iterator: String,
    pub last_checkpoint: ShardCheckpoint,
    pub current_watermark: Option<SystemTime>,
}

impl ActiveShard {
    pub fn update_iterator(&mut self, new_iterator: String) {
        self.iterator = new_iterator;
    }

    pub fn update_checkpoint(&mut self, checkpoint: ShardCheckpoint) {
        self.last_checkpoint = checkpoint;
    }

    pub fn update_watermark(&mut self, watermark: SystemTime) {
        self.current_watermark = Some(watermark);
    }
}

#[derive(Debug, PartialEq, Clone)]
pub struct InitializingShard {
    pub shard_id: String,
    pub parent_shard_id: Option<String>,
    pub last_checkpoint: ShardCheckpoint,
    pub current_watermark: Option<SystemTime>,
}

#[derive(Debug, PartialEq)]
pub struct BlockedShard {
    pub shard_id: String,
    pub parent_shard_id: Option<String>,
    pub last_checkpoint: ShardCheckpoint,
}

#[derive(Debug, PartialEq, Clone)]
pub struct HistoricalShard {
    pub shard_id: String,
    pub parent_shard_id: Option<String>,
    pub created_at: SystemTime,
}

#[derive(Debug)]
pub struct StreamState {
    // Shards ready to be polled on the next iteration so they have `iterator` field.
    // These shards participate in checkpoint so they have `last_checkpoint` field.
    active: HashMap<String, ActiveShard>,
    // Shards with checkpoint, but no iterator.
    // It could be either because their iterator expired, or they went through checkpoint initialization process
    initializing: HashMap<String, InitializingShard>,
    // Shards that are blocked by their parent
    blocked: HashMap<String, BlockedShard>,
    // All shards that have ever been seen in the stream.
    historical: HashMap<String, HistoricalShard>,
    // Shards read to their end since the last successful shard discovery, with
    // their final checkpoint. A child created after the last discovery is not
    // known yet, so until discovery runs again every batch checkpoint names the
    // closed parent instead, and a restart reads the parent's lineage.
    closed: HashMap<String, ShardCheckpoint>,
}

pub struct ShardPollResult {
    pub shard_id: String,
    pub outcome: PollOutcome,
    pub last_checkpoint: ShardCheckpoint,
    pub current_watermark: Option<SystemTime>,
}

pub enum PollOutcome {
    Records { records: Vec<Record> },
    Empty,
    Failed,
}

impl StreamState {
    pub fn get_active_shards(&self) -> impl Iterator<Item = &ActiveShard> {
        self.active.values()
    }

    pub fn get_initializing_shards(&self) -> impl Iterator<Item = &InitializingShard> {
        self.initializing.values()
    }

    pub fn handle_poll_result(
        &mut self,
        shard_id: &str,
        new_iterator: Option<String>,
        mut records: Vec<Record>,
    ) -> Option<ShardPollResult> {
        let Some(shard) = self.active.get(shard_id) else {
            tracing::warn!("Received poll result for unknown shard {shard_id}, skipping");
            return None;
        };
        drop_already_read(&mut records, &shard.last_checkpoint, shard_id);
        let mut current_checkpoint = shard.last_checkpoint.clone();
        let mut current_watermark = shard.current_watermark;

        // First update watermark and checkpoint if possible
        if !records.is_empty()
            && let Some(shard) = self.active.get_mut(shard_id)
        {
            // Update watermark
            let max_event_time = records
                .iter()
                .filter_map(|r| r.dynamodb.as_ref()?.approximate_creation_date_time)
                .max()
                .map(datetime_to_system_time);

            if let Some(event_time) = max_event_time {
                shard.update_watermark(event_time);
                current_watermark = shard.current_watermark;
            }

            // Update checkpoint
            let sequence_number = records
                .last()
                .and_then(|r| r.dynamodb.as_ref())
                .and_then(|db| db.sequence_number.clone());

            if let Some(seq) = sequence_number {
                let checkpoint = ShardCheckpoint {
                    sequence_number: seq,
                    parent_id: shard.parent_shard_id.clone(),
                    updated_at: SystemTime::now(),
                    position: CheckpointPosition::After,
                };
                shard.update_checkpoint(checkpoint.clone());
                current_checkpoint = checkpoint;
            } else {
                tracing::warn!(
                    "Missing sequence number for shard {}, keeping previous checkpoint",
                    shard_id
                );
            }
        }

        // Check if shard is exhausted and can be removed
        if let Some(iter) = new_iterator {
            if let Some(shard) = self.active.get_mut(shard_id) {
                shard.update_iterator(iter);
            }
        } else {
            tracing::debug!("Removing shard from active shards: {}", shard_id);
            self.active.remove(shard_id);
            self.closed
                .insert(shard_id.to_string(), current_checkpoint.clone());
            self.promote_children(shard_id);
        }

        let outcome = if records.is_empty() {
            PollOutcome::Empty
        } else {
            PollOutcome::Records { records }
        };

        Some(ShardPollResult {
            shard_id: shard_id.to_string(),
            outcome,
            last_checkpoint: current_checkpoint,
            current_watermark,
        })
    }

    pub fn handle_poll_error(&mut self, shard_id: &str, error: &Error) -> Option<ShardPollResult> {
        let Some(shard) = self.active.get(shard_id) else {
            tracing::warn!("Received poll error for unknown shard {shard_id}, skipping");
            return None;
        };

        // Capture current state before any modifications
        let result = ShardPollResult {
            shard_id: shard_id.to_string(),
            outcome: PollOutcome::Failed,
            last_checkpoint: shard.last_checkpoint.clone(),
            current_watermark: shard.current_watermark,
        };

        if matches!(error, Error::IteratorExpired) {
            tracing::warn!(
                "Iterator expired for shard {}, marking for reinitialization with checkpoint: {:?}",
                shard_id,
                shard.last_checkpoint
            );
            self.reinitialize_shard_with_checkpoint(shard_id);
        } else {
            tracing::warn!(
                "Poll error for shard {}. Will retry on next iteration: {}",
                shard_id,
                error
            );
        }

        Some(result)
    }

    /// Reinitialize a shard when its iterator expires.
    /// The shard will be moved to initializing state and will get a new iterator
    /// based on its last checkpoint position.
    pub fn reinitialize_shard_with_checkpoint(&mut self, shard_id: &str) {
        if let Some(active_shard) = self.active.remove(shard_id) {
            // Move to initializing to get a fresh iterator
            self.initializing.insert(
                shard_id.to_string(),
                InitializingShard {
                    shard_id: shard_id.to_string(),
                    parent_shard_id: active_shard.parent_shard_id,
                    last_checkpoint: active_shard.last_checkpoint,
                    current_watermark: active_shard.current_watermark,
                },
            );
        }
    }

    /// Adds the checkpoint of every shard waiting for an iterator to a batch
    /// checkpoint, which otherwise holds only the shards it read.
    ///
    /// A persisted checkpoint replaces the previous one, and a restart reads
    /// only the shards it names (with their descendants): a shard missing from
    /// it is never read again. A shard waits here after its iterator expired
    /// and the request for a new one failed, or after its parent was
    /// exhausted, so its checkpoint is still where reading resumes. Blocked
    /// shards are left out: their parent is in the checkpoint and a restart
    /// blocks them behind it again.
    pub fn add_initializing_checkpoints(&self, checkpoint: &mut Checkpoint) {
        for shard in self.initializing.values() {
            checkpoint
                .shards
                .entry(shard.shard_id.clone())
                .or_insert_with(|| shard.last_checkpoint.clone());
        }
    }

    /// Adds the checkpoint of every active shard to a batch checkpoint that
    /// does not name it yet (a shard not read in this cycle), and of every
    /// shard read to its end since the last successful discovery.
    ///
    /// A persisted checkpoint replaces the previous one, and a restart reads
    /// only the shards it names (with their descendants), so every batch names
    /// every shard still being read. A closed shard stays named until a
    /// discovery that ran after it closed has added its children, which the
    /// batch then names instead.
    pub fn add_unread_checkpoints(&self, checkpoint: &mut Checkpoint) {
        for shard in self.active.values() {
            checkpoint
                .shards
                .entry(shard.shard_id.clone())
                .or_insert_with(|| shard.last_checkpoint.clone());
        }
        for (shard_id, last_checkpoint) in &self.closed {
            checkpoint
                .shards
                .entry(shard_id.clone())
                .or_insert_with(|| last_checkpoint.clone());
        }
    }

    /// Whether a shard was read to its end since the last successful
    /// discovery, so its children may not be known yet.
    pub fn has_closed_shards(&self) -> bool {
        !self.closed.is_empty()
    }

    /// Add discovered shards from a successful listing of the stream's shards.
    pub fn add_discovered(&mut self, shards: &[ApiShard]) {
        // The listing ran after every shard in `closed` was read to its end,
        // so it names their children, which are now blocked, initializing or
        // active and are named by every batch checkpoint in place of their
        // closed parent.
        self.closed.clear();
        for shard in shards.iter().cloned() {
            let shard_id = shard.shard_id.clone();

            // If we've seen this shard before, skip it entirely
            if self.historical.contains_key(&shard_id) {
                continue;
            }

            // Shards in DynamoDB Streams have a parent-child relationship.
            // Until we exhausted the parent shard, we don't want to read from its children.
            // As long as the parent of the discovered shard is either active/pending/initializing,
            // we add it to the pending state.
            let blocked = shard.parent_shard_id.clone().is_some_and(|p| {
                self.active.contains_key(&p)
                    || self.blocked.contains_key(&p)
                    || self.initializing.contains_key(&p)
            });

            tracing::debug!(
                "Discovered new shard: id={}, parent={:?}, blocked={}",
                shard_id,
                shard.parent_shard_id,
                blocked
            );

            tracing::debug!("Current state: {:#?}", self);
            tracing::debug!("Discovered shards: {:#?}", shards);

            let Some(sequence_number) = shard.starting_sequence_number.clone() else {
                tracing::warn!(
                    "Skipping discovered shard {shard_id}: missing starting_sequence_number"
                );
                continue;
            };

            // Insert into historical only after required fields are validated so a shard
            // with missing metadata can be retried on the next discovery cycle.
            self.historical.insert(
                shard_id.clone(),
                HistoricalShard {
                    shard_id: shard_id.clone(),
                    parent_shard_id: shard.parent_shard_id.clone(),
                    created_at: SystemTime::now(),
                },
            );
            let checkpoint = ShardCheckpoint {
                sequence_number,
                parent_id: shard.parent_shard_id.clone(),
                updated_at: SystemTime::now(),
                position: CheckpointPosition::At,
            };

            if blocked {
                self.blocked.insert(
                    shard_id.clone(),
                    BlockedShard {
                        shard_id,
                        parent_shard_id: shard.parent_shard_id,
                        last_checkpoint: checkpoint,
                    },
                );
            } else {
                self.initializing.insert(
                    shard_id.clone(),
                    InitializingShard {
                        shard_id,
                        parent_shard_id: shard.parent_shard_id,
                        last_checkpoint: checkpoint,
                        current_watermark: None,
                    },
                );
            }
        }
    }

    /// Move shard from initializing to active with its iterator
    pub fn mark_active(&mut self, shard_id: String, iterator: String) {
        if let Some(pending) = self.initializing.remove(&shard_id) {
            tracing::debug!("Adding shard as active: {:?}", pending);
            let active = ActiveShard {
                shard_id: shard_id.clone(),
                parent_shard_id: pending.parent_shard_id,
                last_checkpoint: pending.last_checkpoint,
                current_watermark: pending.current_watermark,
                iterator,
            };
            self.active.insert(shard_id, active);
        }
    }

    fn promote_children(&mut self, parent_id: &str) {
        let to_promote: Vec<String> = self
            .blocked
            .iter()
            .filter(|(_, s)| s.parent_shard_id.as_deref() == Some(parent_id))
            .map(|(id, _)| id.clone())
            .collect();

        for child_id in to_promote {
            if let Some(child) = self.blocked.remove(&child_id) {
                self.try_move_to_initializing(&child_id, child);
            }
        }
    }

    fn try_move_to_initializing(&mut self, shard_id: &str, shard: BlockedShard) {
        let is_blocked = shard.parent_shard_id.as_ref().is_some_and(|p| {
            self.active.contains_key(p)
                || self.blocked.contains_key(p)
                || self.initializing.contains_key(p)
        });

        if is_blocked {
            self.blocked.insert(shard_id.to_string(), shard);
        } else {
            self.initializing.insert(
                shard_id.to_string(),
                InitializingShard {
                    shard_id: shard_id.to_string(),
                    parent_shard_id: shard.parent_shard_id,
                    last_checkpoint: shard.last_checkpoint,
                    current_watermark: None,
                },
            );
        }
    }
}

/// Drops the records a shard has already read: those at or before its
/// checkpoint's sequence number (`After`), or before it (`At`).
///
/// `DynamoDB` Streams stores each record once, and sequence numbers increase
/// within a shard. The checkpoint only advances past records this process has
/// already handed on, so a record read again after a failed request, an expired
/// iterator, or a restart (which resumes from the persisted checkpoint) is
/// newer than it and kept. Only an endpoint that returns a record again
/// (`LocalStack` can return the same record on every `GetRecords`) has one
/// removed here; re-applying it would undo later changes to its item and pin
/// the shard's watermark to its time, so the dataset never became ready.
/// A record whose sequence number is missing or not numeric is kept.
fn drop_already_read(records: &mut Vec<Record>, checkpoint: &ShardCheckpoint, shard_id: &str) {
    // `Some(true)` when the record has not been read, `None` when it cannot be
    // ordered against the checkpoint.
    let unread = |record: &Record| {
        record
            .dynamodb
            .as_ref()
            .and_then(|stream_record| stream_record.sequence_number.as_deref())
            .and_then(|sequence_number| {
                compare_sequence_numbers(sequence_number, &checkpoint.sequence_number)
            })
            .map(|ordering| match checkpoint.position {
                CheckpointPosition::At => ordering.is_ge(),
                CheckpointPosition::After => ordering.is_gt(),
            })
    };
    // Records come in sequence order, so a record returned again can only lead
    // a batch: when the first is unread, so is every other, and an ordinary
    // batch costs one comparison.
    if records
        .first()
        .is_none_or(|first| unread(first) == Some(true))
    {
        return;
    }
    let before = records.len();
    records.retain(|record| unread(record) != Some(false));
    let dropped = before - records.len();
    if dropped > 0 {
        tracing::debug!(
            "Dropped {dropped} already-read records from shard {shard_id} (checkpoint {:?} {})",
            checkpoint.position,
            checkpoint.sequence_number
        );
    }
}

/// Orders two `DynamoDB` Streams sequence numbers, which are decimal strings of
/// up to 40 digits, without parsing them; `None` when either is not numeric.
fn compare_sequence_numbers(a: &str, b: &str) -> Option<std::cmp::Ordering> {
    let numeric = |s: &str| !s.is_empty() && s.bytes().all(|byte| byte.is_ascii_digit());
    if !numeric(a) || !numeric(b) {
        return None;
    }
    let (a, b) = (a.trim_start_matches('0'), b.trim_start_matches('0'));
    Some(a.len().cmp(&b.len()).then_with(|| a.cmp(b)))
}

pub async fn initialize_state_from_checkpoint(
    stream_arn: String,
    checkpoint: &Checkpoint,
    sdk_client: Arc<SDKClient>,
) -> Result<StreamState> {
    let mut state = StreamState {
        active: HashMap::new(),
        blocked: HashMap::new(),
        initializing: HashMap::new(),
        historical: HashMap::new(),
        closed: HashMap::new(),
    };

    let all_shards = sdk_client.get_all_shards(&stream_arn).await?;

    // Build parent->children map
    let mut parent_map: HashMap<String, Vec<String>> = HashMap::new();
    for shard in &all_shards {
        if let Some(parent) = &shard.parent_shard_id {
            parent_map
                .entry(parent.clone())
                .or_default()
                .push(shard.shard_id.clone());
        }
    }

    for shard in &all_shards {
        state.historical.insert(
            shard.shard_id.clone(),
            HistoricalShard {
                shard_id: shard.shard_id.clone(),
                parent_shard_id: shard.parent_shard_id.clone(),
                created_at: SystemTime::now(),
            },
        );
    }

    for (shard_id, shard_checkpoint) in checkpoint.leaf_shards() {
        let iterator_type = match shard_checkpoint.position {
            CheckpointPosition::At => ShardIteratorType::AtSequenceNumber,
            CheckpointPosition::After => ShardIteratorType::AfterSequenceNumber,
        };

        let iterator = sdk_client
            .get_shard_iterator(
                &stream_arn,
                shard_id,
                &iterator_type,
                Some(shard_checkpoint.sequence_number.clone()),
            )
            .await?;

        tracing::debug!(
            "Initialized active shard from checkpoint: id={}, parent={:?}",
            shard_id,
            shard_checkpoint.parent_id
        );

        let shard = ActiveShard {
            shard_id: shard_id.clone(),
            parent_shard_id: shard_checkpoint.parent_id.clone(),
            iterator,
            last_checkpoint: shard_checkpoint.clone(),
            current_watermark: None,
        };

        state.active.insert(shard_id.clone(), shard);

        // Recursively add all descendants to blocked
        add_all_descendants_to_blocked(&mut state, shard_id, &parent_map, &all_shards)?;
    }

    Ok(state)
}

fn add_all_descendants_to_blocked(
    state: &mut StreamState,
    parent_id: &str,
    parent_map: &HashMap<String, Vec<String>>,
    all_shards: &[ApiShard],
) -> Result<()> {
    if let Some(children) = parent_map.get(parent_id) {
        for child_id in children {
            if let Some(child) = all_shards.iter().find(|s| &s.shard_id == child_id) {
                state.blocked.insert(
                    child_id.clone(),
                    BlockedShard {
                        shard_id: child_id.clone(),
                        parent_shard_id: child.parent_shard_id.clone(),
                        last_checkpoint: ShardCheckpoint {
                            sequence_number: child
                                .starting_sequence_number
                                .clone()
                                .context(MissingStaringSequenceNumberSnafu)?,
                            parent_id: child.parent_shard_id.clone(),
                            updated_at: SystemTime::now(),
                            position: CheckpointPosition::At,
                        },
                    },
                );

                add_all_descendants_to_blocked(state, child_id, parent_map, all_shards)?;
            }
        }
    }

    Ok(())
}

#[expect(clippy::cast_sign_loss, reason = "Negative case handled above")]
pub fn datetime_to_system_time(dt: DateTime) -> SystemTime {
    let secs = dt.secs();
    let subsec_nanos = dt.subsec_nanos();

    // Handle negative timestamps (pre-1970) by subtracting from UNIX_EPOCH
    if secs < 0 {
        let abs_secs = secs.unsigned_abs();
        // For negative times, we need to handle subsec_nanos properly:
        // If we have -1.5 seconds, that's UNIX_EPOCH - 2 seconds + 500ms
        if subsec_nanos > 0 {
            UNIX_EPOCH - Duration::new(abs_secs - 1, 1_000_000_000 - subsec_nanos)
        } else {
            UNIX_EPOCH - Duration::new(abs_secs, 0)
        }
    } else {
        UNIX_EPOCH + Duration::new(secs as u64, subsec_nanos)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use aws_sdk_dynamodbstreams::types::StreamRecord;

    impl StreamState {
        #[must_use]
        pub fn new(_stream_arn: String) -> Self {
            Self {
                active: HashMap::new(),
                blocked: HashMap::new(),
                initializing: HashMap::new(),
                historical: HashMap::new(),
                closed: HashMap::new(),
            }
        }
    }

    fn create_record(seq_num: &str) -> Record {
        Record::builder()
            .dynamodb(StreamRecord::builder().sequence_number(seq_num).build())
            .build()
    }

    fn create_record_without_seq() -> Record {
        Record::builder()
            .dynamodb(StreamRecord::builder().build())
            .build()
    }

    fn create_record_without_dynamodb() -> Record {
        Record::builder().build()
    }

    fn create_api_shard(id: &str, parent: Option<&str>, ending_seq: Option<&str>) -> ApiShard {
        ApiShard {
            shard_id: id.to_string(),
            parent_shard_id: parent.map(std::string::ToString::to_string),
            starting_sequence_number: Some("0".to_string()),
            ending_sequence_number: ending_seq.map(std::string::ToString::to_string),
        }
    }

    mod handle_poll_result {
        use super::*;

        #[test]
        fn test_handle_poll_result_shard_not_found() {
            let mut state = StreamState::new("arn:aws:stream:test".to_string());
            let result = state.handle_poll_result(
                "nonexistent-shard",
                Some("new-iter".to_string()),
                vec![create_record("123")],
            );

            assert!(result.is_none());
            assert_eq!(state.active.len(), 0);
            assert_eq!(state.blocked.len(), 0);
            assert_eq!(state.initializing.len(), 0);
        }

        #[test]
        fn test_handle_poll_result_updates_iterator() {
            let mut state = StreamState::new("arn:aws:stream:test".to_string());
            state.active.insert(
                "shard-1".to_string(),
                ActiveShard {
                    shard_id: "shard-1".to_string(),
                    parent_shard_id: None,
                    iterator: "old-iter".to_string(),
                    last_checkpoint: ShardCheckpoint {
                        sequence_number: String::new(),
                        parent_id: None,
                        updated_at: SystemTime::now(),
                        position: CheckpointPosition::After,
                    },
                    current_watermark: None,
                },
            );

            let result = state.handle_poll_result(
                "shard-1",
                Some("new-iter".to_string()),
                vec![create_record("123")],
            );

            assert!(result.is_some());
            let result = result.expect("Expected result to be Ok");
            assert_eq!(result.shard_id, "shard-1");
            if let PollOutcome::Records { records } = result.outcome {
                assert_eq!(records.len(), 1);
            } else {
                panic!("Expected PollOutcome::Records");
            }
            assert_eq!(result.last_checkpoint.sequence_number, "123");
            assert_eq!(result.last_checkpoint.parent_id, None);
            assert_eq!(result.last_checkpoint.position, CheckpointPosition::After);

            // Check complete state
            assert_eq!(state.active.len(), 1);
            assert_eq!(state.blocked.len(), 0);
            assert_eq!(state.initializing.len(), 0);

            let active_shard = state
                .active
                .get("shard-1")
                .expect("shard-1 should be in active");
            assert_eq!(active_shard.shard_id, "shard-1");
            assert_eq!(active_shard.parent_shard_id, None);
            assert_eq!(active_shard.iterator, "new-iter");
        }

        /// After a records poll advances `last_checkpoint`, an empty poll still
        /// reports that advanced checkpoint. A consumer that failed to convert
        /// the records must not persist the empty poll's checkpoint.
        #[test]
        fn empty_poll_after_records_reports_the_records_checkpoint() {
            let mut state = StreamState::new("arn:aws:stream:test".to_string());
            state.active.insert(
                "shard-1".to_string(),
                ActiveShard {
                    shard_id: "shard-1".to_string(),
                    parent_shard_id: None,
                    iterator: "iter-1".to_string(),
                    last_checkpoint: ShardCheckpoint {
                        sequence_number: "100".to_string(),
                        parent_id: None,
                        updated_at: SystemTime::now(),
                        position: CheckpointPosition::After,
                    },
                    current_watermark: None,
                },
            );

            let records = state
                .handle_poll_result(
                    "shard-1",
                    Some("iter-2".to_string()),
                    vec![create_record("200")],
                )
                .expect("records poll");
            assert_eq!(records.last_checkpoint.sequence_number, "200");

            let empty = state
                .handle_poll_result("shard-1", Some("iter-3".to_string()), vec![])
                .expect("empty poll");
            assert!(matches!(empty.outcome, PollOutcome::Empty));
            assert_eq!(
                empty.last_checkpoint.sequence_number, "200",
                "an empty poll must not rewind the records poll's checkpoint, so applying it would skip those records"
            );
        }

        #[test]
        fn test_handle_poll_result_removes_exhausted_shard() {
            let mut state = StreamState::new("arn:aws:stream:test".to_string());
            state.active.insert(
                "shard-1".to_string(),
                ActiveShard {
                    shard_id: "shard-1".to_string(),
                    parent_shard_id: None,
                    iterator: "iter-1".to_string(),
                    last_checkpoint: ShardCheckpoint {
                        sequence_number: String::new(),
                        parent_id: None,
                        updated_at: SystemTime::now(),
                        position: CheckpointPosition::After,
                    },
                    current_watermark: None,
                },
            );

            let result = state.handle_poll_result("shard-1", None, vec![create_record("123")]);

            assert!(result.is_some());
            let result = result.expect("Expected result to be Ok");
            assert_eq!(result.shard_id, "shard-1");
            if let PollOutcome::Records { records } = result.outcome {
                assert_eq!(records.len(), 1);
            } else {
                panic!("Expected PollOutcome::Records");
            }
            assert_eq!(result.last_checkpoint.sequence_number, "123");

            // Check complete state - shard should be removed
            assert_eq!(state.active.len(), 0);
            assert_eq!(state.blocked.len(), 0);
            assert_eq!(state.initializing.len(), 0);
            assert!(!state.active.contains_key("shard-1"));
        }

        #[test]
        fn test_handle_poll_result_empty_records_returns_none() {
            let mut state = StreamState::new("arn:aws:stream:test".to_string());
            state.active.insert(
                "shard-1".to_string(),
                ActiveShard {
                    shard_id: "shard-1".to_string(),
                    parent_shard_id: None,
                    iterator: "iter-1".to_string(),
                    last_checkpoint: ShardCheckpoint {
                        sequence_number: String::new(),
                        parent_id: None,
                        updated_at: SystemTime::now(),
                        position: CheckpointPosition::After,
                    },
                    current_watermark: None,
                },
            );

            let result = state.handle_poll_result("shard-1", Some("new-iter".to_string()), vec![]);

            assert!(result.is_some());
            if let Some(result) = result {
                assert!(matches!(result.outcome, PollOutcome::Empty));
            }

            // Iterator should still be updated even though no records
            assert_eq!(state.active.len(), 1);
            assert_eq!(state.blocked.len(), 0);
            assert_eq!(state.initializing.len(), 0);

            let active_shard = state
                .active
                .get("shard-1")
                .expect("shard-1 should be in active");
            assert_eq!(active_shard.shard_id, "shard-1");
            assert_eq!(active_shard.parent_shard_id, None);
            assert_eq!(active_shard.iterator, "new-iter");
        }

        #[test]
        fn test_handle_poll_result_missing_sequence_number_returns_none() {
            let mut state = StreamState::new("arn:aws:stream:test".to_string());
            state.active.insert(
                "shard-1".to_string(),
                ActiveShard {
                    shard_id: "shard-1".to_string(),
                    parent_shard_id: None,
                    iterator: "iter-1".to_string(),
                    last_checkpoint: ShardCheckpoint {
                        sequence_number: String::new(),
                        parent_id: None,
                        updated_at: SystemTime::now(),
                        position: CheckpointPosition::After,
                    },
                    current_watermark: None,
                },
            );

            let result = state.handle_poll_result(
                "shard-1",
                Some("new-iter".to_string()),
                vec![create_record_without_seq()],
            );

            result.expect("result");
            // When sequence number is missing, the record is still returned
            // but the checkpoint is not updated

            // State should be updated
            assert_eq!(state.active.len(), 1);
            assert_eq!(state.blocked.len(), 0);
            assert_eq!(state.initializing.len(), 0);

            let active_shard = state
                .active
                .get("shard-1")
                .expect("shard-1 should be in active");
            assert_eq!(active_shard.shard_id, "shard-1");
            assert_eq!(active_shard.parent_shard_id, None);
            assert_eq!(active_shard.iterator, "new-iter");
        }

        #[test]
        fn test_handle_poll_result_missing_dynamodb_returns_none() {
            let mut state = StreamState::new("arn:aws:stream:test".to_string());
            state.active.insert(
                "shard-1".to_string(),
                ActiveShard {
                    shard_id: "shard-1".to_string(),
                    parent_shard_id: None,
                    iterator: "iter-1".to_string(),
                    last_checkpoint: ShardCheckpoint {
                        sequence_number: String::new(),
                        parent_id: None,
                        updated_at: SystemTime::now(),
                        position: CheckpointPosition::After,
                    },
                    current_watermark: None,
                },
            );

            let result = state.handle_poll_result(
                "shard-1",
                Some("new-iter".to_string()),
                vec![create_record_without_dynamodb()],
            );

            result.expect("result");
            // When dynamodb field is missing, the record is still returned
            // but the checkpoint is not updated

            // State should be updated
            assert_eq!(state.active.len(), 1);
            assert_eq!(state.blocked.len(), 0);
            assert_eq!(state.initializing.len(), 0);
        }

        #[test]
        fn test_handle_poll_result_creates_correct_batch() {
            let mut state = StreamState::new("arn:aws:stream:test".to_string());
            state.active.insert(
                "shard-1".to_string(),
                ActiveShard {
                    shard_id: "shard-1".to_string(),
                    parent_shard_id: Some("parent-1".to_string()),
                    iterator: "iter-1".to_string(),
                    last_checkpoint: ShardCheckpoint {
                        sequence_number: String::new(),
                        parent_id: Some("parent-1".to_string()),
                        updated_at: SystemTime::now(),
                        position: CheckpointPosition::After,
                    },
                    current_watermark: None,
                },
            );

            let records = vec![
                create_record("100"),
                create_record("101"),
                create_record("102"),
            ];

            let result = state.handle_poll_result("shard-1", Some("new-iter".to_string()), records);

            assert!(result.is_some());
            let result = result.expect("Expected result to be Ok");
            assert_eq!(result.shard_id, "shard-1");
            if let PollOutcome::Records { records } = result.outcome {
                assert_eq!(records.len(), 3);
            } else {
                panic!("Expected PollOutcome::Records");
            }
            assert_eq!(result.last_checkpoint.sequence_number, "102");
            assert_eq!(
                result.last_checkpoint.parent_id,
                Some("parent-1".to_string())
            );
            assert_eq!(result.last_checkpoint.position, CheckpointPosition::After);

            // Verify complete state
            assert_eq!(state.active.len(), 1);
            assert_eq!(state.blocked.len(), 0);
            assert_eq!(state.initializing.len(), 0);

            let active_shard = state
                .active
                .get("shard-1")
                .expect("shard-1 should be in active");
            assert_eq!(active_shard.shard_id, "shard-1");
            assert_eq!(active_shard.parent_shard_id, Some("parent-1".to_string()));
            assert_eq!(active_shard.iterator, "new-iter");
        }

        #[test]
        fn test_handle_poll_result_promotes_children_on_exhaustion() {
            let mut state = StreamState::new("arn:aws:stream:test".to_string());

            // Setup parent shard
            state.active.insert(
                "parent".to_string(),
                ActiveShard {
                    shard_id: "parent".to_string(),
                    parent_shard_id: None,
                    iterator: "iter-parent".to_string(),
                    last_checkpoint: ShardCheckpoint {
                        sequence_number: String::new(),
                        parent_id: None,
                        updated_at: SystemTime::now(),
                        position: CheckpointPosition::After,
                    },
                    current_watermark: None,
                },
            );

            // Setup child shard in pending
            state.blocked.insert(
                "child".to_string(),
                BlockedShard {
                    last_checkpoint: ShardCheckpoint {
                        sequence_number: String::new(),
                        parent_id: None,
                        updated_at: SystemTime::now(),
                        position: CheckpointPosition::After,
                    },
                    shard_id: "child".to_string(),
                    parent_shard_id: Some("parent".to_string()),
                },
            );

            // Exhaust parent shard
            let result = state.handle_poll_result("parent", None, vec![create_record("100")]);

            assert!(result.is_some());
            let result = result.expect("Expected result to be Ok");
            assert_eq!(result.shard_id, "parent");
            assert_eq!(result.last_checkpoint.sequence_number, "100");

            // Verify complete state after exhaustion
            assert_eq!(state.active.len(), 0);
            assert_eq!(state.blocked.len(), 0);
            assert_eq!(state.initializing.len(), 1);

            assert!(!state.active.contains_key("parent"));
            assert!(!state.blocked.contains_key("child"));
            assert!(state.initializing.contains_key("child"));

            let child_shard = state
                .initializing
                .get("child")
                .expect("child should be in initializing");
            assert_eq!(child_shard.shard_id, "child");
            assert_eq!(child_shard.parent_shard_id, Some("parent".to_string()));
        }

        #[test]
        fn test_handle_poll_result_updates_watermark() {
            let mut state = StreamState::new("arn:aws:stream:test".to_string());

            state.active.insert(
                "shard-1".to_string(),
                ActiveShard {
                    shard_id: "shard-1".to_string(),
                    parent_shard_id: None,
                    iterator: "iter-1".to_string(),
                    last_checkpoint: ShardCheckpoint {
                        sequence_number: "99".to_string(),
                        parent_id: None,
                        updated_at: SystemTime::now(),
                        position: CheckpointPosition::After,
                    },
                    current_watermark: None,
                },
            );

            let records = vec![
                create_record_with_timestamp("100", DateTime::from_secs(1000)),
                create_record_with_timestamp("101", DateTime::from_secs(1010)), // Latest
                create_record_with_timestamp("102", DateTime::from_secs(1005)),
            ];

            let result = state.handle_poll_result("shard-1", Some("new-iter".to_string()), records);

            assert!(result.is_some());
            let result = result.expect("result");

            // Verify watermark is max timestamp (1010)
            assert!(result.current_watermark.is_some());
            let expected_watermark = datetime_to_system_time(DateTime::from_secs(1010));
            assert_eq!(
                result.current_watermark.expect("result"),
                expected_watermark
            );

            // Verify active shard state
            let shard = state.active.get("shard-1").expect("result");
            assert_eq!(shard.current_watermark.expect("result"), expected_watermark);
            assert_eq!(shard.last_checkpoint.sequence_number, "102");
        }

        #[test]
        fn test_handle_poll_result_watermark_not_updated_without_timestamps() {
            let mut state = StreamState::new("arn:aws:stream:test".to_string());

            state.active.insert(
                "shard-1".to_string(),
                ActiveShard {
                    shard_id: "shard-1".to_string(),
                    parent_shard_id: None,
                    iterator: "iter-1".to_string(),
                    last_checkpoint: ShardCheckpoint {
                        sequence_number: "99".to_string(),
                        parent_id: None,
                        updated_at: SystemTime::now(),
                        position: CheckpointPosition::After,
                    },
                    current_watermark: None,
                },
            );

            // Records without approximate_creation_date_time
            let records = vec![create_record("100")]; // Assuming this creates without timestamp

            let result = state.handle_poll_result("shard-1", Some("new-iter".to_string()), records);

            assert!(result.is_some());
            let result = result.expect("result");

            // Watermark should still be None
            assert!(result.current_watermark.is_none());

            // Checkpoint should be updated
            assert_eq!(result.last_checkpoint.sequence_number, "100");

            // Verify active shard
            let shard = state.active.get("shard-1").expect("result");
            assert!(shard.current_watermark.is_none());
        }

        #[test]
        fn test_handle_poll_result_missing_sequence_keeps_old_checkpoint() {
            let mut state = StreamState::new("arn:aws:stream:test".to_string());
            let old_checkpoint_time = SystemTime::now();

            state.active.insert(
                "shard-1".to_string(),
                ActiveShard {
                    shard_id: "shard-1".to_string(),
                    parent_shard_id: None,
                    iterator: "iter-1".to_string(),
                    last_checkpoint: ShardCheckpoint {
                        sequence_number: "99".to_string(),
                        parent_id: None,
                        updated_at: old_checkpoint_time,
                        position: CheckpointPosition::After,
                    },
                    current_watermark: None,
                },
            );

            let result = state.handle_poll_result(
                "shard-1",
                Some("new-iter".to_string()),
                vec![create_record_without_seq()],
            );

            assert!(result.is_some());
            let result = result.expect("result");

            // Checkpoint sequence should be unchanged
            assert_eq!(result.last_checkpoint.sequence_number, "99");

            // But records should still be returned
            if let PollOutcome::Records { records } = result.outcome {
                assert_eq!(records.len(), 1);
            } else {
                panic!("Expected PollOutcome::Records");
            }

            // Verify active shard kept old checkpoint
            let shard = state.active.get("shard-1").expect("result");
            assert_eq!(shard.last_checkpoint.sequence_number, "99");
        }

        #[test]
        fn test_handle_poll_result_exhausted_with_watermark() {
            let mut state = StreamState::new("arn:aws:stream:test".to_string());
            let base_time = DateTime::from_secs(2000);

            state.active.insert(
                "shard-1".to_string(),
                ActiveShard {
                    shard_id: "shard-1".to_string(),
                    parent_shard_id: None,
                    iterator: "iter-1".to_string(),
                    last_checkpoint: ShardCheckpoint {
                        sequence_number: "99".to_string(),
                        parent_id: None,
                        updated_at: SystemTime::now(),
                        position: CheckpointPosition::After,
                    },
                    current_watermark: None,
                },
            );

            let records = vec![create_record_with_timestamp("100", base_time)];

            // Shard exhausted (new_iterator = None) but has final records
            let result = state.handle_poll_result("shard-1", None, records);

            assert!(result.is_some());
            let result = result.expect("result");

            // Should have records
            if let PollOutcome::Records { records } = result.outcome {
                assert_eq!(records.len(), 1);
            } else {
                panic!("Expected PollOutcome::Records");
            }

            // Should have updated checkpoint
            assert_eq!(result.last_checkpoint.sequence_number, "100");

            // Should have watermark
            assert!(result.current_watermark.is_some());
            assert_eq!(
                result.current_watermark.expect("result"),
                datetime_to_system_time(base_time)
            );

            // Shard should be removed
            assert!(!state.active.contains_key("shard-1"));
        }

        #[test]
        fn test_handle_poll_result_exhausted_empty_records() {
            let mut state = StreamState::new("arn:aws:stream:test".to_string());
            let old_watermark = datetime_to_system_time(DateTime::from_secs(1000));

            state.active.insert(
                "shard-1".to_string(),
                ActiveShard {
                    shard_id: "shard-1".to_string(),
                    parent_shard_id: None,
                    iterator: "iter-1".to_string(),
                    last_checkpoint: ShardCheckpoint {
                        sequence_number: "99".to_string(),
                        parent_id: None,
                        updated_at: SystemTime::now(),
                        position: CheckpointPosition::After,
                    },
                    current_watermark: Some(old_watermark),
                },
            );

            // Shard exhausted with no records
            let result = state.handle_poll_result("shard-1", None, vec![]);

            assert!(result.is_some());
            let result = result.expect("result");

            // Should be empty
            assert!(matches!(result.outcome, PollOutcome::Empty));

            // Should preserve old checkpoint and watermark
            assert_eq!(result.last_checkpoint.sequence_number, "99");
            assert_eq!(result.current_watermark.expect("result"), old_watermark);

            // Shard should be removed
            assert!(!state.active.contains_key("shard-1"));
        }

        #[test]
        fn test_handle_poll_result_verifies_all_shard_fields() {
            let mut state = StreamState::new("arn:aws:stream:test".to_string());
            let base_time = DateTime::from_secs(3000);

            state.active.insert(
                "shard-1".to_string(),
                ActiveShard {
                    shard_id: "shard-1".to_string(),
                    parent_shard_id: Some("parent-1".to_string()),
                    iterator: "old-iter".to_string(),
                    last_checkpoint: ShardCheckpoint {
                        sequence_number: "50".to_string(),
                        parent_id: Some("parent-1".to_string()),
                        updated_at: SystemTime::now(),
                        position: CheckpointPosition::After,
                    },
                    current_watermark: None,
                },
            );

            let records = vec![create_record_with_timestamp("100", base_time)];
            let result = state.handle_poll_result("shard-1", Some("new-iter".to_string()), records);

            result.expect("result");

            // Verify active shard has ALL fields updated correctly
            let shard = state.active.get("shard-1").expect("shard should exist");
            assert_eq!(shard.shard_id, "shard-1");
            assert_eq!(shard.parent_shard_id, Some("parent-1".to_string()));
            assert_eq!(shard.iterator, "new-iter");
            assert_eq!(shard.last_checkpoint.sequence_number, "100");
            assert_eq!(
                shard.last_checkpoint.parent_id,
                Some("parent-1".to_string())
            );
            assert_eq!(shard.last_checkpoint.position, CheckpointPosition::After);
            assert_eq!(
                shard.current_watermark.expect("result"),
                datetime_to_system_time(base_time)
            );
        }

        // Helper function to create record with timestamp
        fn create_record_with_timestamp(seq: &str, timestamp: DateTime) -> Record {
            Record::builder()
                .dynamodb(
                    StreamRecord::builder()
                        .sequence_number(seq.to_string())
                        .approximate_creation_date_time(timestamp)
                        .build(),
                )
                .build()
        }
    }

    // ========================================
    // Tests for handle_poll_error()
    // ========================================
    mod handle_poll_error {
        use super::*;

        #[test]
        fn test_handle_poll_error_shard_not_found() {
            let mut state = StreamState::new("arn:aws:stream:test".to_string());
            let result = state.handle_poll_error("nonexistent-shard", &Error::Timeout);

            assert!(result.is_none());
        }

        #[test]
        fn test_handle_poll_error_retriable_timeout_keeps_shard_active() {
            let mut state = StreamState::new("arn:aws:stream:test".to_string());
            state.active.insert(
                "shard-1".to_string(),
                ActiveShard {
                    shard_id: "shard-1".to_string(),
                    parent_shard_id: None,
                    iterator: "iter-1".to_string(),
                    last_checkpoint: ShardCheckpoint {
                        sequence_number: "100".to_string(),
                        parent_id: None,
                        updated_at: SystemTime::now(),
                        position: CheckpointPosition::After,
                    },
                    current_watermark: None,
                },
            );

            let result = state.handle_poll_error("shard-1", &Error::Timeout);

            assert!(result.is_some());
            let poll_result = result.expect("result");
            assert_eq!(poll_result.shard_id, "shard-1");
            assert!(matches!(poll_result.outcome, PollOutcome::Failed));
            assert_eq!(poll_result.last_checkpoint.sequence_number, "100");

            // Shard should still be active
            assert!(state.active.contains_key("shard-1"));
            assert_eq!(state.initializing.len(), 0);
        }

        #[test]
        fn test_handle_poll_error_retriable_connection_failure_keeps_shard_active() {
            let mut state = StreamState::new("arn:aws:stream:test".to_string());
            state.active.insert(
                "shard-1".to_string(),
                ActiveShard {
                    shard_id: "shard-1".to_string(),
                    parent_shard_id: Some("parent".to_string()),
                    iterator: "iter-1".to_string(),
                    last_checkpoint: ShardCheckpoint {
                        sequence_number: "200".to_string(),
                        parent_id: Some("parent".to_string()),
                        updated_at: SystemTime::now(),
                        position: CheckpointPosition::After,
                    },
                    current_watermark: None,
                },
            );

            let result = state.handle_poll_error("shard-1", &Error::ConnectionFailure);

            result.expect("should be ok");
            assert!(state.active.contains_key("shard-1"));
        }

        #[test]
        fn test_handle_poll_error_retriable_throttled_keeps_shard_active() {
            let mut state = StreamState::new("arn:aws:stream:test".to_string());
            state.active.insert(
                "shard-1".to_string(),
                ActiveShard {
                    shard_id: "shard-1".to_string(),
                    parent_shard_id: None,
                    iterator: "iter-1".to_string(),
                    last_checkpoint: ShardCheckpoint {
                        sequence_number: "300".to_string(),
                        parent_id: None,
                        updated_at: SystemTime::now(),
                        position: CheckpointPosition::After,
                    },
                    current_watermark: None,
                },
            );

            let result = state.handle_poll_error("shard-1", &Error::Throttled);

            result.expect("should be ok");
            assert!(state.active.contains_key("shard-1"));
        }

        #[test]
        fn test_handle_poll_error_iterator_expired_moves_to_initializing() {
            let mut state = StreamState::new("arn:aws:stream:test".to_string());
            let checkpoint_time = SystemTime::now();
            state.active.insert(
                "shard-1".to_string(),
                ActiveShard {
                    shard_id: "shard-1".to_string(),
                    parent_shard_id: Some("parent".to_string()),
                    iterator: "old-iter".to_string(),
                    last_checkpoint: ShardCheckpoint {
                        sequence_number: "500".to_string(),
                        parent_id: Some("parent".to_string()),
                        updated_at: checkpoint_time,
                        position: CheckpointPosition::After,
                    },
                    current_watermark: Some(checkpoint_time),
                },
            );

            let result = state.handle_poll_error("shard-1", &Error::IteratorExpired);

            assert!(result.is_some());
            let poll_result = result.expect("result");
            assert_eq!(poll_result.shard_id, "shard-1");
            assert!(matches!(poll_result.outcome, PollOutcome::Failed));
            assert_eq!(poll_result.last_checkpoint.sequence_number, "500");

            // Shard should be moved to initializing
            assert!(!state.active.contains_key("shard-1"));
            assert!(state.initializing.contains_key("shard-1"));

            let init_shard = state
                .initializing
                .get("shard-1")
                .expect("shard in initializing");
            assert_eq!(init_shard.shard_id, "shard-1");
            assert_eq!(init_shard.parent_shard_id, Some("parent".to_string()));
            assert_eq!(init_shard.last_checkpoint.sequence_number, "500");
            assert_eq!(init_shard.current_watermark, Some(checkpoint_time));
        }

        #[test]
        fn test_handle_poll_error_any_error_keeps_shard_active() {
            let mut state = StreamState::new("arn:aws:stream:test".to_string());
            state.active.insert(
                "shard-1".to_string(),
                ActiveShard {
                    shard_id: "shard-1".to_string(),
                    parent_shard_id: None,
                    iterator: "iter-1".to_string(),
                    last_checkpoint: ShardCheckpoint {
                        sequence_number: "100".to_string(),
                        parent_id: None,
                        updated_at: SystemTime::now(),
                        position: CheckpointPosition::After,
                    },
                    current_watermark: None,
                },
            );

            // All errors (including previously-permanent ones) return Ok(PollOutcome::Failed)
            // so the shard stays active and is retried on the next iteration.
            let result = state.handle_poll_error("shard-1", &Error::StreamBeyondRetention);

            assert!(result.is_some());
            assert!(matches!(
                result.expect("result").outcome,
                PollOutcome::Failed
            ));
            assert!(state.active.contains_key("shard-1"));
        }

        #[test]
        fn test_handle_poll_error_preserves_watermark_in_result() {
            let mut state = StreamState::new("arn:aws:stream:test".to_string());
            let watermark = SystemTime::now();
            state.active.insert(
                "shard-1".to_string(),
                ActiveShard {
                    shard_id: "shard-1".to_string(),
                    parent_shard_id: None,
                    iterator: "iter-1".to_string(),
                    last_checkpoint: ShardCheckpoint {
                        sequence_number: "100".to_string(),
                        parent_id: None,
                        updated_at: SystemTime::now(),
                        position: CheckpointPosition::After,
                    },
                    current_watermark: Some(watermark),
                },
            );

            let result = state.handle_poll_error("shard-1", &Error::Timeout);

            assert!(result.is_some());
            let poll_result = result.expect("result");
            assert_eq!(poll_result.current_watermark, Some(watermark));
        }
    }

    // ========================================
    // Tests for reinitialize_shard_with_checkpoint()
    // ========================================
    mod reinitialize_shard {
        use super::*;

        #[test]
        fn test_reinitialize_active_shard() {
            let mut state = StreamState::new("arn:aws:stream:test".to_string());
            let checkpoint_time = SystemTime::now();
            let watermark = SystemTime::now();

            state.active.insert(
                "shard-1".to_string(),
                ActiveShard {
                    shard_id: "shard-1".to_string(),
                    parent_shard_id: Some("parent".to_string()),
                    iterator: "old-iter".to_string(),
                    last_checkpoint: ShardCheckpoint {
                        sequence_number: "12345".to_string(),
                        parent_id: Some("parent".to_string()),
                        updated_at: checkpoint_time,
                        position: CheckpointPosition::After,
                    },
                    current_watermark: Some(watermark),
                },
            );

            state.reinitialize_shard_with_checkpoint("shard-1");

            // Shard should be moved from active to initializing
            assert!(!state.active.contains_key("shard-1"));
            assert!(state.initializing.contains_key("shard-1"));

            let init_shard = state
                .initializing
                .get("shard-1")
                .expect("shard in initializing");
            assert_eq!(init_shard.shard_id, "shard-1");
            assert_eq!(init_shard.parent_shard_id, Some("parent".to_string()));
            assert_eq!(init_shard.last_checkpoint.sequence_number, "12345");
            assert_eq!(
                init_shard.last_checkpoint.position,
                CheckpointPosition::After
            );
            assert_eq!(init_shard.current_watermark, Some(watermark));
        }

        #[test]
        fn test_checkpoint_keeps_a_shard_whose_reinitialization_failed() {
            let mut state = StreamState::new("arn:aws:stream:test".to_string());
            let after = |seq: &str, parent: Option<&str>| ShardCheckpoint {
                sequence_number: seq.to_string(),
                parent_id: parent.map(str::to_string),
                updated_at: SystemTime::now(),
                position: CheckpointPosition::After,
            };
            state.active.insert(
                "shard-1".to_string(),
                ActiveShard {
                    shard_id: "shard-1".to_string(),
                    parent_shard_id: None,
                    iterator: "expired-iter".to_string(),
                    last_checkpoint: after("100", None),
                    current_watermark: None,
                },
            );
            state.blocked.insert(
                "shard-2".to_string(),
                BlockedShard {
                    shard_id: "shard-2".to_string(),
                    parent_shard_id: Some("shard-1".to_string()),
                    last_checkpoint: after("200", Some("shard-1")),
                },
            );
            // The iterator expired; the request for a new one then fails, so
            // the shard is not polled this round.
            state.reinitialize_shard_with_checkpoint("shard-1");
            let mut checkpoint = Checkpoint {
                shards: HashMap::new(),
            };

            state.add_initializing_checkpoints(&mut checkpoint);

            let shards: Vec<(&str, &str)> = checkpoint
                .shards
                .iter()
                .map(|(id, c)| (id.as_str(), c.sequence_number.as_str()))
                .collect();
            assert_eq!(
                shards,
                vec![("shard-1", "100")],
                "the waiting shard resumes from its own checkpoint, and its blocked child stays out"
            );
        }

        #[test]
        fn test_polled_checkpoint_wins_over_initializing() {
            let mut state = StreamState::new("arn:aws:stream:test".to_string());
            state.initializing.insert(
                "shard-1".to_string(),
                InitializingShard {
                    shard_id: "shard-1".to_string(),
                    parent_shard_id: None,
                    last_checkpoint: ShardCheckpoint {
                        sequence_number: "100".to_string(),
                        parent_id: None,
                        updated_at: SystemTime::now(),
                        position: CheckpointPosition::At,
                    },
                    current_watermark: None,
                },
            );
            let polled = ShardCheckpoint {
                sequence_number: "150".to_string(),
                parent_id: None,
                updated_at: SystemTime::now(),
                position: CheckpointPosition::After,
            };
            let mut checkpoint = Checkpoint {
                shards: HashMap::from([("shard-1".to_string(), polled.clone())]),
            };

            state.add_initializing_checkpoints(&mut checkpoint);

            assert_eq!(checkpoint.shards.get("shard-1"), Some(&polled));
        }

        #[test]
        fn test_reinitialize_nonexistent_shard_does_nothing() {
            let mut state = StreamState::new("arn:aws:stream:test".to_string());

            state.reinitialize_shard_with_checkpoint("nonexistent");

            assert!(state.active.is_empty());
            assert!(state.initializing.is_empty());
        }

        #[test]
        fn test_reinitialize_preserves_other_shards() {
            let mut state = StreamState::new("arn:aws:stream:test".to_string());

            state.active.insert(
                "shard-1".to_string(),
                ActiveShard {
                    shard_id: "shard-1".to_string(),
                    parent_shard_id: None,
                    iterator: "iter-1".to_string(),
                    last_checkpoint: ShardCheckpoint {
                        sequence_number: "100".to_string(),
                        parent_id: None,
                        updated_at: SystemTime::now(),
                        position: CheckpointPosition::After,
                    },
                    current_watermark: None,
                },
            );
            state.active.insert(
                "shard-2".to_string(),
                ActiveShard {
                    shard_id: "shard-2".to_string(),
                    parent_shard_id: None,
                    iterator: "iter-2".to_string(),
                    last_checkpoint: ShardCheckpoint {
                        sequence_number: "200".to_string(),
                        parent_id: None,
                        updated_at: SystemTime::now(),
                        position: CheckpointPosition::After,
                    },
                    current_watermark: None,
                },
            );

            state.reinitialize_shard_with_checkpoint("shard-1");

            // shard-1 should be in initializing
            assert!(!state.active.contains_key("shard-1"));
            assert!(state.initializing.contains_key("shard-1"));

            // shard-2 should still be active
            assert!(state.active.contains_key("shard-2"));
            assert!(!state.initializing.contains_key("shard-2"));
        }
    }

    // ========================================
    // Tests for add_discovered()
    // ========================================
    mod add_discovered {
        use super::*;
        #[test]
        fn test_add_discovered_empty_list() {
            let mut state = StreamState::new("arn:aws:stream:test".to_string());
            state.add_discovered(&[]);

            assert_eq!(state.active.len(), 0);
            assert_eq!(state.blocked.len(), 0);
            assert_eq!(state.initializing.len(), 0);
            assert!(state.active.is_empty());
            assert!(state.blocked.is_empty());
            assert!(state.initializing.is_empty());
        }

        #[test]
        fn test_add_discovered_open_shard_without_parent() {
            let mut state = StreamState::new("arn:aws:stream:test".to_string());
            let shards = vec![create_api_shard("shard-1", None, None)];

            state.add_discovered(&shards);

            assert_eq!(state.active.len(), 0);
            assert_eq!(state.blocked.len(), 0);
            assert_eq!(state.initializing.len(), 1);

            assert!(!state.active.contains_key("shard-1"));
            assert!(!state.blocked.contains_key("shard-1"));
            assert!(state.initializing.contains_key("shard-1"));

            let shard = state
                .initializing
                .get("shard-1")
                .expect("shard-1 should be in initializing");
            assert_eq!(shard.shard_id, "shard-1");
            assert_eq!(shard.parent_shard_id, None);
        }

        #[test]
        fn test_add_discovered_closed_shard_without_parent() {
            let mut state = StreamState::new("arn:aws:stream:test".to_string());
            let shards = vec![create_api_shard("shard-1", None, Some("999"))];

            state.add_discovered(&shards);

            // Closed shards are ignored
            assert_eq!(state.active.len(), 0);
            assert_eq!(state.blocked.len(), 0);
            assert_eq!(state.initializing.len(), 1);

            let shard = state
                .initializing
                .get("shard-1")
                .expect("shard-1 should be in initializing");
            assert_eq!(shard.shard_id, "shard-1");
            assert_eq!(shard.parent_shard_id, None);
            assert_eq!(shard.last_checkpoint.sequence_number, "0");
            assert_eq!(shard.last_checkpoint.parent_id, None);
            assert_eq!(shard.last_checkpoint.position, CheckpointPosition::At);
            assert!(!state.blocked.contains_key("shard-1"));
            assert!(!state.active.contains_key("shard-1"));
        }

        #[test]
        fn test_add_discovered_child_with_active_parent() {
            let mut state = StreamState::new("arn:aws:stream:test".to_string());

            // Add parent to active
            state.active.insert(
                "parent".to_string(),
                ActiveShard {
                    shard_id: "parent".to_string(),
                    parent_shard_id: None,
                    iterator: "iter".to_string(),
                    last_checkpoint: ShardCheckpoint {
                        sequence_number: String::new(),
                        parent_id: None,
                        updated_at: SystemTime::now(),
                        position: CheckpointPosition::After,
                    },
                    current_watermark: None,
                },
            );

            let shards = vec![create_api_shard("child", Some("parent"), None)];
            state.add_discovered(&shards);

            assert_eq!(state.active.len(), 1);
            assert_eq!(state.blocked.len(), 1);
            assert_eq!(state.initializing.len(), 0);

            assert!(state.active.contains_key("parent"));
            assert!(state.blocked.contains_key("child"));
            assert!(!state.initializing.contains_key("child"));

            let child = state
                .blocked
                .get("child")
                .expect("child should be in pending");
            assert_eq!(child.shard_id, "child");
            assert_eq!(child.parent_shard_id, Some("parent".to_string()));
            assert_eq!(child.last_checkpoint.sequence_number, "0");
            assert_eq!(child.last_checkpoint.parent_id, Some("parent".to_string()));
            assert_eq!(child.last_checkpoint.position, CheckpointPosition::At);
        }

        #[test]
        fn test_add_discovered_child_with_pending_parent() {
            let mut state = StreamState::new("arn:aws:stream:test".to_string());

            // Add parent to pending
            state.blocked.insert(
                "parent".to_string(),
                BlockedShard {
                    last_checkpoint: ShardCheckpoint {
                        sequence_number: String::new(),
                        parent_id: None,
                        updated_at: SystemTime::now(),
                        position: CheckpointPosition::After,
                    },
                    shard_id: "parent".to_string(),
                    parent_shard_id: None,
                },
            );

            let shards = vec![create_api_shard("child", Some("parent"), None)];
            state.add_discovered(&shards);

            assert_eq!(state.active.len(), 0);
            assert_eq!(state.blocked.len(), 2);
            assert_eq!(state.initializing.len(), 0);

            assert!(state.blocked.contains_key("parent"));
            assert!(state.blocked.contains_key("child"));
            assert!(!state.initializing.contains_key("child"));

            let child = state
                .blocked
                .get("child")
                .expect("child should be in pending");
            assert_eq!(child.shard_id, "child");
            assert_eq!(child.parent_shard_id, Some("parent".to_string()));
            assert_eq!(child.last_checkpoint.sequence_number, "0");
            assert_eq!(child.last_checkpoint.parent_id, Some("parent".to_string()));
            assert_eq!(child.last_checkpoint.position, CheckpointPosition::At);
        }

        #[test]
        fn test_add_discovered_child_with_initializing_parent() {
            let mut state = StreamState::new("arn:aws:stream:test".to_string());

            // Add parent to initializing
            state.initializing.insert(
                "parent".to_string(),
                InitializingShard {
                    shard_id: "parent".to_string(),
                    parent_shard_id: None,
                    last_checkpoint: ShardCheckpoint {
                        sequence_number: String::new(),
                        parent_id: None,
                        updated_at: SystemTime::now(),
                        position: CheckpointPosition::After,
                    },
                    current_watermark: None,
                },
            );

            let shards = vec![create_api_shard("child", Some("parent"), None)];
            state.add_discovered(&shards);

            assert_eq!(state.active.len(), 0);
            assert_eq!(state.blocked.len(), 1);
            assert_eq!(state.initializing.len(), 1);

            assert!(state.initializing.contains_key("parent"));
            assert!(state.blocked.contains_key("child"));
            assert!(!state.initializing.contains_key("child"));

            let child = state
                .blocked
                .get("child")
                .expect("child should be in pending");
            assert_eq!(child.shard_id, "child");
            assert_eq!(child.parent_shard_id, Some("parent".to_string()));
            assert_eq!(child.last_checkpoint.sequence_number, "0");
            assert_eq!(child.last_checkpoint.parent_id, Some("parent".to_string()));
            assert_eq!(child.last_checkpoint.position, CheckpointPosition::At);
        }

        #[test]
        fn test_add_discovered_ignores_existing_active_shard() {
            let mut state = StreamState::new("arn:aws:stream:test".to_string());
            state.historical.insert(
                "shard-1".to_string(),
                HistoricalShard {
                    shard_id: "shard-1".to_string(),
                    parent_shard_id: None,
                    created_at: SystemTime::now(),
                },
            );

            state.active.insert(
                "shard-1".to_string(),
                ActiveShard {
                    shard_id: "shard-1".to_string(),
                    parent_shard_id: None,
                    iterator: "original-iter".to_string(),
                    last_checkpoint: ShardCheckpoint {
                        sequence_number: String::new(),
                        parent_id: None,
                        updated_at: SystemTime::now(),
                        position: CheckpointPosition::After,
                    },
                    current_watermark: None,
                },
            );

            let shards = vec![create_api_shard("shard-1", None, None)];
            state.add_discovered(&shards);

            // Should not change existing active shard
            assert_eq!(state.active.len(), 1);
            assert_eq!(state.blocked.len(), 0);
            assert_eq!(state.initializing.len(), 0);

            assert!(state.active.contains_key("shard-1"));
            assert!(!state.blocked.contains_key("shard-1"));
            assert!(!state.initializing.contains_key("shard-1"));

            let active_shard = state
                .active
                .get("shard-1")
                .expect("shard-1 should be in active");
            assert_eq!(active_shard.shard_id, "shard-1");
            assert_eq!(active_shard.parent_shard_id, None);
            assert_eq!(active_shard.iterator, "original-iter");
        }

        #[test]
        fn test_add_discovered_ignores_existing_pending_shard() {
            let mut state = StreamState::new("arn:aws:stream:test".to_string());
            state.historical.insert(
                "shard-1".to_string(),
                HistoricalShard {
                    shard_id: "shard-1".to_string(),
                    parent_shard_id: None,
                    created_at: SystemTime::now(),
                },
            );

            state.blocked.insert(
                "shard-1".to_string(),
                BlockedShard {
                    last_checkpoint: ShardCheckpoint {
                        sequence_number: String::new(),
                        parent_id: None,
                        updated_at: SystemTime::now(),
                        position: CheckpointPosition::After,
                    },
                    shard_id: "shard-1".to_string(),
                    parent_shard_id: None,
                },
            );

            let shards = vec![create_api_shard("shard-1", None, None)];
            state.add_discovered(&shards);

            assert_eq!(state.active.len(), 0);
            assert_eq!(state.blocked.len(), 1);
            assert_eq!(state.initializing.len(), 0);

            assert!(!state.active.contains_key("shard-1"));
            assert!(state.blocked.contains_key("shard-1"));
            assert!(!state.initializing.contains_key("shard-1"));

            let shard = state
                .blocked
                .get("shard-1")
                .expect("shard-1 should be in pending");
            assert_eq!(shard.shard_id, "shard-1");
            assert_eq!(shard.parent_shard_id, None);
        }

        #[test]
        fn test_add_discovered_ignores_existing_initializing_shard() {
            let mut state = StreamState::new("arn:aws:stream:test".to_string());
            state.historical.insert(
                "shard-1".to_string(),
                HistoricalShard {
                    shard_id: "shard-1".to_string(),
                    parent_shard_id: None,
                    created_at: SystemTime::now(),
                },
            );

            state.initializing.insert(
                "shard-1".to_string(),
                InitializingShard {
                    shard_id: "shard-1".to_string(),
                    parent_shard_id: None,
                    last_checkpoint: ShardCheckpoint {
                        sequence_number: String::new(),
                        parent_id: None,
                        updated_at: SystemTime::now(),
                        position: CheckpointPosition::After,
                    },
                    current_watermark: None,
                },
            );

            let shards = vec![create_api_shard("shard-1", None, None)];
            state.add_discovered(&shards);

            assert_eq!(state.active.len(), 0);
            assert_eq!(state.blocked.len(), 0);
            assert_eq!(state.initializing.len(), 1);

            assert!(!state.active.contains_key("shard-1"));
            assert!(!state.blocked.contains_key("shard-1"));
            assert!(state.initializing.contains_key("shard-1"));

            let shard = state
                .initializing
                .get("shard-1")
                .expect("shard-1 should be in initializing");
            assert_eq!(shard.shard_id, "shard-1");
            assert_eq!(shard.parent_shard_id, None);
        }

        #[test]
        fn test_add_discovered_multiple_shards_mixed_states() {
            let mut state = StreamState::new("arn:aws:stream:test".to_string());

            state.active.insert(
                "parent-1".to_string(),
                ActiveShard {
                    shard_id: "parent-1".to_string(),
                    parent_shard_id: None,
                    iterator: "iter".to_string(),
                    last_checkpoint: ShardCheckpoint {
                        sequence_number: String::new(),
                        parent_id: None,
                        updated_at: SystemTime::now(),
                        position: CheckpointPosition::After,
                    },
                    current_watermark: None,
                },
            );

            let shards = vec![
                create_api_shard("root-1", None, None), // Should go to initializing
                create_api_shard("root-2", None, Some("999")), // Shouldgo to initializing
                create_api_shard("child-1", Some("parent-1"), None), // Should go to pending
                create_api_shard("child-2", Some("nonexistent"), None), // Should go to initializing
            ];

            state.add_discovered(&shards);

            assert_eq!(state.active.len(), 1);
            assert_eq!(state.blocked.len(), 1);
            assert_eq!(state.initializing.len(), 3);

            // root-1: open shard without parent
            assert!(state.initializing.contains_key("root-1"));
            let root1 = state
                .initializing
                .get("root-1")
                .expect("root-1 should be in initializing");
            assert_eq!(root1.shard_id, "root-1");
            assert_eq!(root1.parent_shard_id, None);

            // root-2: open shard without parent
            assert!(state.initializing.contains_key("root-2"));
            let root2 = state
                .initializing
                .get("root-2")
                .expect("root-2 should be in initializing");
            assert_eq!(root2.shard_id, "root-2");
            assert_eq!(root2.parent_shard_id, None);

            // child-1: blocked by active parent
            assert!(state.blocked.contains_key("child-1"));
            let child1 = state
                .blocked
                .get("child-1")
                .expect("child-1 should be in pending");
            assert_eq!(child1.shard_id, "child-1");
            assert_eq!(child1.parent_shard_id, Some("parent-1".to_string()));
            assert_eq!(child1.last_checkpoint.sequence_number, "0");
            assert_eq!(
                child1.last_checkpoint.parent_id,
                Some("parent-1".to_string())
            );
            assert_eq!(child1.last_checkpoint.position, CheckpointPosition::At);

            // child-2: parent doesn't exist, not blocked
            assert!(state.initializing.contains_key("child-2"));
            let child2 = state
                .initializing
                .get("child-2")
                .expect("child-2 should be in initializing");
            assert_eq!(child2.shard_id, "child-2");
            assert_eq!(child2.parent_shard_id, Some("nonexistent".to_string()));

            // parent-1 should still be active
            assert!(state.active.contains_key("parent-1"));
        }
    }

    #[test]
    fn test_ancestor_not_detected_after_child_expires() {
        let mut state = StreamState::new("test-stream".to_string());

        state.historical.insert(
            "shard-A".to_string(),
            HistoricalShard {
                shard_id: "shard-A".to_string(),
                parent_shard_id: None,
                created_at: SystemTime::now(),
            },
        );
        state.historical.insert(
            "shard-B".to_string(),
            HistoricalShard {
                shard_id: "shard-B".to_string(),
                parent_shard_id: Some("shard-A".to_string()),
                created_at: SystemTime::now(),
            },
        );

        // Shard-B (child) is active, has parent Shard-A (ancestor)
        state.active.insert(
            "shard-B".to_string(),
            ActiveShard {
                shard_id: "shard-B".to_string(),
                parent_shard_id: Some("shard-A".to_string()),
                iterator: "iter-B".to_string(),
                last_checkpoint: ShardCheckpoint {
                    sequence_number: "200".to_string(),
                    parent_id: Some("shard-A".to_string()),
                    updated_at: SystemTime::now(),
                    position: CheckpointPosition::After,
                },
                current_watermark: None,
            },
        );

        // Shard-B expires - handle_poll_result with None iterator removes it and adds to expired
        state
            .handle_poll_result("shard-B", None, vec![])
            .expect("result");

        // Discovery returns both shard-A and shard-B
        let discovered = vec![
            create_api_shard("shard-A", None, Some("100")),
            create_api_shard("shard-A", None, Some("100")),
        ];

        state.add_discovered(&discovered);

        assert!(
            !state.initializing.contains_key("shard-A"),
            "shard-A is an ancestor of expired shard-B and should be skipped"
        );
        assert!(
            !state.initializing.contains_key("shard-B"),
            "shard-A is an ancestor of expired shard-B and should be skipped"
        );
    }

    mod mark_active {
        use super::*;

        #[test]
        fn test_mark_active_moves_from_initializing_to_active() {
            let mut state = StreamState::new("arn:aws:stream:test".to_string());

            state.initializing.insert(
                "shard-1".to_string(),
                InitializingShard {
                    last_checkpoint: ShardCheckpoint {
                        sequence_number: String::new(),
                        parent_id: None,
                        updated_at: SystemTime::now(),
                        position: CheckpointPosition::After,
                    },
                    shard_id: "shard-1".to_string(),
                    parent_shard_id: Some("parent".to_string()),
                    current_watermark: None,
                },
            );

            state.mark_active("shard-1".to_string(), "iterator-1".to_string());

            assert_eq!(state.active.len(), 1);
            assert_eq!(state.blocked.len(), 0);
            assert_eq!(state.initializing.len(), 0);

            assert!(!state.initializing.contains_key("shard-1"));
            assert!(!state.blocked.contains_key("shard-1"));
            assert!(state.active.contains_key("shard-1"));

            let active_shard = state
                .active
                .get("shard-1")
                .expect("shard-1 should be in active");
            assert_eq!(active_shard.shard_id, "shard-1");
            assert_eq!(active_shard.parent_shard_id, Some("parent".to_string()));
            assert_eq!(active_shard.iterator, "iterator-1");
        }

        #[test]
        fn test_mark_active_without_parent() {
            let mut state = StreamState::new("arn:aws:stream:test".to_string());

            state.initializing.insert(
                "shard-1".to_string(),
                InitializingShard {
                    last_checkpoint: ShardCheckpoint {
                        sequence_number: String::new(),
                        parent_id: None,
                        updated_at: SystemTime::now(),
                        position: CheckpointPosition::After,
                    },
                    shard_id: "shard-1".to_string(),
                    parent_shard_id: None,
                    current_watermark: None,
                },
            );

            state.mark_active("shard-1".to_string(), "iterator-1".to_string());

            assert_eq!(state.active.len(), 1);
            assert_eq!(state.blocked.len(), 0);
            assert_eq!(state.initializing.len(), 0);

            assert!(state.active.contains_key("shard-1"));
            let active_shard = state
                .active
                .get("shard-1")
                .expect("shard-1 should be in active");
            assert_eq!(active_shard.shard_id, "shard-1");
            assert_eq!(active_shard.parent_shard_id, None);
            assert_eq!(active_shard.iterator, "iterator-1");
        }

        #[test]
        fn test_mark_active_nonexistent_shard_does_nothing() {
            let mut state = StreamState::new("arn:aws:stream:test".to_string());

            state.mark_active("nonexistent".to_string(), "iterator-1".to_string());

            assert_eq!(state.active.len(), 0);
            assert_eq!(state.blocked.len(), 0);
            assert_eq!(state.initializing.len(), 0);

            assert!(!state.active.contains_key("nonexistent"));
            assert!(!state.blocked.contains_key("nonexistent"));
            assert!(!state.initializing.contains_key("nonexistent"));
        }

        #[test]
        fn test_mark_active_from_pending_does_nothing() {
            let mut state = StreamState::new("arn:aws:stream:test".to_string());

            state.blocked.insert(
                "shard-1".to_string(),
                BlockedShard {
                    last_checkpoint: ShardCheckpoint {
                        sequence_number: String::new(),
                        parent_id: None,
                        updated_at: SystemTime::now(),
                        position: CheckpointPosition::After,
                    },
                    shard_id: "shard-1".to_string(),
                    parent_shard_id: None,
                },
            );

            state.mark_active("shard-1".to_string(), "iterator-1".to_string());

            assert_eq!(state.active.len(), 0);
            assert_eq!(state.blocked.len(), 1);
            assert_eq!(state.initializing.len(), 0);

            assert!(!state.active.contains_key("shard-1"));
            assert!(state.blocked.contains_key("shard-1"));
            assert!(!state.initializing.contains_key("shard-1"));

            let shard = state
                .blocked
                .get("shard-1")
                .expect("shard-1 should be in pending");
            assert_eq!(shard.shard_id, "shard-1");
            assert_eq!(shard.parent_shard_id, None);
        }

        #[test]
        fn test_mark_active_multiple_shards() {
            let mut state = StreamState::new("arn:aws:stream:test".to_string());

            state.initializing.insert(
                "shard-1".to_string(),
                InitializingShard {
                    last_checkpoint: ShardCheckpoint {
                        sequence_number: String::new(),
                        parent_id: None,
                        updated_at: SystemTime::now(),
                        position: CheckpointPosition::After,
                    },
                    shard_id: "shard-1".to_string(),
                    parent_shard_id: None,
                    current_watermark: None,
                },
            );
            state.initializing.insert(
                "shard-2".to_string(),
                InitializingShard {
                    last_checkpoint: ShardCheckpoint {
                        sequence_number: String::new(),
                        parent_id: None,
                        updated_at: SystemTime::now(),
                        position: CheckpointPosition::After,
                    },
                    shard_id: "shard-2".to_string(),
                    parent_shard_id: Some("parent".to_string()),
                    current_watermark: None,
                },
            );

            state.mark_active("shard-1".to_string(), "iter-1".to_string());
            state.mark_active("shard-2".to_string(), "iter-2".to_string());

            assert_eq!(state.active.len(), 2);
            assert_eq!(state.blocked.len(), 0);
            assert_eq!(state.initializing.len(), 0);

            let shard1 = state
                .active
                .get("shard-1")
                .expect("shard-1 should be in active");
            assert_eq!(shard1.shard_id, "shard-1");
            assert_eq!(shard1.parent_shard_id, None);
            assert_eq!(shard1.iterator, "iter-1");

            let shard2 = state
                .active
                .get("shard-2")
                .expect("shard-2 should be in active");
            assert_eq!(shard2.shard_id, "shard-2");
            assert_eq!(shard2.parent_shard_id, Some("parent".to_string()));
            assert_eq!(shard2.iterator, "iter-2");
        }
    }

    mod promote_children {
        use super::*;

        #[test]
        fn test_promote_children_single_child() {
            let mut state = StreamState::new("arn:aws:stream:test".to_string());

            state.blocked.insert(
                "child".to_string(),
                BlockedShard {
                    last_checkpoint: ShardCheckpoint {
                        sequence_number: String::new(),
                        parent_id: None,
                        updated_at: SystemTime::now(),
                        position: CheckpointPosition::After,
                    },
                    shard_id: "child".to_string(),
                    parent_shard_id: Some("parent".to_string()),
                },
            );

            state.promote_children("parent");

            assert_eq!(state.active.len(), 0);
            assert_eq!(state.blocked.len(), 0);
            assert_eq!(state.initializing.len(), 1);

            assert!(!state.blocked.contains_key("child"));
            assert!(state.initializing.contains_key("child"));

            let child = state
                .initializing
                .get("child")
                .expect("child should be in initializing");
            assert_eq!(child.shard_id, "child");
            assert_eq!(child.parent_shard_id, Some("parent".to_string()));
        }

        #[test]
        fn test_promote_children_multiple_children() {
            let mut state = StreamState::new("arn:aws:stream:test".to_string());

            state.blocked.insert(
                "child-1".to_string(),
                BlockedShard {
                    last_checkpoint: ShardCheckpoint {
                        sequence_number: String::new(),
                        parent_id: None,
                        updated_at: SystemTime::now(),
                        position: CheckpointPosition::After,
                    },
                    shard_id: "child-1".to_string(),
                    parent_shard_id: Some("parent".to_string()),
                },
            );
            state.blocked.insert(
                "child-2".to_string(),
                BlockedShard {
                    last_checkpoint: ShardCheckpoint {
                        sequence_number: String::new(),
                        parent_id: None,
                        updated_at: SystemTime::now(),
                        position: CheckpointPosition::After,
                    },
                    shard_id: "child-2".to_string(),
                    parent_shard_id: Some("parent".to_string()),
                },
            );
            state.blocked.insert(
                "other-child".to_string(),
                BlockedShard {
                    last_checkpoint: ShardCheckpoint {
                        sequence_number: String::new(),
                        parent_id: None,
                        updated_at: SystemTime::now(),
                        position: CheckpointPosition::After,
                    },
                    shard_id: "other-child".to_string(),
                    parent_shard_id: Some("other-parent".to_string()),
                },
            );

            state.promote_children("parent");

            assert_eq!(state.active.len(), 0);
            assert_eq!(state.blocked.len(), 1);
            assert_eq!(state.initializing.len(), 2);

            assert!(!state.blocked.contains_key("child-1"));
            assert!(!state.blocked.contains_key("child-2"));
            assert!(state.initializing.contains_key("child-1"));
            assert!(state.initializing.contains_key("child-2"));

            // Other child should remain pending
            assert!(state.blocked.contains_key("other-child"));

            let child1 = state
                .initializing
                .get("child-1")
                .expect("child-1 should be in initializing");
            assert_eq!(child1.shard_id, "child-1");
            assert_eq!(child1.parent_shard_id, Some("parent".to_string()));

            let child2 = state
                .initializing
                .get("child-2")
                .expect("child-2 should be in initializing");
            assert_eq!(child2.shard_id, "child-2");
            assert_eq!(child2.parent_shard_id, Some("parent".to_string()));

            let other_child = state
                .blocked
                .get("other-child")
                .expect("other-child should be in pending");
            assert_eq!(other_child.shard_id, "other-child");
            assert_eq!(
                other_child.parent_shard_id,
                Some("other-parent".to_string())
            );
        }

        #[test]
        fn test_promote_children_no_children() {
            let mut state = StreamState::new("arn:aws:stream:test".to_string());

            state.blocked.insert(
                "unrelated".to_string(),
                BlockedShard {
                    last_checkpoint: ShardCheckpoint {
                        sequence_number: String::new(),
                        parent_id: None,
                        updated_at: SystemTime::now(),
                        position: CheckpointPosition::After,
                    },
                    shard_id: "unrelated".to_string(),
                    parent_shard_id: Some("other-parent".to_string()),
                },
            );

            state.promote_children("parent");

            assert_eq!(state.active.len(), 0);
            assert_eq!(state.blocked.len(), 1);
            assert_eq!(state.initializing.len(), 0);

            assert!(state.blocked.contains_key("unrelated"));
            assert!(!state.initializing.contains_key("unrelated"));

            let unrelated = state
                .blocked
                .get("unrelated")
                .expect("unrelated should be in pending");
            assert_eq!(unrelated.shard_id, "unrelated");
            assert_eq!(unrelated.parent_shard_id, Some("other-parent".to_string()));
        }

        #[test]
        fn test_promote_children_with_grandparent_blocking() {
            let mut state = StreamState::new("arn:aws:stream:test".to_string());

            // Grandparent is still active
            state.active.insert(
                "grandparent".to_string(),
                ActiveShard {
                    shard_id: "grandparent".to_string(),
                    parent_shard_id: None,
                    iterator: "iter".to_string(),
                    last_checkpoint: ShardCheckpoint {
                        sequence_number: String::new(),
                        parent_id: None,
                        updated_at: SystemTime::now(),
                        position: CheckpointPosition::After,
                    },
                    current_watermark: None,
                },
            );

            // Child pending on grandparent (not on parent that we're promoting from)
            state.blocked.insert(
                "child".to_string(),
                BlockedShard {
                    last_checkpoint: ShardCheckpoint {
                        sequence_number: String::new(),
                        parent_id: None,
                        updated_at: SystemTime::now(),
                        position: CheckpointPosition::After,
                    },
                    shard_id: "child".to_string(),
                    parent_shard_id: Some("grandparent".to_string()),
                },
            );

            // Try to promote children of "parent" - but child belongs to grandparent
            state.promote_children("parent");

            assert_eq!(state.active.len(), 1);
            assert_eq!(state.blocked.len(), 1);
            assert_eq!(state.initializing.len(), 0);

            // Child should remain pending because it doesn't belong to "parent"
            assert!(state.blocked.contains_key("child"));
            assert!(!state.initializing.contains_key("child"));
            assert!(state.active.contains_key("grandparent"));

            let child = state
                .blocked
                .get("child")
                .expect("child should be in pending");
            assert_eq!(child.shard_id, "child");
            assert_eq!(child.parent_shard_id, Some("grandparent".to_string()));
        }
    }

    mod try_move_to_initializing {
        use super::*;

        #[test]
        fn test_try_move_to_initializing_not_blocked() {
            let mut state = StreamState::new("arn:aws:stream:test".to_string());

            let shard = BlockedShard {
                last_checkpoint: ShardCheckpoint {
                    sequence_number: String::new(),
                    parent_id: None,
                    updated_at: SystemTime::now(),
                    position: CheckpointPosition::After,
                },
                shard_id: "shard-1".to_string(),
                parent_shard_id: None,
            };

            state.try_move_to_initializing("shard-1", shard);

            assert_eq!(state.active.len(), 0);
            assert_eq!(state.blocked.len(), 0);
            assert_eq!(state.initializing.len(), 1);

            assert!(state.initializing.contains_key("shard-1"));
            assert!(!state.blocked.contains_key("shard-1"));
            assert!(!state.active.contains_key("shard-1"));

            let shard = state
                .initializing
                .get("shard-1")
                .expect("shard-1 should be in initializing");
            assert_eq!(shard.shard_id, "shard-1");
            assert_eq!(shard.parent_shard_id, None);
        }

        #[test]
        fn test_try_move_to_initializing_blocked_by_active_parent() {
            let mut state = StreamState::new("arn:aws:stream:test".to_string());

            state.active.insert(
                "parent".to_string(),
                ActiveShard {
                    shard_id: "parent".to_string(),
                    parent_shard_id: None,
                    iterator: "iter".to_string(),
                    last_checkpoint: ShardCheckpoint {
                        sequence_number: String::new(),
                        parent_id: None,
                        updated_at: SystemTime::now(),
                        position: CheckpointPosition::After,
                    },
                    current_watermark: None,
                },
            );

            let shard = BlockedShard {
                last_checkpoint: ShardCheckpoint {
                    sequence_number: String::new(),
                    parent_id: None,
                    updated_at: SystemTime::now(),
                    position: CheckpointPosition::After,
                },
                shard_id: "child".to_string(),
                parent_shard_id: Some("parent".to_string()),
            };

            state.try_move_to_initializing("child", shard);

            assert_eq!(state.active.len(), 1);
            assert_eq!(state.blocked.len(), 1);
            assert_eq!(state.initializing.len(), 0);

            assert!(!state.initializing.contains_key("child"));
            assert!(state.blocked.contains_key("child"));
            assert!(state.active.contains_key("parent"));

            let child = state
                .blocked
                .get("child")
                .expect("child should be in pending");
            assert_eq!(child.shard_id, "child");
            assert_eq!(child.parent_shard_id, Some("parent".to_string()));
        }

        #[test]
        fn test_try_move_to_initializing_blocked_by_pending_parent() {
            let mut state = StreamState::new("arn:aws:stream:test".to_string());

            state.blocked.insert(
                "parent".to_string(),
                BlockedShard {
                    last_checkpoint: ShardCheckpoint {
                        sequence_number: String::new(),
                        parent_id: None,
                        updated_at: SystemTime::now(),
                        position: CheckpointPosition::After,
                    },
                    shard_id: "parent".to_string(),
                    parent_shard_id: None,
                },
            );

            let shard = BlockedShard {
                last_checkpoint: ShardCheckpoint {
                    sequence_number: String::new(),
                    parent_id: None,
                    updated_at: SystemTime::now(),
                    position: CheckpointPosition::After,
                },
                shard_id: "child".to_string(),
                parent_shard_id: Some("parent".to_string()),
            };

            state.try_move_to_initializing("child", shard);

            assert_eq!(state.active.len(), 0);
            assert_eq!(state.blocked.len(), 2);
            assert_eq!(state.initializing.len(), 0);

            assert!(!state.initializing.contains_key("child"));
            assert!(state.blocked.contains_key("child"));
            assert!(state.blocked.contains_key("parent"));

            let child = state
                .blocked
                .get("child")
                .expect("child should be in pending");
            assert_eq!(child.shard_id, "child");
            assert_eq!(child.parent_shard_id, Some("parent".to_string()));
        }

        #[test]
        fn test_try_move_to_initializing_blocked_by_initializing_parent() {
            let mut state = StreamState::new("arn:aws:stream:test".to_string());

            state.initializing.insert(
                "parent".to_string(),
                InitializingShard {
                    last_checkpoint: ShardCheckpoint {
                        sequence_number: String::new(),
                        parent_id: None,
                        updated_at: SystemTime::now(),
                        position: CheckpointPosition::After,
                    },
                    shard_id: "parent".to_string(),
                    parent_shard_id: None,
                    current_watermark: None,
                },
            );

            let shard = BlockedShard {
                last_checkpoint: ShardCheckpoint {
                    sequence_number: String::new(),
                    parent_id: None,
                    updated_at: SystemTime::now(),
                    position: CheckpointPosition::After,
                },
                shard_id: "child".to_string(),
                parent_shard_id: Some("parent".to_string()),
            };

            state.try_move_to_initializing("child", shard);

            assert_eq!(state.active.len(), 0);
            assert_eq!(state.blocked.len(), 1);
            assert_eq!(state.initializing.len(), 1);

            assert!(!state.initializing.contains_key("child"));
            assert!(state.blocked.contains_key("child"));
            assert!(state.initializing.contains_key("parent"));

            let child = state
                .blocked
                .get("child")
                .expect("child should be in pending");
            assert_eq!(child.shard_id, "child");
            assert_eq!(child.parent_shard_id, Some("parent".to_string()));

            let parent = state
                .initializing
                .get("parent")
                .expect("parent should be in initializing");
            assert_eq!(parent.shard_id, "parent");
            assert_eq!(parent.parent_shard_id, None);
        }
    }

    mod complex_scenarios {
        use super::*;

        #[test]
        fn test_integration_full_shard_lifecycle() {
            let mut state = StreamState::new("arn:aws:stream:test".to_string());

            // Discover initial shard
            state.add_discovered(&[create_api_shard("shard-1", None, None)]);
            assert_eq!(state.active.len(), 0);
            assert_eq!(state.blocked.len(), 0);
            assert_eq!(state.initializing.len(), 1);
            assert!(state.initializing.contains_key("shard-1"));

            // Mark it active
            state.mark_active("shard-1".to_string(), "iter-1".to_string());
            assert_eq!(state.active.len(), 1);
            assert_eq!(state.blocked.len(), 0);
            assert_eq!(state.initializing.len(), 0);
            assert!(state.active.contains_key("shard-1"));

            let active_shard = state
                .active
                .get("shard-1")
                .expect("shard-1 should be in active");
            assert_eq!(active_shard.shard_id, "shard-1");
            assert_eq!(active_shard.parent_shard_id, None);
            assert_eq!(active_shard.iterator, "iter-1");

            // Poll with records
            let batch = state.handle_poll_result(
                "shard-1",
                Some("iter-2".to_string()),
                vec![create_record("100")],
            );
            batch.expect("result");
            assert_eq!(state.active.len(), 1);
            assert_eq!(state.blocked.len(), 0);
            assert_eq!(state.initializing.len(), 0);

            let active_shard = state
                .active
                .get("shard-1")
                .expect("shard-1 should be in active");
            assert_eq!(active_shard.shard_id, "shard-1");
            assert_eq!(active_shard.parent_shard_id, None);
            assert_eq!(active_shard.iterator, "iter-2");

            // Exhaust shard
            let result = state.handle_poll_result("shard-1", None, vec![create_record("101")]);
            assert!(result.is_some());
            let result = result.expect("Expected result to be Ok");
            assert_eq!(result.shard_id, "shard-1");
            assert_eq!(result.last_checkpoint.sequence_number, "101");

            assert_eq!(state.active.len(), 0);
            assert_eq!(state.blocked.len(), 0);
            assert_eq!(state.initializing.len(), 0);
            assert!(!state.active.contains_key("shard-1"));
        }

        #[test]
        fn test_integration_parent_child_promotion() {
            let mut state = StreamState::new("arn:aws:stream:test".to_string());

            // Discover parent and child
            state.add_discovered(&[
                create_api_shard("parent", None, None),
                create_api_shard("child", Some("parent"), None),
            ]);

            assert_eq!(state.active.len(), 0);
            assert_eq!(state.blocked.len(), 1);
            assert_eq!(state.initializing.len(), 1);
            assert!(state.initializing.contains_key("parent"));
            assert!(state.blocked.contains_key("child"));

            // Activate parent
            state.mark_active("parent".to_string(), "parent-iter".to_string());
            assert_eq!(state.active.len(), 1);
            assert_eq!(state.blocked.len(), 1);
            assert_eq!(state.initializing.len(), 0);
            assert!(state.active.contains_key("parent"));
            assert!(state.blocked.contains_key("child"));

            let active_shard = state
                .active
                .get("parent")
                .expect("parent should be in active");
            assert_eq!(active_shard.shard_id, "parent");
            assert_eq!(active_shard.parent_shard_id, None);
            assert_eq!(active_shard.iterator, "parent-iter");

            // Exhaust parent
            let batch = state.handle_poll_result("parent", None, vec![create_record("100")]);
            batch.expect("result");

            assert_eq!(state.active.len(), 0);
            assert_eq!(state.blocked.len(), 0);
            assert_eq!(state.initializing.len(), 1);
            assert!(!state.active.contains_key("parent"));
            assert!(!state.blocked.contains_key("child"));
            assert!(state.initializing.contains_key("child"));

            // Activate child
            state.mark_active("child".to_string(), "child-iter".to_string());
            assert_eq!(state.active.len(), 1);
            assert_eq!(state.blocked.len(), 0);
            assert_eq!(state.initializing.len(), 0);
            assert!(state.active.contains_key("child"));

            let active_shard = state
                .active
                .get("child")
                .expect("child should be in active");
            assert_eq!(active_shard.shard_id, "child");
            assert_eq!(active_shard.parent_shard_id, Some("parent".to_string()));
            assert_eq!(active_shard.iterator, "child-iter");
        }

        #[test]
        fn test_integration_multiple_generations() {
            let mut state = StreamState::new("arn:aws:stream:test".to_string());

            // Add three generations
            state.add_discovered(&[
                create_api_shard("gen1", None, None),
                create_api_shard("gen2", Some("gen1"), None),
                create_api_shard("gen3", Some("gen2"), None),
            ]);

            assert_eq!(state.active.len(), 0);
            assert_eq!(state.blocked.len(), 2);
            assert_eq!(state.initializing.len(), 1);
            assert!(state.initializing.contains_key("gen1"));
            assert!(state.blocked.contains_key("gen2"));
            assert!(state.blocked.contains_key("gen3"));

            // Activate gen1
            state.mark_active("gen1".to_string(), "iter1".to_string());
            assert_eq!(state.active.len(), 1);
            assert_eq!(state.blocked.len(), 2);
            assert_eq!(state.initializing.len(), 0);

            // Exhaust gen1
            state.handle_poll_result("gen1", None, vec![create_record("100")]);
            assert_eq!(state.active.len(), 0);
            assert_eq!(state.blocked.len(), 1);
            assert_eq!(state.initializing.len(), 1);
            assert!(state.initializing.contains_key("gen2"));
            assert!(state.blocked.contains_key("gen3"));

            // Activate gen2
            state.mark_active("gen2".to_string(), "iter2".to_string());
            assert_eq!(state.active.len(), 1);
            assert_eq!(state.blocked.len(), 1);
            assert_eq!(state.initializing.len(), 0);

            // Exhaust gen2
            state.handle_poll_result("gen2", None, vec![create_record("200")]);
            assert_eq!(state.active.len(), 0);
            assert_eq!(state.blocked.len(), 0);
            assert_eq!(state.initializing.len(), 1);
            assert!(state.initializing.contains_key("gen3"));

            // Activate gen3
            state.mark_active("gen3".to_string(), "iter3".to_string());
            assert_eq!(state.active.len(), 1);
            assert_eq!(state.blocked.len(), 0);
            assert_eq!(state.initializing.len(), 0);
            assert!(state.active.contains_key("gen3"));

            let active_shard = state.active.get("gen3").expect("gen3 should be in active");
            assert_eq!(active_shard.shard_id, "gen3");
            assert_eq!(active_shard.parent_shard_id, Some("gen2".to_string()));
            assert_eq!(active_shard.iterator, "iter3");
        }

        #[test]
        fn test_integration_shard_split_two_children() {
            let mut state = StreamState::new("arn:aws:stream:test".to_string());

            // Parent splits into two children
            state.add_discovered(&[
                create_api_shard("parent", None, None),
                create_api_shard("child-a", Some("parent"), None),
                create_api_shard("child-b", Some("parent"), None),
            ]);

            assert_eq!(state.active.len(), 0);
            assert_eq!(state.blocked.len(), 2);
            assert_eq!(state.initializing.len(), 1);

            state.mark_active("parent".to_string(), "parent-iter".to_string());

            // Both children should be pending
            assert_eq!(state.active.len(), 1);
            assert_eq!(state.blocked.len(), 2);
            assert_eq!(state.initializing.len(), 0);
            assert!(state.blocked.contains_key("child-a"));
            assert!(state.blocked.contains_key("child-b"));

            // Exhaust parent
            state.handle_poll_result("parent", None, vec![create_record("100")]);

            // Both children should now be initializing
            assert_eq!(state.active.len(), 0);
            assert_eq!(state.blocked.len(), 0);
            assert_eq!(state.initializing.len(), 2);
            assert!(state.initializing.contains_key("child-a"));
            assert!(state.initializing.contains_key("child-b"));

            // Activate both
            state.mark_active("child-a".to_string(), "iter-a".to_string());
            state.mark_active("child-b".to_string(), "iter-b".to_string());

            assert_eq!(state.active.len(), 2);
            assert_eq!(state.blocked.len(), 0);
            assert_eq!(state.initializing.len(), 0);
            assert!(state.active.contains_key("child-a"));
            assert!(state.active.contains_key("child-b"));

            let child_a = state
                .active
                .get("child-a")
                .expect("child-a should be in active");
            assert_eq!(child_a.shard_id, "child-a");
            assert_eq!(child_a.parent_shard_id, Some("parent".to_string()));
            assert_eq!(child_a.iterator, "iter-a");

            let child_b = state
                .active
                .get("child-b")
                .expect("child-b should be in active");
            assert_eq!(child_b.shard_id, "child-b");
            assert_eq!(child_b.parent_shard_id, Some("parent".to_string()));
            assert_eq!(child_b.iterator, "iter-b");
        }

        #[test]
        fn test_integration_rediscovery_of_existing_shards() {
            let mut state = StreamState::new("arn:aws:stream:test".to_string());

            // Add initial shard
            state.add_discovered(&[create_api_shard("shard-1", None, None)]);
            state.mark_active("shard-1".to_string(), "iter-1".to_string());

            assert_eq!(state.active.len(), 1);
            assert_eq!(state.blocked.len(), 0);
            assert_eq!(state.initializing.len(), 0);

            // Rediscover same shard - should be ignored
            state.add_discovered(&[create_api_shard("shard-1", None, None)]);

            assert_eq!(state.active.len(), 1);
            assert_eq!(state.blocked.len(), 0);
            assert_eq!(state.initializing.len(), 0);

            let active_shard = state
                .active
                .get("shard-1")
                .expect("shard-1 should be in active");
            assert_eq!(active_shard.shard_id, "shard-1");
            assert_eq!(active_shard.parent_shard_id, None);
            assert_eq!(active_shard.iterator, "iter-1");
        }

        #[test]
        fn test_integration_handle_poll_with_multiple_records() {
            let mut state = StreamState::new("arn:aws:stream:test".to_string());

            state.active.insert(
                "shard-1".to_string(),
                ActiveShard {
                    shard_id: "shard-1".to_string(),
                    parent_shard_id: Some("parent".to_string()),
                    iterator: "iter-1".to_string(),
                    last_checkpoint: ShardCheckpoint {
                        sequence_number: String::new(),
                        parent_id: Some("parent".to_string()),
                        updated_at: SystemTime::now(),
                        position: CheckpointPosition::After,
                    },
                    current_watermark: None,
                },
            );

            let records = vec![
                create_record("100"),
                create_record("101"),
                create_record("102"),
                create_record("103"),
                create_record("104"),
            ];

            let result = state.handle_poll_result("shard-1", Some("iter-2".to_string()), records);

            assert!(result.is_some());
            let result = result.expect("Expected result to be Ok");
            assert_eq!(result.shard_id, "shard-1");
            if let PollOutcome::Records { records } = result.outcome {
                assert_eq!(records.len(), 5);
            } else {
                panic!("Expected PollOutcome::Records");
            }
            assert_eq!(result.last_checkpoint.sequence_number, "104");
            assert_eq!(result.last_checkpoint.parent_id, Some("parent".to_string()));
            assert_eq!(result.last_checkpoint.position, CheckpointPosition::After);

            // Verify state
            assert_eq!(state.active.len(), 1);
            assert_eq!(state.blocked.len(), 0);
            assert_eq!(state.initializing.len(), 0);

            let active_shard = state
                .active
                .get("shard-1")
                .expect("shard-1 should be in active");
            assert_eq!(active_shard.shard_id, "shard-1");
            assert_eq!(active_shard.parent_shard_id, Some("parent".to_string()));
            assert_eq!(active_shard.iterator, "iter-2");
        }

        #[test]
        fn test_edge_case_empty_parent_id() {
            let mut state = StreamState::new("arn:aws:stream:test".to_string());

            let shard = BlockedShard {
                last_checkpoint: ShardCheckpoint {
                    sequence_number: String::new(),
                    parent_id: None,
                    updated_at: SystemTime::now(),
                    position: CheckpointPosition::After,
                },
                shard_id: "shard-1".to_string(),
                parent_shard_id: None,
            };

            state.try_move_to_initializing("shard-1", shard);

            assert_eq!(state.active.len(), 0);
            assert_eq!(state.blocked.len(), 0);
            assert_eq!(state.initializing.len(), 1);
            assert!(state.initializing.contains_key("shard-1"));

            let shard = state
                .initializing
                .get("shard-1")
                .expect("shard-1 should be in initializing");
            assert_eq!(shard.shard_id, "shard-1");
            assert_eq!(shard.parent_shard_id, None);
        }

        #[test]
        fn test_edge_case_promote_with_no_pending_children() {
            let mut state = StreamState::new("arn:aws:stream:test".to_string());

            state.active.insert(
                "parent".to_string(),
                ActiveShard {
                    shard_id: "parent".to_string(),
                    parent_shard_id: None,
                    iterator: "iter".to_string(),
                    last_checkpoint: ShardCheckpoint {
                        sequence_number: String::new(),
                        parent_id: None,
                        updated_at: SystemTime::now(),
                        position: CheckpointPosition::After,
                    },
                    current_watermark: None,
                },
            );

            // Should not panic
            state.promote_children("parent");

            assert_eq!(state.active.len(), 1);
            assert_eq!(state.blocked.len(), 0);
            assert_eq!(state.initializing.len(), 0);
        }

        #[test]
        fn test_concurrent_children_from_different_parents() {
            let mut state = StreamState::new("arn:aws:stream:test".to_string());

            // Two independent parent-child chains
            state.add_discovered(&[
                create_api_shard("parent-1", None, None),
                create_api_shard("parent-2", None, None),
                create_api_shard("child-1", Some("parent-1"), None),
                create_api_shard("child-2", Some("parent-2"), None),
            ]);

            assert_eq!(state.active.len(), 0);
            assert_eq!(state.blocked.len(), 2);
            assert_eq!(state.initializing.len(), 2);

            state.mark_active("parent-1".to_string(), "iter1".to_string());
            state.mark_active("parent-2".to_string(), "iter2".to_string());

            assert_eq!(state.active.len(), 2);
            assert_eq!(state.blocked.len(), 2);
            assert_eq!(state.initializing.len(), 0);

            // Exhaust parent-1
            state.handle_poll_result("parent-1", None, vec![create_record("100")]);

            assert_eq!(state.active.len(), 1);
            assert_eq!(state.blocked.len(), 1);
            assert_eq!(state.initializing.len(), 1);

            assert!(state.initializing.contains_key("child-1"));
            assert!(state.blocked.contains_key("child-2"));
            assert!(state.active.contains_key("parent-2"));
            assert!(!state.active.contains_key("parent-1"));

            let child1 = state
                .initializing
                .get("child-1")
                .expect("child-1 should be in initializing");
            assert_eq!(child1.shard_id, "child-1");
            assert_eq!(child1.parent_shard_id, Some("parent-1".to_string()));

            let child2 = state
                .blocked
                .get("child-2")
                .expect("child-2 should be in pending");
            assert_eq!(child2.shard_id, "child-2");
            assert_eq!(child2.parent_shard_id, Some("parent-2".to_string()));

            let parent2 = state
                .active
                .get("parent-2")
                .expect("parent-2 should be in active");
            assert_eq!(parent2.shard_id, "parent-2");
            assert_eq!(parent2.parent_shard_id, None);
            assert_eq!(parent2.iterator, "iter2");
        }
    }

    // ========================================
    // BUG: datetime_to_system_time handles negative timestamps incorrectly
    // The current implementation uses unwrap_or(0) which silently converts
    // negative seconds (pre-1970 timestamps) to 0 (Jan 1, 1970).
    // ========================================
    mod already_read_records {
        use super::*;

        fn shard_at(sequence_number: &str, position: CheckpointPosition) -> StreamState {
            let mut state = StreamState::new("arn:aws:stream:test".to_string());
            state.active.insert(
                "shard-1".to_string(),
                ActiveShard {
                    shard_id: "shard-1".to_string(),
                    parent_shard_id: None,
                    iterator: "iter".to_string(),
                    last_checkpoint: ShardCheckpoint {
                        sequence_number: sequence_number.to_string(),
                        parent_id: None,
                        updated_at: SystemTime::now(),
                        position,
                    },
                    current_watermark: None,
                },
            );
            state
        }

        fn delivered(result: Option<ShardPollResult>) -> Vec<String> {
            match result.expect("shard is active").outcome {
                PollOutcome::Records { records } => records
                    .iter()
                    .map(|r| {
                        r.dynamodb
                            .as_ref()
                            .and_then(|d| d.sequence_number.clone())
                            .unwrap_or_default()
                    })
                    .collect(),
                PollOutcome::Empty => Vec::new(),
                PollOutcome::Failed => panic!("unexpected failed outcome"),
            }
        }

        fn record_at(seq: &str, secs: i64) -> Record {
            Record::builder()
                .dynamodb(
                    StreamRecord::builder()
                        .sequence_number(seq)
                        .approximate_creation_date_time(DateTime::from_secs(secs))
                        .build(),
                )
                .build()
        }

        /// The `LocalStack` sequence behind #16627: the shard starts `At` its first
        /// record, and every later `GetRecords` returns that record again. Only
        /// the first delivery counts; the rest are empty polls, which leave the
        /// watermark free to advance.
        #[test]
        fn a_record_returned_again_is_an_empty_poll() {
            let start = "49680438400068741898430349522605178432169245990627311618";
            let mut state = shard_at(start, CheckpointPosition::At);

            let first = state.handle_poll_result(
                "shard-1",
                Some("iter-2".to_string()),
                vec![record_at(start, 1000)],
            );
            assert_eq!(delivered(first), vec![start.to_string()]);

            for next in ["iter-3", "iter-4", "iter-5"] {
                let again = state.handle_poll_result(
                    "shard-1",
                    Some(next.to_string()),
                    vec![record_at(start, 1000)],
                );
                let again = again.expect("shard is active");
                assert!(matches!(again.outcome, PollOutcome::Empty));
                assert_eq!(again.last_checkpoint.sequence_number, start);
                assert_eq!(again.last_checkpoint.position, CheckpointPosition::After);
            }
            assert_eq!(state.active["shard-1"].iterator, "iter-5");
        }

        #[test]
        fn at_keeps_the_checkpoint_record_and_after_drops_it() {
            let mut at = shard_at("200", CheckpointPosition::At);
            let kept = at.handle_poll_result(
                "shard-1",
                Some("next".to_string()),
                vec![
                    create_record("199"),
                    create_record("200"),
                    create_record("201"),
                ],
            );
            assert_eq!(delivered(kept), vec!["200", "201"]);

            let mut after = shard_at("200", CheckpointPosition::After);
            let kept = after.handle_poll_result(
                "shard-1",
                Some("next".to_string()),
                vec![
                    create_record("199"),
                    create_record("200"),
                    create_record("201"),
                ],
            );
            assert_eq!(delivered(kept), vec!["201"]);
        }

        /// Sequence numbers are compared as numbers: a longer one is later, and
        /// leading zeros do not count.
        #[test]
        fn sequence_numbers_compare_numerically() {
            let mut state = shard_at("99", CheckpointPosition::After);
            let kept = state.handle_poll_result(
                "shard-1",
                Some("next".to_string()),
                vec![
                    create_record("98"),
                    create_record("0099"),
                    create_record("100"),
                ],
            );
            assert_eq!(delivered(kept), vec!["100"]);
        }

        /// A batch whose first record is unread is kept whole: records arrive in
        /// sequence order, so only its first record is compared. A record read
        /// again after a failed request or a restart is newer than the
        /// checkpoint, so it is kept too.
        #[test]
        fn a_batch_that_starts_unread_is_kept_whole() {
            let mut state = shard_at("200", CheckpointPosition::After);
            let kept = state.handle_poll_result(
                "shard-1",
                Some("next".to_string()),
                vec![
                    create_record("201"),
                    create_record("202"),
                    create_record("203"),
                ],
            );
            assert_eq!(delivered(kept), vec!["201", "202", "203"]);

            // The same batch again: the checkpoint is now 203, so all of it was
            // already handed on, and it is dropped.
            let again = state.handle_poll_result(
                "shard-1",
                Some("next".to_string()),
                vec![
                    create_record("201"),
                    create_record("202"),
                    create_record("203"),
                ],
            );
            assert_eq!(delivered(again), Vec::<String>::new());
        }

        /// A record that cannot be ordered against the checkpoint is never
        /// dropped: losing a change is worse than applying one twice.
        #[test]
        fn records_that_cannot_be_ordered_are_kept() {
            let mut state = shard_at("200", CheckpointPosition::After);
            let kept = state.handle_poll_result(
                "shard-1",
                Some("next".to_string()),
                vec![create_record("abc"), create_record("")],
            );
            assert_eq!(delivered(kept), vec!["abc", ""]);

            let mut state = shard_at("", CheckpointPosition::After);
            let kept = state.handle_poll_result(
                "shard-1",
                Some("next".to_string()),
                vec![create_record("1")],
            );
            assert_eq!(delivered(kept), vec!["1"]);

            let mut state = shard_at("200", CheckpointPosition::After);
            let kept = state.handle_poll_result(
                "shard-1",
                Some("next".to_string()),
                vec![create_record_without_seq()],
            );
            assert_eq!(delivered(kept), vec![String::new()]);
        }
    }

    mod datetime_to_system_time_tests {
        use super::*;

        #[test]
        fn test_datetime_positive_seconds() {
            let dt = DateTime::from_secs(1_000_000);
            let result = datetime_to_system_time(dt);

            let expected = UNIX_EPOCH + Duration::from_secs(1_000_000);
            assert_eq!(result, expected);
        }

        #[test]
        fn test_datetime_zero_seconds() {
            let dt = DateTime::from_secs(0);
            let result = datetime_to_system_time(dt);

            assert_eq!(result, UNIX_EPOCH);
        }

        #[test]
        fn test_datetime_with_subsec_nanos() {
            let dt = DateTime::from_secs_and_nanos(100, 500_000_000); // 100.5 seconds
            let result = datetime_to_system_time(dt);

            let expected = UNIX_EPOCH + Duration::new(100, 500_000_000);
            assert_eq!(result, expected);
        }

        /// Verifies that negative timestamps (pre-1970) are correctly handled.
        /// The implementation subtracts from `UNIX_EPOCH` to get the correct time.
        #[test]
        fn test_datetime_negative_seconds_handled_correctly() {
            // -315_619_200 seconds = approximately 1960-01-01
            let dt = DateTime::from_secs(-315_619_200);
            let result = datetime_to_system_time(dt);

            // Negative timestamps should be before UNIX_EPOCH
            let expected = UNIX_EPOCH - Duration::from_hours(87672);
            assert_eq!(
                result, expected,
                "Pre-1970 timestamps should be correctly represented"
            );

            // And definitely NOT equal to UNIX_EPOCH
            assert_ne!(
                result, UNIX_EPOCH,
                "Negative seconds should not be silently converted to UNIX_EPOCH"
            );
        }

        #[test]
        fn test_datetime_negative_one_second() {
            // Test simple case: -1 second should be 1 second before epoch
            let dt = DateTime::from_secs(-1);
            let result = datetime_to_system_time(dt);

            let expected = UNIX_EPOCH - Duration::from_secs(1);
            assert_eq!(result, expected);
        }

        #[test]
        fn test_datetime_negative_with_subsec_nanos() {
            // -1.5 seconds should be 1.5 seconds before epoch
            let dt = DateTime::from_secs_and_nanos(-2, 500_000_000); // -1.5 seconds
            let result = datetime_to_system_time(dt);

            let expected = UNIX_EPOCH - Duration::new(1, 500_000_000);
            assert_eq!(result, expected);
        }
    }
}
