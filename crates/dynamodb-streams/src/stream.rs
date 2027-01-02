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
use crate::Result;
use crate::checkpoint::{Checkpoint, CheckpointPosition};
use crate::client_sdk::SDKClient;
use crate::metrics::MetricsCollector;
use crate::stream_state::{
    ActiveShard, InitializingShard, PollOutcome, ShardPollResult, StreamState,
};
use aws_sdk_dynamodbstreams::types::{Record, ShardIteratorType};
use futures::{Stream, future::join_all};
use std::collections::HashMap;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::task::{Context, Poll};
use std::time::SystemTime;
use tokio::{
    sync::mpsc,
    time::{Duration, sleep},
};
use util::retry_strategy::{Backoff, RetryBackoff};

#[derive(Debug)]
pub struct DynamodbStreamProducer {
    pub stream_arn: String,
    pub state: StreamState,
    pub interval: Option<Duration>,
    pub sender: mpsc::Sender<DynamoDBStreamBatch>,
    pub client: Arc<SDKClient>,
    pub retry_strategy: RetryBackoff,
    pub metrics_collector: Arc<MetricsCollector>,
    pub round: ShardPollRound,
}

/// One poll of every active shard: the records `GetRecords` returned, and the
/// in-memory shard positions after that poll.
///
/// `checkpoint` is the poll position, not an applied position. `GetRecords`
/// advances each shard iterator before this batch is converted or committed. A
/// later empty poll still carries that advanced checkpoint. A consumer that
/// fails to convert these records must not persist a later batch's checkpoint,
/// or the failed records are skipped on restart.
pub struct DynamoDBStreamBatch {
    pub records: Vec<Record>,
    pub checkpoint: Checkpoint,
    pub watermark: Option<SystemTime>,
}

const DEFAULT_SLEEP_DURATION: Duration = Duration::from_millis(500);

/// Most shards read in one poll cycle, which bounds both the concurrent
/// `GetRecords` requests and the responses one batch holds. `DynamoDB` Streams
/// caps a `GetRecords` response at 1 MB or 1,000 records, so a batch holds at
/// most this many such responses (32 MB of response data, 32,000 records)
/// however many shards the stream has open.
const MAX_SHARDS_PER_CYCLE: usize = 32;

/// How one read of a shard counts toward a watermark.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ShardRead {
    /// The read returned no new records: the shard is caught up and does not
    /// hold the watermark back.
    Empty,
    /// The read returned records or failed, so the shard may still hold
    /// unread records and holds the watermark at its last event, when it has
    /// one.
    Holds(Option<SystemTime>),
}

impl ShardRead {
    fn of(result: &ShardPollResult) -> Self {
        match result.outcome {
            PollOutcome::Empty => Self::Empty,
            PollOutcome::Records { .. } | PollOutcome::Failed => {
                Self::Holds(result.current_watermark)
            }
        }
    }
}

/// The watermark of a set of shard reads: the earliest last event of the
/// shards that hold it; now when every read was empty (or there were none);
/// otherwise none, because the shards holding it have no event time yet.
fn combined_watermark(reads: impl IntoIterator<Item = ShardRead>) -> Option<SystemTime> {
    let mut all_empty = true;
    let mut earliest: Option<SystemTime> = None;
    for read in reads {
        if let ShardRead::Holds(watermark) = read {
            all_empty = false;
            if let Some(watermark) = watermark {
                earliest = Some(earliest.map_or(watermark, |current| current.min(watermark)));
            }
        }
    }
    if earliest.is_some() {
        earliest
    } else if all_empty {
        Some(SystemTime::now())
    } else {
        None
    }
}

/// Tracks which active shards a polling round has read, and how.
///
/// A round reads every active shard once, in cycles of at most
/// [`MAX_SHARDS_PER_CYCLE`] shards; each cycle emits its own batch, so the
/// bounded channel applies backpressure between cycles. A stream with no more
/// active shards than the cap finishes a round in every cycle.
///
/// The watermark covers a whole round: only the batch that ends a round
/// carries one, computed from every read of the round exactly as a single
/// cycle over all shards would compute it. A batch inside a round carries
/// none (no lag sample, not ready), because the shards it has not read yet
/// may hold older records than any it has.
#[derive(Debug, Default)]
pub struct ShardPollRound {
    reads: HashMap<String, ShardRead>,
}

impl ShardPollRound {
    /// Picks the active shards to read in this cycle: those not yet read in
    /// this round, in shard id order, at most `max` of them. Returns each
    /// shard's id and iterator.
    fn select<'a>(
        &self,
        active: impl Iterator<Item = &'a ActiveShard>,
        max: usize,
    ) -> Vec<(String, String)> {
        let mut unread: Vec<&ActiveShard> = active
            .filter(|shard| !self.reads.contains_key(&shard.shard_id))
            .collect();
        unread.sort_unstable_by(|a, b| a.shard_id.as_str().cmp(b.shard_id.as_str()));
        unread.truncate(max);
        unread
            .into_iter()
            .map(|shard| (shard.shard_id.clone(), shard.iterator.clone()))
            .collect()
    }

    fn record(&mut self, shard_id: String, read: ShardRead) {
        self.reads.insert(shard_id, read);
    }

    /// Whether every active shard has been read in this round.
    fn is_complete<'a>(&self, mut active: impl Iterator<Item = &'a ActiveShard>) -> bool {
        active.all(|shard| self.reads.contains_key(&shard.shard_id))
    }

    /// Ends the round and returns its watermark.
    fn finish(&mut self) -> Option<SystemTime> {
        combined_watermark(self.reads.drain().map(|(_, read)| read))
    }
}

type ShardReadResult = (String, Result<(Option<String>, Vec<Record>)>);

/// Applies one cycle's `GetRecords` results to the stream state and records
/// them in the round. Returns the per-shard results for the batch and whether
/// any read failed.
fn apply_reads(
    state: &mut StreamState,
    round: &mut ShardPollRound,
    results: Vec<ShardReadResult>,
) -> (Vec<ShardPollResult>, bool) {
    let mut had_error = false;
    let mut poll_results = Vec::with_capacity(results.len());
    for (shard_id, result) in results {
        let poll_result = match result {
            Ok((next_iter, records)) => state.handle_poll_result(&shard_id, next_iter, records),
            Err(e) => {
                had_error = true;
                state.handle_poll_error(&shard_id, &e)
            }
        };
        let read = poll_result.as_ref().map_or(ShardRead::Empty, ShardRead::of);
        round.record(shard_id, read);
        if let Some(poll_result) = poll_result {
            poll_results.push(poll_result);
        }
    }
    (poll_results, had_error)
}

/// Whether this cycle lists the stream's shards: once per round, and in every
/// cycle while a shard read to its end may have children not yet known, so
/// they are read without waiting for the round to end.
fn needs_discovery(state: &StreamState, round_complete: bool) -> bool {
    round_complete || state.has_closed_shards()
}

/// Builds a cycle's batch: the records read in this cycle, a checkpoint naming
/// every shard still being read, and, for the cycle that ends a round, the
/// round's watermark.
fn build_batch(
    state: &StreamState,
    round: &mut ShardPollRound,
    poll_results: Vec<ShardPollResult>,
    round_complete: bool,
) -> DynamoDBStreamBatch {
    let mut batch = combine_shard_batches(poll_results);
    state.add_unread_checkpoints(&mut batch.checkpoint);
    state.add_initializing_checkpoints(&mut batch.checkpoint);
    batch.watermark = if round_complete { round.finish() } else { None };
    batch
}

struct CollectedCycle {
    batch: DynamoDBStreamBatch,
    had_error: bool,
    round_complete: bool,
}

impl DynamodbStreamProducer {
    async fn collect(&mut self) -> CollectedCycle {
        // 1. Initialize shards that require iterators
        let mut had_error = self.initialize_shards_iterators().await;

        // 2. Read the next active shards of this round
        let selected = self
            .round
            .select(self.state.get_active_shards(), MAX_SHARDS_PER_CYCLE);
        let futures = selected.into_iter().map(|(shard_id, iterator)| {
            let client = Arc::clone(&self.client);
            async move {
                let result = client.get_iterator_records(&iterator).await;
                (shard_id, result)
            }
        });
        let results = join_all(futures).await;

        // 3. Apply the results
        let (poll_results, read_error) = apply_reads(&mut self.state, &mut self.round, results);
        had_error |= read_error;
        let round_complete = self.round.is_complete(self.state.get_active_shards());

        // 4. Discover new shards
        if needs_discovery(&self.state, round_complete) {
            match self.client.get_all_shards(&self.stream_arn).await {
                Ok(shards) => self.state.add_discovered(&shards),
                Err(e) => {
                    had_error = true;
                    tracing::warn!(
                        "Failed to discover new shards. Will retry on next iteration: {e}"
                    );
                }
            }
        }

        let batch = build_batch(&self.state, &mut self.round, poll_results, round_complete);
        CollectedCycle {
            batch,
            had_error,
            round_complete,
        }
    }

    async fn initialize_shards_iterators(&mut self) -> bool {
        let shards: Vec<InitializingShard> =
            self.state.get_initializing_shards().cloned().collect();

        let mut had_error = false;
        for shard in shards {
            // Shards that were already polled use `After`.
            // Newly discovered shards use `At`.
            let iterator_type = match shard.last_checkpoint.position {
                CheckpointPosition::At => ShardIteratorType::AtSequenceNumber,
                CheckpointPosition::After => ShardIteratorType::AfterSequenceNumber,
            };

            match self
                .client
                .get_shard_iterator(
                    &self.stream_arn,
                    &shard.shard_id,
                    &iterator_type,
                    Some(shard.last_checkpoint.sequence_number.clone()),
                )
                .await
            {
                Ok(iterator) => {
                    self.state.mark_active(shard.shard_id, iterator);
                }
                Err(e) => {
                    had_error = true;
                    tracing::warn!(
                        "Failed to initialize shard. Will retry on next iteration: {}",
                        e
                    );
                }
            }
        }
        had_error
    }

    pub async fn streaming(mut self) {
        let mut backoff = self.retry_strategy.clone();

        loop {
            if let Ok(mut guard) = self.metrics_collector.active_shards_number.write() {
                *guard = self.state.get_active_shards().count();
            }

            let CollectedCycle {
                batch,
                had_error,
                round_complete,
            } = self.collect().await;
            let is_batch_empty = batch.records.is_empty();

            self.metrics_collector
                .records
                .fetch_add(batch.records.len(), Ordering::Relaxed);

            if let Some(watermark) = batch.watermark
                && let Ok(mut wm) = self.metrics_collector.watermark.write()
            {
                *wm = Some(watermark);
            }

            if had_error {
                self.metrics_collector
                    .transient_errors
                    .fetch_add(1, Ordering::Relaxed);
            }

            // Send even an empty batch: it still carries the last poll's
            // checkpoint. Converting and committing that checkpoint is the
            // consumer's decision — this producer cannot rewind `GetRecords`.
            if self.sender.send(batch).await.is_err() {
                return;
            }

            if had_error {
                if let Some(duration) = backoff.next_backoff() {
                    tokio::time::sleep(duration).await;
                }
            } else {
                // Clean cycle — reset backoff and use normal interval
                backoff = self.retry_strategy.clone();

                // Each shard is read once per round, so a round with shards
                // still unread continues without waiting.
                if round_complete {
                    if is_batch_empty {
                        // To avoid throttling - wait at least 500ms before polling again
                        sleep(
                            DEFAULT_SLEEP_DURATION
                                .max(self.interval.unwrap_or(Duration::from_secs(0))),
                        )
                        .await;
                    } else if let Some(duration) = self.interval {
                        sleep(duration).await;
                    }
                }
            }
        }
    }
}

fn combine_shard_batches(poll_results: Vec<ShardPollResult>) -> DynamoDBStreamBatch {
    // Collect records, checkpoints and watermarks
    let mut records = Vec::new();
    let mut reads = Vec::with_capacity(poll_results.len());
    let mut shards_checkpoints = HashMap::new();

    for shard_result in poll_results {
        // Skip duplicate shard_ids - only process the first occurrence
        // This ensures consistency: one checkpoint per shard, and only records from that occurrence
        if shards_checkpoints.contains_key(&shard_result.shard_id) {
            tracing::warn!(
                "Duplicate shard_id {} in poll results, skipping",
                shard_result.shard_id
            );
            continue;
        }

        reads.push(ShardRead::of(&shard_result));
        let ShardPollResult {
            shard_id,
            outcome,
            last_checkpoint,
            ..
        } = shard_result;

        // Records are moved, not copied.
        if let PollOutcome::Records {
            records: shard_records,
        } = outcome
        {
            records.extend(shard_records);
        }

        shards_checkpoints.insert(shard_id, last_checkpoint);
    }

    let watermark = combined_watermark(reads);
    tracing::trace!(
        "Calculated watermark: {:?}",
        watermark.map(|watermark| humantime::format_rfc3339(watermark).to_string())
    );

    DynamoDBStreamBatch {
        records,
        checkpoint: Checkpoint {
            shards: shards_checkpoints,
        },
        watermark,
    }
}

#[derive(Debug)]
pub struct DynamodbStream {
    pub receiver: mpsc::Receiver<DynamoDBStreamBatch>,
}

impl Stream for DynamodbStream {
    type Item = DynamoDBStreamBatch;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        self.receiver.poll_recv(cx)
    }
}

impl Drop for DynamodbStream {
    fn drop(&mut self) {
        self.receiver.close();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::checkpoint::{CheckpointPosition, ShardCheckpoint};
    use crate::stream_state::{PollOutcome, ShardPollResult};
    use aws_sdk_dynamodbstreams::types::StreamRecord;
    use std::time::{Duration, UNIX_EPOCH};

    fn create_checkpoint(seq: &str, parent: Option<&str>) -> ShardCheckpoint {
        ShardCheckpoint {
            sequence_number: seq.to_string(),
            parent_id: parent.map(std::string::ToString::to_string),
            updated_at: SystemTime::now(),
            position: CheckpointPosition::After,
        }
    }

    fn create_record(seq: &str) -> Record {
        Record::builder()
            .dynamodb(StreamRecord::builder().sequence_number(seq).build())
            .build()
    }

    fn system_time_from_secs(secs: u64) -> SystemTime {
        UNIX_EPOCH + Duration::from_secs(secs)
    }

    mod shard_poll_round {
        use super::*;
        use crate::Error;
        use crate::client_sdk::ApiShard;
        use aws_sdk_dynamodbstreams::primitives::DateTime;
        use std::collections::HashSet;

        const PARENT: &str = "shard-0010";
        const CHILD: &str = "shard-0010-child";

        fn api_shard(id: &str, parent: Option<&str>) -> ApiShard {
            ApiShard {
                shard_id: id.to_string(),
                parent_shard_id: parent.map(std::string::ToString::to_string),
                starting_sequence_number: Some("1".to_string()),
                ending_sequence_number: None,
            }
        }

        fn shard_ids(count: usize) -> Vec<String> {
            (0..count).map(|i| format!("shard-{i:04}")).collect()
        }

        /// A stream state whose shards are all active, as after discovery
        /// and iterator initialization.
        fn active_state(ids: &[String]) -> StreamState {
            let mut state = StreamState::new("arn:aws:stream:test".to_string());
            let shards: Vec<ApiShard> = ids.iter().map(|id| api_shard(id, None)).collect();
            state.add_discovered(&shards);
            initialize_iterators(&mut state);
            assert_eq!(state.get_active_shards().count(), ids.len());
            state
        }

        /// What `initialize_shards_iterators` does when every request succeeds.
        fn initialize_iterators(state: &mut StreamState) {
            let initializing: Vec<String> = state
                .get_initializing_shards()
                .map(|shard| shard.shard_id.clone())
                .collect();
            for shard_id in initializing {
                let iterator = format!("iterator-{shard_id}");
                state.mark_active(shard_id, iterator);
            }
        }

        fn timed_record(seq: u64, secs: i64) -> Record {
            Record::builder()
                .dynamodb(
                    StreamRecord::builder()
                        .sequence_number(seq.to_string())
                        .approximate_creation_date_time(DateTime::from_secs(secs))
                        .build(),
                )
                .build()
        }

        struct Cycle {
            batch: DynamoDBStreamBatch,
            read: Vec<String>,
            round_complete: bool,
        }

        /// One poll cycle through the same steps `collect` runs, with the
        /// `GetRecords`, iterator and `DescribeStream` calls answered by
        /// `read` and `discover`.
        fn run_cycle(
            state: &mut StreamState,
            round: &mut ShardPollRound,
            mut read: impl FnMut(&str) -> Result<(Option<String>, Vec<Record>)>,
            mut discover: impl FnMut() -> Result<Vec<ApiShard>>,
        ) -> Cycle {
            initialize_iterators(state);
            let selected = round.select(state.get_active_shards(), MAX_SHARDS_PER_CYCLE);
            assert!(selected.len() <= MAX_SHARDS_PER_CYCLE);
            let read_ids: Vec<String> = selected.iter().map(|(id, _)| id.clone()).collect();
            let results: Vec<ShardReadResult> = selected
                .into_iter()
                .map(|(shard_id, _iterator)| {
                    let result = read(shard_id.as_str());
                    (shard_id, result)
                })
                .collect();
            let (poll_results, _) = apply_reads(state, round, results);
            let round_complete = round.is_complete(state.get_active_shards());
            if needs_discovery(state, round_complete)
                && let Ok(shards) = discover()
            {
                state.add_discovered(&shards);
            }
            let batch = build_batch(state, round, poll_results, round_complete);
            Cycle {
                batch,
                read: read_ids,
                round_complete,
            }
        }

        /// A read of a shard that is still open.
        fn open_with(records: Vec<Record>) -> (Option<String>, Vec<Record>) {
            (Some("next".to_string()), records)
        }

        /// A round reads each active shard exactly once, no cycle reads more
        /// than `MAX_SHARDS_PER_CYCLE` shards, and every cycle's checkpoint
        /// names every active shard.
        #[test]
        fn round_reads_each_shard_once_within_cap_and_checkpoints_all() {
            let ids = shard_ids(2 * MAX_SHARDS_PER_CYCLE + 5);
            let mut state = active_state(&ids);
            let mut round = ShardPollRound::default();
            let mut read_order = Vec::new();
            let mut cycles = 0;
            loop {
                cycles += 1;
                assert!(cycles <= 10, "round never completed");
                let cycle = run_cycle(
                    &mut state,
                    &mut round,
                    |_| Ok(open_with(vec![timed_record(2, 1000)])),
                    || Ok(Vec::new()),
                );
                assert_eq!(cycle.batch.records.len(), cycle.read.len());
                let named: HashSet<&String> = cycle.batch.checkpoint.shards.keys().collect();
                let expected: HashSet<&String> = ids.iter().collect();
                assert_eq!(named, expected, "checkpoint of cycle {cycles}");
                read_order.extend(cycle.read);
                if cycle.round_complete {
                    break;
                }
            }

            assert_eq!(cycles, 3);
            assert_eq!(read_order, ids);

            // The next round starts over from the first shard.
            let next = round.select(state.get_active_shards(), MAX_SHARDS_PER_CYCLE);
            assert_eq!(next.len(), MAX_SHARDS_PER_CYCLE);
            assert_eq!(next.first().map(|(id, _)| id.as_str()), Some("shard-0000"));
        }

        /// A stream with no more active shards than the cap reads all of them
        /// in one cycle and ends the round, as every cycle did before shards
        /// were read in rounds.
        #[test]
        fn small_stream_reads_every_shard_each_cycle() {
            let ids = shard_ids(MAX_SHARDS_PER_CYCLE);
            let mut state = active_state(&ids);
            let mut round = ShardPollRound::default();
            for _ in 0..3 {
                let cycle = run_cycle(
                    &mut state,
                    &mut round,
                    |_| Ok(open_with(Vec::new())),
                    || Ok(Vec::new()),
                );
                assert_eq!(cycle.read, ids);
                assert!(cycle.round_complete);
                assert!(
                    cycle.batch.watermark.is_some(),
                    "all-empty round is caught up"
                );
            }
        }

        /// A parent shard read to its end in the first cycle of a three-cycle
        /// round, whose child the last discovery did not list, stays named in
        /// every batch checkpoint until a discovery lists the child, which the
        /// batches then name instead. A restart from any batch reads the
        /// parent's lineage (`Checkpoint::leaf_shards` names the parent or
        /// the child).
        #[test]
        fn closed_parent_stays_checkpointed_until_child_is_discovered() {
            let ids = shard_ids(2 * MAX_SHARDS_PER_CYCLE + 5);
            let mut state = active_state(&ids);
            let mut round = ShardPollRound::default();

            let mut listing: Vec<ApiShard> = ids.iter().map(|id| api_shard(id, None)).collect();
            listing.push(api_shard(CHILD, Some(PARENT)));
            // Every discovery in the first round fails.
            let mut discovery_calls = 0;
            let mut cycle_number = 0;
            let mut child_named = false;
            loop {
                cycle_number += 1;
                assert!(cycle_number <= 10, "round never completed");
                let cycle = run_cycle(
                    &mut state,
                    &mut round,
                    |shard_id| {
                        if shard_id == PARENT {
                            Ok((None, vec![timed_record(5, 1000)]))
                        } else {
                            Ok(open_with(Vec::new()))
                        }
                    },
                    || {
                        discovery_calls += 1;
                        Err(Error::TableNotFound)
                    },
                );
                let checkpoint = &cycle.batch.checkpoint;
                let leaves: HashSet<&str> = checkpoint
                    .leaf_shards()
                    .into_iter()
                    .map(|(id, _)| id.as_str())
                    .collect();
                assert!(
                    leaves.contains(PARENT) || leaves.contains(CHILD),
                    "a restart from cycle {cycle_number} would never read {PARENT} or {CHILD}"
                );
                if cycle_number == 1 {
                    assert!(cycle.read.iter().any(|id| id == PARENT));
                    assert_eq!(
                        checkpoint
                            .shards
                            .get(PARENT)
                            .map(|c| c.sequence_number.as_str()),
                        Some("5"),
                        "the parent's final checkpoint"
                    );
                }
                if cycle.round_complete {
                    break;
                }
            }
            assert_eq!(cycle_number, 3);
            assert_eq!(
                discovery_calls, 3,
                "discovery retries in every cycle while the parent's children are unknown"
            );

            // A discovery that lists the child replaces the parent with it.
            for _ in 0..3 {
                let cycle = run_cycle(
                    &mut state,
                    &mut round,
                    |_| Ok(open_with(Vec::new())),
                    || Ok(listing.clone()),
                );
                let checkpoint = &cycle.batch.checkpoint;
                if checkpoint.shards.contains_key(CHILD) {
                    child_named = true;
                    assert!(
                        !checkpoint.shards.contains_key(PARENT),
                        "the parent is dropped once its child is known"
                    );
                } else {
                    assert!(checkpoint.shards.contains_key(PARENT));
                }
            }
            assert!(child_named, "the discovered child is checkpointed");
        }

        /// Shards that were read empty earlier in a round do not hold its
        /// watermark back, however old their last event is; batches inside
        /// a round carry no watermark.
        #[test]
        fn quiet_shards_do_not_hold_the_round_watermark() {
            let ids = shard_ids(2 * MAX_SHARDS_PER_CYCLE + 5);
            let mut state = active_state(&ids);
            let mut round = ShardPollRound::default();

            // One round in which every shard returns a record from long ago.
            loop {
                let cycle = run_cycle(
                    &mut state,
                    &mut round,
                    |_| Ok(open_with(vec![timed_record(2, 1000)])),
                    || Ok(Vec::new()),
                );
                if cycle.round_complete {
                    assert_eq!(cycle.batch.watermark, Some(system_time_from_secs(1000)));
                    break;
                }
                assert_eq!(cycle.batch.watermark, None);
            }

            // The shards are then quiet: every batch inside the round carries
            // no watermark, and the batch ending it reports them caught up.
            let started = SystemTime::now();
            loop {
                let cycle = run_cycle(
                    &mut state,
                    &mut round,
                    |_| Ok(open_with(Vec::new())),
                    || Ok(Vec::new()),
                );
                if cycle.round_complete {
                    let watermark = cycle.batch.watermark.expect("round watermark");
                    assert!(watermark >= started, "caught-up round reports now");
                    break;
                }
                assert_eq!(cycle.batch.watermark, None);
            }
        }

        /// After a restart no shard has a watermark. The round's watermark is
        /// the earliest event over every shard read in the round, including
        /// the shards read in its last cycle, and no earlier batch claims one.
        #[test]
        fn round_watermark_covers_every_shard_after_restart() {
            let ids = shard_ids(2 * MAX_SHARDS_PER_CYCLE + 5);
            let last = ids.last().expect("shards").clone();
            let mut state = active_state(&ids);
            let mut round = ShardPollRound::default();
            let mut cycles = 0;
            loop {
                cycles += 1;
                let cycle = run_cycle(
                    &mut state,
                    &mut round,
                    |shard_id| {
                        // The last shard read in the round is the furthest behind.
                        let secs = if shard_id == last { 500 } else { 1000 };
                        Ok(open_with(vec![timed_record(2, secs)]))
                    },
                    || Ok(Vec::new()),
                );
                if cycle.round_complete {
                    assert!(cycle.read.contains(&last));
                    assert_eq!(cycle.batch.watermark, Some(system_time_from_secs(500)));
                    break;
                }
                assert_eq!(
                    cycle.batch.watermark, None,
                    "cycle {cycles} is inside the round"
                );
            }
            assert_eq!(cycles, 3);
        }

        /// A failed read holds the round watermark at the shard's last event,
        /// as it held a single cycle's watermark.
        #[test]
        fn failed_read_holds_round_watermark() {
            let ids = shard_ids(MAX_SHARDS_PER_CYCLE + 1);
            let mut state = active_state(&ids);
            let mut round = ShardPollRound::default();
            // Give every shard a last event at 2000, then shard-0000 at 700.
            loop {
                let cycle = run_cycle(
                    &mut state,
                    &mut round,
                    |shard_id| {
                        let secs = if shard_id == "shard-0000" { 700 } else { 2000 };
                        Ok(open_with(vec![timed_record(2, secs)]))
                    },
                    || Ok(Vec::new()),
                );
                if cycle.round_complete {
                    break;
                }
            }
            loop {
                let cycle = run_cycle(
                    &mut state,
                    &mut round,
                    |shard_id| {
                        if shard_id == "shard-0000" {
                            Err(Error::TableNotFound)
                        } else {
                            Ok(open_with(Vec::new()))
                        }
                    },
                    || Ok(Vec::new()),
                );
                if cycle.round_complete {
                    assert_eq!(cycle.batch.watermark, Some(system_time_from_secs(700)));
                    break;
                }
                assert_eq!(cycle.batch.watermark, None);
            }
        }
    }

    mod combine_shard_batches {
        use super::*;

        #[test]
        fn test_empty_poll_results() {
            let results: Vec<ShardPollResult> = vec![];
            let batch = combine_shard_batches(results);

            assert_eq!(batch.records, [] as [Record; 0]);
            assert!(batch.checkpoint.shards.is_empty());
            let lag = SystemTime::now()
                .duration_since(batch.watermark.expect("watermark"))
                .expect("lag");
            assert!(lag <= Duration::from_millis(100));
        }

        #[test]
        fn test_single_shard_with_records() {
            let results = vec![ShardPollResult {
                shard_id: "shard-1".to_string(),
                outcome: PollOutcome::Records {
                    records: vec![create_record("100"), create_record("101")],
                },
                last_checkpoint: create_checkpoint("101", None),
                current_watermark: Some(system_time_from_secs(1000)),
            }];

            let batch = combine_shard_batches(results);

            assert_eq!(batch.records.len(), 2);
            assert_eq!(batch.checkpoint.shards.len(), 1);
            assert!(batch.checkpoint.shards.contains_key("shard-1"));
            assert_eq!(batch.watermark, Some(system_time_from_secs(1000)));
        }

        #[test]
        fn test_single_shard_empty_records() {
            let results = vec![ShardPollResult {
                shard_id: "shard-1".to_string(),
                outcome: PollOutcome::Empty,
                last_checkpoint: create_checkpoint("100", None),
                current_watermark: Some(system_time_from_secs(1000)),
            }];

            let batch = combine_shard_batches(results);

            assert_eq!(batch.records, [] as [Record; 0]);
            assert_eq!(batch.checkpoint.shards.len(), 1);
            let lag = SystemTime::now()
                .duration_since(batch.watermark.expect("watermark"))
                .expect("lag");
            assert!(lag <= Duration::from_millis(100));
        }

        #[test]
        fn test_single_shard_failed() {
            let results = vec![ShardPollResult {
                shard_id: "shard-1".to_string(),
                outcome: PollOutcome::Failed,
                last_checkpoint: create_checkpoint("100", None),
                current_watermark: Some(system_time_from_secs(1000)),
            }];

            let batch = combine_shard_batches(results);

            assert_eq!(batch.records, [] as [Record; 0]);
            assert_eq!(batch.checkpoint.shards.len(), 1);
            // Failed shards ARE eligible for watermark (they have lag)
            assert_eq!(batch.watermark, Some(system_time_from_secs(1000)));
        }

        #[test]
        fn test_multiple_shards_records_combined() {
            let results = vec![
                ShardPollResult {
                    shard_id: "shard-1".to_string(),
                    outcome: PollOutcome::Records {
                        records: vec![create_record("100")],
                    },
                    last_checkpoint: create_checkpoint("100", None),
                    current_watermark: Some(system_time_from_secs(1000)),
                },
                ShardPollResult {
                    shard_id: "shard-2".to_string(),
                    outcome: PollOutcome::Records {
                        records: vec![create_record("200"), create_record("201")],
                    },
                    last_checkpoint: create_checkpoint("201", Some("shard-1")),
                    current_watermark: Some(system_time_from_secs(2000)),
                },
            ];

            let batch = combine_shard_batches(results);

            assert_eq!(batch.records.len(), 3);
            assert_eq!(batch.checkpoint.shards.len(), 2);
            // Watermark should be the minimum
            assert_eq!(batch.watermark, Some(system_time_from_secs(1000)));
        }

        #[test]
        fn test_watermark_takes_minimum() {
            let results = vec![
                ShardPollResult {
                    shard_id: "shard-1".to_string(),
                    outcome: PollOutcome::Records { records: vec![] },
                    last_checkpoint: create_checkpoint("100", None),
                    current_watermark: Some(system_time_from_secs(3000)),
                },
                ShardPollResult {
                    shard_id: "shard-2".to_string(),
                    outcome: PollOutcome::Records { records: vec![] },
                    last_checkpoint: create_checkpoint("200", None),
                    current_watermark: Some(system_time_from_secs(1000)), // Minimum
                },
                ShardPollResult {
                    shard_id: "shard-3".to_string(),
                    outcome: PollOutcome::Records { records: vec![] },
                    last_checkpoint: create_checkpoint("300", None),
                    current_watermark: Some(system_time_from_secs(2000)),
                },
            ];

            let batch = combine_shard_batches(results);

            assert_eq!(batch.watermark, Some(system_time_from_secs(1000)));
        }

        #[test]
        fn test_mixed_outcomes_watermark() {
            // Scenario: 3 shards
            // - shard-1: has records with watermark 1000
            // - shard-2: empty (no watermark contribution)
            // - shard-3: failed with watermark 500 (should contribute)
            let results = vec![
                ShardPollResult {
                    shard_id: "shard-1".to_string(),
                    outcome: PollOutcome::Records {
                        records: vec![create_record("100")],
                    },
                    last_checkpoint: create_checkpoint("100", None),
                    current_watermark: Some(system_time_from_secs(1000)),
                },
                ShardPollResult {
                    shard_id: "shard-2".to_string(),
                    outcome: PollOutcome::Empty,
                    last_checkpoint: create_checkpoint("200", None),
                    current_watermark: Some(system_time_from_secs(2000)),
                },
                ShardPollResult {
                    shard_id: "shard-3".to_string(),
                    outcome: PollOutcome::Failed,
                    last_checkpoint: create_checkpoint("300", None),
                    current_watermark: Some(system_time_from_secs(500)),
                },
            ];

            let batch = combine_shard_batches(results);

            // Only shard-1 (records) and shard-3 (failed) contribute
            // Minimum is 500 from shard-3
            assert_eq!(batch.watermark, Some(system_time_from_secs(500)));
        }

        #[test]
        fn test_no_watermarks_from_eligible_shards() {
            let results = vec![ShardPollResult {
                shard_id: "shard-1".to_string(),
                outcome: PollOutcome::Records {
                    records: vec![create_record("100")],
                },
                last_checkpoint: create_checkpoint("100", None),
                current_watermark: None, // No watermark
            }];

            let batch = combine_shard_batches(results);

            assert_ne!(batch.records, [] as [Record; 0]);
            assert!(batch.watermark.is_none());
        }

        #[test]
        fn test_checkpoints_collected_from_all_shards() {
            let results = vec![
                ShardPollResult {
                    shard_id: "shard-1".to_string(),
                    outcome: PollOutcome::Records { records: vec![] },
                    last_checkpoint: create_checkpoint("100", None),
                    current_watermark: None,
                },
                ShardPollResult {
                    shard_id: "shard-2".to_string(),
                    outcome: PollOutcome::Empty,
                    last_checkpoint: create_checkpoint("200", Some("shard-1")),
                    current_watermark: None,
                },
                ShardPollResult {
                    shard_id: "shard-3".to_string(),
                    outcome: PollOutcome::Failed,
                    last_checkpoint: create_checkpoint("300", None),
                    current_watermark: None,
                },
            ];

            let batch = combine_shard_batches(results);

            assert_eq!(batch.checkpoint.shards.len(), 3);
            assert!(batch.checkpoint.shards.contains_key("shard-1"));
            assert!(batch.checkpoint.shards.contains_key("shard-2"));
            assert!(batch.checkpoint.shards.contains_key("shard-3"));

            let shard2_checkpoint = batch.checkpoint.shards.get("shard-2").expect("shard-2");
            assert_eq!(shard2_checkpoint.sequence_number, "200");
            assert_eq!(shard2_checkpoint.parent_id, Some("shard-1".to_string()));
        }

        /// Verifies that duplicate `shard_id`s are handled consistently.
        /// The implementation skips duplicates to ensure consistency between
        /// records and checkpoints.
        #[test]
        fn test_duplicate_shard_id_is_deduplicated() {
            // Two results with the same shard_id but different checkpoints
            let results = vec![
                ShardPollResult {
                    shard_id: "shard-1".to_string(),
                    outcome: PollOutcome::Records {
                        records: vec![create_record("100")],
                    },
                    last_checkpoint: create_checkpoint("100", None),
                    current_watermark: Some(system_time_from_secs(1000)),
                },
                ShardPollResult {
                    shard_id: "shard-1".to_string(), // DUPLICATE - will be skipped
                    outcome: PollOutcome::Records {
                        records: vec![create_record("200")],
                    },
                    last_checkpoint: create_checkpoint("200", None),
                    current_watermark: Some(system_time_from_secs(2000)),
                },
            ];

            let batch = combine_shard_batches(results);

            // With the fix, duplicates are skipped, so we get exactly 1 checkpoint and 1 record
            let checkpoint_count = batch.checkpoint.shards.len();
            let record_count = batch.records.len();

            // Both should be 1 - only the first occurrence is processed
            assert_eq!(checkpoint_count, 1, "Should have exactly 1 checkpoint");
            assert_eq!(
                record_count, 1,
                "Should have exactly 1 record (duplicate skipped)"
            );

            // Verify the first checkpoint was kept (sequence "100")
            let checkpoint = batch.checkpoint.shards.get("shard-1").expect("shard-1");
            assert_eq!(checkpoint.sequence_number, "100");
        }
    }
}
