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

//! An append's inline payload, prepared while the append waits for the table's
//! serialized write.
//!
//! An inline append encodes its batches as an Arrow IPC stream and compresses
//! it ([`super::super::inline_payload`]) inside the table's serialized write,
//! so every append queued behind it waits for that work, although it needs
//! nothing from the write's order. [`begin`] registers the batches and returns
//! a [`PrepareJob`] that does the same work on another thread while the append
//! queues; the write then [`take`]s the result instead of encoding and
//! compressing again, when it is handed exactly those batches. Batches are
//! matched by the buffers they share, so a batch the write path rebuilt from
//! new buffers, or under another schema, finds nothing and is encoded inside
//! the write as before. A payload made from the same buffers under the same
//! schema is the payload the write would make.
//!
//! The write never waits for a job that has not started: it claims the work and
//! does it itself, as it would without a job, and the job then does nothing. It
//! waits only for a job already running, which is doing the write's own work.

use std::collections::VecDeque;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, LazyLock};

use arrow::array::RecordBatch;
use parking_lot::Mutex;
use tokio::sync::Notify;

/// The most registered appends kept waiting for their write. One not taken by
/// then (its write took another path, or rebuilt its batches) is dropped,
/// oldest first, so a path that never takes them holds at most this many.
const MAX_PENDING: usize = 32;

/// One append's prepared payload.
pub(crate) struct PreparedAppend {
    /// The one batch the inputs were concatenated into, when there were several,
    /// as the write concatenates them.
    pub(crate) coalesced: Option<RecordBatch>,
    /// The length of the uncompressed IPC stream, which the write's size cap
    /// judges.
    pub(crate) ipc_len: usize,
    /// What the write stores: [`super::super::inline_payload::compress`] of the
    /// stream.
    pub(crate) payload: Vec<u8>,
}

enum SlotState {
    /// Registered; no thread has started the work.
    Pending,
    /// The job is doing the work.
    Running,
    /// The job finished: the payload, or `None` when the batches are too small
    /// to compress or failed to encode, which the write then handles itself.
    Done(Option<PreparedAppend>),
    /// The write claimed the work before the job started it, or took the result.
    Claimed,
}

struct Slot {
    state: Mutex<SlotState>,
    done: Notify,
}

struct Registered {
    /// The batches the payload is made from, which also keep their buffers
    /// alive while it waits, so a match by buffer cannot be a reuse of freed
    /// memory.
    inputs: Vec<RecordBatch>,
    slot: Arc<Slot>,
}

static PENDING: LazyLock<Mutex<VecDeque<Registered>>> =
    LazyLock::new(|| Mutex::new(VecDeque::with_capacity(MAX_PENDING)));
static TAKEN: AtomicU64 = AtomicU64::new(0);
static CLAIMED: AtomicU64 = AtomicU64::new(0);
static MISSED: AtomicU64 = AtomicU64::new(0);

/// The work [`begin`] registered, to run on another thread (it is CPU-bound:
/// run it off the async runtime).
pub struct PrepareJob {
    batches: Vec<RecordBatch>,
    slot: Arc<Slot>,
}

/// Register `batches` as an inline append's batches whose payload is about to
/// be prepared, and return the job that prepares it.
#[must_use]
pub fn begin(batches: &[RecordBatch]) -> PrepareJob {
    let slot = Arc::new(Slot {
        state: Mutex::new(SlotState::Pending),
        done: Notify::new(),
    });
    let mut pending = PENDING.lock();
    if pending.len() >= MAX_PENDING {
        pending.pop_front();
    }
    pending.push_back(Registered {
        inputs: batches.to_vec(),
        slot: Arc::clone(&slot),
    });
    PrepareJob {
        batches: batches.to_vec(),
        slot,
    }
}

impl PrepareJob {
    /// Encode and compress the batches as an inline append of them would, unless
    /// the write has already claimed the work.
    pub fn run(self) {
        {
            let mut state = self.slot.state.lock();
            if !matches!(*state, SlotState::Pending) {
                return;
            }
            *state = SlotState::Running;
        }
        let prepared =
            std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| prepare(&self.batches)))
                .ok()
                .flatten();
        *self.slot.state.lock() = SlotState::Done(prepared);
        self.slot.done.notify_one();
    }
}

impl Drop for PrepareJob {
    /// A job dropped without running leaves the work to the write, which claims
    /// it. One dropped while running (a panic outside the work, which `run`
    /// catches) marks it done with nothing, so a write waiting for it does the
    /// work itself instead of waiting forever.
    fn drop(&mut self) {
        let mut state = self.slot.state.lock();
        if matches!(*state, SlotState::Running) {
            *state = SlotState::Done(None);
            drop(state);
            self.slot.done.notify_one();
        }
    }
}

/// What the write would store for `batches`: `None` for batches too small to be
/// compressed, whose encoding inside the write is cheap, or that fail to encode,
/// which the write then reports.
fn prepare(batches: &[RecordBatch]) -> Option<PreparedAppend> {
    let first = batches.first()?;
    let coalesced = if batches.len() > 1 {
        Some(arrow::compute::concat_batches(first.schema_ref(), batches).ok()?)
    } else {
        None
    };
    let ipc = match &coalesced {
        Some(coalesced) => super::table::serialize_batches_to_ipc(std::slice::from_ref(coalesced)),
        None => super::table::serialize_batches_to_ipc(batches),
    }
    .ok()?;
    if !crate::inline_payload::worth_compressing(ipc.len()) {
        return None;
    }
    let ipc_len = ipc.len();
    Some(PreparedAppend {
        coalesced,
        ipc_len,
        payload: crate::inline_payload::compress(ipc),
    })
}

/// The payload prepared for exactly `batches`, when [`begin`] registered them:
/// taken when its job has finished, awaited when the job is running, and `None`
/// when the job has not started (the write then does the work itself, and the
/// job skips it) or nothing was registered.
pub(crate) async fn take(batches: &[RecordBatch]) -> Option<PreparedAppend> {
    let slot = {
        let mut pending = PENDING.lock();
        pending
            .iter()
            .position(|entry| same_batches(&entry.inputs, batches))
            .and_then(|index| pending.remove(index))
            .map(|entry| entry.slot)
    };
    match slot {
        None => {
            count(&MISSED);
            None
        }
        Some(slot) => loop {
            let notified = slot.done.notified();
            {
                let mut state = slot.state.lock();
                match std::mem::replace(&mut *state, SlotState::Claimed) {
                    SlotState::Pending | SlotState::Claimed => {
                        count(&CLAIMED);
                        break None;
                    }
                    SlotState::Done(prepared) => {
                        count(if prepared.is_some() { &TAKEN } else { &CLAIMED });
                        break prepared;
                    }
                    SlotState::Running => *state = SlotState::Running,
                }
            }
            notified.await;
        },
    }
}

fn count(counter: &AtomicU64) {
    let lookups = counter.fetch_add(1, Ordering::Relaxed) + 1;
    if lookups.is_multiple_of(256) {
        tracing::debug!(
            target: "cayenne::prepared_append",
            taken = TAKEN.load(Ordering::Relaxed),
            claimed = CLAIMED.load(Ordering::Relaxed),
            missed = MISSED.load(Ordering::Relaxed),
            "prepared inline appends taken, claimed by the write, and missed"
        );
    }
}

/// Whether `a` and `b` are the same batches: the same schema, and every column
/// over the same buffers at the same offset and length.
fn same_batches(a: &[RecordBatch], b: &[RecordBatch]) -> bool {
    a.len() == b.len()
        && a.iter().zip(b).all(|(a, b)| {
            a.num_rows() == b.num_rows()
                && a.schema_ref() == b.schema_ref()
                && a.columns().len() == b.columns().len()
                && a.columns()
                    .iter()
                    .zip(b.columns())
                    .all(|(x, y)| x.to_data().ptr_eq(&y.to_data()))
        })
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::{Int64Array, StringArray};
    use arrow::datatypes::{DataType, Field, Schema};

    /// A batch large enough to be compressed, over buffers of its own.
    fn batch(rows: i64, seed: i64) -> RecordBatch {
        let schema = Arc::new(Schema::new(vec![
            Field::new("k", DataType::Int64, false),
            Field::new("v", DataType::Utf8, false),
        ]));
        let keys = Int64Array::from_iter_values((0..rows).map(|i| i + seed));
        let values = StringArray::from_iter_values(
            (0..rows).map(|i| format!("record {i} of seed {seed}, with text to compress")),
        );
        RecordBatch::try_new(schema, vec![Arc::new(keys), Arc::new(values)])
            .expect("the test batch matches its schema")
    }

    #[tokio::test]
    async fn a_finished_job_hands_the_write_the_payload_the_write_would_make() {
        let batches = vec![batch(20_000, 1), batch(5_000, 2)];
        begin(&batches).run();
        let prepared = take(&batches)
            .await
            .expect("a finished job's payload is taken");
        let coalesced = arrow::compute::concat_batches(batches[0].schema_ref(), &batches)
            .expect("the test batches concatenate");
        let ipc = super::super::table::serialize_batches_to_ipc(std::slice::from_ref(&coalesced))
            .expect("the test batch encodes");
        assert!(crate::inline_payload::worth_compressing(ipc.len()));
        assert_eq!(prepared.ipc_len, ipc.len());
        assert_eq!(prepared.coalesced.as_ref(), Some(&coalesced));
        assert_eq!(prepared.payload, crate::inline_payload::compress(ipc));
    }

    #[tokio::test]
    async fn the_write_claims_a_job_that_has_not_started_and_the_job_then_does_nothing() {
        let batches = vec![batch(20_000, 3)];
        let job = begin(&batches);
        let slot = Arc::clone(&job.slot);
        assert!(take(&batches).await.is_none());
        job.run();
        assert!(matches!(*slot.state.lock(), SlotState::Claimed));
    }

    #[tokio::test]
    async fn equal_batches_over_other_buffers_find_nothing() {
        let batches = vec![batch(20_000, 4)];
        begin(&batches).run();
        assert!(take(&[batch(20_000, 4)]).await.is_none());
        assert!(take(&batches).await.is_some());
    }
}
