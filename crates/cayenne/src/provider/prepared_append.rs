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
//! A write handed several appends' batches in a row (the runtime coalesces
//! appends queued behind one write) takes their payloads too, when every one of
//! them has finished: each payload's frames are cut at its stream's schema
//! message and end-of-stream marker, so the write joins the appends' record
//! batches between one schema message and one marker
//! ([`super::super::inline_payload::splice`]) without compressing anything
//! again. That entry holds one record batch per append, where a write that
//! encodes its batches itself concatenates them into one: the same rows in the
//! same order.
//!
//! The write never waits for a job that has not started: it claims the work and
//! does it itself, as it would without a job, and the job then does nothing. It
//! waits only for a job already running, which is doing the write's own work.

use std::collections::VecDeque;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, LazyLock};

use arrow::array::RecordBatch;
use arrow::datatypes::DataType;
use arrow::error::ArrowError;
use parking_lot::Mutex;
use tokio::sync::Notify;

use crate::inline_payload::{self, PartedPayload};

/// The most registered appends kept waiting for their write. One not taken by
/// then (its write took another path, or rebuilt its batches) is dropped,
/// oldest first, so a path that never takes them holds at most this many.
const MAX_PENDING: usize = 32;

/// The payload a write takes.
pub(crate) struct PreparedAppend {
    /// What the stored entry decodes to, which the write gives the inline cache:
    /// each append's batches concatenated into one when there were several, as
    /// the write concatenates them.
    pub(crate) batches: Vec<RecordBatch>,
    /// The length of the uncompressed IPC stream, which the write's size cap
    /// judges.
    pub(crate) ipc_len: usize,
    /// What the write stores.
    pub(crate) payload: Vec<u8>,
}

/// One append's finished work.
struct Prepared {
    batches: Vec<RecordBatch>,
    ipc_len: usize,
    payload: Payload,
}

enum Payload {
    /// Compressed with its frames cut at the stream's schema message and
    /// end-of-stream marker, so a write of several appends can join it with
    /// theirs.
    Parted(PartedPayload),
    /// What [`inline_payload::compress`] stores: for a schema with a dictionary
    /// column, whose record batches refer to the dictionaries written before
    /// them and so cannot be moved into another append's stream, or a stream
    /// that does not shrink.
    Whole(Vec<u8>),
}

impl Payload {
    fn into_payload(self) -> Vec<u8> {
        match self {
            Payload::Parted(parted) => parted.into_payload(),
            Payload::Whole(payload) => payload,
        }
    }
}

enum SlotState {
    /// Registered; no thread has started the work.
    Pending,
    /// The job is doing the work.
    Running,
    /// The job finished: the payload, or `None` when the batches are too small
    /// to compress or failed to encode, which the write then handles itself.
    Done(Option<Prepared>),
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
static JOINED: AtomicU64 = AtomicU64::new(0);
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

/// [`begin`] `batches` and run the job on rayon's pool, off the async runtime.
pub fn prepare_on_compute_pool(batches: &[RecordBatch]) {
    let job = begin(batches);
    rayon::spawn(move || job.run());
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
fn prepare(batches: &[RecordBatch]) -> Option<Prepared> {
    let first = batches.first()?;
    let stored = if batches.len() > 1 {
        vec![arrow::compute::concat_batches(first.schema_ref(), batches).ok()?]
    } else {
        batches.to_vec()
    };
    let (ipc, lead_end, middle_end) = encode(&stored).ok()?;
    if !inline_payload::worth_compressing(ipc.len()) {
        return None;
    }
    let ipc_len = ipc.len();
    let joinable = !first
        .schema_ref()
        .flattened_fields()
        .iter()
        .any(|field| matches!(field.data_type(), DataType::Dictionary(..)));
    let parted = joinable
        .then(|| {
            inline_payload::compress_parts(
                &ipc[..lead_end],
                &ipc[lead_end..middle_end],
                &ipc[middle_end..],
            )
        })
        .flatten();
    let payload = match parted {
        Some(parted) => Payload::Parted(parted),
        None => Payload::Whole(inline_payload::compress(ipc)),
    };
    Some(Prepared {
        batches: stored,
        ipc_len,
        payload,
    })
}

/// `batches` as the IPC stream the write stores (`serialize_batches_to_ipc`),
/// with where its schema message ends and where its end-of-stream marker
/// starts.
fn encode(batches: &[RecordBatch]) -> Result<(Vec<u8>, usize, usize), ArrowError> {
    let Some(first) = batches.first() else {
        return Ok((Vec::new(), 0, 0));
    };
    let mut ipc = Vec::with_capacity(super::table::ipc_stream_capacity(batches));
    let (lead_end, middle_end) = {
        let mut writer = arrow::ipc::writer::StreamWriter::try_new(&mut ipc, first.schema_ref())?;
        let lead_end = writer.get_ref().len();
        for batch in batches {
            writer.write(batch)?;
        }
        let middle_end = writer.get_ref().len();
        writer.finish()?;
        (lead_end, middle_end)
    };
    Ok((ipc, lead_end, middle_end))
}

/// The payload prepared for exactly `batches`: one registered append's, or
/// several registered appends' joined when `batches` are theirs in a row. Taken
/// when every job has finished and awaited while one is running; `None` when a
/// job has not started (the write then does the work itself, and the job skips
/// it), a job made nothing, the appends' payloads cannot be joined, or nothing
/// covers `batches`.
pub(crate) async fn take(batches: &[RecordBatch]) -> Option<PreparedAppend> {
    let slots = claim_cover(batches);
    if slots.is_empty() {
        count(&MISSED);
        return None;
    }
    let mut finished = Vec::with_capacity(slots.len());
    for (index, slot) in slots.iter().enumerate() {
        if let Some(prepared) = finish(slot).await {
            finished.push(prepared);
        } else {
            // The write does the work itself; the jobs not yet started skip it.
            for rest in &slots[index + 1..] {
                let mut state = rest.state.lock();
                if matches!(*state, SlotState::Pending) {
                    *state = SlotState::Claimed;
                }
            }
            count(&CLAIMED);
            return None;
        }
    }
    if finished.len() == 1 {
        let prepared = finished.pop()?;
        count(&TAKEN);
        return Some(PreparedAppend {
            batches: prepared.batches,
            ipc_len: prepared.ipc_len,
            payload: prepared.payload.into_payload(),
        });
    }
    let joined = join(finished);
    count(if joined.is_some() { &JOINED } else { &CLAIMED });
    joined
}

/// The slots of registered appends whose batches, in order, are `batches`,
/// removed from the registry in that order; none (and nothing removed) when
/// they do not cover `batches` from end to end.
fn claim_cover(batches: &[RecordBatch]) -> Vec<Arc<Slot>> {
    let mut pending = PENDING.lock();
    let mut cover: Vec<usize> = Vec::new();
    let mut at = 0;
    while at < batches.len() {
        let rest = &batches[at..];
        let Some(index) = (0..pending.len()).find(|&index| {
            let inputs = &pending[index].inputs;
            !inputs.is_empty()
                && inputs.len() <= rest.len()
                && !cover.contains(&index)
                && same_batches(inputs, &rest[..inputs.len()])
        }) else {
            return Vec::new();
        };
        at += pending[index].inputs.len();
        cover.push(index);
    }
    // Remove from the highest index down, so the lower ones stay where they
    // are, and hand the slots back in the write's order.
    let mut removal: Vec<(usize, usize)> = cover
        .iter()
        .enumerate()
        .map(|(position, &index)| (index, position))
        .collect();
    removal.sort_unstable_by_key(|&(index, _)| std::cmp::Reverse(index));
    let mut slots: Vec<Option<Arc<Slot>>> = (0..cover.len()).map(|_| None).collect();
    for (index, position) in removal {
        slots[position] = pending.remove(index).map(|entry| entry.slot);
    }
    slots
        .into_iter()
        .collect::<Option<Vec<_>>>()
        .unwrap_or_default()
}

/// The job's result: taken when it has finished, awaited while it runs, and
/// `None` (the work claimed for the write) when it has not started.
async fn finish(slot: &Slot) -> Option<Prepared> {
    loop {
        let notified = slot.done.notified();
        {
            let mut state = slot.state.lock();
            match std::mem::replace(&mut *state, SlotState::Claimed) {
                SlotState::Pending | SlotState::Claimed => return None,
                SlotState::Done(prepared) => return prepared,
                SlotState::Running => *state = SlotState::Running,
            }
        }
        notified.await;
    }
}

/// Several appends' payloads joined, in order, into the payload of one stream
/// holding all of their record batches; `None` when one of them cannot be
/// joined.
fn join(appends: Vec<Prepared>) -> Option<PreparedAppend> {
    let parts = appends
        .iter()
        .map(|append| match &append.payload {
            Payload::Parted(parted) => Some(parted),
            Payload::Whole(_) => None,
        })
        .collect::<Option<Vec<_>>>()?;
    let (payload, ipc_len) = inline_payload::splice(&parts)?;
    let batches = appends
        .into_iter()
        .flat_map(|append| append.batches)
        .collect();
    Some(PreparedAppend {
        batches,
        ipc_len,
        payload,
    })
}

fn count(counter: &AtomicU64) {
    let lookups = counter.fetch_add(1, Ordering::Relaxed) + 1;
    if lookups.is_multiple_of(256) {
        tracing::debug!(
            target: "cayenne::prepared_append",
            taken = TAKEN.load(Ordering::Relaxed),
            joined = JOINED.load(Ordering::Relaxed),
            claimed = CLAIMED.load(Ordering::Relaxed),
            missed = MISSED.load(Ordering::Relaxed),
            "prepared inline appends taken, joined from several appends, claimed by the write, and missed"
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
mod tests;
