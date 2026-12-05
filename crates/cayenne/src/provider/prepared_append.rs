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

//! An append's inline payload, prepared before the append reaches the
//! table's serialized write.
//!
//! An inline append encodes its batches as an Arrow IPC stream and compresses
//! it ([`super::super::inline_payload`]) inside the table's serialized write,
//! so every append queued behind it waits for that work, although it needs
//! nothing from the write's order. [`prepare`] does the same work earlier, on
//! the caller's thread, and keeps the result beside the batches it was made
//! from; the write then takes it ([`take`]) instead of encoding and compressing
//! again, when it is handed exactly those batches. Batches are matched by the
//! buffers they share, so a batch the write path rebuilt from new buffers, or
//! under another schema, finds nothing and is encoded inside the write as
//! before. Taking a payload is the only way one is used, and a payload made from
//! the same buffers under the same schema is the payload the write would make.

use std::collections::VecDeque;
use std::sync::LazyLock;
use std::sync::atomic::{AtomicU64, Ordering};

use arrow::array::RecordBatch;
use parking_lot::Mutex;

/// The most payloads kept waiting for their write. A payload not taken by then
/// (its write took another path, or rebuilt its batches) is dropped, oldest
/// first, so a path that never takes them holds at most this many.
const MAX_PREPARED: usize = 32;

/// One append's prepared payload.
pub(crate) struct PreparedAppend {
    /// The batches the payload was made from, which also keep their buffers
    /// alive while the payload waits, so a match by buffer cannot be a reuse
    /// of freed memory.
    inputs: Vec<RecordBatch>,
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

static PREPARED: LazyLock<Mutex<VecDeque<PreparedAppend>>> =
    LazyLock::new(|| Mutex::new(VecDeque::with_capacity(MAX_PREPARED)));
static TAKEN: AtomicU64 = AtomicU64::new(0);
static MISSED: AtomicU64 = AtomicU64::new(0);

/// Encode and compress `batches` as an inline append of them would, and keep
/// the result for that append's write ([`take`]). Does nothing for batches too
/// small to be compressed, whose encoding inside the write is cheap, or that
/// fail to encode, which the write then reports. CPU-bound: call it off the
/// async runtime.
pub fn prepare(batches: &[RecordBatch]) {
    let Some(first) = batches.first() else {
        return;
    };
    let coalesced = if batches.len() > 1 {
        match arrow::compute::concat_batches(first.schema_ref(), batches) {
            Ok(coalesced) => Some(coalesced),
            Err(_) => return,
        }
    } else {
        None
    };
    let ipc = match &coalesced {
        Some(coalesced) => super::table::serialize_batches_to_ipc(std::slice::from_ref(coalesced)),
        None => super::table::serialize_batches_to_ipc(batches),
    };
    let Ok(ipc) = ipc else {
        return;
    };
    if !crate::inline_payload::worth_compressing(ipc.len()) {
        return;
    }
    let ipc_len = ipc.len();
    let payload = crate::inline_payload::compress(ipc);
    let mut prepared = PREPARED.lock();
    if prepared.len() >= MAX_PREPARED {
        prepared.pop_front();
    }
    prepared.push_back(PreparedAppend {
        inputs: batches.to_vec(),
        coalesced,
        ipc_len,
        payload,
    });
}

/// The payload [`prepare`] made from exactly `batches`, removed from those
/// waiting; `None` when none was, and the write encodes them itself.
pub(crate) fn take(batches: &[RecordBatch]) -> Option<PreparedAppend> {
    let taken = {
        let mut prepared = PREPARED.lock();
        prepared
            .iter()
            .position(|entry| same_batches(&entry.inputs, batches))
            .and_then(|index| prepared.remove(index))
    };
    let counter = if taken.is_some() { &TAKEN } else { &MISSED };
    let count = counter.fetch_add(1, Ordering::Relaxed) + 1;
    if count.is_multiple_of(256) {
        tracing::debug!(
            target: "cayenne::prepared_append",
            taken = TAKEN.load(Ordering::Relaxed),
            missed = MISSED.load(Ordering::Relaxed),
            "prepared inline appends taken and missed"
        );
    }
    taken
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
