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

use std::hash::Hasher;

use twox_hash::XxHash3_64;

pub(crate) const BLOCK: usize = 4096;
pub(crate) const FRAME_HEADER: usize = 32;
const SEGMENT_HEADER: usize = 56;
const MAGIC: &[u8; 8] = b"SPICEWAL";
const VERSION: u32 = 1;

pub(crate) type LogId = [u8; 16];

/// What a segment file holds.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Kind {
    /// The records of a segment, as the log wrote them.
    Written,
    /// The readable records of a written segment in which an acknowledged record cannot be read,
    /// kept beside it for when its file is taken away.
    Kept,
    /// A kept copy that took its segment's place: the log goes past the records it lacks.
    Adopted,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct SegmentHeader {
    pub log_id: LogId,
    pub segment_no: u64,
    pub first_seq: u64,
    pub kind: Kind,
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum HeaderBlock {
    Valid(SegmentHeader),
    Blank,
    Invalid,
    Unsupported,
}

impl SegmentHeader {
    pub(crate) fn encode(&self, block: &mut [u8; BLOCK]) {
        block.fill(0);
        block[..8].copy_from_slice(MAGIC);
        block[8..12].copy_from_slice(&VERSION.to_le_bytes());
        let kind: u32 = match self.kind {
            Kind::Written => 0,
            Kind::Kept => 1,
            Kind::Adopted => 2,
        };
        block[12..16].copy_from_slice(&kind.to_le_bytes());
        block[16..32].copy_from_slice(&self.log_id);
        block[32..40].copy_from_slice(&self.segment_no.to_le_bytes());
        block[40..48].copy_from_slice(&self.first_seq.to_le_bytes());
        let sum = checksum(&self.log_id, &block[..48], &[]);
        block[48..SEGMENT_HEADER].copy_from_slice(&sum.to_le_bytes());
    }

    pub(crate) fn decode(block: &[u8]) -> HeaderBlock {
        if block.iter().all(|byte| *byte == 0) {
            return HeaderBlock::Blank;
        }
        if block.len() < SEGMENT_HEADER || &block[..8] != MAGIC {
            return HeaderBlock::Invalid;
        }
        let mut log_id = [0; 16];
        log_id.copy_from_slice(&block[16..32]);
        if u64_at(block, 48) != checksum(&log_id, &block[..48], &[]) {
            return HeaderBlock::Invalid;
        }
        if u32_at(block, 8) != VERSION {
            return HeaderBlock::Unsupported;
        }
        let kind = match u32_at(block, 12) {
            0 => Kind::Written,
            1 => Kind::Kept,
            2 => Kind::Adopted,
            _ => return HeaderBlock::Unsupported,
        };
        HeaderBlock::Valid(Self {
            log_id,
            segment_no: u64_at(block, 32),
            first_seq: u64_at(block, 40),
            kind,
        })
    }
}

/// A record, or a witness: a frame without a record, numbered as the next record will be, that
/// only states how far the log was acknowledged when it was written.
pub(crate) struct Frame<'a> {
    pub seq: u64,
    pub durable: u64,
    pub witness: bool,
    pub payload: &'a [u8],
    pub end: usize,
}

pub(crate) fn frame_len(payload: usize) -> usize {
    (FRAME_HEADER + payload).next_multiple_of(8)
}

pub(crate) fn encode_frame(
    buf: &mut Vec<u8>,
    log_id: &LogId,
    seq: u64,
    durable: u64,
    witness: bool,
    len: u32,
    payload: &[u8],
) {
    let start = buf.len();
    buf.extend_from_slice(&seq.to_le_bytes());
    buf.extend_from_slice(&durable.to_le_bytes());
    buf.extend_from_slice(&len.to_le_bytes());
    buf.extend_from_slice(&u32::from(witness).to_le_bytes());
    let sum = checksum(log_id, &buf[start..], payload);
    buf.extend_from_slice(&sum.to_le_bytes());
    buf.extend_from_slice(payload);
    buf.resize(start + frame_len(payload.len()), 0);
}

pub(crate) fn decode_frame<'a>(segment: &'a [u8], at: usize, log_id: &LogId) -> Option<Frame<'a>> {
    let start = at.checked_add(FRAME_HEADER)?;
    let head = segment.get(at..start)?;
    let seq = u64_at(head, 0);
    let len = usize::try_from(u32_at(head, 16)).ok()?;
    let payload = segment.get(start..start.checked_add(len)?)?;
    let kind = u32_at(head, 20);
    let sound = seq > 0 && kind <= 1 && u64_at(head, 24) == checksum(log_id, &head[..24], payload);
    sound.then(|| Frame {
        seq,
        durable: u64_at(head, 8),
        witness: kind == 1,
        payload,
        end: (start + len).next_multiple_of(8),
    })
}

/// The number and the end of the frame at `at`, as its header states them, whether or not the
/// frame can be read.
pub(crate) fn stated(segment: &[u8], at: usize) -> Option<(u64, usize)> {
    let start = at.checked_add(FRAME_HEADER)?;
    let head = segment.get(at..start)?;
    let len = usize::try_from(u32_at(head, 16)).ok()?;
    let end = start.checked_add(len)?.checked_next_multiple_of(8)?;
    (u32_at(head, 20) <= 1 && end <= segment.len()).then(|| (u64_at(head, 0), end))
}

pub(crate) fn wide(value: usize) -> u64 {
    u64::try_from(value).unwrap_or(u64::MAX)
}

pub(crate) fn checksum(log_id: &LogId, head: &[u8], payload: &[u8]) -> u64 {
    let mut hasher = XxHash3_64::with_seed(u64_at(log_id, 0) ^ u64_at(log_id, 8));
    hasher.write(head);
    hasher.write(payload);
    hasher.finish()
}

fn u64_at(bytes: &[u8], at: usize) -> u64 {
    let mut value = [0; 8];
    value.copy_from_slice(&bytes[at..at + 8]);
    u64::from_le_bytes(value)
}

fn u32_at(bytes: &[u8], at: usize) -> u32 {
    let mut value = [0; 4];
    value.copy_from_slice(&bytes[at..at + 4]);
    u32::from_le_bytes(value)
}
