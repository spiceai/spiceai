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

use std::collections::{BTreeMap, VecDeque};
use std::io;

use snafu::{ResultExt, ensure};

use crate::format::{
    BLOCK, FRAME_HEADER, Frame, HeaderBlock, Kind, LogId, SegmentHeader, checksum, decode_frame,
    encode_frame, frame_len, stated, wide,
};
use crate::storage::{SegmentFile, Storage};
use crate::{
    ClosedSnafu, InconsistentSnafu, InvalidOptionsSnafu, IoSnafu, MissingRecordsSnafu, Options,
    RecordTooLargeSnafu, Result, Unreadable, UnreadableSnafu,
};

// The last frame-sized space in the block is outside the segment header. A full
// log can record its final sync here without rewriting any record or allocating
// a segment beyond its disk budget. A new segment header clears the whole block.
const FULL_WITNESS: usize = BLOCK - FRAME_HEADER;

struct Segment {
    slot: u32,
    no: u64,
    first_seq: u64,
    adopted: bool,
    sealed_until: usize,
}

/// A segment file found at an open, as its header states it.
#[derive(Clone, Copy)]
struct Found {
    slot: u32,
    first_seq: u64,
    /// The file is a kept copy that took its segment's place: it lacks records of the segment.
    adopted: bool,
    content_hash: u64,
    sealed_until: u64,
    adopted_through: u64,
}

pub(crate) struct Engine<S: Storage> {
    storage: S,
    options: Options,
    log_id: LogId,
    active: VecDeque<Segment>,
    free: Vec<u32>,
    next_slot: u32,
    last_no: u64,
    file: Option<S::File>,
    offset: usize,
    /// Decoded bytes remaining in this segment, including any space that
    /// can only be used by a record that does not expand on replay.
    decoded_left: Option<usize>,
    next_seq: u64,
    durable: u64,
    released_through: u64,
    unwitnessed: bool,
    failed: bool,
    /// Records whose bytes may have reached the device during the last append attempt.
    attempted: usize,
    buf: Vec<u8>,
    unreadable: Option<Unreadable>,
    skipped: u64,
    /// Half-open record ranges backed by an explicitly adopted kept copy.
    skipped_ranges: Vec<(u64, u64)>,
}

fn at<S: Storage, T>(
    storage: &S,
    action: &'static str,
    slot: u32,
    result: io::Result<T>,
) -> Result<T> {
    result.context(IoSnafu {
        action,
        path: storage.path(slot),
    })
}

fn read_all<S: Storage>(storage: &S, slot: u32, image: &mut [u8]) -> Result<()> {
    let (mut file, _) = at(storage, "open", slot, storage.open(slot))?;
    at(storage, "read", slot, file.read_at(0, image))
}

fn read_found<S: Storage>(
    storage: &S,
    found: Found,
    log_id: &LogId,
    from_seq: u64,
    image: &mut [u8],
) -> Result<()> {
    if found.adopted {
        let sealed_until = usize::try_from(found.sealed_until).ok();
        ensure!(
            sealed_until.is_some_and(|end| end >= BLOCK && end <= image.len() && end % BLOCK == 0),
            InconsistentSnafu {
                path: storage.path(found.slot),
                reason: "has an invalid adopted-copy boundary",
            }
        );
        let end = sealed_until.unwrap_or(BLOCK);
        if from_seq > found.adopted_through {
            image.fill(0);
            let (mut file, _) = at(storage, "open", found.slot, storage.open(found.slot))?;
            at(
                storage,
                "read",
                found.slot,
                file.read_at(0, &mut image[..BLOCK]),
            )?;
            ensure!(
                matches!(
                    SegmentHeader::decode(&image[..BLOCK]),
                    HeaderBlock::Valid(header)
                        if matches!(header.kind, Kind::Adopted | Kind::Kept)
                            && header.log_id == *log_id
                            && header.first_seq == found.first_seq
                            && header.content_hash == found.content_hash
                            && header.sealed_until == found.sealed_until
                            && header.adopted_through == found.adopted_through
                ),
                InconsistentSnafu {
                    path: storage.path(found.slot),
                    reason: "changed while reading its adopted segment; retry recovery",
                }
            );
            return at(
                storage,
                "read",
                found.slot,
                file.read_at(end, &mut image[end..]),
            );
        }
        read_all(storage, found.slot, image)?;
        ensure!(
            checksum(log_id, b"adopted segment", &image[BLOCK..end]) == found.content_hash,
            InconsistentSnafu {
                path: storage.path(found.slot),
                reason: "changed after its kept copy was adopted; restore it from backup",
            }
        );
    } else {
        read_all(storage, found.slot, image)?;
    }
    Ok(())
}

fn overwrite<S: Storage>(storage: &S, slot: u32, offset: usize, bytes: &[u8]) -> Result<()> {
    let (mut file, _) = at(storage, "open", slot, storage.open(slot))?;
    at(storage, "write", slot, file.write_at(offset, bytes))?;
    at(storage, "sync", slot, file.sync())
}

/// Publish a discard marker before erasing the body. Recovery can finish the
/// erasure even if power fails after the body changes but before the header clears.
fn clear_segment<S: Storage>(
    storage: &S,
    slot: u32,
    zeros: &[u8],
    log_id: LogId,
    from_seq: u64,
) -> Result<()> {
    let mut marker = [0; BLOCK];
    SegmentHeader {
        log_id,
        segment_no: 0,
        first_seq: from_seq,
        kind: Kind::Clearing,
        content_hash: 0,
        sealed_until: 0,
        adopted_through: 0,
    }
    .encode(&mut marker);
    overwrite(storage, slot, 0, &marker)?;
    overwrite(storage, slot, BLOCK, &zeros[BLOCK..])?;
    overwrite(storage, slot, 0, &zeros[..BLOCK])
}

/// The frames of a segment that are found without the frame before them: the one at `pos`, and
/// the first of each group after it, which starts on a block boundary.
fn frames_from<'a>(
    image: &'a [u8],
    pos: usize,
    log_id: &'a LogId,
) -> impl Iterator<Item = (usize, Frame<'a>)> {
    std::iter::once(pos)
        .chain((pos.next_multiple_of(BLOCK)..image.len()).step_by(BLOCK))
        .filter_map(move |at| decode_frame(image, at, log_id).map(|frame| (at, frame)))
}

/// The byte ranges of frames in a segment's image.
type Spans = Vec<(usize, usize)>;

/// The first frame that can be read after the unreadable frame of record `expected` at `pos`,
/// found by the lengths that the frames between the two state: its number, where it is, and
/// where the headers that led to it are. A group is one write, so a record of it that cannot be
/// read need not take the records after it along.
fn after_unreadable(
    image: &[u8],
    pos: usize,
    expected: u64,
    log_id: &LogId,
) -> Option<(u64, usize, Spans)> {
    after_unreadable_at(image, pos, expected, log_id).or_else(|| {
        let boundary = pos.next_multiple_of(BLOCK);
        (boundary != pos)
            .then(|| after_unreadable_at(image, boundary, expected, log_id))
            .flatten()
    })
}

fn after_unreadable_at(
    image: &[u8],
    pos: usize,
    expected: u64,
    log_id: &LogId,
) -> Option<(u64, usize, Spans)> {
    let (mut at, mut seq) = (pos, expected);
    let mut headers = Vec::new();
    loop {
        let (stated_seq, end) = stated(image, at)?;
        if stated_seq != seq {
            return None;
        }
        headers.push((at, at + FRAME_HEADER));
        (at, seq) = (end, seq + 1);
        if let Some(frame) = decode_frame(image, at, log_id) {
            return (frame.seq == seq).then_some((seq, at, headers));
        }
    }
}

/// The highest "every record through here was acknowledged" claim that a frame after `expected`
/// makes about `expected` itself.
fn claims(image: &[u8], pos: usize, log_id: &LogId, expected: u64) -> u64 {
    let terminal = decode_frame(image, FULL_WITNESS, log_id)
        .filter(|frame| frame.witness && frame.end == BLOCK)
        .map(|frame| (FULL_WITNESS, frame));
    let known = frames_from(image, pos, log_id)
        .chain(terminal)
        .filter(|(_, frame)| frame.seq > expected && frame.durable >= expected)
        .map(|(_, frame)| frame.durable)
        .chain(
            after_unreadable(image, pos, expected, log_id)
                .and_then(|(_, at, _)| decode_frame(image, at, log_id))
                .filter(|frame| frame.witness && frame.durable >= expected)
                .map(|frame| frame.durable),
        )
        .max()
        .unwrap_or(0);
    if known >= expected {
        return known;
    }
    // A zeroed first sector can erase the damaged record's entire header
    // while leaving an inline witness farther on. A clean end has no bytes
    // after `pos` and needs no recovery scan.
    if image[pos..].iter().all(|byte| *byte == 0) {
        return 0;
    }
    (pos..=image.len().saturating_sub(FRAME_HEADER))
        .step_by(8)
        .filter_map(|at| {
            let header = image.get(at..at + FRAME_HEADER)?;
            (header[16..24] == [0, 0, 0, 0, 1, 0, 0, 0])
                .then(|| decode_frame(image, at, log_id))
                .flatten()
        })
        .filter(|frame| frame.witness && frame.seq > expected && frame.durable >= expected)
        .map(|frame| frame.durable)
        .max()
        .unwrap_or(0)
}

/// Gives each file in `orphans`, a segment known only by the record it starts with, its number
/// among the segments in `valid`, and returns the numbers given. A file that cannot be placed
/// goes to `unheaded`.
fn number_by_first_record(
    valid: &mut BTreeMap<u64, Found>,
    mut orphans: Vec<(u64, u32)>,
    unheaded: &mut Vec<u32>,
) -> Vec<u64> {
    let headed: BTreeMap<u64, u64> = valid
        .iter()
        .map(|(no, found)| (found.first_seq, *no))
        .collect();
    orphans.sort_unstable();
    let mut placed: Vec<(u64, u32)> = Vec::new();
    for (at, &(first, slot)) in orphans.iter().enumerate() {
        let repeated = (at > 0 && orphans[at - 1].0 == first)
            || orphans.get(at + 1).is_some_and(|next| next.0 == first);
        if repeated || headed.contains_key(&first) {
            unheaded.push(slot);
        } else {
            placed.push((first, slot));
        }
    }
    let last = headed.iter().next_back().map(|(first, no)| (*first, *no));
    let mut given = Vec::new();
    // Before a headed segment: downwards from the number below it.
    let mut below: Option<(u64, u64)> = None;
    for &(first, slot) in placed.iter().rev() {
        let Some((_, &follows)) = headed.range(first + 1..).next() else {
            continue;
        };
        let no = match below {
            Some((of, lowest)) if of == follows => lowest.checked_sub(1),
            _ => follows.checked_sub(1),
        };
        let before = headed.range(..first).next_back().map(|(_, no)| *no);
        match no {
            Some(no) if no >= 1 && before.is_none_or(|before| no > before) => {
                below = Some((follows, no));
                valid.insert(
                    no,
                    Found {
                        slot,
                        first_seq: first,
                        adopted: false,
                        content_hash: 0,
                        sealed_until: 0,
                        adopted_through: 0,
                    },
                );
                given.push(no);
            }
            _ => unheaded.push(slot),
        }
    }
    // After the last headed segment: upwards from the number after it.
    let mut next = last.map_or(1, |(_, no)| no + 1);
    for &(first, slot) in &placed {
        if last.is_some_and(|(last, _)| first < last) {
            continue;
        }
        valid.insert(
            next,
            Found {
                slot,
                first_seq: first,
                adopted: false,
                content_hash: 0,
                sealed_until: 0,
                adopted_through: 0,
            },
        );
        given.push(next);
        next += 1;
    }
    given
}

/// Whether a file with an unreadable header provably holds only released records. The segment
/// header is synced before records, but a later witness update can damage its sector, so an
/// unreadable header may still precede acknowledged records. The file's own copy of the log id
/// is tried too, for when no other file gives it.
fn only_released(image: &[u8], expected: u64, log_id: &LogId) -> bool {
    let mut own = *log_id;
    own.copy_from_slice(&image[16..32]);
    let mut frames = (BLOCK..image.len())
        .step_by(BLOCK)
        .filter_map(|at| decode_frame(image, at, log_id).or_else(|| decode_frame(image, at, &own)))
        .peekable();
    let blank = frames.peek().is_none() && image[BLOCK..].iter().all(|byte| *byte == 0);
    blank || (frames.peek().is_some() && frames.all(|frame| frame.seq < expected))
}

/// The copy kept beside the segment in `image`: the frames of it that were read, at `read`, where
/// they are in the segment. `read` also has the header of each frame that was not read and whose
/// stated length led to one that was. A witness in the header states that
/// every record before `next` was acknowledged, so that a log that goes on from the copy numbers
/// no record as one the segment held.
fn kept_copy(header: &SegmentHeader, image: &[u8], read: &[(usize, usize)], next: u64) -> Vec<u8> {
    let mut copy = vec![0u8; image.len()];
    let mut header = *header;
    header.sealed_until = wide(
        read.iter()
            .map(|(_, end)| *end)
            .max()
            .unwrap_or(BLOCK)
            .next_multiple_of(BLOCK),
    );
    header.adopted_through = next.saturating_sub(1);
    for (from, to) in read {
        copy[*from..*to].copy_from_slice(&image[*from..*to]);
    }
    let mut witness = Vec::with_capacity(FRAME_HEADER);
    encode_frame(
        &mut witness,
        &header.log_id,
        next,
        next.saturating_sub(1),
        true,
        0,
        &[],
    );
    // The header is discoverable even after a damaged frame, and never
    // consumes the last free block the writer may need to make progress.
    copy[FULL_WITNESS..BLOCK].copy_from_slice(&witness);
    let end = usize::try_from(header.sealed_until).unwrap_or(image.len());
    header.content_hash = checksum(&header.log_id, b"adopted segment", &copy[BLOCK..end]);
    let mut block = [0u8; BLOCK];
    header.encode(&mut block);
    copy[..FULL_WITNESS].copy_from_slice(&block[..FULL_WITNESS]);
    copy
}

/// Reconstruct the remaining decoded capacity in the last segment only.
/// A writer may have admitted up to one segment's usable payload in
/// expanding records. Without a decoder, reserve that much and count
/// all stored bytes as a possible raw suffix, including earlier reopens.
fn recovered_space(
    options: Options,
    image: &[u8],
    log_id: &LogId,
    read: &[(usize, usize)],
    adopted: bool,
) -> Option<usize> {
    let mut left = options.segment_bytes;
    let mut stored = 0usize;
    let mut unknown = false;
    for &(offset, end) in read {
        let Some(frame) = decode_frame(image, offset, log_id) else {
            // Only a skipped record in an adopted copy lacks a payload.
            if adopted && end == offset + FRAME_HEADER {
                continue;
            }
            return None;
        };
        if frame.witness {
            continue;
        }
        let bytes = frame.payload.len();
        stored = stored.checked_add(bytes)?;
        let decoded = options
            .recovered_size
            .and_then(|measure| measure(frame.payload));
        unknown |= decoded.is_none();
        // A known overrun seals the tail even if another record is unmeasurable.
        left = left.checked_sub(bytes.max(decoded.unwrap_or_default()))?;
    }
    if unknown {
        let reserve = options.segment_bytes - options.max_record_bytes();
        left = left.min(reserve.checked_sub(stored)?);
    }
    Some(left)
}

impl<S: Storage> Engine<S> {
    /// Opens the log and passes every record numbered `from_seq` or later that can be read to
    /// `on_record`, in order.
    ///
    /// When an acknowledged record cannot be read, the log takes no record and changes no file
    /// of its own ([`Engine::unreadable`]): the open still passes on the records after it, and
    /// keeps a copy of the readable records of the segment beside it. Once that segment's file
    /// is gone, an open goes on from the copy, past the records it lacks ([`Engine::skipped`]);
    /// once the file reads whole again, the copy is dropped.
    pub(crate) fn open(
        storage: S,
        options: Options,
        expected_log_id: Option<LogId>,
        from_seq: u64,
        on_record: &mut dyn FnMut(u64, &[u8]),
    ) -> Result<Self> {
        options.check()?;
        ensure!(
            from_seq > 0,
            InvalidOptionsSnafu {
                reason: "record numbers start at 1"
            }
        );
        let size = options.segment_bytes;
        let mut image = vec![0u8; size];
        let mut valid: BTreeMap<u64, Found> = BTreeMap::new();
        let mut kept: BTreeMap<u64, Found> = BTreeMap::new();
        let mut unheaded = Vec::new();
        let mut free = Vec::new();
        let mut clearing = Vec::new();
        // Copies that a later copy of the same segment replaced.
        let mut replaced = Vec::new();
        let mut log_id: Option<LogId> = expected_log_id;
        let mut next_slot = 0u32;
        let slots = storage.slots().context(IoSnafu {
            action: "list",
            path: storage.root(),
        })?;
        for slot in slots {
            next_slot = next_slot.max(slot.saturating_add(1));
            let (mut file, len) = at(&storage, "open", slot, storage.open(slot))?;
            let inconsistent = |reason| InconsistentSnafu {
                path: storage.path(slot),
                reason,
            };
            ensure!(
                len == wide(size),
                inconsistent("is not the size of this log's segments")
            );
            at(&storage, "read", slot, file.read_at(0, &mut image[..BLOCK]))?;
            match SegmentHeader::decode(&image[..BLOCK]) {
                HeaderBlock::Blank => {
                    at(
                        &storage,
                        "read",
                        slot,
                        file.read_at(BLOCK, &mut image[BLOCK..]),
                    )?;
                    if image[BLOCK..].iter().all(|byte| *byte == 0) {
                        free.push(slot);
                    } else {
                        unheaded.push(slot);
                    }
                }
                HeaderBlock::Invalid => unheaded.push(slot),
                HeaderBlock::Unsupported => {
                    return inconsistent("was written by a newer version of the log").fail();
                }
                HeaderBlock::Valid(header) => {
                    ensure!(
                        *log_id.get_or_insert(header.log_id) == header.log_id,
                        inconsistent("belongs to another log")
                    );
                    if header.kind == Kind::Clearing {
                        ensure!(
                            from_seq >= header.first_seq,
                            inconsistent("was cleared after the requested ingest log position")
                        );
                        clearing.push(slot);
                        continue;
                    }
                    let found = Found {
                        slot,
                        first_seq: header.first_seq,
                        adopted: header.kind == Kind::Adopted,
                        content_hash: header.content_hash,
                        sealed_until: header.sealed_until,
                        adopted_through: header.adopted_through,
                    };
                    if header.kind == Kind::Kept {
                        // A copy is replaced by writing the new one first, in a higher slot.
                        if let Some(earlier) = kept.insert(header.segment_no, found) {
                            replaced.push(earlier.slot);
                        }
                    } else {
                        ensure!(
                            valid.insert(header.segment_no, found).is_none(),
                            inconsistent("repeats a segment number")
                        );
                    }
                }
            }
        }
        // A segment whose header cannot be read is known by the frame it starts with: a
        // segment's first frame, a record or a witness, carries the number that its header gives
        // as its first. Where no header gives the log's id, the file's own copy of it is tried.
        let mut orphans: Vec<(u64, u32)> = Vec::new();
        let mut unknown = Vec::new();
        for slot in unheaded {
            read_all(&storage, slot, &mut image)?;
            let mut own: LogId = [0; 16];
            own.copy_from_slice(&image[16..32]);
            let id = log_id.unwrap_or(own);
            match decode_frame(&image, BLOCK, &id) {
                Some(frame) => {
                    log_id = Some(id);
                    orphans.push((frame.seq, slot));
                }
                None => unknown.push(slot),
            }
        }
        let mut unheaded = unknown;
        let log_id = log_id.unwrap_or_else(|| *uuid::Uuid::new_v4().as_bytes());

        // A kept copy takes the place of a segment whose file is gone. Its header says so from
        // then on: were the file put back later, the two would be refused, not one dropped.
        let gone: Vec<u64> = kept
            .keys()
            .filter(|no| !valid.contains_key(no))
            .copied()
            .collect();
        for no in gone {
            if let Some(copy) = kept.remove(&no) {
                let sealed_until = usize::try_from(copy.sealed_until).ok();
                ensure!(
                    sealed_until.is_some_and(|end| end >= BLOCK && end <= size && end % BLOCK == 0),
                    InconsistentSnafu {
                        path: storage.path(copy.slot),
                        reason: "has an invalid kept-copy boundary",
                    }
                );
                let sealed_until = sealed_until.unwrap_or(BLOCK);
                if from_seq <= copy.adopted_through {
                    read_all(&storage, copy.slot, &mut image)?;
                    let content_hash =
                        checksum(&log_id, b"adopted segment", &image[BLOCK..sealed_until]);
                    ensure!(
                        copy.content_hash == content_hash,
                        InconsistentSnafu {
                            path: storage.path(copy.slot),
                            reason: "changed after its kept copy was written; restore it from backup",
                        }
                    );
                    let witness_through = decode_frame(&image, FULL_WITNESS, &log_id)
                        .filter(|frame| frame.witness)
                        .map(|frame| frame.durable);
                    let Some(witness_through) = witness_through else {
                        return InconsistentSnafu {
                            path: storage.path(copy.slot),
                            reason: "has no acknowledged-position witness in its kept copy",
                        }
                        .fail();
                    };
                    ensure!(
                        copy.adopted_through == witness_through,
                        InconsistentSnafu {
                            path: storage.path(copy.slot),
                            reason: "has a kept-copy witness that does not match its header",
                        }
                    );
                }
                let adopted_through = copy.adopted_through;
                let header = SegmentHeader {
                    log_id,
                    segment_no: no,
                    first_seq: copy.first_seq,
                    kind: Kind::Adopted,
                    content_hash: copy.content_hash,
                    sealed_until: wide(sealed_until),
                    adopted_through,
                };
                let mut block = [0u8; BLOCK];
                header.encode(&mut block);
                if !S::READ_ONLY {
                    overwrite(&storage, copy.slot, 0, &block[..FULL_WITNESS])?;
                }
                valid.insert(
                    no,
                    Found {
                        adopted: true,
                        content_hash: copy.content_hash,
                        sealed_until: wide(sealed_until),
                        adopted_through,
                        ..copy
                    },
                );
            }
        }

        // Each such segment takes the number that its place among the headed segments leaves it:
        // the numbers below the segment that follows it, or those after the last. A file that
        // starts where a headed segment or another such file starts is a copy, and stays unknown.
        let reheaded = number_by_first_record(&mut valid, orphans, &mut unheaded);

        let start = valid
            .iter()
            .rev()
            .find(|(_, found)| found.first_seq <= from_seq)
            .map(|(no, _)| *no);
        if start.is_none()
            && let Some((_, oldest)) = valid.first_key_value()
        {
            return MissingRecordsSnafu {
                path: storage.path(oldest.slot),
                from_seq,
                oldest: oldest.first_seq,
            }
            .fail();
        }

        let mut chain: Vec<Segment> = Vec::new();
        let mut expected = from_seq;
        let mut pos = BLOCK;
        // Where the walk first found no record, and the highest record a frame after that
        // states acknowledged.
        let mut first_stop: Option<u64> = None;
        let mut acknowledged = 0;
        let mut unreadable: Option<(u64, Unreadable)> = None;
        let mut skipped = 0u64;
        let mut skipped_ranges = Vec::new();
        let mut tail_witnessed = false;
        let mut tail_space = None;
        let mut tail_has_unmeasured_gap = false;
        if let Some(start) = start
            && let Some(&found) = valid.get(&start)
        {
            let mut current = (start, found);
            let mut read: Vec<(usize, usize)> = Vec::new();
            let mut other = Vec::new();
            read_found(&storage, found, &log_id, from_seq, &mut image)?;
            chain.push(Segment {
                slot: found.slot,
                no: start,
                first_seq: found.first_seq,
                adopted: found.adopted,
                sealed_until: usize::try_from(found.sealed_until).unwrap_or(usize::MAX),
            });
            if found.adopted && from_seq > found.adopted_through {
                // Every copied record is committed. Its sealed bytes are no
                // longer needed to establish the acknowledged suffix.
                expected = found.adopted_through + 1;
                pos = usize::try_from(found.sealed_until).unwrap_or(size);
            } else {
                expected = found.first_seq;
            }
            loop {
                let boundary = pos.next_multiple_of(BLOCK);
                let frame = [pos, boundary]
                    .into_iter()
                    .filter_map(|at| decode_frame(&image, at, &log_id).map(|frame| (at, frame)))
                    .find(|(_, frame)| frame.seq == expected);
                if let Some((at, frame)) = frame {
                    tail_witnessed = frame.witness;
                    if !frame.witness {
                        if frame.seq >= from_seq {
                            on_record(frame.seq, frame.payload);
                        }
                        expected += 1;
                    }
                    read.push((at, frame.end));
                    pos = frame.end;
                    continue;
                }
                let (no, segment) = current;
                let mut next = valid.get(&(no + 1)).copied();
                if next.is_none_or(|next| next.first_seq != expected) {
                    // A damaged witness occupies a block but consumes no number.
                    // Resume at a checksummed frame with the same sequence, even
                    // when the following group has no witness of its own yet.
                    if let Some((at, _)) = frames_from(&image, pos, &log_id)
                        .take_while(|(_, frame)| frame.seq <= expected)
                        .find(|(_, frame)| frame.seq == expected)
                    {
                        pos = at;
                        continue;
                    }
                    if first_stop.is_none() {
                        first_stop = Some(expected);
                        acknowledged = claims(&image, pos, &log_id, expected);
                        for later in valid.range(no + 1..).map(|(_, later)| later) {
                            other.resize(size, 0);
                            read_found(&storage, *later, &log_id, from_seq, &mut other)?;
                            let stated = claims(&other, BLOCK, &log_id, expected);
                            acknowledged = acknowledged.max(stated);
                        }
                    }
                    if acknowledged < expected {
                        // The log ends here.
                        next = None;
                    } else {
                        // An acknowledged record is not where the log wrote it. The walk goes
                        // on at the next record that can be read.
                        let in_group = after_unreadable(&image, pos, expected, &log_id);
                        let later = frames_from(&image, pos, &log_id)
                            .map(|(at, frame)| (frame.seq, at))
                            .chain(in_group.as_ref().map(|(seq, at, _)| (*seq, *at)))
                            .filter(|(seq, _)| *seq > expected)
                            .min();
                        let resume = later.map(|(_, at)| at);
                        if let Some((_, at, headers)) = in_group
                            && resume == Some(at)
                        {
                            // The copy kept of the segment states the same lengths.
                            read.extend(headers);
                        }
                        let found_next = match (later, next) {
                            (Some((seq, _)), _) => seq,
                            (None, Some(next)) => {
                                ensure!(
                                    next.first_seq > expected,
                                    InconsistentSnafu {
                                        path: storage.path(next.slot),
                                        reason: "starts before the end of the segment before it",
                                    }
                                );
                                next.first_seq
                            }
                            (None, None) => match valid.range(no + 2..).next() {
                                // The file of a segment between the two is gone, and no copy
                                // of it was kept.
                                Some((_, after)) if unreadable.is_none() => {
                                    return MissingRecordsSnafu {
                                        path: storage.path(after.slot),
                                        from_seq: expected,
                                        oldest: after.first_seq,
                                    }
                                    .fail();
                                }
                                Some(_) => expected,
                                None => acknowledged + 1,
                            },
                        };
                        // A released record can still be visible to an earlier reader.
                        // If its frame cannot be measured, this tail has no safe
                        // decoded capacity to hand to the writer.
                        if !segment.adopted && found_next > expected {
                            tail_has_unmeasured_gap = true;
                        }
                        let missing_from = expected.max(from_seq);
                        let adopted_end = if segment.adopted {
                            found_next.min(segment.adopted_through.saturating_add(1))
                        } else {
                            missing_from
                        };
                        if adopted_end > missing_from {
                            skipped += adopted_end - missing_from;
                            skipped_ranges.push((missing_from, adopted_end));
                        }
                        let unreadable_from = missing_from.max(adopted_end);
                        if found_next > unreadable_from {
                            let (broken, report) = unreadable.get_or_insert_with(|| {
                                (
                                    no,
                                    Unreadable {
                                        path: storage.path(segment.slot),
                                        seq: unreadable_from,
                                        records: 0,
                                    },
                                )
                            });
                            if *broken == no {
                                report.records += found_next - unreadable_from;
                            }
                        }
                        expected = found_next;
                        if let Some(at) = resume {
                            pos = at;
                            continue;
                        }
                    }
                }
                // The segment has been read through.
                let broken_here = unreadable.as_ref().is_some_and(|(broken, _)| *broken == no);
                if broken_here && !S::READ_ONLY && !segment.adopted {
                    // An adopted segment may contain intact copied records before this damage.
                    // A new copy made from only its readable suffix could authorize discarding
                    // those records if the adopted file were later removed.
                    let header = SegmentHeader {
                        log_id,
                        segment_no: no,
                        first_seq: segment.first_seq,
                        kind: Kind::Kept,
                        content_hash: 0,
                        sealed_until: 0,
                        adopted_through: 0,
                    };
                    let copy = kept_copy(&header, &image, &read, expected);
                    let current = match kept.get(&no) {
                        Some(earlier) => {
                            other.resize(size, 0);
                            read_all(&storage, earlier.slot, &mut other)?;
                            other == copy
                        }
                        None => false,
                    };
                    if !current {
                        let created = storage.create_with(next_slot, &copy);
                        at(&storage, "create", next_slot, created)?;
                        let new = Found {
                            slot: next_slot,
                            ..segment
                        };
                        if let Some(earlier) = kept.insert(no, new) {
                            replaced.push(earlier.slot);
                        }
                        next_slot += 1;
                    }
                }
                let Some(next) = next else {
                    // The writer can keep using a partial segment. Include records before
                    // the checkpoint, since a reader may still have an earlier view. An
                    // adopted tail may have skipped the contents of a sealed prefix.
                    if !S::READ_ONLY
                        && (!segment.adopted || from_seq <= segment.adopted_through)
                        && unreadable.is_none()
                        && !tail_has_unmeasured_gap
                    {
                        tail_space =
                            recovered_space(options, &image, &log_id, &read, segment.adopted);
                    }
                    break;
                };
                read_found(&storage, next, &log_id, from_seq, &mut image)?;
                chain.push(Segment {
                    slot: next.slot,
                    no: no + 1,
                    first_seq: next.first_seq,
                    adopted: next.adopted,
                    sealed_until: usize::try_from(next.sealed_until).unwrap_or(usize::MAX),
                });
                current = (no + 1, next);
                read.clear();
                tail_has_unmeasured_gap = false;
                if next.adopted && from_seq > next.adopted_through {
                    expected = next.adopted_through + 1;
                    pos = usize::try_from(next.sealed_until).unwrap_or(size);
                } else {
                    pos = BLOCK;
                }
                tail_witnessed = false;
            }
        }
        let tail_pos = pos.next_multiple_of(BLOCK).min(size);
        let tail = chain.last().map(|segment| (segment.slot, segment.no));
        if let Some(segment) = chain.last()
            && segment.adopted
        {
            ensure!(
                wide(tail_pos) >= wide(segment.sealed_until),
                InconsistentSnafu {
                    path: storage.path(segment.slot),
                    reason: "ends before its adopted-copy boundary",
                }
            );
        }
        let dirty_tail = tail.is_some() && image[tail_pos..].iter().any(|byte| *byte != 0);

        let settled = first_stop.unwrap_or(expected);
        for slot in &unheaded {
            read_all(&storage, *slot, &mut image)?;
            ensure!(
                only_released(&image, settled, &log_id),
                InconsistentSnafu {
                    path: storage.path(*slot),
                    reason: "has an unreadable header, and may hold records that are not released",
                }
            );
        }
        if S::READ_ONLY || unreadable.is_some() {
            // A follower reads under a shared lock. Only a writer repairs,
            // adopts or clears files, even if the old owner has exited.
            if !S::READ_ONLY {
                image.fill(0);
                for slot in replaced.into_iter().chain(clearing) {
                    clear_segment(&storage, slot, &image, log_id, from_seq)?;
                }
            }
            return Ok(Self {
                storage,
                options,
                log_id,
                active: VecDeque::new(),
                free: Vec::new(),
                next_slot,
                last_no: 0,
                file: None,
                offset: 0,
                decoded_left: None,
                next_seq: expected,
                durable: expected.saturating_sub(1),
                released_through: from_seq.saturating_sub(1),
                unwitnessed: false,
                failed: true,
                attempted: 0,
                buf: Vec::new(),
                unreadable: unreadable.map(|(_, record)| record),
                skipped,
                skipped_ranges,
            });
        }

        // A kept copy is dropped once its segment reads whole or is no longer part of the log.
        let mut discard = unheaded;
        discard.extend(kept.values().map(|copy| copy.slot));
        discard.append(&mut replaced);
        discard.append(&mut clearing);
        let mut released = Vec::new();
        for (no, found) in &valid {
            match (start, tail) {
                (Some(start), _) if *no < start => released.push(found.slot),
                (_, Some((_, tail_no))) if *no > tail_no => discard.push(found.slot),
                _ => {}
            }
        }

        // Nothing past the end of the log may read as a record later: a frame left here would be
        // taken for the next record once the records before it are written again.
        image.fill(0);
        if let Some((slot, _)) = tail
            && dirty_tail
        {
            overwrite(&storage, slot, tail_pos, &image[tail_pos..])?;
        }
        for slot in discard {
            clear_segment(&storage, slot, &image, log_id, from_seq)?;
            free.push(slot);
        }
        // A segment known by its records gets its header back before the log goes on from it.
        for segment in chain
            .iter()
            .filter(|segment| reheaded.contains(&segment.no))
        {
            let header = SegmentHeader {
                log_id,
                segment_no: segment.no,
                first_seq: segment.first_seq,
                kind: Kind::Written,
                content_hash: 0,
                sealed_until: 0,
                adopted_through: 0,
            };
            let mut block = [0u8; BLOCK];
            header.encode(&mut block);
            overwrite(&storage, segment.slot, 0, &block[..FULL_WITNESS])?;
        }

        let mut engine = Self {
            storage,
            options,
            log_id,
            active: VecDeque::new(),
            free,
            next_slot,
            last_no: tail.map_or(0, |(_, no)| no),
            file: None,
            offset: 0,
            decoded_left: None,
            next_seq: from_seq,
            durable: from_seq - 1,
            released_through: from_seq - 1,
            unwitnessed: false,
            failed: false,
            attempted: 0,
            buf: Vec::new(),
            unreadable: None,
            skipped,
            skipped_ranges,
        };
        if expected < from_seq {
            // The log restarts at `from_seq`. No file may keep a header from before the records
            // it skips, or a later open would walk from that file into the gap.
            released.extend(chain.iter().map(|segment| segment.slot));
            for slot in &released {
                clear_segment(&engine.storage, *slot, &image, log_id, from_seq)?;
            }
            engine.free.append(&mut released);
        } else if let Some((slot, tail_no)) = tail {
            engine.free.append(&mut released);
            engine.unwitnessed = valid.get(&tail_no).is_none_or(|found| {
                !found.adopted
                    || (expected > found.adopted_through.saturating_add(1) && !tail_witnessed)
            });
            let (file, _) = at(&engine.storage, "open", slot, engine.storage.open(slot))?;
            engine.file = Some(file);
            engine.offset = tail_pos;
            engine.decoded_left = (tail_pos == BLOCK)
                .then_some(options.segment_bytes)
                .or(tail_space);
            engine.active = chain.into();
            engine.next_seq = expected;
            engine.durable = expected - 1;
        }
        Ok(engine)
    }

    /// The acknowledged record that cannot be read, while the log takes no record for it.
    pub(crate) fn unreadable(&self) -> Option<&Unreadable> {
        self.unreadable.as_ref()
    }

    /// How many acknowledged records numbered `from_seq` or later the open went past: records of
    /// a segment whose file is gone, which the copy kept of it lacks.
    pub(crate) fn skipped(&self) -> u64 {
        self.skipped
    }

    /// Verify that each position through a published cursor is backed by one
    /// replayed record or by an explicitly adopted kept-copy gap.
    pub(crate) fn covers_prefix(
        &self,
        from_seq: u64,
        through: u64,
        records: impl IntoIterator<Item = u64>,
    ) -> bool {
        let end = u128::from(through) + 1;
        let mut next = u128::from(from_seq);
        let mut records = records.into_iter().filter(|id| *id <= through).peekable();
        let mut skipped = self
            .skipped_ranges
            .iter()
            .copied()
            .filter(|(start, _)| *start <= through)
            .peekable();
        while next < end {
            if records.peek().is_some_and(|id| u128::from(*id) == next) {
                records.next();
                next += 1;
            } else if let Some(&(start, stop)) = skipped.peek() {
                if u128::from(start) != next || stop <= start {
                    return false;
                }
                next = u128::from(stop).min(end);
                skipped.next();
            } else {
                return false;
            }
        }
        records.next().is_none() && skipped.next().is_none()
    }

    pub(crate) fn next_seq(&self) -> u64 {
        self.next_seq
    }

    pub(crate) fn max_group_bytes(&self) -> usize {
        self.options.max_group_bytes
    }

    pub(crate) fn attempted_in_last_append(&self) -> usize {
        self.attempted
    }

    pub(crate) fn log_id(&self) -> &LogId {
        &self.log_id
    }

    #[cfg(test)]
    pub(crate) fn append(&mut self, payloads: &[&[u8]]) -> Result<usize> {
        self.append_records(payloads.iter().map(|&payload| (payload, None)))
    }

    /// Writes a prefix of `payloads` as one group and returns how many it took, once they are on
    /// the device. `Ok(0)` means that every segment holds records that are not released.
    pub(crate) fn append_records<'a>(
        &mut self,
        payloads: impl Iterator<Item = (&'a [u8], Option<usize>)>,
    ) -> Result<usize> {
        self.attempted = 0;
        if let Some(unreadable) = &self.unreadable {
            return UnreadableSnafu {
                path: unreadable.path.clone(),
                seq: unreadable.seq,
            }
            .fail();
        }
        ensure!(!self.failed, ClosedSnafu);
        let mut payloads = payloads.peekable();
        let Some(&(first, decoded)) = payloads.peek() else {
            return Ok(0);
        };
        let max = self.options.max_record_bytes();
        ensure!(
            first.len() <= max,
            RecordTooLargeSnafu {
                bytes: first.len(),
                max
            }
        );
        let result = self.write_group(first.len(), decoded, payloads);
        self.failed = result.is_err();
        result
    }

    /// Writes a witness after the last group, so that an open can tell its records were
    /// acknowledged. Until a frame follows a group, a damaged record in it reads as a torn write.
    pub(crate) fn witness(&mut self) -> Result<()> {
        if self.failed || !self.unwitnessed {
            return Ok(());
        }
        let result = self.write_witness();
        self.failed = result.is_err();
        result
    }

    fn write_witness(&mut self) -> Result<()> {
        let full = self.offset + BLOCK > self.options.segment_bytes && !self.roll()?;
        self.buf.clear();
        encode_frame(
            &mut self.buf,
            &self.log_id,
            self.next_seq,
            self.durable,
            true,
            0,
            &[],
        );
        let offset = if full {
            FULL_WITNESS
        } else {
            self.buf.resize(BLOCK, 0);
            self.offset
        };
        let (Some(file), Some(segment)) = (self.file.as_mut(), self.active.back()) else {
            return ClosedSnafu.fail();
        };
        at(
            &self.storage,
            "write",
            segment.slot,
            file.write_at(offset, &self.buf),
        )?;
        at(&self.storage, "sync", segment.slot, file.sync())?;
        if !full {
            self.offset += BLOCK;
        }
        self.unwitnessed = false;
        Ok(())
    }

    pub(crate) fn release_through(&mut self, seq: u64) {
        let released = seq.min(self.durable);
        self.released_through = self.released_through.max(released);
        while self.active.len() > 1
            && self
                .active
                .get(1)
                .is_some_and(|next| next.first_seq <= self.released_through.saturating_add(1))
            && let Some(done) = self.active.pop_front()
        {
            self.free.push(done.slot);
        }
    }

    fn fits_decoded(&self, physical: usize, decoded: Option<usize>) -> bool {
        let Some(left) = self.decoded_left else {
            return false;
        };
        let charge = decoded.unwrap_or_default().max(physical);
        // After the last expanding record, decoded bytes must fit in a
        // segment's usable payload. Raw suffixes also have their physical
        // length, so a writer without a decoder can still bound the total.
        charge <= left
            && (charge == physical
                || self.options.segment_bytes - left + charge <= self.options.max_record_bytes())
    }

    fn write_group<'a>(
        &mut self,
        first: usize,
        decoded: Option<usize>,
        payloads: impl Iterator<Item = (&'a [u8], Option<usize>)>,
    ) -> Result<usize> {
        let size = self.options.segment_bytes;
        if (self.file.is_none()
            || self
                .active
                .back()
                .is_some_and(|segment| segment.adopted && self.offset < segment.sealed_until)
            || !self.fits_decoded(first, decoded)
            || self.offset + frame_len(first) + FRAME_HEADER > size)
            && !self.roll()?
        {
            return Ok(0);
        }
        self.buf.clear();
        let mut taken = 0usize;
        let mut seq = self.next_seq;
        for (payload, decoded_len) in payloads {
            let len = frame_len(payload.len());
            let Ok(payload_len) = u32::try_from(payload.len()) else {
                break;
            };
            if !self.fits_decoded(payload.len(), decoded_len)
                || self.offset + self.buf.len() + len + FRAME_HEADER > size
                || (taken > 0 && self.buf.len() + len > self.options.max_group_bytes)
            {
                break;
            }
            encode_frame(
                &mut self.buf,
                &self.log_id,
                seq,
                self.durable,
                false,
                payload_len,
                payload,
            );
            if let Some(left) = &mut self.decoded_left {
                *left -= payload.len().max(decoded_len.unwrap_or_default());
            }
            taken += 1;
            seq += 1;
        }
        let witness_offset = self.buf.len();
        self.buf
            .resize((witness_offset + FRAME_HEADER).next_multiple_of(BLOCK), 0);
        let (Some(file), Some(segment)) = (self.file.as_mut(), self.active.back()) else {
            return ClosedSnafu.fail();
        };
        self.attempted = taken;
        at(
            &self.storage,
            "write",
            segment.slot,
            file.write_at(self.offset, &self.buf),
        )?;
        at(&self.storage, "sync", segment.slot, file.sync())?;
        // Publish the acknowledgement witness only after the group's data
        // is durable. A torn group can never leave a sound witness for data
        // that was not synced, while every acknowledged group has its own.
        let mut evidence = Vec::with_capacity(FRAME_HEADER);
        encode_frame(&mut evidence, &self.log_id, seq, seq - 1, true, 0, &[]);
        at(
            &self.storage,
            "write",
            segment.slot,
            file.write_at(self.offset + witness_offset, &evidence),
        )?;
        // The header copy has a known location even when a damaged record
        // header no longer states how far to skip to the inline witness.
        at(
            &self.storage,
            "write",
            segment.slot,
            file.write_at(FULL_WITNESS, &evidence),
        )?;
        at(&self.storage, "sync", segment.slot, file.sync())?;
        self.offset += self.buf.len();
        self.next_seq = seq;
        self.durable = seq - 1;
        self.unwitnessed = true;
        Ok(taken)
    }

    /// Makes an empty writer log distinguishable from a missing log after a crash.
    pub(crate) fn ensure_segment(&mut self) -> Result<()> {
        if self.file.is_none() {
            let started = self.roll()?;
            ensure!(
                started,
                InconsistentSnafu {
                    path: self.storage.root(),
                    reason: "cannot start an empty log"
                }
            );
        }
        Ok(())
    }

    /// Starts the next segment in a free file. Its header is on the device before a record is
    /// written to it, so a file only ever holds records under the header it shows.
    fn roll(&mut self) -> Result<bool> {
        if self.active.len() >= self.options.max_segments {
            return Ok(false);
        }
        let (slot, mut file) = if let Some(slot) = self.free.pop() {
            (
                slot,
                at(&self.storage, "open", slot, self.storage.open(slot))?.0,
            )
        } else {
            let slot = self.next_slot;
            let created = self.storage.create(slot, self.options.segment_bytes);
            self.next_slot += 1;
            (slot, at(&self.storage, "create", slot, created)?)
        };
        let header = SegmentHeader {
            log_id: self.log_id,
            segment_no: self.last_no + 1,
            first_seq: self.next_seq,
            kind: Kind::Written,
            content_hash: 0,
            sealed_until: 0,
            adopted_through: 0,
        };
        let mut block = [0u8; BLOCK];
        header.encode(&mut block);
        at(&self.storage, "write", slot, file.write_at(0, &block))?;
        at(&self.storage, "sync", slot, file.sync())?;
        self.last_no = header.segment_no;
        self.active.push_back(Segment {
            slot,
            no: header.segment_no,
            first_seq: header.first_seq,
            adopted: false,
            sealed_until: 0,
        });
        // A checkpoint may have released the preceding full segment before
        // this idle witness created its successor.
        self.release_through(self.released_through);
        self.file = Some(file);
        self.offset = BLOCK;
        self.decoded_left = Some(self.options.segment_bytes);
        Ok(true)
    }
}
