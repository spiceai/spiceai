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
    BLOCK, HeaderBlock, LogId, SegmentHeader, decode_frame, encode_frame, frame_len, wide,
};
use crate::storage::{SegmentFile, Storage};
use crate::{
    ClosedSnafu, InconsistentSnafu, InvalidOptionsSnafu, IoSnafu, MissingRecordsSnafu, Options,
    RecordTooLargeSnafu, Result, UnreadableSnafu,
};

struct Segment {
    slot: u32,
    no: u64,
    first_seq: u64,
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
    next_seq: u64,
    durable: u64,
    unwitnessed: bool,
    failed: bool,
    buf: Vec<u8>,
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

fn overwrite<S: Storage>(storage: &S, slot: u32, offset: usize, bytes: &[u8]) -> Result<()> {
    let (mut file, _) = at(storage, "open", slot, storage.open(slot))?;
    at(storage, "write", slot, file.write_at(offset, bytes))?;
    at(storage, "sync", slot, file.sync())
}

/// The highest "every record through here was acknowledged" claim that a record after `expected`
/// makes about `expected` itself. Groups start on block boundaries, so one frame of each is found.
fn claims(image: &[u8], from: usize, expected: u64, log_id: &LogId) -> u64 {
    (from..image.len())
        .step_by(BLOCK)
        .filter_map(|at| decode_frame(image, at, log_id))
        .filter(|frame| frame.seq > expected && frame.durable >= expected)
        .map(|frame| frame.durable)
        .max()
        .unwrap_or(0)
}

/// Whether a file with an unreadable header provably holds only released records. A record is
/// written to a file only under a header that is already on the device, so a torn header has no
/// record of its own behind it; a damaged one may. The file's own copy of the log id is tried too,
/// for when no other file gives it.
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

impl<S: Storage> Engine<S> {
    pub(crate) fn open(
        storage: S,
        options: Options,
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
        let mut valid: BTreeMap<u64, (u32, u64)> = BTreeMap::new();
        let mut discard = Vec::new();
        let mut free = Vec::new();
        let mut log_id: Option<LogId> = None;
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
                HeaderBlock::Blank => free.push(slot),
                HeaderBlock::Invalid => discard.push(slot),
                HeaderBlock::Unsupported => {
                    return inconsistent("was written by a newer version of the log").fail();
                }
                HeaderBlock::Valid(header) => {
                    ensure!(
                        *log_id.get_or_insert(header.log_id) == header.log_id,
                        inconsistent("belongs to another log")
                    );
                    ensure!(
                        valid
                            .insert(header.segment_no, (slot, header.first_seq))
                            .is_none(),
                        inconsistent("repeats a segment number")
                    );
                }
            }
        }
        let log_id = log_id.unwrap_or_else(|| *uuid::Uuid::new_v4().as_bytes());

        let start = valid
            .iter()
            .rev()
            .find(|(_, (_, first_seq))| *first_seq <= from_seq)
            .map(|(no, _)| *no);
        if start.is_none()
            && let Some((_, (slot, oldest))) = valid.first_key_value()
        {
            return MissingRecordsSnafu {
                path: storage.path(*slot),
                from_seq,
                oldest: *oldest,
            }
            .fail();
        }

        let mut chain: Vec<Segment> = Vec::new();
        let mut expected = from_seq;
        let mut pos = BLOCK;
        if let Some(no) = start
            && let Some(&(slot, first_seq)) = valid.get(&no)
        {
            read_all(&storage, slot, &mut image)?;
            chain.push(Segment {
                slot,
                no,
                first_seq,
            });
            expected = first_seq;
            loop {
                let boundary = pos.next_multiple_of(BLOCK);
                let frame = [pos, boundary]
                    .into_iter()
                    .filter_map(|at| decode_frame(&image, at, &log_id))
                    .find(|frame| frame.seq == expected);
                if let Some(frame) = frame {
                    if !frame.witness {
                        if frame.seq >= from_seq {
                            on_record(frame.seq, frame.payload);
                        }
                        expected += 1;
                    }
                    pos = frame.end;
                    continue;
                }
                let no = chain.last().map_or(no, |segment| segment.no) + 1;
                match valid.get(&no) {
                    Some(&(slot, first_seq)) if first_seq == expected => {
                        read_all(&storage, slot, &mut image)?;
                        chain.push(Segment {
                            slot,
                            no,
                            first_seq,
                        });
                        pos = BLOCK;
                    }
                    _ => break,
                }
            }
        }
        let tail_pos = pos.next_multiple_of(BLOCK).min(size);
        let tail = chain.last().map(|segment| (segment.slot, segment.no));

        let mut acknowledged = 0;
        let mut dirty_tail = false;
        if tail.is_some() {
            acknowledged = claims(&image, tail_pos, expected, &log_id);
            dirty_tail = image[tail_pos..].iter().any(|byte| *byte != 0);
        }
        let mut released = Vec::new();
        for (no, (slot, _)) in &valid {
            match (start, tail) {
                (Some(start), _) if *no < start => released.push(*slot),
                (_, Some((_, tail_no))) if *no > tail_no => discard.push(*slot),
                _ => {}
            }
        }
        for slot in &discard {
            read_all(&storage, *slot, &mut image)?;
            let headed = !matches!(SegmentHeader::decode(&image[..BLOCK]), HeaderBlock::Invalid);
            ensure!(
                headed || only_released(&image, expected, &log_id),
                InconsistentSnafu {
                    path: storage.path(*slot),
                    reason: "has an unreadable header, and may hold records that are not released",
                }
            );
            acknowledged = acknowledged.max(claims(&image, BLOCK, expected, &log_id));
        }
        ensure!(
            acknowledged < expected,
            UnreadableSnafu {
                path: tail.map_or_else(|| storage.root(), |(slot, _)| storage.path(slot)),
                seq: expected,
                acknowledged_through: acknowledged,
            }
        );

        // Nothing past the end of the log may read as a record later: a frame left here would be
        // taken for the next record once the records before it are written again.
        image.fill(0);
        if let Some((slot, _)) = tail
            && dirty_tail
        {
            overwrite(&storage, slot, tail_pos, &image[tail_pos..])?;
        }
        for slot in discard {
            overwrite(&storage, slot, 0, &image)?;
            free.push(slot);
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
            next_seq: from_seq,
            durable: from_seq - 1,
            unwitnessed: false,
            failed: false,
            buf: Vec::new(),
        };
        if expected < from_seq {
            // The log restarts at `from_seq`. No file may keep a header from before the records
            // it skips, or a later open would walk from that file into the gap.
            released.extend(chain.iter().map(|segment| segment.slot));
            for slot in &released {
                overwrite(&engine.storage, *slot, 0, &image[..BLOCK])?;
            }
            engine.free.append(&mut released);
        } else if let Some((slot, _)) = tail {
            engine.free.append(&mut released);
            engine.unwitnessed = true;
            let (file, _) = at(&engine.storage, "open", slot, engine.storage.open(slot))?;
            engine.file = Some(file);
            engine.offset = tail_pos;
            engine.active = chain.into();
            engine.next_seq = expected;
            engine.durable = expected - 1;
        }
        Ok(engine)
    }

    pub(crate) fn next_seq(&self) -> u64 {
        self.next_seq
    }

    /// Writes a prefix of `payloads` as one group and returns how many it took, once they are on
    /// the device. `Ok(0)` means that every segment holds records that are not released.
    pub(crate) fn append(&mut self, payloads: &[&[u8]]) -> Result<usize> {
        ensure!(!self.failed, ClosedSnafu);
        let Some(first) = payloads.first() else {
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
        let result = self.write_group(first.len(), payloads);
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
        if self.offset + BLOCK > self.options.segment_bytes && !self.roll()? {
            return Ok(());
        }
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
        self.buf.resize(BLOCK, 0);
        let (Some(file), Some(segment)) = (self.file.as_mut(), self.active.back()) else {
            return ClosedSnafu.fail();
        };
        at(
            &self.storage,
            "write",
            segment.slot,
            file.write_at(self.offset, &self.buf),
        )?;
        at(&self.storage, "sync", segment.slot, file.sync())?;
        self.offset += BLOCK;
        self.unwitnessed = false;
        Ok(())
    }

    pub(crate) fn release_through(&mut self, seq: u64) {
        let released = seq.min(self.durable);
        while self.active.len() > 1
            && self
                .active
                .get(1)
                .is_some_and(|next| next.first_seq <= released + 1)
            && let Some(done) = self.active.pop_front()
        {
            self.free.push(done.slot);
        }
    }

    fn write_group(&mut self, first: usize, payloads: &[&[u8]]) -> Result<usize> {
        let size = self.options.segment_bytes;
        if (self.file.is_none() || self.offset + frame_len(first) > size) && !self.roll()? {
            return Ok(0);
        }
        self.buf.clear();
        let mut taken = 0usize;
        let mut seq = self.next_seq;
        for payload in payloads {
            let len = frame_len(payload.len());
            let Ok(payload_len) = u32::try_from(payload.len()) else {
                break;
            };
            if self.offset + self.buf.len() + len > size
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
            taken += 1;
            seq += 1;
        }
        self.buf.resize(self.buf.len().next_multiple_of(BLOCK), 0);
        let (Some(file), Some(segment)) = (self.file.as_mut(), self.active.back()) else {
            return ClosedSnafu.fail();
        };
        at(
            &self.storage,
            "write",
            segment.slot,
            file.write_at(self.offset, &self.buf),
        )?;
        at(&self.storage, "sync", segment.slot, file.sync())?;
        self.offset += self.buf.len();
        self.next_seq = seq;
        self.durable = seq - 1;
        self.unwitnessed = true;
        Ok(taken)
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
        });
        self.file = Some(file);
        self.offset = BLOCK;
        Ok(true)
    }
}
