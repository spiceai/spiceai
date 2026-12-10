/*
Copyright 2024-2026 The Spice.ai OSS Authors
Licensed under the Apache License, Version 2.0 (the "License");
You may obtain a copy of the License at

     https://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

//! The stored form of an inline entry's rows ([`crate::metadata::InlinedData::data_ipc`]).
//!
//! An entry holds an Arrow IPC stream. From [`COMPRESS_MIN_BYTES`] up, an append
//! stores the stream zstd-compressed, cut into independent frames of
//! [`CHUNK_BYTES`] so they compress and decompress in parallel. The append
//! commits the entry to the metastore inside the table's serialized write, and
//! that commit's time grows with the entry's size; the rows the inline tier
//! takes (log and event records, CDC deltas) are mostly text and compress
//! several-fold.
//!
//! A compressed payload is laid out as (integers little-endian):
//!
//! ```text
//! MAGIC (4) | stream length u64 | frame count u32 | frame count × (frame length u32, chunk length u32) | frames
//! ```
//!
//! A raw IPC stream starts with the continuation marker `0xFFFF_FFFF` (the
//! stream format arrow-ipc writes), so [`MAGIC`] cannot be mistaken for one and
//! every raw entry reads as it always has. Only a table in the object-native
//! location stores compressed entries (`writes_object_native_formats`), and no
//! release opens such a table, so no released binary meets one.

use std::borrow::Cow;

use arrow::error::ArrowError;
use rayon::prelude::*;

/// Leading bytes of a compressed payload.
pub const MAGIC: [u8; 4] = *b"CYZ\x01";

/// Uncompressed bytes per zstd frame.
const CHUNK_BYTES: usize = 256 * 1024;

/// Streams shorter than this are stored raw: a small entry's commit is cheap,
/// and the CDC path writes many of them.
pub const COMPRESS_MIN_BYTES: usize = 64 * 1024;

/// zstd's fastest regular level; the inline tier's rows already compress
/// several-fold at it, and the entry is compressed inside the serialized write.
const ZSTD_LEVEL: i32 = 1;

const HEADER_BYTES: usize = MAGIC.len() + 8 + 4;
const FRAME_ENTRY_BYTES: usize = 4 + 4;

/// Whether [`compress`] would try to compress a stream of `len` bytes.
#[must_use]
pub fn worth_compressing(len: usize) -> bool {
    len >= COMPRESS_MIN_BYTES
}

/// The payload to store for the IPC stream `ipc`: compressed, or `ipc` itself
/// when it is shorter than [`COMPRESS_MIN_BYTES`], would not shrink, or fails
/// to compress.
///
/// CPU-bound: call it off the async runtime. Its frames compress in parallel on
/// rayon's pool.
#[must_use]
pub fn compress(ipc: Vec<u8>) -> Vec<u8> {
    if !worth_compressing(ipc.len()) {
        return ipc;
    }
    let Some(frames) = compress_frames(&ipc) else {
        return ipc;
    };
    let frames = borrowed(&frames);
    if payload_len(&frames) >= ipc.len() {
        return ipc;
    }
    assemble(&frames).unwrap_or(ipc)
}

/// A compressed payload of a stream in three parts, a leading part, a middle
/// and a trailing part, none of whose frames crosses a part boundary, so that
/// [`splice`] can join payloads with equal leading and trailing parts around
/// all of their middles without compressing anything again. For an Arrow IPC
/// stream the parts are its schema message, its record batches and its
/// end-of-stream marker.
pub struct PartedPayload {
    payload: Vec<u8>,
    /// How many of the payload's frames hold the leading part, and how many the
    /// trailing part; the middle's frames lie between them.
    lead_frames: usize,
    trail_frames: usize,
}

impl PartedPayload {
    /// The stored form: what [`compress`] would store for the same stream but
    /// for where its frames are cut, which [`ipc_stream`] does not see.
    #[must_use]
    pub fn into_payload(self) -> Vec<u8> {
        self.payload
    }
}

/// `lead ++ middle ++ trail` compressed with no frame crossing a part boundary,
/// or `None` where [`compress`] would store the stream raw: shorter than
/// [`COMPRESS_MIN_BYTES`], not shrinking, or failing to compress.
///
/// CPU-bound: call it off the async runtime. The middle's frames compress in
/// parallel on rayon's pool.
#[must_use]
pub fn compress_parts(lead: &[u8], middle: &[u8], trail: &[u8]) -> Option<PartedPayload> {
    let stream_len = lead.len() + middle.len() + trail.len();
    if !worth_compressing(stream_len) {
        return None;
    }
    let lead_frames = compress_frames(lead)?;
    let middle_frames = compress_frames(middle)?;
    let trail_frames = compress_frames(trail)?;
    let frames: Vec<(&[u8], usize)> = lead_frames
        .iter()
        .chain(&middle_frames)
        .chain(&trail_frames)
        .map(|(frame, chunk_len)| (frame.as_slice(), *chunk_len))
        .collect();
    if payload_len(&frames) >= stream_len {
        return None;
    }
    Some(PartedPayload {
        payload: assemble(&frames)?,
        lead_frames: lead_frames.len(),
        trail_frames: trail_frames.len(),
    })
}

/// The payload of the stream `lead ++ middle_1 ++ … ++ middle_n ++ trail`, from
/// `parts` in that order, each holding `lead ++ middle_i ++ trail`: every part's
/// middle frames, in order, between the first part's leading frames and the last
/// part's trailing frames, compressing nothing again. `None` when `parts` is
/// empty or their leading or trailing frames differ: equal frames decompress to
/// equal bytes, and unequal ones are refused rather than decompressed to compare.
/// Returned with the length of the stream it holds.
#[must_use]
pub fn splice(parts: &[&PartedPayload]) -> Option<(Vec<u8>, usize)> {
    let tables = parts
        .iter()
        .map(|part| {
            let (_, table) = frame_table(&part.payload).ok()??;
            let middle_end = table.len().checked_sub(part.trail_frames)?;
            (part.lead_frames <= middle_end).then_some((table, part.lead_frames, middle_end))
        })
        .collect::<Option<Vec<_>>>()?;
    let (first, first_lead_frames, _) = tables.first()?;
    let (last, _, last_middle_end) = tables.last()?;
    let lead = &first[..*first_lead_frames];
    let trail = &last[*last_middle_end..];
    let mut frames = lead.to_vec();
    for (table, lead_frames, middle_end) in &tables {
        if table[..*lead_frames] != *lead || table[*middle_end..] != *trail {
            return None;
        }
        frames.extend_from_slice(&table[*lead_frames..*middle_end]);
    }
    frames.extend_from_slice(trail);
    let stream_len = frames.iter().map(|(_, chunk_len)| chunk_len).sum();
    Some((assemble(&frames)?, stream_len))
}

/// `part` cut into chunks of at most [`CHUNK_BYTES`], each compressed into a
/// frame of its own, in parallel on rayon's pool: every frame with the length
/// of the chunk it decompresses to. `None` when a chunk fails to compress.
fn compress_frames(part: &[u8]) -> Option<Vec<(Vec<u8>, usize)>> {
    part.par_chunks(CHUNK_BYTES)
        .map(|chunk| zstd::bulk::compress(chunk, ZSTD_LEVEL).map(|frame| (frame, chunk.len())))
        .collect::<std::io::Result<Vec<_>>>()
        .ok()
}

fn borrowed(frames: &[(Vec<u8>, usize)]) -> Vec<(&[u8], usize)> {
    frames
        .iter()
        .map(|(frame, chunk_len)| (frame.as_slice(), *chunk_len))
        .collect()
}

/// The length of the payload [`assemble`] lays out from `frames`.
fn payload_len(frames: &[(&[u8], usize)]) -> usize {
    HEADER_BYTES
        + frames.len() * FRAME_ENTRY_BYTES
        + frames.iter().map(|(frame, _)| frame.len()).sum::<usize>()
}

/// The payload laid out from `frames`, each with the length of the chunk it
/// decompresses to, in order: the stream is their chunks concatenated. `None`
/// when a length does not fit its field.
fn assemble(frames: &[(&[u8], usize)]) -> Option<Vec<u8>> {
    let stream_len =
        u64::try_from(frames.iter().map(|(_, chunk_len)| chunk_len).sum::<usize>()).ok()?;
    let frame_count = u32::try_from(frames.len()).ok()?;
    let mut out = Vec::with_capacity(payload_len(frames));
    out.extend_from_slice(&MAGIC);
    out.extend_from_slice(&stream_len.to_le_bytes());
    out.extend_from_slice(&frame_count.to_le_bytes());
    for (frame, chunk_len) in frames {
        out.extend_from_slice(&u32::try_from(frame.len()).ok()?.to_le_bytes());
        out.extend_from_slice(&u32::try_from(*chunk_len).ok()?.to_le_bytes());
    }
    for (frame, _) in frames {
        out.extend_from_slice(frame);
    }
    Some(out)
}

/// The IPC stream a stored payload holds: `payload` itself when it is a raw
/// stream, or decompressed when it is a compressed one.
///
/// CPU-bound for a compressed payload, whose frames decompress in parallel on
/// rayon's pool.
///
/// # Errors
///
/// Returns an error when a compressed payload is truncated or inconsistent, or
/// a frame does not decompress to the length its table records.
pub fn ipc_stream(payload: &[u8]) -> Result<Cow<'_, [u8]>, ArrowError> {
    let Some((stream_len, frames)) = frame_table(payload)? else {
        return Ok(Cow::Borrowed(payload));
    };
    let mut stream = vec![0_u8; stream_len];
    let mut targets = Vec::with_capacity(frames.len());
    let mut remaining = stream.as_mut_slice();
    for (frame, chunk_len) in frames {
        let (target, after) = remaining.split_at_mut(chunk_len);
        remaining = after;
        targets.push((frame, target));
    }
    targets.into_par_iter().try_for_each(|(frame, target)| {
        let expected = target.len();
        match zstd::bulk::decompress_to_buffer(frame, target) {
            Ok(written) if written == expected => Ok(()),
            Ok(_) => Err(corrupt(
                "a frame decompresses to a different length than its table records",
            )),
            Err(error) => Err(corrupt(&format!("a frame does not decompress ({error})"))),
        }
    })?;
    Ok(Cow::Owned(stream))
}

/// A compressed payload's frames, each with the length of the chunk it
/// decompresses to.
type FrameTable<'a> = Vec<(&'a [u8], usize)>;

/// A compressed payload's stream length and frames, or `None` for a raw stream.
fn frame_table(payload: &[u8]) -> Result<Option<(usize, FrameTable<'_>)>, ArrowError> {
    let Some(rest) = payload.strip_prefix(&MAGIC) else {
        return Ok(None);
    };
    let (stream_len, rest) = rest
        .split_first_chunk::<8>()
        .ok_or_else(|| corrupt("its header is truncated"))?;
    let (frame_count, rest) = rest
        .split_first_chunk::<4>()
        .ok_or_else(|| corrupt("its header is truncated"))?;
    let stream_len = usize::try_from(u64::from_le_bytes(*stream_len))
        .map_err(|_| corrupt("its stream length does not fit in memory"))?;
    let frame_count = usize::try_from(u32::from_le_bytes(*frame_count))
        .map_err(|_| corrupt("its frame count does not fit in memory"))?;
    let table_len = frame_count
        .checked_mul(FRAME_ENTRY_BYTES)
        .ok_or_else(|| corrupt("its frame table is too long"))?;
    if rest.len() < table_len {
        return Err(corrupt("its frame table is truncated"));
    }
    let (table, mut frames_bytes) = rest.split_at(table_len);

    let mut frames = Vec::with_capacity(frame_count);
    let mut chunks_total = 0_usize;
    for &[f0, f1, f2, f3, c0, c1, c2, c3] in table.as_chunks::<FRAME_ENTRY_BYTES>().0 {
        let frame_len = u32::from_le_bytes([f0, f1, f2, f3]);
        let chunk_len = u32::from_le_bytes([c0, c1, c2, c3]);
        let frame_len = usize::try_from(frame_len)
            .map_err(|_| corrupt("a frame length does not fit in memory"))?;
        let chunk_len = usize::try_from(chunk_len)
            .map_err(|_| corrupt("a chunk length does not fit in memory"))?;
        if frames_bytes.len() < frame_len {
            return Err(corrupt("a frame is truncated"));
        }
        let (frame, after) = frames_bytes.split_at(frame_len);
        frames_bytes = after;
        chunks_total = chunks_total
            .checked_add(chunk_len)
            .ok_or_else(|| corrupt("its chunk lengths overflow"))?;
        frames.push((frame, chunk_len));
    }
    if !frames_bytes.is_empty() {
        return Err(corrupt("bytes follow its last frame"));
    }
    if chunks_total != stream_len {
        return Err(corrupt(
            "its chunk lengths do not add up to its stream length",
        ));
    }
    Ok(Some((stream_len, frames)))
}

fn corrupt(what: &str) -> ArrowError {
    ArrowError::IpcError(format!(
        "The inline entry's stored rows are corrupt: {what}. Reload the dataset from its source to rewrite them"
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Text-like bytes that compress, `len` long, crossing chunk boundaries.
    fn compressible(len: usize) -> Vec<u8> {
        let line = b"2026-12-05T04:10:00Z INFO checkout-service pod=checkout-7f9c request completed status=200 path=/api/cart\n";
        line.iter().copied().cycle().take(len).collect()
    }

    /// Bytes zstd cannot shrink: a xorshift sequence from a fixed seed.
    fn incompressible(len: usize) -> Vec<u8> {
        let mut state = 0x9E37_79B9_7F4A_7C15_u64;
        (0..len)
            .map(|_| {
                state ^= state << 13;
                state ^= state >> 7;
                state ^= state << 17;
                state.to_le_bytes()[0]
            })
            .collect()
    }

    fn header_with(stream_len: u64, frames: &[(u32, u32)]) -> Vec<u8> {
        let mut out = MAGIC.to_vec();
        out.extend_from_slice(&stream_len.to_le_bytes());
        out.extend_from_slice(
            &u32::try_from(frames.len())
                .expect("frame count")
                .to_le_bytes(),
        );
        for (frame_len, chunk_len) in frames {
            out.extend_from_slice(&frame_len.to_le_bytes());
            out.extend_from_slice(&chunk_len.to_le_bytes());
        }
        out
    }

    #[test]
    fn compressed_payload_round_trips_across_chunk_boundaries() {
        for len in [
            COMPRESS_MIN_BYTES,
            CHUNK_BYTES,
            CHUNK_BYTES + 1,
            4 * CHUNK_BYTES,
            4 * CHUNK_BYTES + 17,
        ] {
            let stream = compressible(len);
            let stored = compress(stream.clone());
            assert!(
                stored.starts_with(&MAGIC),
                "a {len}-byte compressible stream is stored compressed"
            );
            assert!(
                stored.len() < stream.len() / 4,
                "{len} bytes stored as {}",
                stored.len()
            );
            let read = ipc_stream(&stored).expect("decompress");
            assert!(matches!(read, Cow::Owned(_)));
            assert_eq!(
                read.as_ref(),
                stream.as_slice(),
                "{len}-byte stream round trip"
            );
        }
    }

    /// A schema-message-like lead and an end-marker-like trail around middles
    /// of seeded lengths, from a few bytes past the compression floor to several
    /// chunks, so a middle's frames end on and off chunk boundaries.
    fn parts(seed: u64) -> (Vec<u8>, Vec<Vec<u8>>, Vec<u8>) {
        let mut state = seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1;
        let mut next = |n: usize| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            usize::try_from(state % u64::try_from(n).expect("n")).expect("fits")
        };
        let lead = compressible(200 + next(3_000));
        let trail = vec![0xFF, 0xFF, 0xFF, 0xFF, 0, 0, 0, 0];
        let middles = (0..=next(6))
            .map(|i| {
                let len = match next(4) {
                    0 => COMPRESS_MIN_BYTES + next(100),
                    1 => CHUNK_BYTES,
                    2 => 2 * CHUNK_BYTES + 1 + next(1_000),
                    _ => 4 * CHUNK_BYTES + next(CHUNK_BYTES),
                };
                let mut middle = compressible(len);
                // Unlike the other middles, so a dropped or reordered middle shows.
                middle[..8].copy_from_slice(&u64::try_from(i).expect("i").to_le_bytes());
                middle
            })
            .collect();
        (lead, middles, trail)
    }

    #[test]
    fn a_parted_payload_reads_back_as_its_stream() {
        let (lead, middles, trail) = parts(7);
        let middle = &middles[0];
        let parted = compress_parts(&lead, middle, &trail).expect("compressible parts");
        let joined = [lead.as_slice(), middle, &trail].concat();
        let payload = parted.into_payload();
        assert!(payload.starts_with(&MAGIC));
        assert_eq!(ipc_stream(&payload).expect("decompress").as_ref(), joined);
    }

    #[test]
    fn spliced_payloads_read_back_as_the_lead_every_middle_in_order_and_the_trail() {
        for seed in 0..64 {
            let (lead, middles, trail) = parts(seed);
            let parted: Vec<PartedPayload> = middles
                .iter()
                .map(|middle| compress_parts(&lead, middle, &trail).expect("compressible parts"))
                .collect();
            let (payload, stream_len) =
                splice(&parted.iter().collect::<Vec<_>>()).expect("equal leads and trails");
            let mut expected = lead.clone();
            for middle in &middles {
                expected.extend_from_slice(middle);
            }
            expected.extend_from_slice(&trail);
            assert_eq!(stream_len, expected.len(), "seed {seed}: stream length");
            assert_eq!(
                ipc_stream(&payload).expect("decompress").as_ref(),
                expected,
                "seed {seed}: {} middles",
                middles.len()
            );
        }
    }

    #[test]
    fn splice_refuses_parts_whose_leads_or_trails_differ() {
        let (lead, middles, trail) = parts(3);
        let middle = &middles[0];
        let base = compress_parts(&lead, middle, &trail).expect("compressible parts");
        let mut other_lead = lead.clone();
        other_lead[0] ^= 1;
        let lead_differs = compress_parts(&other_lead, middle, &trail).expect("compressible parts");
        let trail_differs = compress_parts(&lead, middle, &[0xFF, 0xFF, 0xFF, 0xFF, 1, 0, 0, 0])
            .expect("compressible parts");
        assert!(splice(&[&base, &lead_differs]).is_none());
        assert!(splice(&[&base, &trail_differs]).is_none());
        assert!(splice(&[]).is_none());
        assert!(splice(&[&base, &base]).is_some());
    }

    #[test]
    fn parts_compress_would_store_raw_are_not_parted() {
        let short = compressible(COMPRESS_MIN_BYTES - 9);
        assert!(compress_parts(&[], &short, &[0; 8]).is_none());
        assert!(compress_parts(&[], &incompressible(2 * CHUNK_BYTES), &[0; 8]).is_none());
    }

    #[test]
    fn short_and_incompressible_streams_are_stored_raw() {
        let short = compressible(COMPRESS_MIN_BYTES - 1);
        assert_eq!(compress(short.clone()), short);
        let random = incompressible(2 * CHUNK_BYTES + 5);
        assert_eq!(compress(random.clone()), random);
    }

    #[test]
    fn raw_ipc_stream_reads_back_borrowed() {
        let mut raw = vec![0xFF_u8; 4];
        raw.extend_from_slice(&compressible(1000));
        let read = ipc_stream(&raw).expect("raw stream");
        assert!(matches!(read, Cow::Borrowed(_)));
        assert_eq!(read.as_ref(), raw.as_slice());
    }

    #[test]
    fn corrupt_payloads_are_errors() {
        let stored = compress(compressible(2 * CHUNK_BYTES + 3));
        let frame_count = usize::try_from(u32::from_le_bytes(
            stored[12..16].try_into().expect("frame count bytes"),
        ))
        .expect("frame count");
        let frames_start = HEADER_BYTES + frame_count * FRAME_ENTRY_BYTES;
        let message = |payload: &[u8]| {
            ipc_stream(payload)
                .expect_err("corrupt payload")
                .to_string()
        };

        assert!(message(&MAGIC).contains("its header is truncated"));
        assert!(message(&stored[..HEADER_BYTES + 3]).contains("its frame table is truncated"));
        assert!(message(&stored[..stored.len() - 1]).contains("a frame is truncated"));
        let mut trailing = stored.clone();
        trailing.push(0);
        assert!(message(&trailing).contains("bytes follow its last frame"));
        let mut wrong_len = stored.clone();
        wrong_len[4..12].copy_from_slice(&1_u64.to_le_bytes());
        assert!(message(&wrong_len).contains("do not add up to its stream length"));
        let mut garbled = stored;
        garbled[frames_start..frames_start + 8].copy_from_slice(&[0xAB; 8]);
        assert!(message(&garbled).contains("a frame does not decompress"));
        // A frame table entry recording a shorter chunk than the frame holds.
        let frame = zstd::bulk::compress(&compressible(1000), ZSTD_LEVEL).expect("frame");
        let mut short_chunk = header_with(999, &[(u32::try_from(frame.len()).expect("len"), 999)]);
        short_chunk.extend_from_slice(&frame);
        assert!(message(&short_chunk).contains("a frame does not decompress"));
        let mut long_chunk = header_with(1001, &[(u32::try_from(frame.len()).expect("len"), 1001)]);
        long_chunk.extend_from_slice(&frame);
        assert!(message(&long_chunk).contains("decompresses to a different length"));
        assert!(message(&header_with(0, &[(u32::MAX, 0)])).contains("a frame is truncated"));
    }
}
