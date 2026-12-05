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
//! every raw entry reads as it always has. A binary that predates this format
//! cannot read a compressed entry: a downgrade must checkpoint the inline tier
//! first.

use std::borrow::Cow;
use std::sync::LazyLock;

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

/// The most threads [`compress_pool`] runs. An append's entry is compressed inside the serialized
/// write, so every queued append waits on it; on rayon's global pool that compression queues
/// behind whatever else runs there (an OTLP export's decode tasks, for one). A pool of its own
/// keeps it off that queue, and a few threads cover the frames of one entry.
const COMPRESS_POOL_MAX_THREADS: usize = 8;

static COMPRESS_POOL: LazyLock<Option<rayon::ThreadPool>> = LazyLock::new(|| {
    rayon::ThreadPoolBuilder::new()
        .num_threads(COMPRESS_POOL_MAX_THREADS.min(rayon::current_num_threads()))
        .thread_name(|index| format!("cayenne-inline-zstd-{index}"))
        .build()
        .ok()
});

/// The pool to run [`compress`] on: its own, of at most [`COMPRESS_POOL_MAX_THREADS`] threads and
/// never more than rayon's global pool has. `None` when the pool could not be started; callers
/// then use the global pool.
#[must_use]
pub fn compress_pool() -> Option<&'static rayon::ThreadPool> {
    COMPRESS_POOL.as_ref()
}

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
/// the rayon pool it runs in ([`compress_pool`] for the write path).
#[must_use]
pub fn compress(ipc: Vec<u8>) -> Vec<u8> {
    if !worth_compressing(ipc.len()) {
        return ipc;
    }
    let Ok(frames) = ipc
        .par_chunks(CHUNK_BYTES)
        .map(|chunk| zstd::bulk::compress(chunk, ZSTD_LEVEL).map(|frame| (frame, chunk.len())))
        .collect::<std::io::Result<Vec<_>>>()
    else {
        return ipc;
    };
    let frame_bytes: usize = frames.iter().map(|(frame, _)| frame.len()).sum();
    let total = HEADER_BYTES + frames.len() * FRAME_ENTRY_BYTES + frame_bytes;
    if total >= ipc.len() {
        return ipc;
    }
    let (Ok(stream_len), Ok(frame_count)) = (u64::try_from(ipc.len()), u32::try_from(frames.len()))
    else {
        return ipc;
    };
    let mut table = Vec::with_capacity(frames.len() * FRAME_ENTRY_BYTES);
    for (frame, chunk_len) in &frames {
        let (Ok(frame_len), Ok(chunk_len)) =
            (u32::try_from(frame.len()), u32::try_from(*chunk_len))
        else {
            return ipc;
        };
        table.extend_from_slice(&frame_len.to_le_bytes());
        table.extend_from_slice(&chunk_len.to_le_bytes());
    }
    let mut out = Vec::with_capacity(total);
    out.extend_from_slice(&MAGIC);
    out.extend_from_slice(&stream_len.to_le_bytes());
    out.extend_from_slice(&frame_count.to_le_bytes());
    out.extend_from_slice(&table);
    for (frame, _) in &frames {
        out.extend_from_slice(frame);
    }
    out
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
    let Some(rest) = payload.strip_prefix(&MAGIC) else {
        return Ok(Cow::Borrowed(payload));
    };
    let corrupt = |what: &str| {
        ArrowError::IpcError(format!(
            "The inline entry's stored rows are corrupt: {what}. Reload the dataset from its source to rewrite them"
        ))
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
