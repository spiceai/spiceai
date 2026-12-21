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

//! The slab entry format: a 4 KiB header page followed by the block's
//! bytes, so the data starts page-aligned.
//!
//! ```text
//! 0..4    magic "OSCB"
//! 4..6    version (4)
//! 6..8    metadata length
//! 8..10   key length
//! 10      log2 of the chunk size (16 for blocks up to 4 MiB)
//! 11      zero
//! 12..16  data length
//! 16..20  CRC32C of the data
//! 20..24  CRC32C of bytes 0..20, the key, metadata and chunk table
//! 24..    key (BlockKey::encode), then the object's metadata
//!         (StoredMeta::encode), then one little-endian CRC32C for each
//!         data chunk, then zero padding to 4096. Chunks are 64 KiB for
//!         blocks up to 4 MiB and grow to keep the table at 64 entries.
//! 4096..  data
//! ```
//!
//! The metadata lets a rescan (the slab active at a crash has no index)
//! restore an object's size, e-tag and modification time. Metadata that does not
//! fit beside the key and mandatory chunk table is left out. The whole-data
//! CRC lets a rescan verify a complete entry; the chunk table lets a read
//! served from the entry read and verify only the chunks that cover its
//! requested range.

use snafu::ensure;

use crate::Result;
use crate::error::{BlockTooLargeSnafu, KeyTooLongSnafu};

/// CRC32C (Castagnoli, CRC-32/ISCSI) of `data`, the checksum every on-disk
/// header, entry and slab index carries.
pub(crate) fn crc32c(data: &[u8]) -> u32 {
    crc_fast::crc32_iscsi(data)
}

/// CRC32C of `a` followed by `b`, without concatenating them.
#[must_use]
pub fn crc32c_concat(a: &[u8], b: &[u8]) -> u32 {
    let mut digest = crc_fast::Digest::new(crc_fast::CrcAlgorithm::Crc32Iscsi);
    digest.update(a);
    digest.update(b);
    // A CRC-32 result occupies the low 32 bits of the u64.
    let [b0, b1, b2, b3, ..] = digest.finalize().to_le_bytes();
    u32::from_le_bytes([b0, b1, b2, b3])
}

pub(crate) const HEADER_LEN: usize = 4096;
const MIN_CHUNK_LOG2: u8 = 16;
const MAX_CHUNKS: usize = 64;
const MAGIC: [u8; 4] = *b"OSCB";
const VERSION: u16 = 4;
const FIXED: usize = 24;
pub(crate) const MAX_KEY: usize = HEADER_LEN - FIXED;

/// Round `n` up to a multiple of the 4 KiB page.
pub(crate) fn page_align(n: u64) -> u64 {
    n.div_ceil(HEADER_LEN as u64) * HEADER_LEN as u64
}

/// Bytes one entry of `data_len` bytes takes in a slab: the header page and
/// the data padded to whole pages.
#[must_use]
pub fn entry_len(data_len: u64) -> u64 {
    HEADER_LEN as u64 + page_align(data_len)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Header {
    pub key_len: usize,
    pub meta_len: usize,
    pub data_len: usize,
    pub data_crc: u32,
    chunk_log2: u8,
}

fn chunk_log2_for(data_len: usize) -> u8 {
    let mut log2 = MIN_CHUNK_LOG2;
    while data_len.div_ceil(1usize << log2) > MAX_CHUNKS {
        log2 += 1;
    }
    log2
}

fn chunk_count(data_len: usize, chunk_log2: u8) -> usize {
    data_len.div_ceil(1usize << chunk_log2)
}

fn chunk_table_len(data_len: usize, chunk_log2: u8) -> Option<usize> {
    chunk_count(data_len, chunk_log2).checked_mul(std::mem::size_of::<u32>())
}

/// The chunk-aligned range of an entry of `data_len` bytes that covers
/// `part`, or `None` when `part` is inverted or ends past the data. An empty
/// part is accepted, so an empty entry can be read whole.
pub(crate) fn covering(
    data_len: usize,
    part: &std::ops::Range<usize>,
) -> Option<std::ops::Range<usize>> {
    if part.start > part.end || part.end > data_len {
        return None;
    }
    let chunk_len = 1usize << chunk_log2_for(data_len);
    let start = part.start / chunk_len * chunk_len;
    let end = part.end.div_ceil(chunk_len).checked_mul(chunk_len)?;
    Some(start..end.min(data_len))
}

/// Checks that a key of `key_len` bytes and a block of `data_len` bytes fit
/// one entry, so [`encode_header`] cannot fail for them.
pub(crate) fn check_entry(key_len: usize, data_len: usize) -> Result<()> {
    ensure!(
        u32::try_from(data_len).is_ok(),
        BlockTooLargeSnafu {
            len: data_len,
            max: u32::MAX as usize,
        }
    );
    let table_len = chunk_table_len(data_len, chunk_log2_for(data_len)).unwrap_or(usize::MAX);
    let max_key = MAX_KEY.saturating_sub(table_len);
    ensure!(
        key_len
            .checked_add(table_len)
            .is_some_and(|len| len <= MAX_KEY),
        KeyTooLongSnafu {
            len: key_len,
            max: max_key
        }
    );
    Ok(())
}

/// The header page for `key`, the object metadata `meta` (left out when it
/// does not fit beside the key) and `data`.
pub(crate) fn encode_header(key: &[u8], meta: &[u8], data: &[u8]) -> Result<Vec<u8>> {
    check_entry(key.len(), data.len())?;
    let data_len = u32::try_from(data.len()).unwrap_or(u32::MAX);
    let key_len = u16::try_from(key.len()).unwrap_or(u16::MAX);
    let chunk_log2 = chunk_log2_for(data.len());
    let table_len = chunk_table_len(data.len(), chunk_log2).unwrap_or(usize::MAX);
    let meta = if key
        .len()
        .checked_add(meta.len())
        .and_then(|len| len.checked_add(table_len))
        .is_some_and(|len| len <= MAX_KEY)
    {
        meta
    } else {
        &[]
    };
    let meta_len = u16::try_from(meta.len()).unwrap_or(0);
    let meta = &meta[..usize::from(meta_len)];
    let mut h = vec![0u8; HEADER_LEN];
    h[0..4].copy_from_slice(&MAGIC);
    h[4..6].copy_from_slice(&VERSION.to_le_bytes());
    h[6..8].copy_from_slice(&meta_len.to_le_bytes());
    h[8..10].copy_from_slice(&key_len.to_le_bytes());
    h[10] = chunk_log2;
    h[12..16].copy_from_slice(&data_len.to_le_bytes());
    h[16..20].copy_from_slice(&crc32c(data).to_le_bytes());
    h[FIXED..FIXED + key.len()].copy_from_slice(key);
    h[FIXED + key.len()..FIXED + key.len() + meta.len()].copy_from_slice(meta);
    let table = FIXED + key.len() + meta.len();
    for (i, chunk) in data.chunks(1usize << chunk_log2).enumerate() {
        let at = table + i * std::mem::size_of::<u32>();
        h[at..at + std::mem::size_of::<u32>()].copy_from_slice(&crc32c(chunk).to_le_bytes());
    }
    let meaningful = table + table_len;
    let header_crc = crc32c_concat(&h[0..20], &h[FIXED..meaningful]);
    h[20..24].copy_from_slice(&header_crc.to_le_bytes());
    Ok(h)
}

/// The whole entry in one buffer: the header page, the data, and zero padding
/// up to the next 4 KiB boundary, so the entry is written with a single
/// positional write covering whole pages.
pub(crate) fn encode_entry(key: &[u8], meta: &[u8], data: &[u8]) -> Result<Vec<u8>> {
    let mut entry = encode_header(key, meta, data)?;
    let total = crate::util::to_usize(entry_len(data.len() as u64));
    entry.reserve_exact(total - HEADER_LEN);
    entry.extend_from_slice(data);
    entry.resize(total, 0);
    Ok(entry)
}

fn u32_at(buf: &[u8], at: usize) -> u32 {
    let mut b = [0u8; 4];
    b.copy_from_slice(&buf[at..at + 4]);
    u32::from_le_bytes(b)
}

/// True when `page` starts like a header of another format version: written
/// by another release, not torn.
pub(crate) fn other_version(page: &[u8]) -> bool {
    page.len() >= HEADER_LEN
        && page[0..4] == MAGIC
        && u16::from_le_bytes([page[4], page[5]]) != VERSION
}

/// Parses and checks a header page (magic, version, chunk size, header CRC).
/// Says nothing about the data, which [`verify_part`] checks.
pub(crate) fn decode_header(page: &[u8]) -> Option<Header> {
    if page.len() < HEADER_LEN || page[0..4] != MAGIC {
        return None;
    }
    let version = u16::from_le_bytes([page[4], page[5]]);
    let meta_len = usize::from(u16::from_le_bytes([page[6], page[7]]));
    let key_len = usize::from(u16::from_le_bytes([page[8], page[9]]));
    let chunk_log2 = page[10];
    let data_len = u32_at(page, 12) as usize;
    // One chunk size per data length, so a reader can compute the covering
    // chunks from the length alone.
    if version != VERSION || page[11] != 0 || chunk_log2 != chunk_log2_for(data_len) {
        return None;
    }
    let table_len = chunk_table_len(data_len, chunk_log2)?;
    let meaningful = key_len.checked_add(meta_len)?.checked_add(table_len)?;
    if meaningful > MAX_KEY {
        return None;
    }
    let crc = crc32c_concat(&page[0..20], &page[FIXED..FIXED + meaningful]);
    if crc != u32_at(page, 20) {
        return None;
    }
    Some(Header {
        key_len,
        meta_len,
        data_len,
        data_crc: u32_at(page, 16),
        chunk_log2,
    })
}

/// The key bytes stored in a header page that [`decode_header`] accepted.
pub(crate) fn header_key(page: &[u8], header: &Header) -> Vec<u8> {
    page[FIXED..FIXED + header.key_len].to_vec()
}

/// The metadata bytes stored in a header page that [`decode_header`]
/// accepted (empty when none were stored).
pub(crate) fn header_meta<'a>(page: &'a [u8], header: &Header) -> &'a [u8] {
    &page[FIXED + header.key_len..FIXED + header.key_len + header.meta_len]
}

/// True when `page` names `key` and every chunk in `data` matches the chunk
/// table for the chunk-aligned `covering` range.
pub(crate) fn verify_part(
    page: &[u8],
    header: &Header,
    key: &[u8],
    covering: &std::ops::Range<usize>,
    data: &[u8],
) -> bool {
    if header.key_len != key.len()
        || page[FIXED..FIXED + header.key_len] != *key
        || !covering.start.is_multiple_of(1usize << header.chunk_log2)
        || covering.end > header.data_len
        || data.len() != covering.end.saturating_sub(covering.start)
    {
        return false;
    }
    let table = FIXED + header.key_len + header.meta_len;
    let chunk_len = 1usize << header.chunk_log2;
    let first = covering.start / chunk_len;
    data.chunks(chunk_len).enumerate().all(|(i, chunk)| {
        let at = table + (first + i) * std::mem::size_of::<u32>();
        at.checked_add(std::mem::size_of::<u32>())
            .is_some_and(|end| end <= HEADER_LEN && crc32c(chunk) == u32_at(page, at))
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    /// True when `entry` (the header page followed by exactly the data) holds
    /// `key` and every data chunk matches the chunk table.
    fn verify_entry(entry: &[u8], key: &[u8]) -> bool {
        decode_header(entry).is_some_and(|h| {
            entry.len() == HEADER_LEN + h.data_len
                && verify_part(entry, &h, key, &(0..h.data_len), &entry[HEADER_LEN..])
        })
    }

    #[test]
    fn checksums_are_crc32c() {
        // The CRC-32/ISCSI check value from the CRC catalogue.
        assert_eq!(crc32c(b"123456789"), 0xE306_9283);
        assert_eq!(crc32c(b""), 0);
        assert_eq!(crc32c_concat(b"1234", b"56789"), 0xE306_9283);
        assert_eq!(crc32c_concat(b"", b""), 0);
        // RFC 3720 (iSCSI) B.4 test vector: 32 bytes of zeros.
        assert_eq!(crc32c(&[0u8; 32]), 0x8A91_36AA);
    }

    #[test]
    fn decode_rejects_a_noncanonical_chunk_size() {
        let mut header = encode_header(b"key", &[], &[0x5A; 10_000]).expect("header");
        header[10] += 1;
        let meaningful = FIXED + 3 + std::mem::size_of::<u32>();
        let crc = crc32c_concat(&header[0..20], &header[FIXED..meaningful]);
        header[20..24].copy_from_slice(&crc.to_le_bytes());

        assert_eq!(decode_header(&header), None);
    }

    #[test]
    fn round_trip_and_single_byte_flips_are_detected() {
        use crate::block_store::StoredMeta;
        let key = b"store/path/1/2/3".to_vec();
        let meta = StoredMeta {
            e_tag: Some("\"0a1b2c\"".to_string()),
            last_modified: chrono::DateTime::from_timestamp(1_761_955_200, 123_456_789),
            version: Some("3HL4kqtJlcpXroDTDmJ.rmSpXd3dIbrHY".to_string()),
            size: Some(0x0123_4567_89AB_CDEF),
        };
        let meta_bytes = meta.encode();
        let data: Vec<u8> = (0..10_000u32).map(|i| (i * 31 % 251) as u8).collect();
        let mut entry = encode_header(&key, &meta_bytes, &data).expect("header");
        let h = decode_header(&entry).expect("decode");
        assert_eq!(
            StoredMeta::decode(header_meta(&entry, &h)),
            Some((meta, meta_bytes.len()))
        );
        entry.extend_from_slice(&data);
        assert!(verify_entry(&entry, &key));
        assert!(!verify_entry(&entry, b"store/path/1/2/4"));
        // Every byte of the meaningful header (metadata included) and a
        // sample of data bytes.
        let meaningful = FIXED
            + key.len()
            + meta_bytes.len()
            + chunk_table_len(data.len(), chunk_log2_for(data.len())).expect("chunk table");
        let positions: Vec<usize> = (0..meaningful)
            .chain((HEADER_LEN..entry.len()).step_by(97))
            .collect();
        for at in positions {
            let mut bad = entry.clone();
            bad[at] ^= 0x01;
            assert!(!verify_entry(&bad, &key), "flip at {at} not detected");
        }
        // Truncation.
        assert!(!verify_entry(&entry[..entry.len() - 1], &key));
        // Metadata that does not fit beside the key is left out.
        let long = vec![b'k'; MAX_KEY - 4];
        let h = decode_header(&encode_header(&long, &meta_bytes, &data).expect("header"))
            .expect("decode");
        assert_eq!((h.key_len, h.meta_len), (MAX_KEY - 4, 0));
    }

    #[test]
    fn metadata_with_an_unstorable_e_tag_reads_back_as_unknown() {
        use crate::block_store::StoredMeta;
        // An e-tag too long to store drops the modification time and size
        // with it, so the metadata reads back as unknown (the store is asked),
        // never as a known time or size with no e-tag.
        let meta = StoredMeta {
            e_tag: Some("e".repeat(70_000)),
            last_modified: chrono::DateTime::from_timestamp(1_761_955_200, 0),
            version: None,
            size: Some(10),
        };
        let bytes = meta.encode();
        assert_eq!(StoredMeta::decode(&bytes), Some((StoredMeta::NONE, 1)));
        // The same for a version too long to store.
        let long_version = StoredMeta {
            e_tag: Some("e".to_string()),
            last_modified: meta.last_modified,
            version: Some("v".repeat(70_000)),
            size: Some(10),
        };
        let bytes = long_version.encode();
        assert_eq!(StoredMeta::decode(&bytes), Some((StoredMeta::NONE, 1)));
        let fits = StoredMeta {
            e_tag: Some("e".repeat(usize::from(u16::MAX))),
            ..meta
        };
        let bytes = fits.encode();
        assert_eq!(StoredMeta::decode(&bytes), Some((fits, bytes.len())));
    }
}
