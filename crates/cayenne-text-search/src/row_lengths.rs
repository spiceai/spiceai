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

//! The row lengths of one file in a run. The crate documentation specifies the layout.

use std::ops::Range;

use snafu::{OptionExt, ensure};

use crate::listing::{bit_width, pack, unpack};
use crate::{Input, InvalidRunSnafu, Result, SizeOverflowSnafu, WORD};

/// [`ROW_LENGTH_BLOCK`] as an in-memory length.
const ROW_LENGTH_BLOCK_LEN: usize = 128;

/// Rows per row-lengths block. Only a file's last block can be smaller.
pub const ROW_LENGTH_BLOCK: u64 = ROW_LENGTH_BLOCK_LEN as u64;

/// Blocks of a file with `row_count` rows.
fn block_count(row_count: u64) -> u64 {
    row_count.div_ceil(ROW_LENGTH_BLOCK)
}

/// Rows in block `block` of a file with `row_count` rows.
fn block_rows(row_count: u64, block: u64) -> u64 {
    ROW_LENGTH_BLOCK.min(row_count - block * ROW_LENGTH_BLOCK)
}

/// Encode one file's row lengths: the block offset index, then the blocks.
pub(crate) fn encode_row_lengths(lengths: &[u64]) -> Vec<u8> {
    let blocks = lengths.chunks(ROW_LENGTH_BLOCK_LEN);
    let index_bytes = blocks.len() * size_of::<u64>();
    let mut data = Vec::new();
    let mut index = Vec::with_capacity(index_bytes);
    for block in blocks {
        index.extend_from_slice(&((index_bytes + data.len()) as u64).to_le_bytes());
        let bits = bit_width(block.iter().copied().max().unwrap_or(0));
        data.push(bits);
        pack(&mut data, block, bits);
    }
    index.extend_from_slice(&data);
    index
}

/// The smallest encoding of a file's row lengths: the index and a width byte per block.
pub(crate) fn min_row_lengths_bytes(row_count: u64) -> Option<u64> {
    block_count(row_count).checked_mul(WORD + 1)
}

/// The block offset index of one file's row lengths, read so that single blocks can be read
/// and decoded on their own.
pub struct RowLengthsIndex {
    row_count: u64,
    /// Byte range of each block from the start of the file's row lengths.
    blocks: Vec<Range<u64>>,
}

impl RowLengthsIndex {
    /// Bytes at the start of a file's row lengths that hold the block offset index.
    #[must_use]
    pub fn index_bytes(row_count: u64) -> u64 {
        block_count(row_count).saturating_mul(WORD)
    }

    /// Decode the block offset index of a file with `row_count` rows whose row lengths take
    /// `total_bytes`. `bytes` holds at least [`Self::index_bytes`] bytes.
    ///
    /// # Errors
    /// Returns an error for a truncated index or offsets that disagree with the block sizes.
    pub fn decode(bytes: &[u8], row_count: u64, total_bytes: u64) -> Result<Self> {
        let count = block_count(row_count);
        let mut input = Input(bytes);
        let mut offsets = Vec::new();
        for _ in 0..count {
            offsets.push(input.word()?);
        }
        // Offsets start after the index, increase by at least the width byte, and the last
        // block ends at the end of the file's row lengths.
        let ends = offsets
            .iter()
            .skip(1)
            .copied()
            .chain(std::iter::once(total_bytes));
        let blocks = offsets
            .iter()
            .copied()
            .zip(ends)
            .map(|(start, end)| start..end)
            .collect::<Vec<_>>();
        ensure!(
            offsets.first().is_none_or(|&first| first == count * WORD)
                && blocks.iter().all(|block| block.start < block.end)
                && (count > 0 || total_bytes == 0),
            InvalidRunSnafu {
                reason: "row length blocks disagree with their index"
            }
        );
        Ok(Self { row_count, blocks })
    }

    /// The block that holds `row`.
    #[must_use]
    pub fn block_of(row: u64) -> u64 {
        row / ROW_LENGTH_BLOCK
    }

    /// Byte range of block `block` from the start of the file's row lengths, if the file has
    /// the block.
    #[must_use]
    pub fn block_bytes(&self, block: u64) -> Option<Range<u64>> {
        self.blocks.get(usize::try_from(block).ok()?).cloned()
    }

    /// Decode block `block` from its bytes: the lengths of its rows, in row order.
    ///
    /// # Errors
    /// Returns an error for a block whose size disagrees with its width.
    pub fn decode_block(&self, block: u64, bytes: &[u8]) -> Result<Vec<u64>> {
        ensure!(
            block < block_count(self.row_count),
            InvalidRunSnafu {
                reason: "row length block outside the file"
            }
        );
        decode_block(bytes, block_rows(self.row_count, block))
    }
}

fn decode_block(bytes: &[u8], rows: u64) -> Result<Vec<u64>> {
    let mut input = Input(bytes);
    let bits = input.byte()?;
    let rows = usize::try_from(rows).ok().context(SizeOverflowSnafu)?;
    let values = unpack(&mut input, bits, rows)?;
    ensure!(
        input.0.is_empty(),
        InvalidRunSnafu {
            reason: "row length block size disagrees with its width"
        }
    );
    Ok(values)
}

/// Decode every row length of a file with `row_count` rows from all of its row-length bytes.
///
/// # Errors
/// Returns an error for malformed row lengths.
pub fn decode_row_lengths(bytes: &[u8], row_count: u64) -> Result<Vec<u64>> {
    let index = RowLengthsIndex::decode(bytes, row_count, bytes.len() as u64)?;
    let mut lengths =
        Vec::with_capacity(usize::try_from(row_count).unwrap_or(0).min(bytes.len() * 8));
    for (block, range) in (0..).zip(&index.blocks) {
        let start = usize::try_from(range.start)
            .ok()
            .context(SizeOverflowSnafu)?;
        let end = usize::try_from(range.end).ok().context(SizeOverflowSnafu)?;
        lengths.extend(index.decode_block(block, &bytes[start..end])?);
    }
    Ok(lengths)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::listing::packed_bytes;

    #[test]
    fn row_lengths_round_trip_with_random_access() {
        for rows in [0_u64, 1, 127, 128, 129, 300] {
            let lengths = (0..rows)
                .map(|row| if row == 130 { u64::MAX } else { row * 7 % 501 })
                .collect::<Vec<_>>();
            let bytes = encode_row_lengths(&lengths);
            assert_eq!(decode_row_lengths(&bytes, rows).expect("decode"), lengths);
            let index_len = usize::try_from(RowLengthsIndex::index_bytes(rows)).expect("len");
            let index = RowLengthsIndex::decode(&bytes[..index_len], rows, bytes.len() as u64)
                .expect("index");
            for row in (0..rows).step_by(37) {
                let block = RowLengthsIndex::block_of(row);
                let range = index.block_bytes(block).expect("block");
                let values = index
                    .decode_block(
                        block,
                        &bytes[usize::try_from(range.start).expect("start")
                            ..usize::try_from(range.end).expect("end")],
                    )
                    .expect("decode block");
                assert_eq!(
                    values[(row % ROW_LENGTH_BLOCK) as usize],
                    lengths[usize::try_from(row).expect("row")]
                );
            }
            assert!(bytes.len() as u64 >= min_row_lengths_bytes(rows).expect("min"));
        }
    }

    #[test]
    fn short_lengths_pack_below_one_byte_per_row() {
        let lengths = vec![200_u64; 1280];
        let bytes = encode_row_lengths(&lengths);
        // Ten blocks: an 8-byte offset, a width byte and 128 values of 8 bits each.
        assert_eq!(bytes.len(), 10 * (8 + 1 + 128));
        decode_row_lengths(&bytes[..bytes.len() - 1], 1280)
            .expect_err("truncated row lengths must not decode");
        decode_row_lengths(&bytes, 1281).expect_err("a wrong row count must not decode");
    }

    #[test]
    fn packed_bytes_rounds_up() {
        assert_eq!(packed_bytes(3, 3), Some(2));
    }
}
