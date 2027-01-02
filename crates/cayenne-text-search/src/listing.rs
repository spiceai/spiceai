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

//! The ROWS and POSITIONS slices of one listing (one term in one file). The crate
//! documentation specifies the layout.

use snafu::{OptionExt, ensure};

use crate::{Input, InvalidRunSnafu, Result};

/// Postings per block. Only the final block of a listing can be smaller.
pub(crate) const POSTING_BLOCK: usize = 128;
/// Most positions a full block can hold with a bit width of zero.
const MAX_ZERO_WIDTH_POSITIONS: usize = 1 << 24;

pub(crate) fn write_varint(out: &mut Vec<u8>, mut value: u64) {
    while value >= 0x80 {
        out.push(value.to_le_bytes()[0] | 0x80);
        value >>= 7;
    }
    out.push(value.to_le_bytes()[0]);
}

/// Bits needed for `max`; zero when `max` is zero.
pub(crate) fn bit_width(max: u64) -> u8 {
    u8::try_from(max.bit_width()).unwrap_or(64)
}

/// Bytes that `count` values of `bits` bits each pack into.
pub(crate) fn packed_bytes(count: u64, bits: u8) -> Option<u64> {
    count
        .checked_mul(u64::from(bits))
        .map(|bits| bits.div_ceil(8))
}

/// Pack `values` of `bits` bits each, least significant bit first. Value `j` is at bits
/// `j * bits..(j + 1) * bits`; the last byte is padded with zero bits.
pub(crate) fn pack(out: &mut Vec<u8>, values: &[u64], bits: u8) {
    let mut buffer: u128 = 0;
    let mut filled = 0_u32;
    for &value in values {
        buffer |= u128::from(value) << filled;
        filled += u32::from(bits);
        while filled >= 8 {
            out.push(buffer.to_le_bytes()[0]);
            buffer >>= 8;
            filled -= 8;
        }
    }
    if filled > 0 {
        out.push(buffer.to_le_bytes()[0]);
    }
}

/// Unpack `count` values of `bits` bits each, as [`pack`] writes them.
const PACKED_BYTES_PER_BIT: usize = POSTING_BLOCK / 8;

fn unpack_narrow<const BITS: usize>(bytes: &[u8], out: &mut [u64; POSTING_BLOCK]) {
    for (group, values) in bytes
        .as_chunks::<BITS>()
        .0
        .iter()
        .zip(out.as_chunks_mut::<8>().0)
    {
        let mut word = [0_u8; 8];
        word[..BITS].copy_from_slice(group);
        let word = u64::from_le_bytes(word);
        for (lane, value) in values.iter_mut().enumerate() {
            *value = (word >> (lane * BITS)) & ((1 << BITS) - 1);
        }
    }
}

fn unpack_block(input: &mut Input<'_>, bits: u8, out: &mut [u64; POSTING_BLOCK]) -> Result<()> {
    ensure!(
        bits <= 64,
        InvalidRunSnafu {
            reason: "bit width above 64"
        }
    );
    let bytes = input.take(PACKED_BYTES_PER_BIT as u64 * u64::from(bits))?;
    match bits {
        0 => out.fill(0),
        1 => unpack_narrow::<1>(bytes, out),
        2 => unpack_narrow::<2>(bytes, out),
        3 => unpack_narrow::<3>(bytes, out),
        4 => unpack_narrow::<4>(bytes, out),
        5 => unpack_narrow::<5>(bytes, out),
        6 => unpack_narrow::<6>(bytes, out),
        7 => unpack_narrow::<7>(bytes, out),
        8 => unpack_narrow::<8>(bytes, out),
        _ => return unpack_wide(bytes, bits, out),
    }
    Ok(())
}

fn unpack_wide(bytes: &[u8], bits: u8, out: &mut [u64; POSTING_BLOCK]) -> Result<()> {
    let mask = if bits == 64 {
        u128::from(u64::MAX)
    } else {
        (1_u128 << bits) - 1
    };
    let mut bytes = bytes.iter();
    let mut buffer: u128 = 0;
    let mut filled = 0_u32;
    for value in out {
        while filled < u32::from(bits) {
            let byte = bytes.next().context(InvalidRunSnafu {
                reason: "truncated bit-packed block",
            })?;
            buffer |= u128::from(*byte) << filled;
            filled += 8;
        }
        *value = u64::try_from(buffer & mask).ok().context(InvalidRunSnafu {
            reason: "bit-packed value overflow",
        })?;
        buffer >>= bits;
        filled -= u32::from(bits);
    }
    Ok(())
}

pub(crate) fn unpack(input: &mut Input<'_>, bits: u8, count: usize) -> Result<Vec<u64>> {
    ensure!(
        bits <= 64,
        InvalidRunSnafu {
            reason: "bit width above 64"
        }
    );
    let len = packed_bytes(count as u64, bits).context(InvalidRunSnafu {
        reason: "bit-packed block size overflow",
    })?;
    let bytes = input.take(len)?;
    let mask = if bits == 64 {
        u128::from(u64::MAX)
    } else {
        (1_u128 << bits) - 1
    };
    let mut values = Vec::with_capacity(count);
    let mut bytes = bytes.iter();
    let mut buffer: u128 = 0;
    let mut filled = 0_u32;
    for _ in 0..count {
        while filled < u32::from(bits) {
            let byte = bytes.next().context(InvalidRunSnafu {
                reason: "truncated bit-packed block",
            })?;
            buffer |= u128::from(*byte) << filled;
            filled += 8;
        }
        values.push(u64::try_from(buffer & mask).ok().context(InvalidRunSnafu {
            reason: "bit-packed value overflow",
        })?);
        buffer >>= bits;
        filled -= u32::from(bits);
    }
    Ok(values)
}

/// The two slices of an encoded listing.
pub(crate) struct EncodedListing {
    pub(crate) rows: Vec<u8>,
    pub(crate) positions: Vec<u8>,
}

/// Encode one listing. `docs` holds each posting's row and the end of its positions in
/// `positions`, with rows strictly increasing and each row's positions strictly increasing.
pub(crate) fn encode_listing(docs: &[(u64, usize)], positions: &[u64]) -> EncodedListing {
    let mut data = Vec::new();
    let mut positions_out = Vec::new();
    // (last row of a block, rows offset and positions offset of the next block).
    let mut skips = Vec::new();
    let mut previous_row: Option<u64> = None;
    let mut position_start = 0;
    for block in docs.chunks(POSTING_BLOCK) {
        if let Some(last) = previous_row {
            skips.push((last, data.len() as u64, positions_out.len() as u64));
        }
        let mut gaps = Vec::with_capacity(block.len());
        let mut frequencies = Vec::with_capacity(block.len());
        let mut position_values = Vec::new();
        for &(row, end) in block {
            gaps.push(previous_row.map_or(row, |previous| row - previous - 1));
            frequencies.push((end - position_start) as u64 - 1);
            let mut previous_position: Option<u64> = None;
            for &position in &positions[position_start..end] {
                position_values
                    .push(previous_position.map_or(position, |previous| position - previous - 1));
                previous_position = Some(position);
            }
            previous_row = Some(row);
            position_start = end;
        }
        if block.len() == POSTING_BLOCK {
            let bits = bit_width(position_values.iter().copied().max().unwrap_or(0));
            positions_out.push(bits);
            pack(&mut positions_out, &position_values, bits);
        } else {
            for value in position_values {
                write_varint(&mut positions_out, value);
            }
        }
        if block.len() == POSTING_BLOCK {
            let row_bits = bit_width(gaps.iter().copied().max().unwrap_or(0));
            let frequency_bits = bit_width(frequencies.iter().copied().max().unwrap_or(0));
            data.push(row_bits);
            data.push(frequency_bits);
            pack(&mut data, &gaps, row_bits);
            pack(&mut data, &frequencies, frequency_bits);
        } else {
            for (gap, frequency) in gaps.into_iter().zip(frequencies) {
                write_varint(&mut data, gap);
                write_varint(&mut data, frequency);
            }
        }
    }
    let mut rows = Vec::with_capacity(data.len() + skips.len() * 6);
    for (last_row, rows_offset, positions_offset) in skips {
        write_varint(&mut rows, last_row);
        write_varint(&mut rows, rows_offset);
        write_varint(&mut rows, positions_offset);
    }
    rows.extend_from_slice(&data);
    EncodedListing {
        rows,
        positions: positions_out,
    }
}

/// A decoded ROWS slice: every posting, including rows that a snapshot deletes.
pub(crate) struct Listing {
    /// Physical rows, strictly increasing.
    pub(crate) rows: Vec<u64>,
    /// Term frequency of each row, at least one.
    pub(crate) frequencies: Vec<u64>,
    /// Start of each block's positions, in bytes from the start of the listing's POSITIONS
    /// slice. Block `i` holds postings `i * POSTING_BLOCK..`.
    pub(crate) block_positions_offsets: Vec<u64>,
}

/// Decode and validate every block of a ROWS slice of `count` postings in a file with
/// `row_count` physical rows.
pub(crate) fn decode_listing(bytes: &[u8], count: u64, row_count: u64) -> Result<Listing> {
    let reader = ListingReader::new(bytes, count, row_count)?;
    // Bound allocations by the slice size, not by the untrusted count.
    let capacity = reader
        .count()
        .min(bytes.len().saturating_mul(POSTING_BLOCK));
    let mut rows = Vec::with_capacity(capacity);
    let mut frequencies = Vec::with_capacity(capacity);
    let mut block_positions_offsets = Vec::with_capacity(reader.block_count());
    for block in 0..reader.block_count() {
        reader.decode_block(block, &mut rows, Some(&mut frequencies))?;
        block_positions_offsets.push(reader.positions_offset(block));
    }
    Ok(Listing {
        rows,
        frequencies,
        block_positions_offsets,
    })
}

/// One skip table entry: the last row of a block, then where the next block starts.
#[derive(Clone, Copy)]
struct Skip {
    last_row: u64,
    /// From the end of the skip table.
    rows_offset: u64,
    /// From the start of the listing's POSITIONS slice.
    positions_offset: u64,
}

/// A ROWS slice whose skip table is read and checked against its posting count, so each
/// block can be decoded on its own.
pub(crate) struct ListingReader<'a> {
    count: usize,
    row_count: u64,
    /// One entry per block except the last.
    skips: Vec<Skip>,
    /// The blocks, after the skip table.
    data: &'a [u8],
}

impl<'a> ListingReader<'a> {
    /// Read the skip table of a ROWS slice of `count` postings, the count its dictionary
    /// listing records, in a file with `row_count` physical rows.
    pub(crate) fn new(bytes: &'a [u8], count: u64, row_count: u64) -> Result<Self> {
        let mut input = Input(bytes);
        ensure!(
            count > 0 && count <= row_count,
            InvalidRunSnafu {
                reason: "invalid posting count"
            }
        );
        let count = usize::try_from(count).ok().context(InvalidRunSnafu {
            reason: "invalid posting count",
        })?;
        // Bound allocations by the slice size, not by the untrusted count.
        let mut skips: Vec<Skip> = Vec::new();
        for _ in 1..count.div_ceil(POSTING_BLOCK) {
            let skip = Skip {
                last_row: input.varint()?,
                rows_offset: input.varint()?,
                positions_offset: input.varint()?,
            };
            ensure!(
                skip.last_row < row_count
                    && skip.rows_offset > 0
                    && skip.positions_offset > 0
                    && skips.last().is_none_or(|previous| {
                        previous.last_row < skip.last_row
                            && previous.rows_offset < skip.rows_offset
                            && previous.positions_offset < skip.positions_offset
                    }),
                InvalidRunSnafu {
                    reason: "skip table disagrees with its blocks"
                }
            );
            skips.push(skip);
        }
        let data = input.0;
        ensure!(
            skips
                .last()
                .is_none_or(|skip| skip.rows_offset < data.len() as u64),
            InvalidRunSnafu {
                reason: "skip table disagrees with its blocks"
            }
        );
        Ok(Self {
            count,
            row_count,
            skips,
            data,
        })
    }

    /// Postings in the listing, deleted rows included.
    pub(crate) fn count(&self) -> usize {
        self.count
    }

    pub(crate) fn block_count(&self) -> usize {
        self.skips.len() + 1
    }

    /// The rows that block `block` can hold, from one past the last row of the block before
    /// through its own last row.
    pub(crate) fn block_rows(&self, block: usize) -> std::ops::RangeInclusive<u64> {
        let first = block
            .checked_sub(1)
            .map_or(0, |previous| self.skips[previous].last_row + 1);
        let last = self
            .skips
            .get(block)
            .map_or(self.row_count - 1, |skip| skip.last_row);
        first..=last
    }

    /// Start of block `block`'s positions, in bytes from the start of the listing's
    /// POSITIONS slice.
    pub(crate) fn positions_offset(&self, block: usize) -> u64 {
        block
            .checked_sub(1)
            .map_or(0, |previous| self.skips[previous].positions_offset)
    }

    /// Decode block `block`: append its rows to `rows`, and its frequencies to
    /// `frequencies` when given. A bit-packed block's frequencies are skipped otherwise.
    pub(crate) fn decode_block(
        &self,
        block: usize,
        rows: &mut Vec<u64>,
        frequencies: Option<&mut Vec<u64>>,
    ) -> Result<()> {
        let previous = block.checked_sub(1).map(|previous| self.skips[previous]);
        let start = previous.map_or(0, |skip| skip.rows_offset);
        let end = self
            .skips
            .get(block)
            .map_or(self.data.len() as u64, |skip| skip.rows_offset);
        let bytes = usize::try_from(start)
            .ok()
            .zip(usize::try_from(end).ok())
            .and_then(|(start, end)| self.data.get(start..end))
            .context(InvalidRunSnafu {
                reason: "skip table disagrees with its blocks",
            })?;
        let mut input = Input(bytes);
        let len = POSTING_BLOCK.min(self.count - block * POSTING_BLOCK);
        let mut gaps = [0_u64; POSTING_BLOCK];
        let mut block_frequencies = [0_u64; POSTING_BLOCK];
        if len == POSTING_BLOCK {
            let row_bits = input.byte()?;
            let frequency_bits = input.byte()?;
            unpack_block(&mut input, row_bits, &mut gaps)?;
            if frequencies.is_some() {
                unpack_block(&mut input, frequency_bits, &mut block_frequencies)?;
            } else {
                ensure!(
                    frequency_bits <= 64,
                    InvalidRunSnafu {
                        reason: "bit width above 64"
                    }
                );
                input.take(PACKED_BYTES_PER_BIT as u64 * u64::from(frequency_bits))?;
            }
        } else {
            for index in 0..len {
                gaps[index] = input.varint()?;
                block_frequencies[index] = input.varint()?;
            }
        }
        ensure!(
            input.0.is_empty(),
            InvalidRunSnafu {
                reason: "skip table disagrees with its blocks"
            }
        );
        let mut previous_row = previous.map(|skip| skip.last_row);
        for &gap in &gaps[..len] {
            let row = match previous_row {
                None => Some(gap),
                Some(previous) => previous.checked_add(gap).and_then(|row| row.checked_add(1)),
            }
            .filter(|&row| row < self.row_count)
            .context(InvalidRunSnafu {
                reason: "posting row outside the file",
            })?;
            rows.push(row);
            previous_row = Some(row);
        }
        ensure!(
            self.skips
                .get(block)
                .is_none_or(|skip| previous_row == Some(skip.last_row)),
            InvalidRunSnafu {
                reason: "skip table disagrees with its blocks"
            }
        );
        if let Some(frequencies) = frequencies {
            for &frequency in &block_frequencies[..len] {
                frequencies.push(frequency.checked_add(1).context(InvalidRunSnafu {
                    reason: "term frequency overflow",
                })?);
            }
        }
        Ok(())
    }
}

/// Decode one block of a POSITIONS slice: the positions of each posting, for postings with
/// `frequencies`. The block must hold exactly those positions. A full block of
/// `POSTING_BLOCK` postings is a u8 bit width and every value bit-packed; a smaller block is
/// varints.
pub(crate) fn decode_positions_block(
    bytes: &[u8],
    frequencies: &[u64],
    selected: u128,
    out: &mut Vec<u64>,
    spans: &mut Vec<std::ops::Range<usize>>,
) -> Result<()> {
    const _: () = assert!(POSTING_BLOCK == u128::BITS as usize);
    let mut input = Input(bytes);
    let packed = if frequencies.len() == POSTING_BLOCK {
        let total = frequencies
            .iter()
            .try_fold(0_u64, |sum, &frequency| sum.checked_add(frequency))
            .and_then(|total| usize::try_from(total).ok())
            .context(InvalidRunSnafu {
                reason: "term frequency overflow",
            })?;
        let bits = input.byte()?;
        // Values of width zero take no bytes: bound the untrusted total before allocating.
        ensure!(
            bits > 0 || total <= MAX_ZERO_WIDTH_POSITIONS,
            InvalidRunSnafu {
                reason: "positions block size disagrees with its frequencies"
            }
        );
        Some(unpack(&mut input, bits, total)?.into_iter())
    } else {
        None
    };
    let mut packed = packed;
    for (index, &frequency) in frequencies.iter().enumerate() {
        let keep = selected & (1 << index) != 0;
        let start = out.len();
        let mut previous: Option<u64> = None;
        for _ in 0..frequency {
            let value = match packed.as_mut() {
                Some(values) => values.next().context(InvalidRunSnafu {
                    reason: "positions block size disagrees with its frequencies",
                })?,
                None => input.varint()?,
            };
            let position = match previous {
                None => Some(value),
                Some(previous) => previous
                    .checked_add(value)
                    .and_then(|position| position.checked_add(1)),
            }
            .context(InvalidRunSnafu {
                reason: "position overflow",
            })?;
            if keep {
                out.push(position);
            }
            previous = Some(position);
        }
        if keep {
            spans.push(start..out.len());
        }
    }
    ensure!(
        input.0.is_empty(),
        InvalidRunSnafu {
            reason: "positions block size disagrees with its frequencies"
        }
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    // Postings at rows 0, 3, 6, ... with frequency 1 or 2, at positions 0 and 2.
    fn listing(count: usize) -> (Vec<(u64, usize)>, Vec<u64>) {
        let mut docs = Vec::new();
        let mut positions = Vec::new();
        for index in 0..count as u64 {
            let row = index * 3;
            for occurrence in 0..=index % 2 {
                positions.push(occurrence * 2);
            }
            docs.push((row, positions.len()));
        }
        (docs, positions)
    }

    #[test]
    fn unpack_agrees_with_little_endian_bits_at_every_width() {
        // Read each bit by its absolute position, independently of the
        // encoder and the byte groups in the optimized decoder.
        for bits in 0_u8..=64 {
            let bytes = (0..=255_u8)
                .map(|byte| byte.wrapping_mul(37).wrapping_add(41))
                .cycle()
                .take(usize::from(bits) * PACKED_BYTES_PER_BIT)
                .collect::<Vec<_>>();
            let mut values = [u64::MAX; POSTING_BLOCK];
            let mut input = Input(&bytes);
            unpack_block(&mut input, bits, &mut values).expect("decode full block");
            assert_eq!(input.0, &[0_u8; 0]);
            for (index, actual) in values.into_iter().enumerate() {
                let mut expected = 0;
                for bit in 0..usize::from(bits) {
                    let offset = index * usize::from(bits) + bit;
                    expected |= u64::from((bytes[offset / 8] >> (offset % 8)) & 1) << bit;
                }
                assert_eq!(actual, expected, "width {bits}, ordinal {index}");
            }
        }
    }

    #[test]
    fn candidate_positions_skip_output_but_still_validate_other_ordinals() {
        let mut values = Vec::new();
        let mut spans = Vec::new();
        decode_positions_block(&[4, 0, 1, 2, 7], &[2, 2, 1], 0b010, &mut values, &mut spans)
            .expect("decode one selected posting");
        assert_eq!(values, [1, 4]);
        assert_eq!(spans.len(), 1);
        assert_eq!(spans[0], 0..2);

        // The unselected posting's first position is the maximum; even
        // the smallest delta for a second position would overflow.
        let mut corrupt = vec![0xff; 9];
        corrupt.extend([1, 0, 2]);
        assert!(matches!(
            decode_positions_block(&corrupt, &[2, 1], 0b10, &mut values, &mut spans),
            Err(crate::Error::InvalidRun {
                reason: "position overflow"
            })
        ));
    }

    #[test]
    fn listings_round_trip_across_block_boundaries() {
        for count in [1, 127, 128, 129, 257] {
            let (docs, positions) = listing(count);
            let encoded = encode_listing(&docs, &positions);
            let decoded =
                decode_listing(&encoded.rows, count as u64, 3 * count as u64).expect("decode rows");
            let rows = docs.iter().map(|&(row, _)| row).collect::<Vec<_>>();
            assert_eq!(decoded.rows, rows, "{count}");
            assert_eq!(
                decoded.block_positions_offsets.len(),
                count.div_ceil(POSTING_BLOCK)
            );
            let mut start = 0;
            let mut expected_frequencies = Vec::new();
            let mut expected_positions = Vec::new();
            for &(_, end) in &docs {
                expected_frequencies.push((end - start) as u64);
                expected_positions.push(positions[start..end].to_vec());
                start = end;
            }
            assert_eq!(decoded.frequencies, expected_frequencies, "{count}");
            for (block, &offset) in decoded.block_positions_offsets.iter().enumerate() {
                let end = decoded
                    .block_positions_offsets
                    .get(block + 1)
                    .map_or(encoded.positions.len(), |&next| {
                        usize::try_from(next).expect("offset")
                    });
                let offset = usize::try_from(offset).expect("offset");
                let first = block * POSTING_BLOCK;
                let last = (first + POSTING_BLOCK).min(count);
                let mut values = Vec::new();
                let mut spans = Vec::new();
                decode_positions_block(
                    &encoded.positions[offset..end],
                    &decoded.frequencies[first..last],
                    u128::MAX,
                    &mut values,
                    &mut spans,
                )
                .expect("decode positions");
                assert_eq!(
                    spans
                        .into_iter()
                        .map(|span| &values[span])
                        .collect::<Vec<_>>(),
                    expected_positions[first..last],
                    "{count}, block {block}"
                );
            }
        }
    }

    #[test]
    fn dense_rows_pack_to_zero_bits() {
        let docs = (0..128_u64)
            .map(|row| (row, usize::try_from(row).expect("row") + 1))
            .collect::<Vec<_>>();
        let positions = vec![0; 128];
        let encoded = encode_listing(&docs, &positions);
        // One full block with zero-width rows and frequencies.
        assert_eq!(encoded.rows, [0, 0]);
        // One full positions block: width zero, no packed bytes.
        assert_eq!(encoded.positions, vec![0]);
    }

    #[test]
    fn rejects_rows_outside_the_file() {
        let (docs, positions) = listing(3);
        let encoded = encode_listing(&docs, &positions);
        assert!(decode_listing(&encoded.rows, 3, 6).is_err());
        decode_listing(&encoded.rows, 3, 7).expect("rows that end inside the file decode");
        // The count comes from the dictionary; one that disagrees with the slice is an error.
        assert!(decode_listing(&encoded.rows, 4, 7).is_err());
        assert!(decode_listing(&encoded.rows, 0, 7).is_err());
    }
}
