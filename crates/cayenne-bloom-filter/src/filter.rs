/*
Copyright 2026 The Spice.ai OSS Authors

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

//! The split block Bloom filter of the [Parquet] format.
//!
//! [Parquet]: https://github.com/apache/parquet-format/blob/master/BloomFilter.md

use twox_hash::XxHash64;
use vortex::dtype::PType;
use vortex::error::{VortexResult, vortex_ensure, vortex_err};
use vortex::scalar::Scalar;
use vortex::{array::match_each_integer_ptype, dtype::DType};

use crate::FILTER_BYTES;

const WORDS: usize = 8;
/// The bytes of one block.
const BLOCK_BYTES: usize = WORDS * size_of::<u32>();
/// The blocks of one filter.
const BLOCKS: usize = FILTER_BYTES / BLOCK_BYTES;

type Block = [u32; WORDS];

const SALT: Block = [
    0x47b6_137b,
    0x4497_4d91,
    0x8824_ad5b,
    0xa2b7_289d,
    0x7054_95c7,
    0x2df1_424b,
    0x9efc_4947,
    0x5c6b_fb31,
];

/// The hash a value is looked up and inserted by: XXH64 of its plain encoding.
pub(crate) fn hash(value: &[u8]) -> u64 {
    XxHash64::oneshot(0, value)
}

/// The bit a hash sets in each word of its block.
fn mask(hash: u64) -> Block {
    #[expect(
        clippy::cast_possible_truncation,
        reason = "the format takes the mask from the hash's low 32 bits"
    )]
    let low = hash as u32;
    SALT.map(|salt| 1 << (low.wrapping_mul(salt) >> 27))
}

/// The block a hash is in.
fn block_index(hash: u64) -> usize {
    (((hash >> 32) * BLOCKS as u64) >> 32) as usize
}

/// Whether the block a hash is in holds it.
fn holds(block: &Block, hash: u64) -> bool {
    block
        .iter()
        .zip(mask(hash))
        .all(|(word, bit)| word & bit != 0)
}

/// A filter being built.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Filter {
    blocks: Vec<Block>,
}

impl Filter {
    pub(crate) fn empty() -> Self {
        Self {
            blocks: vec![[0; WORDS]; BLOCKS],
        }
    }

    pub(crate) fn insert_hash(&mut self, hash: u64) {
        let index = block_index(hash);
        for (word, bit) in self.blocks[index].iter_mut().zip(mask(hash)) {
            *word |= bit;
        }
    }

    pub(crate) fn may_hold(&self, hash: u64) -> bool {
        holds(&self.blocks[block_index(hash)], hash)
    }

    /// The filter as it is stored.
    pub(crate) fn bytes(&self) -> impl Iterator<Item = u8> {
        self.blocks
            .as_flattened()
            .iter()
            .flat_map(|word| word.to_le_bytes())
    }
}

/// Whether the stored filter `bytes` may hold any of the values `hashes` are of.
/// `false` is certain; `true` may be wrong. Only the blocks the hashes are in are read.
pub(crate) fn may_hold_any(bytes: &[u8], hashes: &[u64]) -> VortexResult<bool> {
    let (blocks, _) = bytes.as_chunks::<BLOCK_BYTES>();
    // A filter cut short would answer from the wrong block, and skip rows that match.
    vortex_ensure!(
        bytes.len() == FILTER_BYTES,
        "a stored Bloom filter has {} bytes, not {FILTER_BYTES}",
        bytes.len()
    );
    Ok(hashes
        .iter()
        .any(|&hash| holds(&read_block(&blocks[block_index(hash)]), hash)))
}

fn read_block(bytes: &[u8; BLOCK_BYTES]) -> Block {
    let (words, _) = bytes.as_chunks::<{ size_of::<u32>() }>();
    let mut block = [0; WORDS];
    for (word, bytes) in block.iter_mut().zip(words) {
        *word = u32::from_le_bytes(*bytes);
    }
    block
}

/// An integer as the filter encodes it.
pub(crate) trait PlainInteger: Copy {
    fn hash(self) -> u64;
}

macro_rules! plain_integer {
    ($wide:ty: $($narrow:ty),+) => {$(
        impl PlainInteger for $narrow {
            fn hash(self) -> u64 {
                hash(&<$wide>::from(self).to_le_bytes())
            }
        }
    )+};
}
plain_integer!(i32: i8, i16, i32);
plain_integer!(u32: u8, u16, u32);
plain_integer!(i64: i64);
plain_integer!(u64: u64);

/// Whether a filter can be written over a column of `dtype`: strings, binary
/// values and integers.
pub(crate) fn is_supported(dtype: &DType) -> bool {
    match dtype {
        DType::Utf8(_) | DType::Binary(_) => true,
        DType::Primitive(ptype, _) => is_integer(*ptype),
        _ => false,
    }
}

pub(crate) fn is_integer(ptype: PType) -> bool {
    !matches!(ptype, PType::F16 | PType::F32 | PType::F64)
}

/// The hash of a non-null value of a supported type, or `None` for a null.
pub(crate) fn hash_scalar(value: &Scalar) -> VortexResult<Option<u64>> {
    if value.is_null() {
        return Ok(None);
    }
    Ok(match value.dtype() {
        DType::Utf8(_) => value.as_utf8().value().map(|value| hash(value.as_bytes())),
        DType::Binary(_) => value.as_binary().value().map(|value| hash(value)),
        DType::Primitive(ptype, _) if is_integer(*ptype) => {
            match_each_integer_ptype!(ptype, |T| {
                value
                    .as_primitive()
                    .typed_value::<T>()
                    .map(PlainInteger::hash)
            })
        }
        other => return Err(vortex_err!("a Bloom filter cannot hold a value of {other}")),
    })
}

#[cfg(test)]
mod tests {
    use parquet::bloom_filter::Sbbf;
    use vortex::dtype::Nullability::NonNullable;

    use super::*;

    fn hash_of(value: &Scalar) -> u64 {
        hash_scalar(value)
            .expect("a supported type")
            .expect("not null")
    }

    /// The filter's bytes and answers are those of the `parquet` crate's filter of
    /// the same values, for each type a filter is written over.
    #[test]
    fn a_filter_is_the_one_parquet_writes() {
        let mut ours = Filter::empty();
        let mut parquets = Sbbf::new(&[0; FILTER_BYTES]);
        for i in 0..2_000_i64 {
            let text = format!(
                "{:032x}",
                i.wrapping_mul(0x9e37_79b9_7f4a_7c15_u64.cast_signed())
            );
            let narrow = i32::try_from(i).expect("small") - 1_000;
            ours.insert_hash(hash_of(&Scalar::utf8(text.as_str(), NonNullable)));
            ours.insert_hash(hash_of(&Scalar::primitive(i << 33, NonNullable)));
            ours.insert_hash(hash_of(&Scalar::primitive(narrow, NonNullable)));
            parquets.insert(text.as_bytes());
            parquets.insert(&(i << 33));
            parquets.insert(&narrow);
        }
        let mut stored = Vec::new();
        parquets.write_bitset(&mut stored).expect("write to memory");
        assert_eq!(ours.bytes().collect::<Vec<_>>(), stored);

        let mut absent = 0;
        for i in 0..20_000_i64 {
            let value = format!("value {i}");
            let holds = may_hold_any(&stored, &[hash(value.as_bytes())]).expect("size");
            assert_eq!(holds, parquets.check(value.as_bytes()), "{value}");
            absent += usize::from(!holds);
        }
        assert!(absent > 19_000, "{absent} of 20,000 absent values excluded");
    }

    /// Narrow integers are widened as Parquet stores them: `INT32` by sign for signed
    /// types, by zeros for unsigned.
    #[test]
    fn narrow_integers_hash_as_32_bits() {
        assert_eq!((-3_i8).hash(), (-3_i32).hash());
        assert_eq!((-300_i16).hash(), hash(&(-300_i32).to_le_bytes()));
        assert_eq!(200_u8.hash(), hash(&200_i32.to_le_bytes()));
        assert_eq!(60_000_u16.hash(), hash(&60_000_i32.to_le_bytes()));
        assert_eq!(u64::MAX.hash(), (-1_i64).hash());
        assert_ne!(7_i32.hash(), 7_i64.hash());
    }

    #[test]
    fn a_stored_filter_of_another_size_is_an_error() {
        for bytes in [0, 32, FILTER_BYTES - BLOCK_BYTES, FILTER_BYTES + 1] {
            may_hold_any(&vec![u8::MAX; bytes], &[1]).expect_err("another size");
        }
    }
}
