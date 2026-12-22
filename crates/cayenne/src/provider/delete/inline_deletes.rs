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

//! The payload of a deletion vector carried in the metastore commit record
//! ([`InlineDeletes`]) rather than in an object.
//!
//! A change stream deletes a few keys per commit, and each deletion vector in
//! an object costs a PUT before the commit can publish and a GET for every
//! reader that opens the table. Below [`INLINE_DELETES_MAX_BYTES`] the deletes
//! ride in the record the commit writes anyway.
//!
//! Both encodings are sorted and distinct, so a payload has one valid form:
//!
//! ```text
//! SortedKeys:      (varint key length, key bytes) per key, keys ascending bytewise
//! SortedPositions: varint (position - previous position) per position, ascending;
//!                  the first is its difference from 0
//! ```
//!
//! The entry's `delete_count` is the number of keys or positions. Decoding
//! checks it, the order and that every byte is used, so a damaged payload is
//! an error rather than a different set of deletes.

use crate::metadata::{InlineDeletes, InlineDeletesEncoding};

/// The largest payload a deletion vector is carried inline with. A larger one
/// is written as an object. Every live inline vector is restated in each
/// checkpoint, so this bounds what they add to it, together with the
/// deletion-vector count that triggers a rewrite of the table.
pub(crate) const INLINE_DELETES_MAX_BYTES: usize = 4 * 1024;

/// Why an inline payload could not be decoded.
#[derive(Debug, Clone, PartialEq, Eq, snafu::Snafu)]
#[snafu(display("inline deletion vector payload is invalid: {reason}"))]
pub(crate) struct InvalidInlineDeletes {
    reason: String,
}

fn invalid(reason: impl Into<String>) -> InvalidInlineDeletes {
    InvalidInlineDeletes {
        reason: reason.into(),
    }
}

fn put_varint(out: &mut Vec<u8>, mut value: u64) {
    while value >= 0x80 {
        // The low seven bits, with the continuation bit set.
        out.push(u8::try_from(value & 0x7f).unwrap_or_default() | 0x80);
        value >>= 7;
    }
    out.push(u8::try_from(value).unwrap_or_default());
}

fn varint_len(value: u64) -> usize {
    let bits = 64 - value.leading_zeros() as usize;
    bits.div_ceil(7).max(1)
}

fn get_varint(payload: &[u8], at: &mut usize) -> Result<u64, InvalidInlineDeletes> {
    let mut value = 0_u64;
    for shift in (0..64).step_by(7) {
        let byte = *payload
            .get(*at)
            .ok_or_else(|| invalid("a varint runs past the end"))?;
        *at += 1;
        let low = u64::from(byte & 0x7f);
        if shift == 63 && low > 1 {
            return Err(invalid("a varint overflows 64 bits"));
        }
        value |= low << shift;
        if byte & 0x80 == 0 {
            // One form only: no trailing zero groups.
            if byte == 0 && shift > 0 {
                return Err(invalid("a varint is not minimally encoded"));
            }
            return Ok(value);
        }
    }
    Err(invalid("a varint overflows 64 bits"))
}

/// The encoded size of `keys`, which must be sorted and distinct.
#[must_use]
pub(crate) fn sorted_keys_len(keys: &[Box<[u8]>]) -> usize {
    keys.iter()
        .map(|key| varint_len(key.len() as u64) + key.len())
        .sum()
}

/// Encode `keys`, which must be sorted and distinct.
#[must_use]
pub(crate) fn encode_sorted_keys(keys: &[Box<[u8]>]) -> InlineDeletes {
    debug_assert!(
        keys.windows(2).all(|pair| pair[0] < pair[1]),
        "inline keys must be sorted and distinct"
    );
    let mut payload = Vec::with_capacity(sorted_keys_len(keys));
    for key in keys {
        put_varint(&mut payload, key.len() as u64);
        payload.extend_from_slice(key);
    }
    InlineDeletes {
        encoding: InlineDeletesEncoding::SortedKeys,
        payload,
    }
}

/// The encoded size of `positions`, which must be ascending and distinct.
#[must_use]
pub(crate) fn sorted_positions_len(positions: &[u64]) -> usize {
    let mut previous = 0;
    positions
        .iter()
        .map(|&position| {
            let len = varint_len(position - previous);
            previous = position;
            len
        })
        .sum()
}

/// Encode `positions`, which must be ascending and distinct.
#[must_use]
pub(crate) fn encode_sorted_positions(positions: &[u64]) -> InlineDeletes {
    debug_assert!(
        positions.windows(2).all(|pair| pair[0] < pair[1]),
        "inline positions must be ascending and distinct"
    );
    let mut payload = Vec::with_capacity(sorted_positions_len(positions));
    let mut previous = 0;
    for &position in positions {
        put_varint(&mut payload, position - previous);
        previous = position;
    }
    InlineDeletes {
        encoding: InlineDeletesEncoding::SortedPositions,
        payload,
    }
}

/// Call `each` with every key of a [`InlineDeletesEncoding::SortedKeys`]
/// payload holding `count` keys.
///
/// # Errors
///
/// Returns an error if the payload is not `count` distinct keys in ascending
/// order using every byte.
pub(crate) fn decode_sorted_keys<'a>(
    payload: &'a [u8],
    count: i64,
    mut each: impl FnMut(&'a [u8]),
) -> Result<(), InvalidInlineDeletes> {
    let mut at = 0;
    let mut decoded = 0_i64;
    let mut previous: Option<&[u8]> = None;
    while at < payload.len() {
        let len = usize::try_from(get_varint(payload, &mut at)?)
            .map_err(|_| invalid("a key length does not fit in memory"))?;
        let end = at
            .checked_add(len)
            .filter(|end| *end <= payload.len())
            .ok_or_else(|| invalid("a key runs past the end"))?;
        let key = &payload[at..end];
        if previous.is_some_and(|previous| previous >= key) {
            return Err(invalid("keys are not distinct and ascending"));
        }
        each(key);
        previous = Some(key);
        at = end;
        decoded += 1;
    }
    if decoded != count {
        return Err(invalid(format!(
            "it holds {decoded} keys, but its entry records {count}"
        )));
    }
    Ok(())
}

/// Call `each` with every position of a
/// [`InlineDeletesEncoding::SortedPositions`] payload holding `count` positions.
///
/// # Errors
///
/// Returns an error if the payload is not `count` distinct positions in
/// ascending order using every byte.
pub(crate) fn decode_sorted_positions(
    payload: &[u8],
    count: i64,
    mut each: impl FnMut(u64),
) -> Result<(), InvalidInlineDeletes> {
    let mut at = 0;
    let mut decoded = 0_i64;
    let mut previous: Option<u64> = None;
    while at < payload.len() {
        let delta = get_varint(payload, &mut at)?;
        let position = match previous {
            None => delta,
            Some(_) if delta == 0 => {
                return Err(invalid("positions are not distinct and ascending"));
            }
            Some(previous) => previous
                .checked_add(delta)
                .ok_or_else(|| invalid("a position overflows 64 bits"))?,
        };
        each(position);
        previous = Some(position);
        decoded += 1;
    }
    if decoded != count {
        return Err(invalid(format!(
            "it holds {decoded} positions, but its entry records {count}"
        )));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn keys(values: &[&[u8]]) -> Vec<Box<[u8]>> {
        values.iter().map(|value| Box::from(*value)).collect()
    }

    fn decoded_keys(payload: &[u8], count: i64) -> Result<Vec<Vec<u8>>, InvalidInlineDeletes> {
        let mut out = Vec::new();
        decode_sorted_keys(payload, count, |key| out.push(key.to_vec()))?;
        Ok(out)
    }

    fn decoded_positions(payload: &[u8], count: i64) -> Result<Vec<u64>, InvalidInlineDeletes> {
        let mut out = Vec::new();
        decode_sorted_positions(payload, count, |position| out.push(position))?;
        Ok(out)
    }

    /// The layout is the one the module documents, byte for byte, so a reader
    /// in another build decodes what this one writes.
    #[test]
    fn payloads_have_the_documented_layout() {
        let encoded = encode_sorted_keys(&keys(&[b"", b"a", b"ab"]));
        assert_eq!(encoded.encoding, InlineDeletesEncoding::SortedKeys);
        assert_eq!(encoded.payload, [0, 1, b'a', 2, b'a', b'b']);

        let encoded = encode_sorted_positions(&[0, 5, 133, u64::MAX]);
        assert_eq!(encoded.encoding, InlineDeletesEncoding::SortedPositions);
        // 0; 5; 128 = [0x80, 0x01]; u64::MAX - 133 in ten bytes.
        assert_eq!(&encoded.payload[..4], [0, 5, 0x80, 0x01]);
        assert_eq!(encoded.payload.len(), 4 + 10);
        assert_eq!(
            decoded_positions(&encoded.payload, 4).expect("decodes"),
            [0, 5, 133, u64::MAX]
        );
    }

    /// Seeded sweep: every sorted set round-trips, and the size functions
    /// predict the encoded length exactly (the writer decides inline or object
    /// from them).
    #[test]
    fn sorted_sets_round_trip_and_their_size_is_predicted() {
        let mut seed = 0x9e37_79b9_7f4a_7c15_u64;
        let mut next = || {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            seed
        };
        for round in 0..200 {
            let n = usize::try_from(next() % 300).expect("small");
            let mut key_set: Vec<Box<[u8]>> = (0..n)
                .map(|_| {
                    let len = usize::try_from(next() % 20).expect("small");
                    (0..len)
                        .map(|_| u8::try_from(next() % 256).expect("byte"))
                        .collect::<Vec<u8>>()
                        .into_boxed_slice()
                })
                .collect();
            key_set.sort();
            key_set.dedup();
            let encoded = encode_sorted_keys(&key_set);
            assert_eq!(
                encoded.payload.len(),
                sorted_keys_len(&key_set),
                "round {round}"
            );
            let count = i64::try_from(key_set.len()).expect("small");
            let back = decoded_keys(&encoded.payload, count).expect("decodes");
            assert_eq!(
                back,
                key_set.iter().map(|key| key.to_vec()).collect::<Vec<_>>(),
                "round {round}"
            );

            let shift = next() % 64;
            let mut position_set: Vec<u64> = (0..n).map(|_| next() >> shift).collect();
            position_set.sort_unstable();
            position_set.dedup();
            let encoded = encode_sorted_positions(&position_set);
            assert_eq!(
                encoded.payload.len(),
                sorted_positions_len(&position_set),
                "round {round}"
            );
            let count = i64::try_from(position_set.len()).expect("small");
            assert_eq!(
                decoded_positions(&encoded.payload, count).expect("decodes"),
                position_set,
                "round {round}"
            );
        }
    }

    #[test]
    fn an_empty_set_is_an_empty_payload() {
        assert_eq!(encode_sorted_keys(&[]).payload, [] as [u8; 0]);
        assert_eq!(
            decoded_keys(&[], 0).expect("decodes"),
            Vec::<Vec<u8>>::new()
        );
        assert_eq!(
            decoded_positions(&[], 0).expect("decodes"),
            Vec::<u64>::new()
        );
    }

    /// A damaged payload is refused, never read as different deletes.
    #[test]
    fn a_damaged_payload_is_an_error() {
        let good = encode_sorted_keys(&keys(&[b"a", b"b"])).payload;
        let cases: Vec<(&str, Vec<u8>, i64)> = vec![
            ("count too high", good.clone(), 3),
            ("count too low", good.clone(), 1),
            ("truncated key", good[..good.len() - 1].to_vec(), 2),
            ("truncated length", vec![0x80], 1),
            ("out of order", vec![1, b'b', 1, b'a'], 2),
            ("duplicate", vec![1, b'a', 1, b'a'], 2),
            ("length past end", vec![5, b'a'], 1),
            ("non-minimal varint", vec![0x81, 0x00, b'a'], 1),
            ("overlong varint", vec![0xff; 11], 1),
        ];
        for (case, payload, count) in cases {
            assert!(decoded_keys(&payload, count).is_err(), "keys: {case}");
        }

        let positions = encode_sorted_positions(&[3, 9]).payload;
        let cases: Vec<(&str, Vec<u8>, i64)> = vec![
            ("count too high", positions, 3),
            ("repeated position", vec![3, 0], 2),
            ("truncated varint", vec![0x80], 1),
            (
                "overflow",
                vec![
                    0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x01, 1,
                ],
                2,
            ),
            (
                "overlong varint",
                vec![0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x02],
                1,
            ),
        ];
        for (case, payload, count) in cases {
            assert!(
                decoded_positions(&payload, count).is_err(),
                "positions: {case}"
            );
        }
    }
}
