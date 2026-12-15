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

//! Percentiles and digests shared by the commands.

/// The `p` percentile (nearest rank) of sorted samples, or `None` unless at
/// least 10 samples lie beyond it: P99 needs 1,000 samples, P99.9 10,000.
#[expect(
    clippy::cast_precision_loss,
    clippy::cast_possible_truncation,
    clippy::cast_sign_loss,
    reason = "sample counts are small and non-negative"
)]
pub fn pct(sorted: &[f64], p: f64) -> Option<f64> {
    let n = sorted.len();
    let beyond = (n as f64 * (1.0 - p) + 1e-9).floor();
    if n == 0 || beyond < 10.0 {
        return None;
    }
    let idx = ((p * n as f64).ceil() as usize).clamp(1, n) - 1;
    Some(sorted[idx])
}

/// A digest of raw bytes: length and a fold of 8-byte words.
pub fn bytes_digest(b: &[u8]) -> u64 {
    let mut h = b.len() as u64;
    let (words, rest) = b.as_chunks::<8>();
    for w in words {
        h = h.rotate_left(5) ^ u64::from_le_bytes(*w);
    }
    for x in rest {
        h = h.rotate_left(5) ^ u64::from(*x);
    }
    h
}

/// The digest of one read: its bytes bound to the object and offset they came
/// from, so reads summed in any completion order still detect bytes served
/// for the wrong object or offset.
pub fn read_digest(key: &str, offset: u64, b: &[u8]) -> u64 {
    let mut z = bytes_digest(b)
        ^ fnv(key).wrapping_mul(0x9e37_79b9_7f4a_7c15)
        ^ offset.wrapping_mul(0xbf58_476d_1ce4_e5b9);
    // splitmix64 finalizer
    z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    z ^ (z >> 31)
}

/// 64-bit FNV-1a of a string.
pub fn fnv(s: &str) -> u64 {
    let mut h: u64 = 0xcbf2_9ce4_8422_2325;
    for b in s.as_bytes() {
        h ^= u64::from(*b);
        h = h.wrapping_mul(0x0100_0000_01b3);
    }
    h
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Two reads whose bytes trade places (wrong offset, or wrong object)
    /// change the sum; the same reads completing in another order do not.
    #[test]
    fn read_digest_binds_bytes_to_their_place() {
        let (a, b) = (b"first block".as_slice(), b"second block".as_slice());
        let right = read_digest("k", 0, a).wrapping_add(read_digest("k", 4096, b));
        let reordered = read_digest("k", 4096, b).wrapping_add(read_digest("k", 0, a));
        let swapped = read_digest("k", 0, b).wrapping_add(read_digest("k", 4096, a));
        let other_objects = read_digest("j", 0, a).wrapping_add(read_digest("k", 4096, b));
        assert_eq!(right, reordered);
        assert_ne!(right, swapped);
        assert_ne!(right, other_objects);
    }

    #[test]
    fn percentile_needs_ten_samples_beyond() {
        let s: Vec<f64> = (1..=1000).map(f64::from).collect();
        assert_eq!(pct(&s, 0.99), Some(990.0));
        assert_eq!(pct(&s, 0.999), None);
        assert_eq!(pct(&s[..999], 0.99), None);
    }
}
