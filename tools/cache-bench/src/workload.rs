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

//! Workloads (seeded query generators), percentiles and result digests.

use anyhow::{Result, bail};
use datafusion::arrow::array::RecordBatch;
use datafusion::arrow::util::display::{ArrayFormatter, FormatOptions};

pub const WORKLOADS: &str =
    "point-uniform | point-hot | partkey | q6 | q1 | scan-all | maint-read | idle";

/// A modeled maintenance read: one GET of the table's largest file, through
/// the arm's store, not a query.
pub const MAINT_READ: &str = "maint-read";

/// No query: one second of sleep per sample, so any background work
/// runs with no foreground and its requests are counted in the phase.
pub const IDLE: &str = "idle";

/// `SplitMix64` query-parameter stream.
pub struct Rng(u64);

impl Rng {
    /// The stream of client `client` for a run seeded with `seed`. Client 0 is
    /// the stream a single-client run uses.
    pub fn for_client(seed: u64, client: u64) -> Self {
        let base = seed.wrapping_mul(0x2545_F491_4F6C_DD1D) ^ 0x5DEE_CE66;
        Self(base ^ client.wrapping_mul(0xD6E8_FEB8_6659_FD93))
    }

    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }
}

/// Checks a workload name.
pub fn validate(workload: &str) -> Result<()> {
    query(workload, &mut Rng(0)).map(|_| ())
}

/// The next query of `workload`.
#[expect(clippy::cast_precision_loss, reason = "small integers")]
pub fn query(workload: &str, rng: &mut Rng) -> Result<String> {
    const MAX_ORDERKEY: u64 = 60_000_000;
    Ok(match workload {
        "point-uniform" => format!("SELECT * FROM t WHERE l_orderkey = {}", 1 + rng.below(MAX_ORDERKEY)),
        // 90% of lookups go to the newest 5% of keys, as recent data is hot.
        "point-hot" => {
            let k = if rng.below(10) < 9 {
                MAX_ORDERKEY - rng.below(MAX_ORDERKEY / 20)
            } else {
                1 + rng.below(MAX_ORDERKEY)
            };
            format!("SELECT * FROM t WHERE l_orderkey = {k}")
        }
        "partkey" => format!("SELECT * FROM t WHERE l_partkey = {}", 1 + rng.below(2_000_000)),
        "q6" => {
            let y = 1993 + rng.below(5);
            let d = 2 + rng.below(8);
            let q = 24 + rng.below(2);
            format!(
                "SELECT sum(l_extendedprice * l_discount) AS revenue FROM t \
                 WHERE l_shipdate >= DATE '{y}-01-01' AND l_shipdate < DATE '{}-01-01' \
                 AND l_discount BETWEEN {:.2} AND {:.2} AND l_quantity < {q}",
                y + 1,
                (d as f64 - 1.0) / 100.0,
                (d as f64 + 1.0) / 100.0
            )
        }
        "q1" => format!(
            "SELECT l_returnflag, l_linestatus, sum(l_quantity), sum(l_extendedprice), \
             sum(l_extendedprice * (1 - l_discount)), sum(l_extendedprice * (1 - l_discount) * (1 + l_tax)), \
             avg(l_quantity), avg(l_extendedprice), avg(l_discount), count(*) FROM t \
             WHERE l_shipdate <= DATE '1998-12-01' - INTERVAL '{} days' \
             GROUP BY l_returnflag, l_linestatus ORDER BY l_returnflag, l_linestatus",
            60 + rng.below(61)
        ),
        // One full scan of every column; each aggregate needs the column's
        // values, so none is answered from statistics.
        "scan-all" => "SELECT sum(l_orderkey), sum(l_partkey), sum(l_suppkey), sum(l_linenumber), \
             sum(l_quantity), sum(l_extendedprice), sum(l_discount), sum(l_tax), \
             sum(length(l_returnflag)), sum(length(l_linestatus)), sum(date_part('day', l_shipdate)), \
             sum(date_part('day', l_commitdate)), sum(date_part('day', l_receiptdate)), \
             sum(length(l_shipinstruct)), sum(length(l_shipmode)), sum(length(l_comment)) FROM t"
            .to_string(),
        MAINT_READ => "-- maint-read: one GET of the largest file".to_string(),
        IDLE => "-- idle: one second of sleep".to_string(),
        other => bail!("unknown workload '{other}'; expected {WORKLOADS}"),
    })
}

/// Nearest-rank percentile of sorted samples, or None when fewer than ten
/// samples lie beyond it.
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

/// A digest of raw bytes (the `maint-read` workload): length and a fold of
/// 8-byte words.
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

/// 64-bit FNV-1a of a string.
pub fn fnv(s: &str) -> u64 {
    let mut h: u64 = 0xcbf2_9ce4_8422_2325;
    for b in s.as_bytes() {
        h ^= u64::from(*b);
        h = h.wrapping_mul(0x0100_0000_01b3);
    }
    h
}

/// An order-insensitive digest of a result: the sum of one hash per row, so
/// arms can be checked for identical answers without sorting.
pub fn digest(batches: &[RecordBatch]) -> Result<u64> {
    use std::fmt::Write as _;
    let opts = FormatOptions::default();
    let mut sum = 0u64;
    for b in batches {
        let fmts = b
            .columns()
            .iter()
            .map(|c| ArrayFormatter::try_new(c.as_ref(), &opts))
            .collect::<Result<Vec<_>, _>>()?;
        for row in 0..b.num_rows() {
            let mut line = String::new();
            for f in &fmts {
                write!(line, "{}|", f.value(row))?;
            }
            sum = sum.wrapping_add(fnv(&line));
        }
    }
    Ok(sum)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The query stream of a single-client run is the one the archived harness
    /// generated, so seeded results stay comparable with earlier result files.
    #[test]
    fn client_zero_matches_the_single_client_stream() {
        let seed = 1u64;
        let mut legacy = Rng(seed.wrapping_mul(0x2545_F491_4F6C_DD1D) ^ 0x5DEE_CE66);
        let mut client0 = Rng::for_client(seed, 0);
        for _ in 0..100 {
            assert_eq!(
                query("point-hot", &mut legacy).expect("query"),
                query("point-hot", &mut client0).expect("query")
            );
        }
    }

    #[test]
    fn percentile_needs_ten_samples_beyond() {
        let s: Vec<f64> = (1..=1000).map(f64::from).collect();
        assert_eq!(pct(&s, 0.99), Some(990.0));
        assert_eq!(pct(&s, 0.999), None);
        assert_eq!(pct(&s[..999], 0.99), None);
    }
}
