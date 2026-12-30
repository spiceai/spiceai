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

//! Guards for the radix sort the `DataFusion` fork gives `approx_percentile_cont`
//! (`tdigest::sort_total_order`; see `docs/dev/fork_patches.md`).
//!
//! The fork sorts each batch that `approx_percentile_cont` and `approx_median`
//! take with a radix sort over IEEE 754 totalOrder keys instead of a comparison
//! sort. Without it they answer the same and spend more CPU, so this file fails
//! to build without `sort_total_order`. The first test requires the sort to
//! order every value, NaNs, zeros and infinities among them, bit for bit as
//! `f64::total_cmp` does. The second requires the accumulator's digest to have
//! the same bits as one built from a comparison sort of each batch, whole and
//! per group, as the logs percentile queries feed it.

use std::sync::Arc;

use arrow::array::{Array, ArrayRef, AsArray, Float64Array};
use arrow::compute::{filter, is_not_null};
use arrow::datatypes::{DataType, Field, Float64Type, Schema};
use datafusion::common::ScalarValue;
use datafusion::logical_expr::Accumulator;
use datafusion::physical_expr::aggregate::AggregateExprBuilder;
use datafusion::physical_expr::expressions::{col, lit};
use datafusion_functions_aggregate::approx_percentile_cont::approx_percentile_cont_udaf;
use datafusion_functions_aggregate_common::tdigest::{DEFAULT_MAX_SIZE, TDigest, sort_total_order};

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

/// A seeded generator, so every run sorts the same values.
struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        // xorshift64*
        self.0 ^= self.0 >> 12;
        self.0 ^= self.0 << 25;
        self.0 ^= self.0 >> 27;
        self.0.wrapping_mul(0x2545_F491_4F6C_DD1D)
    }

    fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }
}

/// Bit patterns whose totalOrder is easy to get wrong: NaNs of both signs,
/// quiet and signaling, with payloads; both infinities and zeros; subnormals;
/// the extremes; and integers beyond 2^53.
const EDGE_BITS: [u64; 16] = [
    0x7FF8_0000_0000_0000,
    0x7FF8_0000_0000_0001,
    0x7FF0_0000_0000_0001,
    0xFFF8_0000_0000_0000,
    0xFFF0_0000_0000_0001,
    0x7FF0_0000_0000_0000,
    0xFFF0_0000_0000_0000,
    0x0000_0000_0000_0000,
    0x8000_0000_0000_0000,
    0x0000_0000_0000_0001,
    0x8000_0000_0000_0001,
    0x7FEF_FFFF_FFFF_FFFF,
    0xFFEF_FFFF_FFFF_FFFF,
    0x4340_0000_0000_0001,
    0xC340_0000_0000_0001,
    0x43E0_0000_0000_0000,
];

/// `len` values of one shape: 0, any bits; 1, integer durations below 5,000,
/// whose keys differ in three bytes; 2, those with edge cases among them;
/// 3 and 4, durations in ascending and in descending order.
fn values(kind: u64, len: usize, rng: &mut Rng) -> Vec<f64> {
    let mut values = (0..len)
        .map(|_| match kind {
            0 => f64::from_bits(rng.next()),
            2 if rng.below(64) == 0 => {
                f64::from_bits(EDGE_BITS[usize::try_from(rng.below(16)).unwrap_or_default()])
            }
            _ => f64::from(u32::try_from(rng.below(5_000)).unwrap_or_default()),
        })
        .collect::<Vec<_>>();
    match kind {
        3 => values.sort_unstable_by(f64::total_cmp),
        4 => values.sort_unstable_by(|a, b| b.total_cmp(a)),
        _ => {}
    }
    values
}

fn bits(values: &[f64]) -> Vec<u64> {
    values.iter().map(|value| value.to_bits()).collect()
}

/// `sort_total_order` leaves values bit for bit as a comparison sort by
/// `f64::total_cmp` does, at lengths below and above where it starts to take
/// the radix sort, and for values already in order or in reverse order.
#[test]
fn sort_total_order_orders_as_total_cmp_does() {
    let mut rng = Rng(20_261_130);
    for len in [
        0, 1, 2, 383, 384, 385, 500, 1_000, 1_024, 8_191, 8_192, 8_193, 20_000,
    ] {
        for kind in 0..5 {
            let unsorted = values(kind, len, &mut rng);
            let mut expected = unsorted.clone();
            expected.sort_unstable_by(f64::total_cmp);
            let mut sorted = unsorted;
            sort_total_order(&mut sorted);
            assert_eq!(
                bits(&sorted),
                bits(&expected),
                "length {len}, input kind {kind}"
            );
        }
    }
}

/// Every field of `digest`, as bits.
fn digest_bits(digest: &TDigest) -> Vec<u64> {
    let mut bits = vec![
        u64::try_from(digest.max_size()).unwrap_or(u64::MAX),
        digest.sum().to_bits(),
        digest.count().to_bits(),
        digest.max().to_bits(),
        digest.min().to_bits(),
    ];
    for centroid in digest.centroids() {
        bits.extend([centroid.mean().to_bits(), centroid.weight().to_bits()]);
    }
    bits
}

/// Merges a batch into `digest` with the reference sort the radix sort must
/// match: without its nulls, sorted by arrow's comparison sort.
fn merge_comparison_sorted(digest: &TDigest, batch: &ArrayRef) -> TestResult<TDigest> {
    let valid = filter(batch, &is_not_null(batch)?)?;
    let sorted = arrow::compute::sort(&valid, None)?;
    Ok(digest.merge_sorted_f64(sorted.as_primitive::<Float64Type>().values()))
}

/// The digest an `approx_percentile_cont` accumulator holds.
fn accumulator_digest(accumulator: &mut dyn Accumulator) -> TestResult<TDigest> {
    let mut state = accumulator.state()?;
    // The percentile the accumulator answers follows the digest's fields.
    assert_eq!(state.pop(), Some(ScalarValue::Float64(Some(0.99))));
    Ok(TDigest::from_scalar_state(&state))
}

/// The accumulator `approx_percentile_cont(v, 0.99)` runs with over doubles.
fn percentile_accumulator() -> TestResult<Box<dyn Accumulator>> {
    let schema = Arc::new(Schema::new(vec![Field::new("v", DataType::Float64, true)]));
    let percentile = AggregateExprBuilder::new(
        approx_percentile_cont_udaf(),
        vec![col("v", &schema)?, lit(0.99)],
    )
    .schema(schema)
    .alias("p99")
    .build()?;
    Ok(percentile.create_accumulator()?)
}

/// `approx_percentile_cont`'s accumulator, fed whole batches of durations and
/// each group's rows of them, holds the digest and answers the percentile that
/// sorting each batch by comparison gives, bit for bit.
#[test]
fn approx_percentile_cont_digests_as_a_comparison_sort_does() -> TestResult {
    let mut rng = Rng(20_261_201);
    let mut nulls = 0;
    for groups in [1_usize, 8] {
        for kind in 0..5 {
            let mut accumulators = (0..groups)
                .map(|_| percentile_accumulator())
                .collect::<TestResult<Vec<_>>>()?;
            let mut expected = vec![TDigest::new(DEFAULT_MAX_SIZE); groups];
            for batch in 0..4 {
                let values = values(kind, 8_192, &mut rng);
                let group_of = values
                    .iter()
                    .map(|_| {
                        let group = rng.below(u64::try_from(groups).unwrap_or(1));
                        usize::try_from(group).unwrap_or_default()
                    })
                    .collect::<Vec<_>>();
                let with_nulls = batch % 2 == 1;
                for (group, (accumulator, expected)) in
                    accumulators.iter_mut().zip(&mut expected).enumerate()
                {
                    // The group's rows, as `GroupsAccumulatorAdapter` hands them over.
                    let rows: ArrayRef = Arc::new(
                        values
                            .iter()
                            .zip(&group_of)
                            .enumerate()
                            .filter(|(_, (_, of))| **of == group)
                            .map(|(row, (value, _))| {
                                (!with_nulls || row % 7 != 0).then_some(*value)
                            })
                            .collect::<Float64Array>(),
                    );
                    nulls += rows.null_count();
                    accumulator.update_batch(std::slice::from_ref(&rows))?;
                    *expected = merge_comparison_sorted(expected, &rows)?;
                    assert_eq!(
                        digest_bits(&accumulator_digest(accumulator.as_mut())?),
                        digest_bits(expected),
                        "{groups} groups, input kind {kind}, batch {batch}, group {group}"
                    );
                }
            }
            for (group, (accumulator, expected)) in
                accumulators.iter_mut().zip(&expected).enumerate()
            {
                let ScalarValue::Float64(Some(percentile)) = accumulator.evaluate()? else {
                    return Err(format!("group {group} has no percentile").into());
                };
                assert_eq!(
                    percentile.to_bits(),
                    expected.estimate_quantile(0.99).to_bits(),
                    "{groups} groups, input kind {kind}, group {group}"
                );
            }
        }
    }
    assert!(
        nulls > 0,
        "no batch held a null for the accumulator to drop"
    );
    Ok(())
}
