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

//! How many rows a key tombstone hides, as the last reclaim of the deletion
//! index measured it.
//!
//! The bake and the whole-table reclaim are triggered by the deletion index's
//! size, and each rewrites data to fold the tombstones in. That is worth its cost
//! only while the tombstones hide rows. An upsert whose existence filter answered
//! "maybe" for a key that was never stored records a tombstone that hides
//! nothing, and on a table that only appends, those are the only tombstones it
//! has: the index fills with them at the rate the filter errs, and every reclaim
//! re-encodes data to remove none of its rows.
//!
//! So the trigger is read as rows hidden rather than tombstones held. Each
//! reclaim measures the rows its deletion filters removed against the tombstones
//! it took out of the index, and the next trigger is scaled by that yield: a table
//! whose reclaims remove a row per tombstone triggers as before, and one whose
//! reclaims remove nothing waits for up to [`MAX_BACKOFF`] times as many
//! tombstones. The bound keeps the index from growing without limit, and every
//! reclaim measures again, so a table that starts deleting for real is back on
//! its configured trigger after one reclaim.
//!
//! A reclaim is not the only rewrite that removes the rows tombstones hide. A
//! subset merge of protected snapshots, and a small-file rewrite of the current
//! snapshot, read their inputs through the same deletion filters and leave the
//! superseded rows out of their output, but they keep the tombstones: a
//! tombstone may still hide a row in a file they did not rewrite. Under steady
//! upserts those merges remove nearly every row before the reclaim that takes
//! the tombstones out of the index reaches them, and a reclaim that counted only
//! its own rows would read real upserts as tombstones that hide nothing. So the
//! rows such a rewrite removes are carried to the next reclaim and counted as
//! that reclaim's yield.
//!
//! The carried count lives in memory, so it misses the rows removed before the
//! process started. A reclaim that takes out a tombstone loaded at open could
//! read its yield low for that reason alone, so it records no yield and the one
//! before it stands. A reload of the index from the catalog is the same case: a
//! prune drops tombstones from memory while their deletion vectors stay in the
//! catalog, so a reload can bring back tombstones whose rows are already gone.
//! The table tracks the newest sequence of those loaded tombstones and stops once
//! a prune has dropped every tombstone at or below it. Tombstones recorded since
//! carry higher sequences, so a prune below that sequence takes out only loaded
//! tombstones, and one at or above it takes out all of them.
//!
//! Sibling partitions share one context, and with it the yield and the trigger it
//! scales. The carried rows and the loaded tombstones are each table's own
//! ([`ReclaimYieldInputs`]): each partition has its own deletion index, rewrites
//! and delete sequences.

use std::sync::atomic::{AtomicI64, AtomicU32, AtomicU64, Ordering};

/// The yield of a reclaim that removed a row for every tombstone, in rows per
/// thousand tombstones. Also the yield a table starts at, which keeps its
/// configured trigger until a reclaim says otherwise.
const FULL_YIELD: u32 = 1_000;

/// The most a low yield multiplies the configured trigger by.
pub(crate) const MAX_BACKOFF: u32 = 16;

/// Marks that the index holds no tombstone loaded from the catalog.
const NO_LOADED_TOMBSTONES: i64 = i64::MIN;

/// The last measured yield of one table's deletion-index reclaims.
#[derive(Debug)]
pub(crate) struct DeletionIndexYield {
    rows_per_thousand: AtomicU32,
}

impl Default for DeletionIndexYield {
    fn default() -> Self {
        Self {
            rows_per_thousand: AtomicU32::new(FULL_YIELD),
        }
    }
}

impl DeletionIndexYield {
    /// Record a reclaim that removed `rows_removed` rows and took
    /// `tombstones_reclaimed` tombstones out of the index. A reclaim that took none
    /// out measured nothing and leaves the yield as it was.
    ///
    /// A tombstone can hide more than one row, so the yield is capped at a row per
    /// tombstone: more than that cannot make a reclaim more urgent than the
    /// configured trigger already does. The cap also bounds the error of counting
    /// carried rows whose tombstones the reclaim left in the index (see
    /// [`ReclaimYieldInputs::rows_for_reclaim`]).
    pub(crate) fn record(&self, rows_removed: u64, tombstones_reclaimed: u64) {
        if tombstones_reclaimed == 0 {
            return;
        }
        let per_thousand = rows_removed
            .saturating_mul(u64::from(FULL_YIELD))
            .checked_div(tombstones_reclaimed)
            .unwrap_or(u64::MAX)
            .min(u64::from(FULL_YIELD));
        self.rows_per_thousand.store(
            u32::try_from(per_thousand).unwrap_or(FULL_YIELD),
            Ordering::Relaxed,
        );
    }

    /// Rows removed per thousand tombstones by the last reclaim that measured any.
    #[must_use]
    pub(crate) fn rows_per_thousand(&self) -> u32 {
        self.rows_per_thousand.load(Ordering::Relaxed)
    }

    /// The deletion-index size at which `trigger` rows' worth of tombstones are
    /// held: `trigger` at full yield, up to [`MAX_BACKOFF`] times it as the yield
    /// falls.
    #[must_use]
    pub(crate) fn scale_trigger(&self, trigger: usize) -> usize {
        let trigger = u64::try_from(trigger).unwrap_or(u64::MAX);
        let bound = trigger.saturating_mul(u64::from(MAX_BACKOFF));
        let scaled = trigger
            .saturating_mul(u64::from(FULL_YIELD))
            .checked_div(u64::from(self.rows_per_thousand()))
            .unwrap_or(bound)
            .min(bound);
        usize::try_from(scaled).unwrap_or(usize::MAX)
    }
}

/// What one table's reclaims need, besides their own scans, to measure their
/// yield: the rows its rewrites removed before the next reclaim, and the newest
/// sequence of the tombstones it loaded from the catalog that it may still hold.
#[derive(Debug)]
pub(crate) struct ReclaimYieldInputs {
    /// Rows rewrites that keep their tombstones removed since the last reclaim
    /// that took tombstones out of the index.
    rows_removed_before_reclaim: AtomicU64,
    /// The newest delete sequence of the tombstones loaded from the catalog,
    /// until a prune has dropped every tombstone at or below it; otherwise
    /// [`NO_LOADED_TOMBSTONES`].
    loaded_tombstones_through: AtomicI64,
}

impl Default for ReclaimYieldInputs {
    fn default() -> Self {
        Self {
            rows_removed_before_reclaim: AtomicU64::new(0),
            loaded_tombstones_through: AtomicI64::new(NO_LOADED_TOMBSTONES),
        }
    }
}

impl ReclaimYieldInputs {
    /// Record a committed rewrite whose deletion filters removed `rows` rows and
    /// which left their tombstones in the index: the next reclaim counts them.
    pub(crate) fn record_rows_removed_before_reclaim(&self, rows: u64) {
        self.rows_removed_before_reclaim
            .fetch_add(rows, Ordering::Relaxed);
    }

    /// The rows a reclaim that removed `rows_removed` rows and took
    /// `tombstones_reclaimed` tombstones out of the index measures its yield
    /// with, or `None` when it records no yield.
    ///
    /// A reclaim that took no tombstone out measured nothing, and the rows
    /// removed before it carry to the next. Any other reclaim counts them with its
    /// own rows, and the next starts from none. An `unmeasurable` reclaim (its
    /// scan applied position deletes, which remove rows before a key filter
    /// counts them, or it took out loaded tombstones) records no yield, and the
    /// rows removed before it belonged to the tombstones it took out, so they do
    /// not carry either.
    pub(crate) fn rows_for_reclaim(
        &self,
        rows_removed: u64,
        tombstones_reclaimed: u64,
        unmeasurable: bool,
    ) -> Option<u64> {
        if tombstones_reclaimed == 0 {
            return None;
        }
        let removed_before = self.rows_removed_before_reclaim.swap(0, Ordering::Relaxed);
        (!unmeasurable).then(|| rows_removed.saturating_add(removed_before))
    }

    /// Record that the index now holds tombstones loaded from the catalog up to
    /// delete sequence `max_delete_seq`, whose rows rewrites this process did
    /// not count may already have removed.
    pub(crate) fn record_tombstones_loaded(&self, max_delete_seq: Option<i64>) {
        if let Some(max_delete_seq) = max_delete_seq {
            self.loaded_tombstones_through
                .fetch_max(max_delete_seq, Ordering::Relaxed);
        }
    }

    /// The newest delete sequence of the loaded tombstones the index may still
    /// hold.
    #[must_use]
    pub(crate) fn loaded_tombstones_through(&self) -> Option<i64> {
        let through = self.loaded_tombstones_through.load(Ordering::Relaxed);
        (through != NO_LOADED_TOMBSTONES).then_some(through)
    }

    /// Record a prune that dropped every tombstone at or below `cutoff` from the
    /// index.
    pub(crate) fn record_prune_at_or_below(&self, cutoff: i64) {
        // A reload that raced this prune raised the sequence above the cutoff,
        // and its tombstones stay tracked.
        let _ = self.loaded_tombstones_through.try_update(
            Ordering::Relaxed,
            Ordering::Relaxed,
            |through| {
                (through != NO_LOADED_TOMBSTONES && through <= cutoff)
                    .then_some(NO_LOADED_TOMBSTONES)
            },
        );
    }

    /// Rows carried to the next reclaim.
    #[cfg(test)]
    pub(crate) fn rows_removed_before_reclaim(&self) -> u64 {
        self.rows_removed_before_reclaim.load(Ordering::Relaxed)
    }
}

#[cfg(test)]
mod tests {
    use super::{DeletionIndexYield, MAX_BACKOFF, ReclaimYieldInputs};

    const TRIGGER: usize = 50_000;

    #[test]
    fn a_new_table_keeps_its_configured_trigger() {
        assert_eq!(
            DeletionIndexYield::default().scale_trigger(TRIGGER),
            TRIGGER
        );
    }

    #[test]
    fn reclaims_that_remove_a_row_per_tombstone_keep_the_trigger() {
        let yield_ = DeletionIndexYield::default();
        yield_.record(50_000, 50_000);
        assert_eq!(yield_.scale_trigger(TRIGGER), TRIGGER);
        // A tombstone hiding several superseded versions is still full yield.
        yield_.record(150_000, 50_000);
        assert_eq!(yield_.scale_trigger(TRIGGER), TRIGGER);
    }

    #[test]
    fn reclaims_that_remove_nothing_back_off_to_the_bound() {
        let yield_ = DeletionIndexYield::default();
        yield_.record(0, 50_000);
        assert_eq!(
            yield_.scale_trigger(TRIGGER),
            TRIGGER * usize::try_from(MAX_BACKOFF).expect("small constant")
        );
    }

    #[test]
    fn a_partial_yield_scales_the_trigger_inversely() {
        let yield_ = DeletionIndexYield::default();
        yield_.record(25_000, 50_000);
        assert_eq!(yield_.scale_trigger(TRIGGER), 2 * TRIGGER);
    }

    #[test]
    fn real_deletes_restore_the_trigger_after_one_reclaim() {
        let yield_ = DeletionIndexYield::default();
        yield_.record(0, 50_000);
        yield_.record(50_000, 50_000);
        assert_eq!(yield_.scale_trigger(TRIGGER), TRIGGER);
    }

    #[test]
    fn a_reclaim_that_took_no_tombstones_measures_nothing() {
        let yield_ = DeletionIndexYield::default();
        yield_.record(0, 50_000);
        yield_.record(10, 0);
        assert_eq!(yield_.rows_per_thousand(), 0);
    }

    #[test]
    fn rows_merges_removed_before_a_reclaim_count_toward_its_yield() {
        let inputs = ReclaimYieldInputs::default();
        let yield_ = DeletionIndexYield::default();
        inputs.record_rows_removed_before_reclaim(288_000);
        inputs.record_rows_removed_before_reclaim(15_000);
        assert_eq!(
            inputs.rows_for_reclaim(1_500, 304_877, false),
            Some(304_500)
        );
        yield_.record(304_500, 304_877);
        assert_eq!(yield_.rows_per_thousand(), 998);
        assert_eq!(yield_.scale_trigger(TRIGGER), 50_100);
        // Counted once: the next reclaim starts from its own rows.
        assert_eq!(inputs.rows_for_reclaim(0, 50_000, false), Some(0));
    }

    #[test]
    fn rows_removed_before_a_reclaim_that_took_no_tombstones_carry_to_the_next() {
        let inputs = ReclaimYieldInputs::default();
        inputs.record_rows_removed_before_reclaim(25_000);
        assert_eq!(inputs.rows_for_reclaim(0, 0, false), None);
        assert_eq!(inputs.rows_for_reclaim(0, 0, true), None);
        assert_eq!(inputs.rows_for_reclaim(0, 50_000, false), Some(25_000));
    }

    #[test]
    fn an_unmeasured_reclaim_records_no_yield_and_carries_the_rows_on() {
        let inputs = ReclaimYieldInputs::default();
        inputs.record_rows_removed_before_reclaim(50_000);
        assert_eq!(inputs.rows_for_reclaim(10, 50_000, true), None);
        assert_eq!(inputs.rows_for_reclaim(0, 50_000, false), Some(50_000));
    }

    #[test]
    fn loaded_tombstones_are_tracked_until_a_prune_passes_them() {
        let inputs = ReclaimYieldInputs::default();
        assert_eq!(inputs.loaded_tombstones_through(), None);
        inputs.record_tombstones_loaded(None);
        assert_eq!(inputs.loaded_tombstones_through(), None);
        inputs.record_tombstones_loaded(Some(42));
        // A later load of older tombstones keeps the newest.
        inputs.record_tombstones_loaded(Some(40));
        assert_eq!(inputs.loaded_tombstones_through(), Some(42));
        // A prune below it leaves loaded tombstones above its cutoff.
        inputs.record_prune_at_or_below(41);
        assert_eq!(inputs.loaded_tombstones_through(), Some(42));
        inputs.record_prune_at_or_below(42);
        assert_eq!(inputs.loaded_tombstones_through(), None);
        // A prune with none loaded changes nothing, and a reload tracks anew.
        inputs.record_prune_at_or_below(i64::MAX);
        assert_eq!(inputs.loaded_tombstones_through(), None);
        inputs.record_tombstones_loaded(Some(7));
        assert_eq!(inputs.loaded_tombstones_through(), Some(7));
    }
}
