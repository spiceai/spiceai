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

//! The generated replication slots this instance consumed for a dataset under
//! earlier state locations, and dropping them once nothing uses them (#17337).
//!
//! A dataset with a generated slot whose acceleration is shared through a state
//! location replicates through a slot named for that location. When the
//! location changes, the dataset replicates through a new slot, and the old
//! one stays on the source, where it retains WAL until it is dropped.
//!
//! The slot name alone does not tell this deployment's old slot from the slot
//! of another deployment that replicates the same dataset through another
//! location. So each instance records, in its data directory, the
//! location-scoped slots it consumed for each dataset ([`SlotRecord`]), under
//! its instance identity. Only a slot in that record is ever dropped, and only
//! when all of these hold:
//!
//! - It is not the slot the dataset uses now, and it has the generated name for
//!   this dataset (same family, 8 hex digits).
//! - The slot the dataset uses now is active: the dataset consumes it.
//! - The recorded slot stayed inactive, with an unchanged confirmed position,
//!   for [`QUIET_PERIOD`]. An instance that still writes the dataset on the old
//!   location takes the writer lease and consumes the slot again well within
//!   that time, so a slot it uses is never dropped.
//!
//! A slot another instance still consumes is left in place and checked again
//! later. Any other inactive slot with this dataset's generated name is only
//! reported ([`super::previous_slot::report_inactive_generated_slots`]).
//!
//! If the record is lost (for example, an instance directory that does not
//! survive a restart), nothing is dropped and the old slot is reported instead.

use std::collections::BTreeSet;
use std::path::{Path, PathBuf};
use std::sync::LazyLock;
use std::time::{Duration, Instant};

use super::previous_slot::generated_slot_family;
use super::{CONNECTOR_DOCS, pg_error_detail};

/// How long a recorded slot must stay inactive, with an unchanged confirmed
/// position, before it is dropped. An instance on the old location that still
/// writes the dataset takes the writer lease within one lease (30 s) and sets
/// up its slot within the setup retry limit (2 minutes), so it consumes the
/// slot again well before this.
pub const QUIET_PERIOD: Duration = Duration::from_mins(5);

/// How often the slots are checked while waiting.
const POLL_INTERVAL: Duration = Duration::from_secs(15);

/// How long one dataset start keeps checking. A slot still in use after this
/// is checked again the next time the dataset starts.
const WATCH_LIMIT: Duration = Duration::from_hours(1);

/// Consecutive failed checks after which the check stops until the next start.
const MAX_CONSECUTIVE_ERRORS: u32 = 4;

/// Where the records are kept, below the Spice data directory.
const RECORD_DIR: &str = "postgres_replication/consumed_slots";

/// The location-scoped generated slots this instance consumed for one dataset,
/// kept as one file per dataset, one slot name per line.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SlotRecord {
    path: PathBuf,
    family: String,
}

/// Serializes changes to the record files in this process: the attach that
/// adds a slot and the check that removes one read and rewrite the same file.
static RECORD_LOCK: LazyLock<tokio::sync::Mutex<()>> = LazyLock::new(Default::default);

impl SlotRecord {
    /// The record of instance `instance_id` for the dataset whose current
    /// generated slot is `slot_name`, kept below `data_dir`. `None` for a name
    /// with no generated family.
    #[must_use]
    pub fn in_dir(data_dir: &Path, instance_id: &str, slot_name: &str) -> Option<Self> {
        let family = generated_slot_family(slot_name)?;
        let file = family.trim_end_matches('_');
        if file.is_empty() {
            return None;
        }
        Some(Self {
            path: data_dir
                .join(RECORD_DIR)
                .join(super::config::xxh3_short_hash(instance_id))
                .join(file),
            family: family.to_string(),
        })
    }

    /// This instance's record below the Spice data directory (`.spice/data`).
    #[must_use]
    pub fn for_slot(slot_name: &str) -> Option<Self> {
        Self::in_dir(
            Path::new(&util::spice_paths::spice_data_base_path()),
            util::instance_id::instance_id(),
            slot_name,
        )
    }

    /// The recorded slots. A missing file is an empty record. Names outside
    /// this dataset's generated family are ignored, so a damaged or edited file
    /// can never name another dataset's slot.
    ///
    /// # Errors
    ///
    /// Returns the I/O error's text when the file exists but cannot be read.
    pub async fn load(&self) -> Result<BTreeSet<String>, String> {
        let _guard = RECORD_LOCK.lock().await;
        self.load_unlocked().await
    }

    async fn load_unlocked(&self) -> Result<BTreeSet<String>, String> {
        let path = self.path.clone();
        let read = tokio::task::spawn_blocking(move || match std::fs::read_to_string(&path) {
            Ok(text) => Ok(Some(text)),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(e) => Err(format!("{}: {e}", path.display())),
        })
        .await
        .map_err(|e| e.to_string())??;
        Ok(read.map_or_else(BTreeSet::new, |text| {
            text.lines()
                .map(str::trim)
                .filter(|name| is_generated_name_in(&self.family, name))
                .map(ToString::to_string)
                .collect()
        }))
    }

    async fn store_unlocked(&self, slots: &BTreeSet<String>) -> Result<(), String> {
        let path = self.path.clone();
        let mut text = String::new();
        for slot in slots {
            text.push_str(slot);
            text.push('\n');
        }
        tokio::task::spawn_blocking(move || -> std::io::Result<()> {
            if let Some(dir) = path.parent() {
                std::fs::create_dir_all(dir)?;
            }
            // Write a temporary file and rename it, so a crash leaves the old
            // record or the new one, never a partial file.
            let tmp = path.with_extension("tmp");
            std::fs::write(&tmp, text)?;
            std::fs::rename(&tmp, &path)
        })
        .await
        .map_err(|e| e.to_string())?
        .map_err(|e| format!("{}: {e}", self.path.display()))
    }

    /// Add `slot_name` to the record and return the slots recorded before.
    ///
    /// # Errors
    ///
    /// Returns the I/O error's text when the record cannot be read or written.
    pub async fn add(&self, slot_name: &str) -> Result<BTreeSet<String>, String> {
        let _guard = RECORD_LOCK.lock().await;
        let before = self.load_unlocked().await?;
        if !before.contains(slot_name) && is_generated_name_in(&self.family, slot_name) {
            let mut after = before.clone();
            after.insert(slot_name.to_string());
            self.store_unlocked(&after).await?;
        }
        Ok(before)
    }

    /// Remove `slot_name` from the record.
    ///
    /// # Errors
    ///
    /// Returns the I/O error's text when the record cannot be read or written.
    pub async fn remove(&self, slot_name: &str) -> Result<(), String> {
        let _guard = RECORD_LOCK.lock().await;
        let mut slots = self.load_unlocked().await?;
        if slots.remove(slot_name) {
            self.store_unlocked(&slots).await?;
        }
        Ok(())
    }
}

/// Whether `name` is a generated slot name in `family`: the family followed by
/// exactly 8 lowercase hex digits.
fn is_generated_name_in(family: &str, name: &str) -> bool {
    name.strip_prefix(family).is_some_and(|suffix| {
        suffix.len() == 8
            && suffix
                .bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
    })
}

/// The state of a recorded slot and of the slot in use, read in one statement.
/// `$1` is the recorded slot, `$2` the slot in use, `$3` the generated family.
/// No row when the recorded slot is not a `pgoutput` logical slot of this
/// dataset's generated family in this database: it is gone, or it is not ours.
const READ_SLOTS: &str = "SELECT p.active, p.confirmed_flush_lsn::text, \
        EXISTS (SELECT 1 FROM pg_catalog.pg_replication_slots c \
                 WHERE c.slot_name = $2 AND c.active) \
       FROM pg_catalog.pg_replication_slots p \
      WHERE p.slot_name = $1 \
        AND left(p.slot_name::text, length($3)) = $3 \
        AND length(p.slot_name::text) = length($3) + 8 \
        AND right(p.slot_name::text, 8) ~ '^[0-9a-f]{8}$' \
        AND p.slot_type = 'logical' AND p.plugin = 'pgoutput' \
        AND p.database = pg_catalog.current_database()";

/// Drops the recorded slot `$1` only if it is still inactive, its confirmed
/// position is still `$4` (nothing consumed it since it was observed), and the
/// slot in use `$2` is active, all in the same statement as the drop. `$3` is
/// the generated family, as in [`READ_SLOTS`].
const DROP_QUIET_SLOT: &str = "SELECT pg_catalog.pg_drop_replication_slot(p.slot_name) \
       FROM pg_catalog.pg_replication_slots p \
      WHERE p.slot_name = $1 AND NOT p.active \
        AND p.confirmed_flush_lsn::text IS NOT DISTINCT FROM $4 \
        AND left(p.slot_name::text, length($3)) = $3 \
        AND length(p.slot_name::text) = length($3) + 8 \
        AND right(p.slot_name::text, 8) ~ '^[0-9a-f]{8}$' \
        AND p.slot_type = 'logical' AND p.plugin = 'pgoutput' \
        AND p.database = pg_catalog.current_database() \
        AND EXISTS (SELECT 1 FROM pg_catalog.pg_replication_slots c \
                     WHERE c.slot_name = $2 AND c.active)";

/// One reading of a recorded slot.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Observation {
    /// No such slot of this dataset's generated family: already dropped.
    Absent,
    /// The slot in use is not active yet, so the dataset does not consume its
    /// new slot yet.
    CurrentNotConsumed,
    /// Another consumer holds the recorded slot.
    InUse,
    /// Inactive, with this confirmed position (`None` when never confirmed).
    Inactive { confirmed: Option<String> },
}

/// What the check does after an [`Observation`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Decision {
    /// Stop: the slot is gone.
    Forget,
    /// Check again later.
    Wait,
    /// Drop the slot if it still has this confirmed position.
    Drop { confirmed: Option<String> },
}

/// Tracks how long a recorded slot has been quiet: inactive, with one confirmed
/// position, while the dataset consumes its slot in use, with no gap between
/// readings longer than [`MAX_READING_GAP`].
#[derive(Debug, Default)]
pub struct QuietTracker {
    since: Option<(Instant, Option<String>)>,
    last_reading: Option<Instant>,
}

/// The longest time between two readings that still counts as one quiet
/// period. A consumer could attach and detach unseen in a longer gap.
const MAX_READING_GAP: Duration = Duration::from_secs(2 * POLL_INTERVAL.as_secs());

impl QuietTracker {
    /// Forget the quiet period: the slot could not be read, so it may have
    /// been used.
    pub fn interrupt(&mut self) {
        self.since = None;
        self.last_reading = None;
    }

    /// Decide what to do after `observation` at `now`.
    pub fn observe(&mut self, observation: Observation, now: Instant) -> Decision {
        if self
            .last_reading
            .is_some_and(|last| now.saturating_duration_since(last) > MAX_READING_GAP)
        {
            self.since = None;
        }
        self.last_reading = Some(now);
        match observation {
            Observation::Absent => Decision::Forget,
            Observation::CurrentNotConsumed | Observation::InUse => {
                self.since = None;
                Decision::Wait
            }
            Observation::Inactive { confirmed } => match &self.since {
                Some((since, position))
                    if *position == confirmed && now.duration_since(*since) >= QUIET_PERIOD =>
                {
                    Decision::Drop { confirmed }
                }
                Some((_, position)) if *position == confirmed => Decision::Wait,
                _ => {
                    self.since = Some((now, confirmed));
                    Decision::Wait
                }
            },
        }
    }
}

async fn observe(
    client: &tokio_postgres::Client,
    recorded: &str,
    current: &str,
    family: &str,
) -> Result<Observation, tokio_postgres::Error> {
    let row = client
        .query_opt(READ_SLOTS, &[&recorded, &current, &family])
        .await?;
    Ok(match row {
        None => Observation::Absent,
        Some(row) => {
            let active: bool = row.get(0);
            let confirmed: Option<String> = row.get(1);
            let current_active: bool = row.get(2);
            if !current_active {
                Observation::CurrentNotConsumed
            } else if active {
                Observation::InUse
            } else {
                Observation::Inactive { confirmed }
            }
        }
    })
}

/// What the check did with one recorded slot.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum EarlierSlotOutcome {
    /// It was dropped.
    Dropped,
    /// It was already gone.
    Absent,
    /// The check stopped first: shutdown, the dataset detached, or the time
    /// limit. The slot stays recorded and is checked at the next start.
    Stopped,
    /// The source could not be checked, or the drop failed.
    Failed { error: String },
}

/// The inputs of [`watch_and_drop`] that do not change while it runs.
pub struct WatchTarget<'a> {
    pub dataset: &'a str,
    pub recorded: &'a str,
    pub current: &'a str,
    pub family: &'a str,
}

/// Check `target.recorded` every [`POLL_INTERVAL`] and drop it once it has been
/// quiet for [`QUIET_PERIOD`] while the dataset consumes `target.current`.
///
/// `connect` opens a setup connection to the source. `keep_going` returns
/// `false` once the check must stop (the dataset detached, or shutdown).
pub async fn watch_and_drop<C, Fut, K>(
    target: &WatchTarget<'_>,
    mut connect: C,
    keep_going: K,
    shutdown_epoch: u64,
) -> EarlierSlotOutcome
where
    C: FnMut() -> Fut,
    Fut: std::future::Future<Output = Result<tokio_postgres::Client, String>>,
    K: Fn() -> bool,
{
    let started = Instant::now();
    let mut tracker = QuietTracker::default();
    let mut errors: u32 = 0;
    let mut reported_in_use = false;
    loop {
        if !keep_going()
            || crate::cdc::shutdown_epoch() != shutdown_epoch
            || started.elapsed() >= WATCH_LIMIT
        {
            return EarlierSlotOutcome::Stopped;
        }
        let step = async {
            let client = connect().await?;
            let observation = observe(&client, target.recorded, target.current, target.family)
                .await
                .map_err(|e| pg_error_detail(&e))?;
            if observation == Observation::InUse && !reported_in_use {
                reported_in_use = true;
                tracing::info!(
                    dataset = target.dataset,
                    slot = target.recorded,
                    "{}",
                    in_use_message(target.dataset, target.recorded)
                );
            }
            match tracker.observe(observation, Instant::now()) {
                Decision::Forget => Ok(Some(EarlierSlotOutcome::Absent)),
                Decision::Wait => Ok(None),
                Decision::Drop { confirmed } => {
                    let rows = client
                        .query(
                            DROP_QUIET_SLOT,
                            &[
                                &target.recorded,
                                &target.current,
                                &target.family,
                                &confirmed,
                            ],
                        )
                        .await
                        .map_err(|e| pg_error_detail(&e))?;
                    Ok((!rows.is_empty()).then_some(EarlierSlotOutcome::Dropped))
                }
            }
        };
        match step.await {
            Ok(Some(outcome)) => return outcome,
            Ok(None) => errors = 0,
            Err(error) => {
                errors += 1;
                tracker.interrupt();
                if errors >= MAX_CONSECUTIVE_ERRORS {
                    return EarlierSlotOutcome::Failed { error };
                }
            }
        }
        crate::cdc::until_shutdown(shutdown_epoch, tokio::time::sleep(POLL_INTERVAL)).await;
    }
}

/// The line logged when a recorded slot is dropped.
#[must_use]
pub fn dropped_message(dataset: &str, slot_name: &str) -> String {
    format!(
        "Dataset '{dataset}': dropped replication slot `{slot_name}`, which this instance used for the dataset under an earlier state location and which nothing used for {} seconds, so the source no longer retains WAL for it. See: {CONNECTOR_DOCS}",
        QUIET_PERIOD.as_secs()
    )
}

/// The line logged when a recorded slot is still in use.
#[must_use]
pub fn in_use_message(dataset: &str, slot_name: &str) -> String {
    format!(
        "Dataset '{dataset}': replication slot `{slot_name}`, which this instance used for the dataset under an earlier state location, is still in use, so it is left in place. Spice drops it after nothing uses it for {} seconds.",
        QUIET_PERIOD.as_secs()
    )
}

/// The line logged when a recorded slot could not be checked or dropped.
#[must_use]
pub fn drop_failed_message(dataset: &str, slot_name: &str, error: &str) -> String {
    format!(
        "Dataset '{dataset}': failed to drop replication slot `{slot_name}`, which this instance used for the dataset under an earlier state location, so the source retains WAL for it. Spice tries again the next time this dataset starts; to drop it now, run `SELECT pg_drop_replication_slot('{slot_name}')`. Cause: {error}. See: {CONNECTOR_DOCS}"
    )
}

/// The line logged when the record cannot be read or written.
#[must_use]
pub fn record_failed_message(dataset: &str, error: &str) -> String {
    format!(
        "Dataset '{dataset}': failed to read or update the list of replication slots this instance used for the dataset, so Spice does not drop the slot of an earlier state location and only reports it. Cause: {error}"
    )
}

/// Log what [`watch_and_drop`] did, and keep the record in step with it.
pub async fn report(
    record: &SlotRecord,
    dataset: &str,
    slot_name: &str,
    outcome: &EarlierSlotOutcome,
) {
    match outcome {
        EarlierSlotOutcome::Dropped => {
            tracing::info!(
                dataset,
                slot = slot_name,
                "{}",
                dropped_message(dataset, slot_name)
            );
        }
        EarlierSlotOutcome::Absent => {
            tracing::debug!(
                dataset,
                slot = slot_name,
                "replication slot of an earlier state location is already gone"
            );
        }
        EarlierSlotOutcome::Stopped => {
            tracing::debug!(
                dataset,
                slot = slot_name,
                "stopped checking the replication slot of an earlier state location; checked again at the next start"
            );
            return;
        }
        EarlierSlotOutcome::Failed { error } => {
            tracing::warn!(
                dataset,
                slot = slot_name,
                "{}",
                drop_failed_message(dataset, slot_name, error)
            );
            return;
        }
    }
    if let Err(error) = record.remove(slot_name).await {
        tracing::warn!(dataset, "{}", record_failed_message(dataset, &error));
    }
}

/// The recorded slots this process is already checking, so a dataset that
/// rejoins does not start a second check of the same slot.
static WATCHED: LazyLock<parking_lot::Mutex<BTreeSet<String>>> = LazyLock::new(Default::default);

/// Claim `slot_name` for a check in this process; `false` when one runs.
#[must_use]
pub fn claim_watch(slot_name: &str) -> bool {
    WATCHED.lock().insert(slot_name.to_string())
}

/// Release a claim taken with [`claim_watch`].
pub fn release_watch(slot_name: &str) {
    WATCHED.lock().remove(slot_name);
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::postgres_replication::config;

    #[test]
    fn generated_names_are_the_family_and_eight_hex_digits() {
        let family = "spice_orders_fa4974_";
        assert!(is_generated_name_in(family, "spice_orders_fa4974_c6756664"));
        for other in [
            "spice_orders_fa4974_cdc",
            "spice_orders_fa4974_C6756664",
            "spice_orders_fa4974_c67566640",
            "spice_orders_fa4974_c675666",
            "spice_orders2_fa4974_c6756664",
            "spice_orders_fa4974_c675666g",
        ] {
            assert!(!is_generated_name_in(family, other), "{other}");
        }
    }

    #[tokio::test]
    async fn the_record_keeps_only_this_datasets_generated_slots() {
        let dir = tempfile::tempdir().expect("temp dir");
        let on_a = config::default_slot_name_on("orders", Some("location-a"));
        let on_b = config::default_slot_name_on("orders", Some("location-b"));
        let record = SlotRecord::in_dir(dir.path(), "instance-1", &on_b).expect("generated name");
        assert!(record.load().await.expect("load").is_empty());
        assert!(record.add(&on_a).await.expect("add a").is_empty());
        assert_eq!(
            record.add(&on_b).await.expect("add b"),
            BTreeSet::from([on_a.clone()])
        );
        // A line naming another dataset's slot, as an edited file could, is
        // never returned.
        let other = config::default_slot_name_on("orders2", Some("location-a"));
        let path = dir
            .path()
            .join(RECORD_DIR)
            .join(super::super::config::xxh3_short_hash("instance-1"))
            .join(
                generated_slot_family(&on_b)
                    .expect("family")
                    .trim_end_matches('_'),
            );
        let mut text = std::fs::read_to_string(&path).expect("read");
        text.push_str(&other);
        text.push('\n');
        std::fs::write(&path, text).expect("write");
        assert_eq!(
            record.load().await.expect("load"),
            BTreeSet::from([on_a.clone(), on_b.clone()])
        );
        record.remove(&on_a).await.expect("remove");
        assert_eq!(record.load().await.expect("load"), BTreeSet::from([on_b]));
    }

    /// Feed `observation` every [`POLL_INTERVAL`] from `from` until `until`,
    /// returning the last decision and the time of the last reading.
    fn feed(
        tracker: &mut QuietTracker,
        observation: &Observation,
        from: Instant,
        until: Instant,
    ) -> (Decision, Instant) {
        let mut now = from;
        loop {
            let decision = tracker.observe(observation.clone(), now);
            if decision != Decision::Wait || now >= until {
                return (decision, now);
            }
            now += POLL_INTERVAL;
        }
    }

    fn quiet(lsn: &str) -> Observation {
        Observation::Inactive {
            confirmed: Some(lsn.to_string()),
        }
    }

    #[test]
    fn a_slot_is_dropped_only_after_a_full_quiet_period_at_one_position() {
        let start = Instant::now();
        let mut tracker = QuietTracker::default();
        let almost = start + QUIET_PERIOD.saturating_sub(POLL_INTERVAL);
        assert_eq!(
            feed(&mut tracker, &quiet("0/10"), start, almost),
            (Decision::Wait, almost)
        );
        // Consumed in between: the position moved, so the period starts again.
        let moved = almost + POLL_INTERVAL;
        assert_eq!(tracker.observe(quiet("0/20"), moved), Decision::Wait);
        let (decision, at) = feed(
            &mut tracker,
            &quiet("0/20"),
            moved,
            moved + QUIET_PERIOD * 2,
        );
        assert_eq!(
            decision,
            Decision::Drop {
                confirmed: Some("0/20".to_string())
            }
        );
        assert_eq!(at, moved + QUIET_PERIOD);
    }

    #[test]
    fn use_by_another_consumer_or_an_unconsumed_current_slot_restarts_the_period() {
        let start = Instant::now();
        let idle = Observation::Inactive { confirmed: None };
        for interruption in [Observation::InUse, Observation::CurrentNotConsumed] {
            let mut tracker = QuietTracker::default();
            let half = start + QUIET_PERIOD / 2;
            assert_eq!(feed(&mut tracker, &idle, start, half).0, Decision::Wait);
            let used = half + POLL_INTERVAL;
            assert_eq!(tracker.observe(interruption.clone(), used), Decision::Wait);
            let (decision, at) = feed(
                &mut tracker,
                &idle,
                used + POLL_INTERVAL,
                used + QUIET_PERIOD * 2,
            );
            assert_eq!(
                decision,
                Decision::Drop { confirmed: None },
                "after {interruption:?}"
            );
            assert_eq!(
                at,
                used + POLL_INTERVAL + QUIET_PERIOD,
                "after {interruption:?}"
            );
        }
        let mut tracker = QuietTracker::default();
        assert_eq!(
            tracker.observe(Observation::Absent, start),
            Decision::Forget
        );
    }

    #[test]
    fn a_failed_reading_or_a_long_gap_restarts_the_period() {
        let start = Instant::now();
        let idle = Observation::Inactive { confirmed: None };
        let half = start + QUIET_PERIOD / 2;

        let mut tracker = QuietTracker::default();
        assert_eq!(feed(&mut tracker, &idle, start, half).0, Decision::Wait);
        tracker.interrupt();
        let resumed = half + POLL_INTERVAL;
        let (decision, at) = feed(&mut tracker, &idle, resumed, resumed + QUIET_PERIOD * 2);
        assert_eq!(decision, Decision::Drop { confirmed: None });
        assert_eq!(at, resumed + QUIET_PERIOD);

        let mut tracker = QuietTracker::default();
        assert_eq!(feed(&mut tracker, &idle, start, half).0, Decision::Wait);
        let after_gap = half + MAX_READING_GAP + Duration::from_secs(1);
        let (decision, at) = feed(&mut tracker, &idle, after_gap, after_gap + QUIET_PERIOD * 2);
        assert_eq!(decision, Decision::Drop { confirmed: None });
        assert_eq!(at, after_gap + QUIET_PERIOD);
    }

    #[tokio::test]
    async fn another_instance_has_its_own_record() {
        let dir = tempfile::tempdir().expect("temp dir");
        let on_a = config::default_slot_name_on("orders", Some("location-a"));
        let mine = SlotRecord::in_dir(dir.path(), "instance-1", &on_a).expect("generated name");
        let theirs = SlotRecord::in_dir(dir.path(), "instance-2", &on_a).expect("generated name");
        mine.add(&on_a).await.expect("add");
        assert!(theirs.load().await.expect("load").is_empty());
    }

    #[test]
    fn messages_name_the_dataset_the_slot_and_the_fix() {
        assert_eq!(
            dropped_message("orders", "spice_orders_fa4974_c6756664"),
            "Dataset 'orders': dropped replication slot `spice_orders_fa4974_c6756664`, which this instance used for the dataset under an earlier state location and which nothing used for 300 seconds, so the source no longer retains WAL for it. See: https://spiceai.org/docs/components/data-connectors/postgres"
        );
        assert_eq!(
            in_use_message("orders", "spice_orders_fa4974_c6756664"),
            "Dataset 'orders': replication slot `spice_orders_fa4974_c6756664`, which this instance used for the dataset under an earlier state location, is still in use, so it is left in place. Spice drops it after nothing uses it for 300 seconds."
        );
        assert_eq!(
            drop_failed_message(
                "orders",
                "spice_orders_fa4974_c6756664",
                "ERROR: permission denied"
            ),
            "Dataset 'orders': failed to drop replication slot `spice_orders_fa4974_c6756664`, which this instance used for the dataset under an earlier state location, so the source retains WAL for it. Spice tries again the next time this dataset starts; to drop it now, run `SELECT pg_drop_replication_slot('spice_orders_fa4974_c6756664')`. Cause: ERROR: permission denied. See: https://spiceai.org/docs/components/data-connectors/postgres"
        );
        assert_eq!(
            record_failed_message("orders", "permission denied"),
            "Dataset 'orders': failed to read or update the list of replication slots this instance used for the dataset, so Spice does not drop the slot of an earlier state location and only reports it. Cause: permission denied"
        );
    }
}
