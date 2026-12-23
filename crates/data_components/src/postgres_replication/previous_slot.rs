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

//! The generated replication slot a dataset used before its slot was named for
//! its state location.
//!
//! A dataset with a generated slot (no `pg_replication_slot`) whose acceleration
//! is shared through a state location replicates through a slot named for that
//! location (#16751). The slot named for this instance, which the previous
//! release consumed, would otherwise stay on the source with nothing advancing
//! it, and the source would retain WAL for it until someone dropped it.
//!
//! So once the location-scoped slot is in place, [`drop_previous_slot`] drops
//! the previous one in the same setup session. A rollback to the previous
//! release finds its slot missing and creates it again, and the new slot starts
//! past the position its copy recorded as applied, so it rebuilds the
//! acceleration from the source (`rebuild_cause="acknowledged_past"`): it costs
//! a first load, not data, and no
//! busy source accumulates WAL for a slot nobody reads.

use super::config;
use super::{CONNECTOR_DOCS, pg_error_detail};

/// The slot this instance's generated name points at, when the dataset now
/// replicates through a slot named for its state location instead.
///
/// `None` when there is no other slot to drop: the dataset names its slot
/// explicitly (every copy shares that name), its acceleration is not shared
/// through a state location (the generated name is already this instance's), or
/// the two generated names coincide.
#[must_use]
pub fn previous_slot_name(
    dataset_name: &str,
    shared_location_id: Option<&str>,
    explicit_slot: bool,
) -> Option<String> {
    if explicit_slot {
        return None;
    }
    let location_id = shared_location_id?;
    let location_slot = config::default_slot_name_on(dataset_name, Some(location_id));
    let instance_slot = config::default_slot_name(dataset_name);
    (instance_slot != location_slot).then_some(instance_slot)
}

/// What happened to the previous slot.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PreviousSlotDrop {
    /// It was inactive and is gone now.
    Dropped,
    /// No slot by that name: never created, or already dropped.
    Absent,
    /// A consumer holds it (for example, an instance of the previous release
    /// that has not stopped yet), so it is left alone. The next attach drops it
    /// once nothing consumes it.
    Active,
    /// The drop failed. Dataset load continues.
    Failed { error: String },
}

/// Drops `$1` when it is a slot this dataset could have used before and nothing
/// consumes it. `NOT active` in the same statement, so a slot a consumer holds
/// is never targeted.
const DROP_INACTIVE_PREVIOUS_SLOT: &str = "SELECT pg_catalog.pg_drop_replication_slot(slot_name) \
       FROM pg_catalog.pg_replication_slots \
      WHERE slot_name = $1 AND NOT active \
        AND slot_type = 'logical' AND plugin = 'pgoutput' \
        AND database = pg_catalog.current_database()";

/// Whether `$1` is a slot this dataset could have used before, with the same
/// predicate as [`DROP_INACTIVE_PREVIOUS_SLOT`] apart from `NOT active`.
const PREVIOUS_SLOT_EXISTS: &str = "SELECT active FROM pg_catalog.pg_replication_slots \
      WHERE slot_name = $1 \
        AND slot_type = 'logical' AND plugin = 'pgoutput' \
        AND database = pg_catalog.current_database()";

/// Drop `slot_name` if it exists and nothing consumes it. Never fails the
/// caller: a catalog error is [`PreviousSlotDrop::Failed`], so dataset load
/// continues.
///
/// Slot names are unique across the whole server, but only a `pgoutput`
/// logical slot in the database this connection is on can be the slot this
/// dataset used before: a same-named physical slot, a slot for another output
/// plugin, or a slot in another database belongs to something else, so it is
/// [`PreviousSlotDrop::Absent`] and left alone.
///
/// `pg_drop_replication_slot` needs the `REPLICATION` attribute, which the role
/// that just ensured the location-scoped slot already has.
pub async fn drop_previous_slot(
    client: &tokio_postgres::Client,
    slot_name: &str,
) -> PreviousSlotDrop {
    // A consumer that attaches between the read and the drop makes the drop
    // fail, which is reported rather than retried.
    let dropped = client
        .query(DROP_INACTIVE_PREVIOUS_SLOT, &[&slot_name])
        .await;
    match dropped {
        Ok(rows) if !rows.is_empty() => PreviousSlotDrop::Dropped,
        Ok(_) => match client.query_opt(PREVIOUS_SLOT_EXISTS, &[&slot_name]).await {
            Ok(Some(_)) => PreviousSlotDrop::Active,
            Ok(None) => PreviousSlotDrop::Absent,
            Err(e) => PreviousSlotDrop::Failed {
                error: pg_error_detail(&e),
            },
        },
        Err(e) => PreviousSlotDrop::Failed {
            error: pg_error_detail(&e),
        },
    }
}

/// The line logged when the previous slot is dropped.
#[must_use]
pub fn dropped_slot_message(dataset: &str, slot_name: &str) -> String {
    format!(
        "Dataset '{dataset}': dropped replication slot `{slot_name}`, the slot it used before its slot was named for its state location, so the source no longer retains WAL for it. A rollback to the previous release rebuilds this acceleration from the source. See: {CONNECTOR_DOCS}"
    )
}

/// The line logged when the previous slot is still consumed.
#[must_use]
pub fn active_slot_message(dataset: &str, slot_name: &str) -> String {
    format!(
        "Dataset '{dataset}': replication slot `{slot_name}`, the slot it used before its slot was named for its state location, is still in use, so it is left in place. It is dropped the next time this dataset starts while nothing uses it."
    )
}

/// The line logged when the previous slot could not be dropped.
#[must_use]
pub fn drop_failed_message(dataset: &str, slot_name: &str, error: &str) -> String {
    format!(
        "Dataset '{dataset}': could not drop replication slot `{slot_name}`, the slot it used before its slot was named for its state location: {error}. The source retains WAL for it until it is dropped; Spice tries again the next time this dataset starts, or run `SELECT pg_drop_replication_slot('{slot_name}')`. See: {CONNECTOR_DOCS}"
    )
}

/// Log what [`drop_previous_slot`] did.
pub fn report(dataset: &str, slot_name: &str, outcome: &PreviousSlotDrop) {
    match outcome {
        PreviousSlotDrop::Dropped => {
            tracing::info!(
                dataset,
                slot = slot_name,
                "{}",
                dropped_slot_message(dataset, slot_name)
            );
        }
        PreviousSlotDrop::Absent => {
            tracing::debug!(
                dataset,
                slot = slot_name,
                "no previous replication slot to drop"
            );
        }
        PreviousSlotDrop::Active => {
            tracing::info!(
                dataset,
                slot = slot_name,
                "{}",
                active_slot_message(dataset, slot_name)
            );
        }
        PreviousSlotDrop::Failed { error } => {
            tracing::warn!(
                dataset,
                slot = slot_name,
                "{}",
                drop_failed_message(dataset, slot_name, error)
            );
        }
    }
}

/// The start every generated slot name of a dataset shares, whatever state
/// location or instance it is named for: `slot_name` up to and including its
/// last `_`. `None` for a name with no `_`, which no generated name is.
#[must_use]
pub fn generated_slot_family(slot_name: &str) -> Option<&str> {
    slot_name.rfind('_').map(|end| &slot_name[..=end])
}

/// The inactive `pgoutput` logical slots in this database whose name is `$1`
/// (a [`generated_slot_family`]) followed by exactly the 8 lowercase hex digits
/// a generated name ends with, other than the names in `$2`. A name with any
/// other ending, such as an explicit `pg_replication_slot`, is never one.
const OTHER_INACTIVE_GENERATED_SLOTS: &str = "SELECT slot_name::text \
       FROM pg_catalog.pg_replication_slots \
      WHERE left(slot_name::text, length($1)) = $1 \
        AND length(slot_name::text) = length($1) + 8 \
        AND right(slot_name::text, 8) ~ '^[0-9a-f]{8}$' \
        AND slot_name::text <> ALL($2::text[]) AND NOT active \
        AND slot_type = 'logical' AND plugin = 'pgoutput' \
        AND database = pg_catalog.current_database() \
      ORDER BY slot_name";

/// The slots a dataset whose generated slot is `slot_name` left on the source
/// under its name for another state location or instance, and nothing consumes:
/// a dataset whose state location moved replicates through a new slot named
/// for the new location, and the old location's slot stays behind (#17337).
/// `keep` names slots handled elsewhere (the current and previous slot).
///
/// They are reported, never dropped: another Spice deployment with its own
/// state location can replicate the same dataset from the same database, and
/// its slot is inactive whenever that deployment is stopped. The slots this
/// instance itself consumed under earlier locations are passed in `keep` and
/// dropped by [`super::earlier_location_slots`] instead.
///
/// # Errors
///
/// Returns the catalog error's detail when the slots cannot be listed.
pub async fn other_inactive_generated_slots(
    client: &tokio_postgres::Client,
    slot_name: &str,
    keep: &[&str],
) -> Result<Vec<String>, String> {
    let Some(family) = generated_slot_family(slot_name) else {
        return Ok(Vec::new());
    };
    let keep: Vec<String> = keep.iter().map(ToString::to_string).collect();
    client
        .query(OTHER_INACTIVE_GENERATED_SLOTS, &[&family, &keep])
        .await
        .map(|rows| rows.iter().map(|row| row.get::<_, String>(0)).collect())
        .map_err(|e| pg_error_detail(&e))
}

/// The line logged for a slot [`other_inactive_generated_slots`] found.
#[must_use]
pub fn inactive_generated_slot_message(dataset: &str, slot_name: &str) -> String {
    format!(
        "Dataset '{dataset}': replication slot `{slot_name}` on the source is inactive and has the name Spice generates for this dataset under another state location or instance, so the source retains WAL for it until it is dropped. This instance has no record of using it, so Spice leaves it in place, because another Spice deployment may replicate this dataset through it; if none does, run `SELECT pg_drop_replication_slot('{slot_name}')`. See: {CONNECTOR_DOCS}"
    )
}

/// The line logged when the slots cannot be listed.
#[must_use]
pub fn inactive_generated_slots_unlisted_message(dataset: &str, error: &str) -> String {
    format!(
        "Dataset '{dataset}': could not check the source for replication slots this dataset left under another state location, so such a slot may retain WAL on the source unnoticed. Cause: {error}"
    )
}

/// The slots already reported by this process: a dataset reloaded, or a member
/// that rejoins, does not report the same slot again.
static REPORTED_INACTIVE_SLOTS: std::sync::LazyLock<
    parking_lot::Mutex<std::collections::HashSet<String>>,
> = std::sync::LazyLock::new(Default::default);

/// Log what [`other_inactive_generated_slots`] found, each slot once per
/// process.
pub fn report_inactive_generated_slots(dataset: &str, found: &Result<Vec<String>, String>) {
    match found {
        Ok(slots) => {
            for slot in slots {
                if !REPORTED_INACTIVE_SLOTS.lock().insert(slot.clone()) {
                    continue;
                }
                tracing::warn!(
                    dataset,
                    slot = slot.as_str(),
                    "{}",
                    inactive_generated_slot_message(dataset, slot)
                );
            }
        }
        Err(error) => {
            tracing::warn!(
                dataset,
                "{}",
                inactive_generated_slots_unlisted_message(dataset, error)
            );
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn generated_slot_family_spans_every_location_and_instance() {
        let on_a = config::default_slot_name_on("orders", Some("location-a"));
        let on_b = config::default_slot_name_on("orders", Some("location-b"));
        let instance = config::default_slot_name("orders");
        let family = generated_slot_family(&on_a).expect("a generated name has a family");
        assert_ne!(on_a, on_b);
        assert!(on_b.starts_with(family), "{on_b} not in {family}");
        assert!(instance.starts_with(family), "{instance} not in {family}");
        // Another dataset, even one whose name extends this one's, is not in it.
        for other in ["orders2", "order", "orders_x"] {
            let slot = config::default_slot_name_on(other, Some("location-a"));
            assert!(!slot.starts_with(family), "{slot} wrongly in {family}");
        }
    }

    #[test]
    fn inactive_generated_slots_unlisted_message_names_the_dataset_and_the_impact() {
        assert_eq!(
            inactive_generated_slots_unlisted_message("orders", "permission denied"),
            "Dataset 'orders': could not check the source for replication slots this dataset left under another state location, so such a slot may retain WAL on the source unnoticed. Cause: permission denied"
        );
    }

    #[test]
    fn inactive_generated_slot_message_names_the_slot_and_the_drop() {
        assert_eq!(
            inactive_generated_slot_message("orders", "spice_orders_fa4974_7cb16fdf"),
            "Dataset 'orders': replication slot `spice_orders_fa4974_7cb16fdf` on the source is inactive and has the name Spice generates for this dataset under another state location or instance, so the source retains WAL for it until it is dropped. This instance has no record of using it, so Spice leaves it in place, because another Spice deployment may replicate this dataset through it; if none does, run `SELECT pg_drop_replication_slot('spice_orders_fa4974_7cb16fdf')`. See: https://spiceai.org/docs/components/data-connectors/postgres"
        );
    }

    #[test]
    fn a_location_scoped_generated_slot_has_a_previous_slot() {
        let previous = previous_slot_name("orders", Some("s3://bucket/spice"), false);
        assert_eq!(previous, Some(config::default_slot_name("orders")));
        assert_ne!(
            previous,
            Some(config::default_slot_name_on(
                "orders",
                Some("s3://bucket/spice")
            ))
        );
    }

    #[test]
    fn an_explicit_or_instance_scoped_slot_has_none() {
        assert_eq!(
            previous_slot_name("orders", Some("s3://bucket/spice"), true),
            None
        );
        assert_eq!(previous_slot_name("orders", None, false), None);
    }

    #[test]
    fn the_dropped_line_names_the_slot_and_the_rollback_cost() {
        assert_eq!(
            dropped_slot_message("orders", "spice_orders_fa4974_f65e2cb2"),
            "Dataset 'orders': dropped replication slot `spice_orders_fa4974_f65e2cb2`, the slot it used before its slot was named for its state location, so the source no longer retains WAL for it. A rollback to the previous release rebuilds this acceleration from the source. See: https://spiceai.org/docs/components/data-connectors/postgres"
        );
    }

    #[test]
    fn the_failed_line_gives_the_cause_and_the_drop_statement() {
        let message = drop_failed_message(
            "orders",
            "spice_orders_fa4974_f65e2cb2",
            "ERROR: must be superuser or replication role to use replication slots",
        );
        assert!(
            message.contains(
                ": ERROR: must be superuser or replication role to use replication slots."
            ),
            "{message}"
        );
        assert!(
            message
                .contains("run `SELECT pg_drop_replication_slot('spice_orders_fa4974_f65e2cb2')`"),
            "{message}"
        );
    }
}
