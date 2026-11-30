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
//! location. The slot named for this instance, which the previous release
//! consumed and a rollback to it resumes from, stays on the source. Nothing
//! advances it, so the source retains WAL for it until it is dropped or
//! `PostgreSQL` invalidates it.
//!
//! When the dataset attaches, [`lookup_previous_slot`] reads that slot in the
//! setup session, and [`report_and_watch`] logs one warning when it is inactive
//! and still retains WAL. The retained-WAL gauge then stays current for as long
//! as the dataset streams, without querying the source for it: an inactive
//! slot's `restart_lsn` does not move, so the value is the server's WAL end,
//! which every keepalive and data message already reports
//! (`MetricsCollector::set_server_wal_end`), minus that `restart_lsn`. A catalog
//! re-check every [`DEFAULT_RECHECK_INTERVAL`] clears the gauge once the slot is
//! dropped, invalidated (`wal_status = 'lost'`) or consumed again.
//!
//! Spice never drops this slot: a rollback resumes from it.

use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;

use futures::Stream;
use tokio::sync::oneshot;

use super::config::{self, ReplicationParams};
use super::metrics::MetricsCollector;
use super::retention::SlotRetentionPosture;
use super::{CONNECTOR_DOCS, pg_error_detail};
use crate::cdc::ChangesStream;

/// How often a dataset whose previous slot is inactive reads that slot again.
/// The re-check is what clears the gauge once the slot is gone, so this bounds
/// how long a dropped slot keeps reporting. It costs one short catalog query on
/// its own connection, and runs only while such a slot exists.
pub const DEFAULT_RECHECK_INTERVAL: Duration = Duration::from_mins(1);

/// `server_version_num` for `PostgreSQL` 17.0, the first release whose
/// `pg_replication_slots` has `inactive_since`.
const PG_17: i32 = 170_000;

/// The previous generated slot a dataset looks up, and how often it re-checks it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PreviousSlot {
    pub slot_name: String,
    pub recheck_interval: Duration,
}

/// The slot this instance's generated name points at, when the dataset now
/// replicates through a slot named for its state location instead.
///
/// `None` when there is no other slot to look for: the dataset names its slot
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

/// What the catalog says about the previous slot.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PreviousSlotLookup {
    /// No slot by that name.
    Absent,
    /// A consumer holds it, so nothing is left behind (for example, an instance
    /// that has not been upgraded yet).
    Active,
    /// Nothing consumes it, but it retains no WAL: `PostgreSQL` invalidated it
    /// (`wal_status = 'lost'`), or it reserves none (`restart_lsn` is NULL).
    RetainsNoWal,
    /// Nothing consumes it, and it retains WAL from its `restart_lsn`.
    Inactive(InactiveSlot),
    /// The catalog read failed. Dataset load continues.
    Unreadable { error: String },
}

/// An inactive slot that still retains WAL.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct InactiveSlot {
    /// The oldest WAL position the slot still needs.
    pub restart_lsn: u64,
    /// `pg_current_wal_lsn()`, read with the slot's row.
    pub current_wal_lsn: u64,
    /// Seconds since `inactive_since`. `None` before `PostgreSQL` 17, which does
    /// not record when a slot became inactive.
    pub inactive_for_seconds: Option<u64>,
    /// `max_slot_wal_keep_size` in bytes, or `None` when it is `-1` (no limit).
    pub max_slot_wal_keep_bytes: Option<u64>,
}

impl InactiveSlot {
    /// `pg_current_wal_lsn() - restart_lsn`, as read with the slot's row.
    #[must_use]
    pub fn retained_wal_bytes(&self) -> u64 {
        self.current_wal_lsn.saturating_sub(self.restart_lsn)
    }
}

/// Read `slot_name` from the catalog. Never fails the caller: a catalog error is
/// [`PreviousSlotLookup::Unreadable`], so dataset load continues.
///
/// `server_version_num` decides whether `inactive_since` is read. On
/// `PostgreSQL` 14 to 16 the column does not exist, and selecting it would log an
/// `undefined_column` error on the server at every start.
///
/// The grants this needs are the ones setup has already used in the same
/// session: `SELECT` on `pg_replication_slots` and `EXECUTE` on
/// `pg_current_wal_lsn`.
pub async fn lookup_previous_slot(
    client: &tokio_postgres::Client,
    slot_name: &str,
    server_version_num: i32,
) -> PreviousSlotLookup {
    let sql = if server_version_num >= PG_17 {
        "SELECT active, wal_status, restart_lsn::text, \
                pg_catalog.pg_current_wal_lsn()::text, \
                EXTRACT(EPOCH FROM (CURRENT_TIMESTAMP - inactive_since))::bigint, \
                (SELECT setting FROM pg_catalog.pg_settings WHERE name = 'max_slot_wal_keep_size'), \
                (SELECT unit FROM pg_catalog.pg_settings WHERE name = 'max_slot_wal_keep_size') \
           FROM pg_catalog.pg_replication_slots \
          WHERE slot_name = $1"
    } else {
        "SELECT active, wal_status, restart_lsn::text, \
                pg_catalog.pg_current_wal_lsn()::text, \
                NULL::bigint, \
                (SELECT setting FROM pg_catalog.pg_settings WHERE name = 'max_slot_wal_keep_size'), \
                (SELECT unit FROM pg_catalog.pg_settings WHERE name = 'max_slot_wal_keep_size') \
           FROM pg_catalog.pg_replication_slots \
          WHERE slot_name = $1"
    };
    match client.query_opt(sql, &[&slot_name]).await {
        Ok(Some(row)) => classify(&row).unwrap_or_else(|error| PreviousSlotLookup::Unreadable {
            error: error.to_string(),
        }),
        Ok(None) => PreviousSlotLookup::Absent,
        Err(error) => PreviousSlotLookup::Unreadable {
            error: pg_error_detail(&error),
        },
    }
}

fn classify(row: &tokio_postgres::Row) -> Result<PreviousSlotLookup, Box<dyn std::error::Error>> {
    let active: bool = row.try_get(0)?;
    if active {
        return Ok(PreviousSlotLookup::Active);
    }
    let wal_status: Option<String> = row.try_get(1)?;
    let restart_lsn: Option<String> = row.try_get(2)?;
    let Some(restart_lsn) = restart_lsn.filter(|_| wal_status.as_deref() != Some("lost")) else {
        return Ok(PreviousSlotLookup::RetainsNoWal);
    };
    let current_wal_lsn: String = row.try_get(3)?;
    let inactive_for_seconds: Option<i64> = row.try_get(4)?;
    let keep_setting: Option<String> = row.try_get(5)?;
    let keep_unit: Option<String> = row.try_get(6)?;
    Ok(PreviousSlotLookup::Inactive(InactiveSlot {
        restart_lsn: super::slot::parse_lsn(&restart_lsn)?,
        current_wal_lsn: super::slot::parse_lsn(&current_wal_lsn)?,
        inactive_for_seconds: inactive_for_seconds.and_then(|seconds| u64::try_from(seconds).ok()),
        max_slot_wal_keep_bytes: keep_setting
            .as_deref()
            .and_then(|setting| guc_bytes(setting, keep_unit.as_deref())),
    }))
}

/// Normalise a size-valued `pg_settings` row to bytes, or `None` for a negative
/// value (`-1` means no limit) or a unit that is not a size.
///
/// The unit may carry a multiplier, as block-sized settings report `8kB`.
fn guc_bytes(setting: &str, unit: Option<&str>) -> Option<u64> {
    let value: i64 = setting.trim().parse().ok()?;
    let value = u64::try_from(value).ok()?;
    let unit = unit.unwrap_or("B");
    let digits = unit.bytes().take_while(u8::is_ascii_digit).count();
    let (multiplier, suffix) = unit.split_at(digits);
    let multiplier: u64 = if multiplier.is_empty() {
        1
    } else {
        multiplier.parse().ok()?
    };
    let scale: u64 = match suffix {
        "B" | "" => 1,
        "kB" => 1 << 10,
        "MB" => 1 << 20,
        "GB" => 1 << 30,
        "TB" => 1 << 40,
        _ => return None,
    };
    value.checked_mul(multiplier)?.checked_mul(scale)
}

/// The warning for a previous slot that is inactive and retains WAL.
///
/// A pure function, so a reword cannot quietly drop the dataset, the slot, the
/// retained size, what ends it, the drop statement, or the docs link.
/// `idle_timeout_seconds` is `idle_replication_slot_timeout` when the server
/// enforces one (`PostgreSQL` 18 and later).
#[must_use]
pub fn inactive_slot_warning(
    dataset: &str,
    slot_name: &str,
    slot: &InactiveSlot,
    idle_timeout_seconds: Option<u64>,
) -> String {
    let size = format_bytes(slot.retained_wal_bytes());
    let age = slot
        .inactive_for_seconds
        .filter(|seconds| *seconds > 0)
        .map(|seconds| format!(" (inactive for {})", format_duration(seconds)))
        .unwrap_or_default();
    let idle = idle_timeout_seconds
        .filter(|seconds| *seconds > 0)
        .map(|seconds| {
            format!(
                "after roughly {} inactive (`idle_replication_slot_timeout`)",
                format_duration(seconds)
            )
        });
    let cap = slot
        .max_slot_wal_keep_bytes
        .map(|bytes| format!("at {} (`max_slot_wal_keep_size`)", format_bytes(bytes)));
    let ends = match (idle, cap) {
        (None, None) => "until the slot is dropped".to_string(),
        (Some(limit), None) | (None, Some(limit)) => {
            format!("until the slot is dropped or PostgreSQL invalidates it {limit}")
        }
        (Some(idle), Some(cap)) => {
            format!("until the slot is dropped or PostgreSQL invalidates it {idle} or {cap}")
        }
    };
    format!(
        "Dataset '{dataset}': replication slot `{slot_name}` is inactive and retains {size} of WAL on the source{age}, and that grows {ends}. It is the slot this dataset used before its slot was named for its state location, and a rollback to the previous release resumes from it. Once you will not roll back, run `SELECT pg_drop_replication_slot('{slot_name}')`. See: {CONNECTOR_DOCS}"
    )
}

/// The warning for a previous slot whose catalog read failed.
#[must_use]
pub fn unreadable_slot_warning(
    dataset: &str,
    slot_name: &str,
    error: &str,
    recheck_interval: Duration,
) -> String {
    let every = format_duration(recheck_interval.as_secs().max(1));
    format!(
        "Dataset '{dataset}' failed to check replication slot `{slot_name}`, the slot it used before its slot was named for its state location, so any WAL that slot retains on the source is not reported until a check succeeds; Spice checks again every {every}. Cause: {error}. If the slot is inactive and you will not roll back to the previous release, run `SELECT pg_drop_replication_slot('{slot_name}')`. See: {CONNECTOR_DOCS}"
    )
}

/// Keeps the previous slot's re-check running. Dropping it, which happens when
/// the dataset's change stream is dropped, stops the re-check and clears the
/// gauge.
#[derive(Debug)]
pub(super) struct PreviousSlotWatch {
    _stop: oneshot::Sender<()>,
}

/// Log what [`lookup_previous_slot`] found when the dataset attached, and keep
/// the gauge current while the slot stays inactive.
///
/// Returns the watch to keep with the dataset's change stream
/// ([`keep_while_streaming`]), or `None` when there is nothing to watch: no
/// previous slot, or one that is absent, consumed, or retains no WAL.
pub(super) fn report_and_watch(
    dataset: &str,
    params: &ReplicationParams,
    lookup: Option<PreviousSlotLookup>,
    posture: SlotRetentionPosture,
    metrics: &Arc<MetricsCollector>,
) -> Option<PreviousSlotWatch> {
    let previous = params.previous_slot.as_ref()?;
    // Forget what an earlier attach of this dataset recorded, and fence off its
    // re-check, before deciding anything about this one.
    let generation = metrics.reset_inactive_slot();
    let idle_timeout_seconds = posture.idle_timeout_seconds.filter(|seconds| *seconds > 0);
    let warned = match lookup? {
        PreviousSlotLookup::Inactive(slot) => {
            metrics.set_inactive_slot(
                generation,
                previous.slot_name.clone(),
                slot.restart_lsn,
                slot.current_wal_lsn,
            );
            tracing::warn!(
                dataset = %dataset,
                slot = %previous.slot_name,
                "{}",
                inactive_slot_warning(dataset, &previous.slot_name, &slot, idle_timeout_seconds)
            );
            true
        }
        PreviousSlotLookup::Unreadable { error } => {
            tracing::warn!(
                dataset = %dataset,
                slot = %previous.slot_name,
                "{}",
                unreadable_slot_warning(
                    dataset,
                    &previous.slot_name,
                    &error,
                    previous.recheck_interval
                )
            );
            false
        }
        PreviousSlotLookup::Absent
        | PreviousSlotLookup::Active
        | PreviousSlotLookup::RetainsNoWal => return None,
    };
    let (stop, stopped) = oneshot::channel();
    tokio::spawn(recheck(
        Recheck {
            params: params.clone(),
            dataset: dataset.to_string(),
            slot_name: previous.slot_name.clone(),
            interval: previous.recheck_interval,
            idle_timeout_seconds,
            server_version_num: posture.server_version_num,
            generation,
            metrics: Arc::clone(metrics),
            warned,
        },
        stopped,
    ));
    Some(PreviousSlotWatch { _stop: stop })
}

/// `stream`, holding `watch` for as long as the stream exists.
pub(super) fn keep_while_streaming(
    stream: ChangesStream,
    watch: PreviousSlotWatch,
) -> ChangesStream {
    Box::pin(Watched {
        stream,
        _watch: watch,
    })
}

struct Watched {
    stream: ChangesStream,
    _watch: PreviousSlotWatch,
}

impl Stream for Watched {
    type Item = <ChangesStream as Stream>::Item;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        self.stream.as_mut().poll_next(cx)
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        self.stream.size_hint()
    }
}

struct Recheck {
    params: ReplicationParams,
    dataset: String,
    slot_name: String,
    interval: Duration,
    idle_timeout_seconds: Option<u64>,
    server_version_num: i32,
    generation: u64,
    metrics: Arc<MetricsCollector>,
    /// Whether this attach has logged the inactive-slot warning: a slot whose
    /// first read failed is reported once a later read finds it.
    warned: bool,
}

/// Read the previous slot every `interval` until it no longer retains WAL or the
/// watch is dropped, then clear the gauge.
async fn recheck(mut task: Recheck, mut stopped: oneshot::Receiver<()>) {
    loop {
        tokio::select! {
            _ = &mut stopped => break,
            () = tokio::time::sleep(task.interval) => {}
        }
        let lookup = tokio::select! {
            _ = &mut stopped => break,
            lookup = check_once(&task.params, &task.slot_name, task.server_version_num) => lookup,
        };
        match lookup {
            PreviousSlotLookup::Inactive(slot) => {
                task.metrics.set_inactive_slot(
                    task.generation,
                    task.slot_name.clone(),
                    slot.restart_lsn,
                    slot.current_wal_lsn,
                );
                if !task.warned {
                    task.warned = true;
                    tracing::warn!(
                        dataset = %task.dataset,
                        slot = %task.slot_name,
                        "{}",
                        inactive_slot_warning(
                            &task.dataset,
                            &task.slot_name,
                            &slot,
                            task.idle_timeout_seconds
                        )
                    );
                }
            }
            // The gauge keeps following the server's WAL end, which needs no
            // catalog read, so a failed re-check changes nothing.
            PreviousSlotLookup::Unreadable { error } => tracing::debug!(
                dataset = %task.dataset,
                slot = %task.slot_name,
                "could not re-check the previous replication slot: {error}"
            ),
            outcome @ (PreviousSlotLookup::Absent
            | PreviousSlotLookup::Active
            | PreviousSlotLookup::RetainsNoWal) => {
                tracing::debug!(
                    dataset = %task.dataset,
                    slot = %task.slot_name,
                    ?outcome,
                    "the previous replication slot no longer retains WAL; its gauge is cleared"
                );
                break;
            }
        }
    }
    task.metrics.clear_inactive_slot(task.generation);
}

async fn check_once(
    params: &ReplicationParams,
    slot_name: &str,
    server_version_num: i32,
) -> PreviousSlotLookup {
    let (client, conn_task) = match super::slot::connect_setup(params).await {
        Ok(connection) => connection,
        Err(error) => {
            return PreviousSlotLookup::Unreadable {
                error: error.to_string(),
            };
        }
    };
    let lookup = lookup_previous_slot(&client, slot_name, server_version_num).await;
    drop(client);
    let _ = conn_task.await;
    lookup
}

/// `2.9 GiB`, `512 bytes`: a size in the binary units `PostgreSQL` uses for WAL
/// settings, to one decimal place.
fn format_bytes(bytes: u64) -> String {
    const UNITS: [&str; 5] = ["KiB", "MiB", "GiB", "TiB", "PiB"];
    if bytes < 1024 {
        return format!("{bytes} bytes");
    }
    let mut unit = 0;
    let mut divisor: u128 = 1024;
    while unit + 1 < UNITS.len() && u128::from(bytes) >= divisor * 1024 {
        divisor *= 1024;
        unit += 1;
    }
    let tenths = u128::from(bytes) * 10 / divisor;
    format!("{}.{} {}", tenths / 10, tenths % 10, UNITS[unit])
}

/// The largest whole unit: `45s`, `12m`, `6h`.
fn format_duration(seconds: u64) -> String {
    if seconds < 60 {
        format!("{seconds}s")
    } else if seconds < 3600 {
        format!("{}m", seconds / 60)
    } else {
        format!("{}h", seconds / 3600)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const SLOT: &str = "spice_orders_fa4974_f65e2cb2";

    fn inactive(retained: u64) -> InactiveSlot {
        InactiveSlot {
            restart_lsn: 0x1_0000_0000,
            current_wal_lsn: 0x1_0000_0000 + retained,
            inactive_for_seconds: None,
            max_slot_wal_keep_bytes: None,
        }
    }

    #[test]
    fn the_previous_slot_is_this_instances_generated_name() {
        let location = "s3://bucket/spice";
        let previous = previous_slot_name("orders", Some(location), false)
            .expect("a location-scoped generated slot leaves this instance's slot behind");
        assert_eq!(previous, config::default_slot_name("orders"));
        assert_ne!(
            previous,
            config::default_slot_name_on("orders", Some(location))
        );
    }

    #[test]
    fn explicit_or_unshared_slots_have_no_previous_slot() {
        assert_eq!(
            previous_slot_name("orders", Some("s3://bucket/spice"), true),
            None,
            "every copy shares an explicit slot"
        );
        assert_eq!(
            previous_slot_name("orders", None, false),
            None,
            "without a state location the generated slot is already this instance's"
        );
    }

    #[test]
    fn the_inactive_warning_states_the_slot_its_size_what_ends_it_and_the_fix() {
        let slot = InactiveSlot {
            inactive_for_seconds: Some(6 * 3600 + 59),
            ..inactive(3_113_851_290)
        };
        assert_eq!(
            inactive_slot_warning("orders", SLOT, &slot, None),
            "Dataset 'orders': replication slot `spice_orders_fa4974_f65e2cb2` is inactive and retains 2.9 GiB of WAL on the source (inactive for 6h), and that grows until the slot is dropped. It is the slot this dataset used before its slot was named for its state location, and a rollback to the previous release resumes from it. Once you will not roll back, run `SELECT pg_drop_replication_slot('spice_orders_fa4974_f65e2cb2')`. See: https://spiceai.org/docs/components/data-connectors/postgres"
        );
    }

    #[test]
    fn the_inactive_warning_names_each_server_limit_that_ends_the_retention() {
        let idle = inactive_slot_warning("orders", SLOT, &inactive(520), Some(120));
        assert!(
            idle.contains("retains 520 bytes of WAL on the source, and that grows until the slot is dropped or PostgreSQL invalidates it after roughly 2m inactive (`idle_replication_slot_timeout`). It is"),
            "{idle}"
        );
        let capped = InactiveSlot {
            max_slot_wal_keep_bytes: Some(4 << 30),
            ..inactive(520)
        };
        let cap = inactive_slot_warning("orders", SLOT, &capped, None);
        assert!(
            cap.contains("and that grows until the slot is dropped or PostgreSQL invalidates it at 4.0 GiB (`max_slot_wal_keep_size`). It is"),
            "{cap}"
        );
        let both = inactive_slot_warning("orders", SLOT, &capped, Some(3600));
        assert!(
            both.contains("PostgreSQL invalidates it after roughly 1h inactive (`idle_replication_slot_timeout`) or at 4.0 GiB (`max_slot_wal_keep_size`). It is"),
            "{both}"
        );
        // `idle_replication_slot_timeout = 0` disables it, so it ends nothing.
        let disabled = inactive_slot_warning("orders", SLOT, &inactive(520), Some(0));
        assert!(
            disabled.contains("and that grows until the slot is dropped. It is"),
            "{disabled}"
        );
    }

    #[test]
    fn the_inactive_warning_omits_an_age_the_server_does_not_record() {
        // PostgreSQL 14 to 16 have no `inactive_since`, and a 0s age says nothing.
        for age in [None, Some(0)] {
            let slot = InactiveSlot {
                inactive_for_seconds: age,
                ..inactive(520)
            };
            let message = inactive_slot_warning("orders", SLOT, &slot, None);
            assert!(!message.contains("inactive for"), "{message}");
            assert!(
                message.contains("retains 520 bytes of WAL on the source, and that grows"),
                "{message}"
            );
        }
    }

    #[test]
    fn the_unreadable_warning_carries_the_cause_the_recheck_and_the_fix() {
        assert_eq!(
            unreadable_slot_warning(
                "orders",
                SLOT,
                "connection reset by peer",
                DEFAULT_RECHECK_INTERVAL
            ),
            "Dataset 'orders' failed to check replication slot `spice_orders_fa4974_f65e2cb2`, the slot it used before its slot was named for its state location, so any WAL that slot retains on the source is not reported until a check succeeds; Spice checks again every 1m. Cause: connection reset by peer. If the slot is inactive and you will not roll back to the previous release, run `SELECT pg_drop_replication_slot('spice_orders_fa4974_f65e2cb2')`. See: https://spiceai.org/docs/components/data-connectors/postgres"
        );
    }

    #[test]
    fn retained_wal_never_underflows() {
        let slot = InactiveSlot {
            restart_lsn: 200,
            current_wal_lsn: 100,
            inactive_for_seconds: None,
            max_slot_wal_keep_bytes: None,
        };
        assert_eq!(slot.retained_wal_bytes(), 0);
    }

    #[test]
    fn a_size_setting_is_normalised_from_the_unit_the_server_reports() {
        assert_eq!(guc_bytes("4096", Some("MB")), Some(4 << 30));
        assert_eq!(guc_bytes("1", Some("GB")), Some(1 << 30));
        assert_eq!(guc_bytes("16", Some("8kB")), Some(16 * 8 * 1024));
        assert_eq!(guc_bytes("512", None), Some(512));
        // `-1` is no limit, which is not a size.
        assert_eq!(guc_bytes("-1", Some("MB")), None);
        // Nothing comparable to a size: absent beats a guessed figure.
        assert_eq!(guc_bytes("60", Some("s")), None);
        assert_eq!(guc_bytes("on", Some("MB")), None);
        assert_eq!(guc_bytes(&i64::MAX.to_string(), Some("TB")), None);
    }

    #[test]
    fn sizes_use_binary_units_to_one_decimal_place() {
        assert_eq!(format_bytes(0), "0 bytes");
        assert_eq!(format_bytes(1023), "1023 bytes");
        assert_eq!(format_bytes(1024), "1.0 KiB");
        assert_eq!(format_bytes(1536), "1.5 KiB");
        assert_eq!(format_bytes(1024 * 1024 - 1), "1023.9 KiB");
        assert_eq!(format_bytes(4 << 30), "4.0 GiB");
        assert_eq!(format_bytes(u64::MAX), "16383.9 PiB");
    }

    #[test]
    fn durations_use_the_largest_whole_unit() {
        assert_eq!(format_duration(9), "9s");
        assert_eq!(format_duration(59), "59s");
        assert_eq!(format_duration(60), "1m");
        assert_eq!(format_duration(3599), "59m");
        assert_eq!(format_duration(3600), "1h");
        assert_eq!(format_duration(7200), "2h");
    }
}
