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

//! Idempotent publication + replication slot setup.
//!
//! Uses a regular (non-replication) Postgres connection because `CREATE
//! PUBLICATION` is not allowed on replication connections and the slot state
//! queries live in normal catalog tables.

use std::collections::HashMap;
use std::sync::atomic::{AtomicU8, Ordering};
use std::time::{Duration, Instant};

use snafu::ResultExt;
use tokio_postgres::NoTls;

use super::{
    MissingPrimaryKeySnafu, Result, SetupConnectSnafu, SetupExecSnafu, SourceTableNotFoundSnafu,
    TlsConfigSnafu, UnsupportedReplicaIdentitySnafu,
    config::ReplicationParams,
    retention::{self, SlotRemoval, SlotRetentionPosture},
};

/// What a setup call did to the slot's history — see [`SlotInfo::history`].
///
/// The caller owns the consequence, because only it knows whether anyone holds a
/// position against the slot that was there before: a shared source must rebuild
/// every member already attached to it before a replacement streams, since their
/// recorded positions predate a slot created at the current WAL position and any
/// row deleted in between has no change event left to carry the deletion (#13229).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SlotHistory {
    /// The named slot was already there and keeps whatever history it had. Covers
    /// a resume from its `confirmed_flush_lsn` and a slot the catalog has not
    /// published one for yet — the latter has nothing to lose, having never
    /// acknowledged anything.
    Kept,
    /// The named slot was found invalidated (`wal_status = 'lost'`), dropped, and
    /// the slot described here created in its place. Every position measured
    /// against the old one is unreachable.
    ReplacedInvalidated,
    /// No slot existed under that name, so this call created one — either itself or,
    /// on a lost creation race, whichever consumer won. Whether that discards
    /// anything is the caller's to decide: for a source whose first member is
    /// arriving there was no history to begin with, while one with members already
    /// attached has just had the slot they were streaming from replaced.
    CreatedFromAbsent,
    /// The named slot was fast-forwarded past its backlog for a re-bootstrap, which
    /// discards its history for every member (see
    /// [`advance_slot_for_rebootstrap`]).
    FastForwarded,
}

/// The strongest [`SlotHistory`] any attempt of a *retried* setup reached.
///
/// Setup is retried as a whole on transient errors, and an attempt that drops an
/// invalidated slot or creates a missing one has changed the source before it can
/// fail: the next attempt then finds an ordinary slot and would report
/// [`SlotHistory::Kept`], leaving the members already attached on positions the new
/// slot cannot reach and never rebuilding them. Latching the outcome outside the
/// retry is what keeps a replacement from being forgotten by the attempt that
/// followed it.
///
/// Ranked because attempts see different states, and the strongest wins: replacing
/// an invalidated slot says more than creating an absent one, which says more than
/// finding one already there.
struct HistoryLatch(AtomicU8);

impl HistoryLatch {
    const KEPT: u8 = 0;
    const CREATED: u8 = 1;
    const REPLACED: u8 = 2;

    fn new() -> Self {
        Self(AtomicU8::new(Self::KEPT))
    }

    /// Record what this attempt did, and return what the setup as a whole must
    /// report — which is this outcome only while no earlier attempt did more.
    fn observe(&self, history: SlotHistory) -> SlotHistory {
        let rank = match history {
            // A fast-forward ranks with `Kept` because nothing acts on it yet
            // (#13305); it still reports itself when no attempt outranks it.
            SlotHistory::Kept | SlotHistory::FastForwarded => Self::KEPT,
            SlotHistory::CreatedFromAbsent => Self::CREATED,
            SlotHistory::ReplacedInvalidated => Self::REPLACED,
        };
        match self.0.fetch_max(rank, Ordering::AcqRel).max(rank) {
            Self::REPLACED => SlotHistory::ReplacedInvalidated,
            Self::CREATED => SlotHistory::CreatedFromAbsent,
            _ => history,
        }
    }
}

/// Info about a slot after `setup_slot_and_publication` returns.
#[derive(Clone, Debug)]
pub struct SlotInfo {
    pub slot_name: String,
    pub publication_name: String,
    pub consistent_lsn: u64,
    pub snapshot_name: Option<String>,
    pub created_fresh: bool,
    /// What this call did to the history a consumer may hold a position against.
    ///
    /// Reported instead of inferred from [`Self::created_fresh`], which does not
    /// separate the cases: that is true both where an existing slot's history was
    /// thrown away and where there was none to throw away, and acting on it moves
    /// floors that are still owed their changes (#12609).
    pub history: SlotHistory,
    /// `GENERATED` columns of the source table that the publication does not
    /// send. Before `PostgreSQL` 18, or without `publish_generated_columns`,
    /// they are absent from pgoutput `Relation` messages, so the WAL path must
    /// tolerate their absence — the initial snapshot still captures their
    /// values, but replicated changes apply them as NULL. Empty when the
    /// publication sends them.
    pub generated_columns: Vec<String>,
    /// What the source server will do on its own about this slot, read during
    /// setup.
    ///
    /// Carried on the outcome so the shutdown message can state what removes the
    /// slot without opening a connection to ask. A durable slot is not dropped at
    /// shutdown, so there is no connection to the source on that path at all, and
    /// shutdown must never wait on the source to produce a log line.
    pub retention_posture: SlotRetentionPosture,
}

pub type SlotSetupOutcome = SlotInfo;

/// Create publication and replication slot if they don't exist.
///
/// Returns information about the slot including the LSN to start replication
/// from. If `created_fresh = true`, the caller is expected to run a snapshot
/// bootstrap using `snapshot_name` before starting WAL streaming.
///
/// For existing slots we query `pg_replication_slots.confirmed_flush_lsn` and
/// return it as `consistent_lsn` so the caller can seed its in-memory
/// `confirmed_flush` atomic (and metrics) from the server's own durable
/// checkpoint. That value is also passed to `START_REPLICATION`, so we resume
/// from the same LSN Postgres already knows about. If the catalog hasn't
/// initialized the LSN yet (NULL on brand-new slots, rare race) we fall back
/// to 0 — pgwire-replication treats that as "server decides".
pub async fn setup_slot_and_publication(
    params: &ReplicationParams,
    schema_name: &str,
    table_name: &str,
) -> Result<SlotInfo> {
    // Retry the setup-path on transient connect/exec failures — catalog queries
    // are idempotent and slot/publication creation is guarded by `IF EXISTS`
    // checks. Fatal errors (permission denied, syntax) are propagated on the
    // first attempt.
    // Outside the retry: see [`ensure_slot`].
    let history = HistoryLatch::new();
    super::resilience::retry_async(
        "postgres_replication::setup",
        super::resilience::DEFAULT_SETUP_MAX_ELAPSED,
        is_transient_setup_error,
        || async { setup_once(params, schema_name, table_name, &history).await },
    )
    .await
}

/// Setup outcome for one member table of a *shared* replication slot.
#[derive(Clone, Debug)]
pub struct SharedMemberSetup {
    pub slot: SlotInfo,
    /// Whether this call newly added the member's table to the shared
    /// publication (or created the publication with it). When `true`, the
    /// member's table has no WAL history on this slot before now and needs an
    /// initial snapshot.
    pub table_added: bool,
    /// `GENERATED` columns of this member's table — see
    /// [`SlotInfo::generated_columns`].
    pub generated_columns: Vec<String>,
    /// Each column's Postgres type OID as the catalog reports it now, the type
    /// the dataset's registered schema was inferred from. It is the baseline a
    /// pgoutput `Relation` message is diffed against: the first `Relation` the
    /// stream sends can already describe a type changed since registration.
    pub column_type_oids: HashMap<String, u32>,
    /// Every table in the shared publication as `(schema, table)`, read after
    /// this member was added. On a resuming slot this is the set of tables
    /// whose changes the slot is still accumulating, whether or not a dataset
    /// has subscribed yet — the caller holds the ack floor for the ones that
    /// have not, so their changes are not acked away before they join.
    pub publication_tables: Vec<(String, String)>,
    /// The earliest LSN this slot still *retains* — see [`read_slot_restart_lsn`]
    /// — read *after* the slot is ensured, so a slot just created reports its own
    /// creation point rather than `None`.
    ///
    /// This is **not** the earliest LSN the slot can be streamed from, and must not
    /// be used as one: Postgres forwards a `START_REPLICATION` position below the
    /// slot's `confirmed_flush_lsn` up to it (`CreateDecodingContext`), so an
    /// acknowledged change can never be re-streamed even while its WAL is retained
    /// here. Anything deciding whether a position is still reachable wants the later
    /// of this and `confirmed_flush_lsn`; using retention alone reads an unfillable
    /// gap as resumable and skips it silently (#11289).
    ///
    /// `None` only when the slot does not exist, which cannot normally follow
    /// `ensure_slot`; it is carried as an `Option` so a slot dropped underneath
    /// us between the two reads is reported as the unfillable gap it is rather
    /// than silently compared against a fabricated position.
    pub slot_restart_lsn: Option<u64>,
    /// What dropping the joining member's previous slot
    /// ([`super::config::ReplicationParams::previous_slot`]) did, when it has
    /// one. Dropping it never fails setup.
    pub previous_slot: Option<super::PreviousSlotDrop>,
    /// The inactive slots the joining member's dataset left under its slot name
    /// for another state location or instance, when it has a previous slot (its
    /// slot is generated and named for its location): see
    /// [`super::previous_slot::other_inactive_generated_slots`]. Listing them
    /// never fails setup.
    pub other_inactive_slots: Option<std::result::Result<Vec<String>, String>>,
    /// The source's current WAL insert position (`pg_current_wal_lsn()`), read
    /// in the same setup session and before the slot is ensured. An applied
    /// position a previous process recorded can never legitimately be ahead of
    /// this — positions only ever come from commits the server itself streamed —
    /// so a recorded watermark above it identifies a source restored or rewound
    /// since the watermark was written (see
    /// [`super::recorded_position_is_ahead_of_source`]).
    ///
    /// Reading it before the slot is ensured keeps it at or below the resulting
    /// `consistent_lsn`, so that check and the reachability check leave no band
    /// of watermarks between them.
    pub current_wal_lsn: u64,
}

/// Idempotent setup for one member of a shared slot: validates the table's
/// replica identity, adds it to the shared publication, and creates the slot
/// if this is the first member to arrive.
///
/// Unlike [`setup_slot_and_publication`], an existing slot is never treated as
/// owned by the member — `created_fresh` describes the slot itself, and the
/// caller combines it with `table_added` to decide whether this member needs
/// a snapshot.
///
/// `previous_slot` is the joining member's own
/// [`super::config::ReplicationParams::previous_slot`]: `params` are the
/// source's, from whichever member opened it. It is dropped only after the
/// location-scoped slot is ensured.
pub async fn setup_shared_member(
    params: &ReplicationParams,
    schema_name: &str,
    table_name: &str,
    previous_slot: Option<&str>,
) -> Result<SharedMemberSetup> {
    // Outside the retry: see [`ensure_slot`].
    let history = HistoryLatch::new();
    super::resilience::retry_async(
        "postgres_replication::setup_shared_member",
        super::resilience::DEFAULT_SETUP_MAX_ELAPSED,
        is_transient_setup_error,
        || async {
            let (client, conn_task) = connect_setup(params).await?;
            let outcome = async {
                validate_replica_identity(&client, schema_name, table_name).await?;
                let SourceColumns {
                    generated_columns,
                    column_type_oids,
                } = fetch_source_columns(&client, schema_name, table_name).await?;
                let table_added =
                    ensure_publication(&client, &params.publication_name, schema_name, table_name)
                        .await?;
                let generated_columns = unpublished_generated_columns(
                    &client,
                    &params.publication_name,
                    generated_columns,
                )
                .await?;
                // After `ensure_publication`, which both adds this member's
                // table and repairs a publication missing
                // `publish_via_partition_root` — with that option set,
                // `pg_publication_tables` reports a partitioned table under its
                // root, which is the name members subscribe with.
                let publication_tables =
                    list_publication_tables(&client, &params.publication_name).await?;
                // Read before the slot is ensured, so this position is at or
                // below the `consistent_lsn` that call produces. The ordering is
                // what makes the two rebuild conditions overlap instead of
                // leaving a band between them: read afterwards, WAL written
                // between slot creation and this read is above `consistent_lsn`
                // and at or below this position, so a watermark landing in it is
                // neither ahead of the source nor behind what the slot can
                // stream, and is resumed on.
                let current_wal_lsn = current_wal_lsn(&client).await?;
                make_streamable(&client).await;
                let slot = ensure_slot(&client, params, &history).await?;
                let slot_restart_lsn = read_slot_restart_lsn(&client, &params.slot_name).await?;
                let previous_slot_name = previous_slot;
                let previous_slot = match previous_slot {
                    Some(previous) if previous != params.slot_name => {
                        Some(super::drop_previous_slot(&client, previous).await)
                    }
                    _ => None,
                };
                let other_inactive_slots = match previous_slot_name {
                    Some(previous) => Some(
                        super::previous_slot::other_inactive_generated_slots(
                            &client,
                            &params.slot_name,
                            &[params.slot_name.as_str(), previous],
                        )
                        .await,
                    ),
                    None => None,
                };
                Ok(SharedMemberSetup {
                    slot,
                    table_added,
                    generated_columns,
                    column_type_oids,
                    publication_tables,
                    slot_restart_lsn,
                    previous_slot,
                    other_inactive_slots,
                    current_wal_lsn,
                })
            }
            .await;
            drop(client);
            let _ = conn_task.await;
            outcome
        },
    )
    .await
}

async fn setup_once(
    params: &ReplicationParams,
    schema_name: &str,
    table_name: &str,
    history: &HistoryLatch,
) -> Result<SlotInfo> {
    let (client, conn_task) = connect_setup(params).await?;

    let outcome = do_setup(&client, params, schema_name, table_name, history).await;

    drop(client);
    let _ = conn_task.await;

    outcome
}

/// Open a regular (non-replication) connection for setup queries, spawning the
/// connection driver task.
async fn connect_setup(
    params: &ReplicationParams,
) -> Result<(tokio_postgres::Client, tokio::task::JoinHandle<()>)> {
    let cfg = params.setup_pg_config();
    let tls = params
        .native_tls_connector()
        .await
        .context(TlsConfigSnafu)?;

    if let Some(connector) = tls {
        let (client, connection) = cfg.connect(connector).await.context(SetupConnectSnafu)?;
        let task = tokio::spawn(async move {
            if let Err(e) = connection.await {
                tracing::warn!("postgres setup connection terminated: {e}");
            }
        });
        Ok((client, task))
    } else {
        let (client, connection) = cfg.connect(NoTls).await.context(SetupConnectSnafu)?;
        let task = tokio::spawn(async move {
            if let Err(e) = connection.await {
                tracing::warn!("postgres setup connection terminated: {e}");
            }
        });
        Ok((client, task))
    }
}

fn is_transient_setup_error(e: &super::Error) -> bool {
    match e {
        super::Error::SetupConnect { source } | super::Error::SetupExec { source } => {
            super::resilience::is_transient_pg(source)
        }
        super::Error::Bootstrap { source } => super::resilience::is_transient_pg(source),
        // Config, schema, permission errors are fatal.
        _ => false,
    }
}

async fn do_setup(
    client: &tokio_postgres::Client,
    params: &ReplicationParams,
    schema_name: &str,
    table_name: &str,
    history: &HistoryLatch,
) -> Result<SlotInfo> {
    validate_replica_identity(client, schema_name, table_name).await?;
    let generated_columns = fetch_source_columns(client, schema_name, table_name)
        .await?
        .generated_columns;
    ensure_publication(client, &params.publication_name, schema_name, table_name).await?;
    let generated_columns =
        unpublished_generated_columns(client, &params.publication_name, generated_columns).await?;
    let mut slot = ensure_slot(client, params, history).await?;
    slot.generated_columns = generated_columns;
    Ok(slot)
}

/// What the source catalog (`pg_attribute`) says about the table's columns.
struct SourceColumns {
    /// The `GENERATED` columns. Postgres omits these from pgoutput `Relation`
    /// messages, so the WAL path needs to know which dataset columns to expect
    /// to be absent.
    generated_columns: Vec<String>,
    /// Each column's type OID.
    column_type_oids: HashMap<String, u32>,
}

async fn fetch_source_columns(
    client: &tokio_postgres::Client,
    schema_name: &str,
    table_name: &str,
) -> Result<SourceColumns> {
    let rows = client
        .query(
            "SELECT a.attname, a.atttypid, a.attgenerated::text <> '' \
             FROM pg_attribute a \
             JOIN pg_class c ON c.oid = a.attrelid \
             JOIN pg_namespace n ON n.oid = c.relnamespace \
             WHERE n.nspname = $1 AND c.relname = $2 \
               AND a.attnum > 0 AND NOT a.attisdropped",
            &[&schema_name, &table_name],
        )
        .await
        .context(SetupExecSnafu)?;
    let mut columns = SourceColumns {
        generated_columns: Vec::new(),
        column_type_oids: HashMap::with_capacity(rows.len()),
    };
    for row in &rows {
        let name: String = row.get(0);
        if row.get::<_, bool>(2) {
            columns.generated_columns.push(name.clone());
        }
        columns.column_type_oids.insert(name, row.get(1));
    }
    Ok(columns)
}

/// Look up the named slot, creating it if absent. See [`setup_slot_and_publication`]
/// for the semantics of the returned `consistent_lsn` / `created_fresh`.
/// SQLSTATE `42703` (`undefined_column`) — `pg_replication_slots.wal_status` is
/// `PostgreSQL` 13+.
const SQLSTATE_UNDEFINED_COLUMN: &str = "42703";

/// Drop a slot the server has invalidated, so the caller's `ensure_slot`
/// recreates it.
///
/// An invalidated slot (`wal_status = 'lost'`, from exhausted
/// `max_slot_wal_keep_size` or `PostgreSQL` 18 idle-timeout invalidation) still
/// exists in the catalog and can still report a non-null `confirmed_flush_lsn`,
/// so every "does the slot exist" check passes while `START_REPLICATION` against
/// it fails permanently with SQLSTATE 55000 ("can no longer get changes from
/// replication slot"), which is classified non-transient and stops the stream. Left in place it produces the worst outcome available:
/// the acceleration is rebuilt from the source, and then streaming never
/// resumes.
///
/// Returns whether a slot was dropped. Best-effort — a failure here leaves the
/// slot in place and surfaces through the streaming error it was going to cause
/// anyway.
async fn drop_slot_if_invalidated(
    client: &tokio_postgres::Client,
    slot_name: &str,
) -> Result<bool> {
    let row = client
        .query_opt(
            "SELECT wal_status FROM pg_catalog.pg_replication_slots WHERE slot_name = $1",
            &[&slot_name],
        )
        .await;
    let wal_status = match row {
        Ok(row) => row.and_then(|row| row.get::<_, Option<String>>(0)),
        // `wal_status` is PostgreSQL 13+. On an older server there is nothing to
        // read and nothing to detect.
        Err(e)
            if e.as_db_error()
                .is_some_and(|db| db.code().code() == SQLSTATE_UNDEFINED_COLUMN) =>
        {
            return Ok(false);
        }
        Err(e) => return Err(e).context(SetupExecSnafu),
    };

    if wal_status.as_deref() != Some("lost") {
        return Ok(false);
    }

    tracing::warn!(
        slot = %slot_name,
        "PostgreSQL invalidated this replication slot (wal_status=lost): the WAL it needed is gone, so it can never stream again. Dropping it and creating a replacement; the acceleration is rebuilt from the source. Raise max_slot_wal_keep_size, or reduce replication lag, to avoid this."
    );
    match client
        .execute("SELECT pg_drop_replication_slot($1)", &[&slot_name])
        .await
    {
        Ok(_) => Ok(true),
        // Already gone: a concurrent drop raced us, which is the desired state.
        Err(e)
            if e.as_db_error()
                .is_some_and(|db| db.code().code() == SQLSTATE_UNDEFINED_OBJECT) =>
        {
            Ok(true)
        }
        Err(e) => Err(e).context(SetupExecSnafu),
    }
}

/// `history` is a parameter rather than a local because it outlives one attempt —
/// see [`HistoryLatch`].
async fn ensure_slot(
    client: &tokio_postgres::Client,
    params: &ReplicationParams,
    history: &HistoryLatch,
) -> Result<SlotInfo> {
    // Read once, before anything branches, so every outcome below carries it and
    // the slot-creation message can name what will remove the slot it creates.
    let retention_posture = retention::read_posture(client).await?;

    // A slot the server has invalidated still looks present to every check
    // below, so retire it first and let the rest of this function create its
    // replacement.
    //
    // Recorded before anything below can fail: reaching a resuming branch after this
    // drop means something recreated the slot underneath us, which does not give the
    // discarded history back.
    if drop_slot_if_invalidated(client, &params.slot_name).await? {
        history.observe(SlotHistory::ReplacedInvalidated);
    }

    // Distinguish three catalog states for the named slot:
    //   * None            — no slot exists; we create one and need a bootstrap.
    //   * Some(0)         — slot exists but confirmed_flush_lsn is NULL. This
    //                       happens when a previous run crashed between slot
    //                       creation and the first StandbyStatusUpdate, i.e.
    //                       before any bootstrap rows were applied on the
    //                       accelerator. Treat it as bootstrap-required so we
    //                       don't silently skip the initial snapshot and leave
    //                       the accelerator missing historical rows.
    //   * Some(lsn) lsn>0 — normal resume from the durable checkpoint.
    match read_slot_confirmed_flush(client, &params.slot_name).await? {
        Some(confirmed_flush_lsn) if confirmed_flush_lsn != 0 => {
            // An accelerator that boots empty is about to re-snapshot the whole
            // table, so every byte of WAL between the pre-restart checkpoint and
            // that snapshot is redundant -- after a long outage, that is the
            // entire downtime, decoded and applied only to be overwritten by the
            // snapshot. Skip it by moving the slot forward first.
            if let Some(advanced_lsn) = advance_slot_for_rebootstrap(client, params).await {
                return Ok(SlotInfo {
                    slot_name: params.slot_name.clone(),
                    publication_name: params.publication_name.clone(),
                    consistent_lsn: advanced_lsn,
                    snapshot_name: None,
                    generated_columns: Vec::new(),
                    retention_posture,
                    history: history.observe(SlotHistory::FastForwarded),
                    // The old history is gone, so this slot carries none for any
                    // member -- the same contract as a slot created this process.
                    created_fresh: true,
                });
            }

            tracing::info!(
                slot = %params.slot_name,
                publication = %params.publication_name,
                confirmed_flush_lsn = %format_lsn(confirmed_flush_lsn),
                "Resuming from existing replication slot"
            );
            return Ok(SlotInfo {
                slot_name: params.slot_name.clone(),
                publication_name: params.publication_name.clone(),
                consistent_lsn: confirmed_flush_lsn,
                snapshot_name: None,
                generated_columns: Vec::new(),
                retention_posture,
                history: history.observe(SlotHistory::Kept),
                created_fresh: false,
            });
        }
        Some(_) => {
            tracing::warn!(
                slot = %params.slot_name,
                publication = %params.publication_name,
                "Existing replication slot has no confirmed_flush_lsn — \
                 treating as bootstrap-required so the accelerator is not \
                 left missing historical rows from a crashed first run"
            );
            return Ok(SlotInfo {
                slot_name: params.slot_name.clone(),
                publication_name: params.publication_name.clone(),
                consistent_lsn: 0,
                snapshot_name: None,
                generated_columns: Vec::new(),
                retention_posture,
                history: history.observe(SlotHistory::Kept),
                created_fresh: true,
            });
        }
        None => {}
    }

    let (consistent_lsn, snapshot_name) = match create_logical_slot(client, &params.slot_name).await
    {
        Ok(created) => created,
        // Lost a creation race: another consumer (a second replica, or a
        // concurrent stream on an older build) created the slot between
        // our catalog read and the CREATE. The slot exists now — treat it
        // exactly like the existing-slot paths above instead of failing
        // the dataset with "replication slot already exists".
        Err(e) if is_duplicate_slot_error(&e) => {
            tracing::info!(
                slot = %params.slot_name,
                "Lost replication-slot creation race; resuming from the winner's slot"
            );
            let confirmed = read_slot_confirmed_flush(client, &params.slot_name)
                .await?
                .unwrap_or(0);
            return Ok(SlotInfo {
                slot_name: params.slot_name.clone(),
                publication_name: params.publication_name.clone(),
                consistent_lsn: confirmed,
                snapshot_name: None,
                // A raced slot with no durable checkpoint yet still needs
                // a bootstrap (same reasoning as the Some(0) path above).
                generated_columns: Vec::new(),
                retention_posture,
                history: history.observe(SlotHistory::CreatedFromAbsent),
                created_fresh: confirmed == 0,
            });
        }
        Err(e) => return Err(e),
    };

    tracing::info!(
        slot = %params.slot_name,
        publication = %params.publication_name,
        consistent_lsn = %format_lsn(consistent_lsn),
        snapshot = %snapshot_name,
        "Created new replication slot"
    );
    // What it costs and what removes it, stated once here and again at shutdown.
    tracing::info!(
        "{}",
        retention::slot_lifetime_message(
            &params.slot_name,
            SlotRemoval::resolve(params.slot_is_disposable(), retention_posture),
        )
    );

    Ok(SlotInfo {
        slot_name: params.slot_name.clone(),
        publication_name: params.publication_name.clone(),
        consistent_lsn,
        snapshot_name: Some(snapshot_name),
        generated_columns: Vec::new(),
        retention_posture,
        history: history.observe(SlotHistory::CreatedFromAbsent),
        created_fresh: true,
    })
}

/// Replace a slot the replication stream has been refused, and return the LSN its
/// replacement starts at.
///
/// Called only after `START_REPLICATION` has *observed* the refusal (see
/// `resilience::is_slot_unusable`), which is what licenses the unconditional drop
/// here. [`drop_slot_if_invalidated`] cannot be reused for this: it acts on
/// `wal_status = 'lost'`, and a slot can be refused while the catalog still reads
/// otherwise — the two views are updated by different code paths, and a slot the
/// stream will not accept has to go regardless of how the catalog describes it.
/// The drop also tolerates the slot already being gone, which is the case when an
/// operator dropped it themselves.
///
/// The publication is deliberately untouched. Its membership is what the tables'
/// datasets subscribed with, it survives the slot, and recreating it would
/// re-derive state the caller already holds.
///
/// The replacement carries no history: its `restart_lsn` is the current WAL
/// position, so every acceleration on the slot has a watermark the slot cannot
/// reach and must be rebuilt from the source. The caller is responsible for that
/// — this function only replaces the slot.
pub async fn replace_unusable_slot(params: &ReplicationParams) -> Result<u64> {
    super::resilience::retry_async(
        "postgres_replication::replace_unusable_slot",
        super::resilience::DEFAULT_SETUP_MAX_ELAPSED,
        is_transient_setup_error,
        || async {
            let (client, conn_task) = connect_setup(params).await?;
            let outcome = replace_slot(&client, params).await;
            drop(client);
            let _ = conn_task.await;
            outcome
        },
    )
    .await
}

async fn replace_slot(client: &tokio_postgres::Client, params: &ReplicationParams) -> Result<u64> {
    // Read before dropping. The catalog is the only thing that distinguishes the
    // two ways a slot stops working, they call for different fixes, and after the
    // drop the evidence is gone.
    let refused = describe_refused_slot(client, &params.slot_name).await;

    match client
        .execute("SELECT pg_drop_replication_slot($1)", &[&params.slot_name])
        .await
    {
        Ok(_) => {}
        // Already gone — the server, or an operator, got there first. That is
        // the state this was trying to reach.
        Err(e)
            if e.as_db_error()
                .is_some_and(|db| db.code().code() == SQLSTATE_UNDEFINED_OBJECT) => {}
        Err(e) => return Err(e).context(SetupExecSnafu),
    }

    let (consistent_lsn, _snapshot_name) = create_logical_slot(client, &params.slot_name).await?;
    // The replacement is a new slot with its own WAL cost, so it gets the same
    // lifetime line a slot created during setup does. Without it, the one slot an
    // operator never sees costed is the one that appeared without them asking.
    match retention::read_posture(client).await {
        Ok(posture) => tracing::info!(
            "{}",
            retention::slot_lifetime_message(
                &params.slot_name,
                SlotRemoval::resolve(params.slot_is_disposable(), posture),
            )
        ),
        // Recovery must not fail for want of a log line.
        Err(e) => tracing::warn!(
            slot = %params.slot_name,
            "could not read the source's slot-retention settings, so this replacement slot's WAL cost and removal policy are not stated: {e}"
        ),
    }
    let (cause, advice) = refused.explain();
    tracing::warn!(
        slot = %params.slot_name,
        consistent_lsn = %format_lsn(consistent_lsn),
        "Replication slot `{}` could no longer supply changes, so it has been replaced ({cause}). Every acceleration on it is rebuilt from the source rather than resumed, because the changes since the position each one recorded as applied are no longer retained anywhere. {advice}",
        params.slot_name,
    );
    Ok(consistent_lsn)
}

/// What the catalog said about a slot the replication stream refused, which is
/// what the replacement log explains itself with.
#[derive(Clone, Debug, PartialEq, Eq)]
enum RefusedSlot {
    /// Still in the catalog, so the server invalidated it. `wal_status` names the
    /// cause where the server reports one (`PostgreSQL` 13+).
    Present { wal_status: Option<String> },
    /// Not in the catalog at all: dropped out from under the stream, by an
    /// operator or by a failover to a server that never had it.
    Absent,
    /// The catalog could not be read. Distinct from both, because naming a cause
    /// that was never observed is worse than admitting to not knowing.
    Unknown,
}

impl RefusedSlot {
    /// The cause clause and the advice clause of the replacement message.
    fn explain(&self) -> (String, &'static str) {
        /// What to do about a server that stopped retaining enough WAL. Shared by
        /// both invalidation shapes, since the remedy does not depend on which
        /// `wal_status` the server happens to report.
        const RETENTION_ADVICE: &str = "Raise max_slot_wal_keep_size on the source, or reduce replication lag, to avoid this; on PostgreSQL 18+ an invalidation by idle_replication_slot_timeout means instead that Spice was down for longer than that timeout.";
        match self {
            Self::Present {
                wal_status: Some(status),
            } => (
                format!("PostgreSQL invalidated it: wal_status={status}"),
                RETENTION_ADVICE,
            ),
            Self::Present { wal_status: None } => (
                "the server refused to stream from it, and reports no wal_status for it"
                    .to_string(),
                RETENTION_ADVICE,
            ),
            Self::Absent => (
                "it no longer exists, so it was dropped while Spice was streaming from it"
                    .to_string(),
                "Spice creates its own slots and reuses them across restarts, so dropping one by hand costs a full re-read of every table on it; an idle slot is safe to leave in place, and Spice releases it itself when the acceleration it feeds does not survive a restart.",
            ),
            // Neither cause was observed, so neither remedy may be prescribed:
            // raising WAL retention does nothing for a slot someone dropped, and
            // pointing at a manual drop misdirects an operator whose server ran out
            // of retention. Name both, and what tells them apart.
            Self::Unknown => (
                "the server refused to stream from it, and its catalog entry could not be read"
                    .to_string(),
                "Either PostgreSQL invalidated it (raise max_slot_wal_keep_size on the source, or reduce replication lag) or it was dropped while Spice was streaming from it; `SELECT slot_name, wal_status FROM pg_replication_slots` would have said which.",
            ),
        }
    }
}

/// Classify a slot the stream refused, for [`RefusedSlot::explain`].
///
/// Never fails: this only produces a log line, and a diagnostic that could abort
/// the recovery it is describing would be worse than a vaguer one.
async fn describe_refused_slot(client: &tokio_postgres::Client, slot_name: &str) -> RefusedSlot {
    match client
        .query_opt(
            "SELECT wal_status FROM pg_catalog.pg_replication_slots WHERE slot_name = $1",
            &[&slot_name],
        )
        .await
    {
        Ok(Some(row)) => RefusedSlot::Present {
            wal_status: row.get::<_, Option<String>>(0),
        },
        Ok(None) => RefusedSlot::Absent,
        // Includes a server too old for `wal_status` (`PostgreSQL` 13+), where the
        // query fails on the column rather than the row. That still leaves the
        // slot's presence unread, so it reports the same way as any other failure
        // rather than guessing at one.
        Err(_) => RefusedSlot::Unknown,
    }
}

/// SQLSTATE `55006` (`object_in_use`) — the slot is still held by an active
/// walsender, so it cannot be advanced or dropped.
const SQLSTATE_OBJECT_IN_USE_ADVANCE: &str = "55006";
/// SQLSTATE `42883` (`undefined_function`) — `pg_replication_slot_advance` is
/// `PostgreSQL` 11+. On an older server the advance is simply skipped.
const SQLSTATE_UNDEFINED_FUNCTION: &str = "42883";

/// Move `params.slot_name` forward to the current WAL position, for a member
/// that is about to re-snapshot anyway, and return the LSN streaming should
/// start from. `None` means "do not advance" — the caller resumes from
/// `confirmed_flush_lsn` exactly as before.
///
/// The win is skipping *re-delivery*: after an outage the slot's checkpoint can
/// be hours behind, and every one of those changes would be decoded and applied
/// only to be overwritten by the snapshot. Advancing sets `confirmed_flush_lsn`
/// to the current position so `START_REPLICATION` never re-reads them. Note that
/// `restart_lsn` — what actually governs WAL *retention* on the source — trails
/// `confirmed_flush_lsn` and catches up on subsequent slot activity rather than
/// immediately, so this is not a prompt way to release retained WAL (dropping
/// the slot at shutdown is; see [`drop_slot_after_shutdown`]).
///
/// # Why this is safe
///
/// Streaming must start at an LSN **at or before** the bootstrap snapshot's
/// visibility point. Undershooting only replays WAL the snapshot already
/// covers, which the primary-key upsert absorbs; overshooting would silently
/// skip changes. This reads `pg_current_wal_lsn()` and advances *before* the
/// caller opens its `REPEATABLE READ` bootstrap transaction (`ensure_slot` runs
/// inside setup, which strictly precedes bootstrap), so the snapshot is always
/// taken at or after the returned LSN.
///
/// # Why both gate conditions are required
///
/// * `ephemeral_accelerator` — the accelerator starts empty, so the snapshot
///   reconstructs the entire table. There is no pre-existing accelerator state
///   for the upsert to merge into, and therefore no rows deleted at the source
///   during the outage that could survive it. A *durable* accelerator fails this:
///   its snapshot merges into existing rows, so discarding the WAL that carried
///   the deletes would leave them behind.
/// * `snapshot_on_resume` — a snapshot is definitely going to run. Advancing
///   without one would skip WAL with nothing to fill the gap.
///
/// On a shared slot the advance discards history for every member;
/// [`super::Error::SharedSlotDurabilityMismatch`] keeps a durable member off such
/// a slot in the first place.
async fn advance_slot_for_rebootstrap(
    client: &tokio_postgres::Client,
    params: &ReplicationParams,
) -> Option<u64> {
    if !params.slot_is_disposable() {
        return None;
    }

    // Read the target BEFORE advancing (and before the caller's bootstrap
    // transaction), so the snapshot can only ever be at or after it.
    let target = match current_wal_lsn(client).await {
        Ok(lsn) => lsn,
        Err(e) => {
            tracing::warn!(
                slot = %params.slot_name,
                "could not read the current WAL position to fast-forward the replication slot; \
                 resuming from the existing checkpoint and replaying the backlog instead: {e}"
            );
            return None;
        }
    };

    match slot_advance(client, &params.slot_name, target).await {
        Ok(end_lsn) => {
            tracing::info!(
                slot = %params.slot_name,
                advanced_to = %format_lsn(end_lsn),
                "Fast-forwarded the replication slot past the accumulated backlog: this \
                 accelerator starts empty and re-snapshots on every start, so the skipped WAL \
                 would only have been overwritten by the snapshot"
            );
            Some(end_lsn)
        }
        Err(e) => {
            // Every failure falls back to a plain resume, which is exactly the
            // previous behavior: correct, just slower.
            let sqlstate = match &e {
                super::Error::SetupExec { source } => {
                    source.as_db_error().map(|db| db.code().code().to_string())
                }
                _ => None,
            };
            match sqlstate.as_deref() {
                // A later member joining a slot the pump is already streaming.
                // Nothing to fast-forward past -- the slot is current.
                Some(SQLSTATE_OBJECT_IN_USE_ADVANCE) => tracing::debug!(
                    slot = %params.slot_name,
                    "replication slot is active; skipping the fast-forward"
                ),
                Some(SQLSTATE_UNDEFINED_FUNCTION) => tracing::debug!(
                    slot = %params.slot_name,
                    "pg_replication_slot_advance is unavailable (PostgreSQL 11+); \
                     resuming from the existing checkpoint"
                ),
                _ => tracing::warn!(
                    slot = %params.slot_name,
                    "could not fast-forward the replication slot; resuming from the existing \
                     checkpoint and replaying the backlog instead: {e}"
                ),
            }
            None
        }
    }
}

/// The source's current WAL position, with the time just before it was read:
/// every change durably committed at the source before then is at or below it.
/// `None` if the source takes longer than `timeout` to answer.
///
/// Unless it is at or below `streamed`, the server is asked to make it streamable
/// (see [`make_streamable`]). That is not waited for, as the wait would count as
/// lag.
pub async fn read_source_head(
    params: &ReplicationParams,
    streamed: u64,
    timeout: Duration,
) -> Result<Option<(u64, Instant)>> {
    let deadline = tokio::time::Instant::now() + timeout;
    let Ok(connected) = tokio::time::timeout_at(deadline, connect_setup(params)).await else {
        return Ok(None);
    };
    let (client, conn_task) = connected?;
    let read_at = Instant::now();
    if let Ok(lsn) = tokio::time::timeout_at(deadline, current_wal_lsn(&client)).await {
        let lsn = lsn?;
        if lsn > streamed {
            tokio::spawn(async move {
                if tokio::time::timeout(timeout, make_streamable(&client))
                    .await
                    .is_err()
                {
                    conn_task.abort();
                }
            });
        }
        return Ok(Some((lsn, read_at)));
    }
    // Dropping the client does not close a connection with a query that is
    // still unanswered.
    conn_task.abort();
    Ok(None)
}

/// Have the server soon stream past any WAL position read before this call.
///
/// `PostgreSQL` writes and flushes WAL up to a page boundary, which can be
/// inside a record. `pg_current_wal_lsn()` is then past the last record a
/// replication connection can be sent, and stays so until the rest of the record
/// is flushed: up to 15 s later on a server where nothing commits. The commit of
/// a transaction that has an id but no changes is a record past that position,
/// and has the WAL writer flush up to it without this session waiting for it.
async fn make_streamable(client: &tokio_postgres::Client) {
    if let Err(error) = client.query_one("SELECT txid_current()", &[]).await {
        tracing::debug!(
            "Could not commit an empty transaction at the PostgreSQL source, so datasets that are loading may become ready later: {error}"
        );
    }
}

/// The server's current WAL write position.
async fn current_wal_lsn(client: &tokio_postgres::Client) -> Result<u64> {
    let row = client
        .query_one("SELECT pg_current_wal_lsn()::text", &[])
        .await
        .context(SetupExecSnafu)?;
    parse_lsn(&row.get::<_, String>(0))
}

/// `pg_replication_slot_advance`, returning the position the server actually
/// moved to — it may stop short of `target`, and that value (never `target`) is
/// what streaming must start from.
async fn slot_advance(
    client: &tokio_postgres::Client,
    slot_name: &str,
    target: u64,
) -> Result<u64> {
    let target_lsn = format_lsn(target);
    // Both arguments are cast explicitly: the function takes (name, pg_lsn), and
    // binding Rust `String`s without the casts leaves parameter-type inference to
    // resolve `text` against those, which fails.
    let row = client
        .query_one(
            "SELECT end_lsn::text FROM pg_replication_slot_advance($1::name, $2::pg_lsn)",
            &[&slot_name, &target_lsn],
        )
        .await
        .context(SetupExecSnafu)?;
    parse_lsn(&row.get::<_, String>(0))
}

/// SQLSTATE 42710 (`duplicate_object`) from `pg_create_logical_replication_slot`
/// — someone else created the slot first.
fn is_duplicate_slot_error(e: &super::Error) -> bool {
    matches!(
        e,
        super::Error::SetupExec { source }
            if source.as_db_error().is_some_and(|db| db.code().code() == "42710")
    )
}

async fn validate_replica_identity(
    client: &tokio_postgres::Client,
    schema_name: &str,
    table_name: &str,
) -> Result<()> {
    let row = client
        .query_opt(
            "SELECT c.relreplident::text, \
             (SELECT count(*) FROM pg_index i WHERE i.indrelid = c.oid AND i.indisprimary) \
             FROM pg_class c \
             JOIN pg_namespace n ON n.oid = c.relnamespace \
             WHERE n.nspname = $1 AND c.relname = $2",
            &[&schema_name, &table_name],
        )
        .await
        .context(SetupExecSnafu)?;

    let Some(row) = row else {
        return SourceTableNotFoundSnafu {
            schema: schema_name.to_string(),
            table: table_name.to_string(),
        }
        .fail();
    };

    let relreplident: String = row.get(0);
    let pk_count: i64 = row.get(1);

    match relreplident.as_str() {
        "n" => UnsupportedReplicaIdentitySnafu {
            schema: schema_name.to_string(),
            table: table_name.to_string(),
        }
        .fail(),
        "d" if pk_count == 0 => MissingPrimaryKeySnafu {
            schema: schema_name.to_string(),
            table: table_name.to_string(),
        }
        .fail(),
        _ => Ok(()),
    }
}

/// Create the publication / add the table to it as needed.
///
/// Returns `true` when the table was *not* already a member of the publication
/// before this call (i.e. we created the publication with it, or `ALTER
/// PUBLICATION ... ADD TABLE`d it). Shared-slot members use this to decide
/// whether they need an initial snapshot: a table newly added to the
/// publication has no WAL history on the slot.
async fn ensure_publication(
    client: &tokio_postgres::Client,
    publication_name: &str,
    schema_name: &str,
    table_name: &str,
) -> Result<bool> {
    let exists: bool = client
        .query_one(
            "SELECT EXISTS(SELECT 1 FROM pg_publication WHERE pubname = $1)",
            &[&publication_name],
        )
        .await
        .context(SetupExecSnafu)?
        .get(0);

    if exists {
        // Repair publications created by an older Spice build (or a DBA)
        // without `publish_via_partition_root`. Without it, pgoutput attributes
        // a partitioned table's changes to each leaf partition, which the
        // shared router — keyed by the parent's name — silently drops (#11290).
        ensure_publish_via_partition_root(client, publication_name).await?;
        ensure_publish_generated_columns(client, publication_name).await?;

        // Verify the publication includes our table; if not, add it.
        let has_table =
            publication_has_table(client, publication_name, schema_name, table_name).await?;
        if !has_table {
            let stmt = format!(
                "ALTER PUBLICATION {pub} ADD TABLE {schema}.{table}",
                pub = quote_ident(publication_name),
                schema = quote_ident(schema_name),
                table = quote_ident(table_name),
            );
            // A lost 42710 race still means the table is newly in the
            // publication relative to this slot's history — report `true`
            // either way so the caller's snapshot decision stays safe.
            ignore_duplicate_object(client.simple_query(&stmt).await)?;
        }
        return Ok(!has_table);
    }

    let stmt = format!(
        // `publish_via_partition_root = true` makes pgoutput report a
        // partitioned table's changes under the parent relation (matching the
        // shared router's parent-keyed members and the parent-table initial
        // snapshot) instead of each leaf partition. No effect on regular
        // tables. See #11290.
        "CREATE PUBLICATION {pub} FOR TABLE {schema}.{table} \
         WITH (publish_via_partition_root = true)",
        pub = quote_ident(publication_name),
        schema = quote_ident(schema_name),
        table = quote_ident(table_name),
    );
    // In multi-replica deployments two replicas can both observe `exists =
    // false` and race into `CREATE PUBLICATION`. The loser gets SQLSTATE
    // 42710 (`duplicate_object`) when the winner committed before it looked,
    // or 23505 on `pg_publication_pubname_index` when both were inserting the
    // catalog row at once — see [`ignore_existing_publication`]. Either way, on
    // a *shared* publication the winner may have created it for a different
    // table, so losing the race does NOT imply our table is a member. Enforce
    // membership explicitly with a follow-up ADD TABLE (itself 42710-tolerant
    // for the same-table race). The winner may also have created it without
    // `publish_via_partition_root`, so repair that as the `exists` branch does.
    if ignore_existing_publication(client.simple_query(&stmt).await)?.is_none() {
        ensure_publish_via_partition_root(client, publication_name).await?;
        let add = format!(
            "ALTER PUBLICATION {pub} ADD TABLE {schema}.{table}",
            pub = quote_ident(publication_name),
            schema = quote_ident(schema_name),
            table = quote_ident(table_name),
        );
        ignore_duplicate_object(client.simple_query(&add).await)?;
    }
    // After the table is a member, for a publication created above or by the
    // replica that won the race.
    ensure_publish_generated_columns(client, publication_name).await?;
    Ok(true)
}

/// `server_version_num` of `PostgreSQL` 18.0, the first release that can
/// publish generated columns.
const PG_18: i32 = 180_000;

/// Make the publication send stored generated columns in the change stream.
///
/// Without `publish_generated_columns = stored`, pgoutput leaves them out of
/// the stream, so replicated rows would hold NULL for them. The option exists
/// from `PostgreSQL` 18; older servers cannot send them, and the caller keeps
/// the generated columns as expected-absent. Like
/// [`ensure_publish_via_partition_root`], a publication Spice does not own is
/// left as it is.
async fn ensure_publish_generated_columns(
    client: &tokio_postgres::Client,
    publication_name: &str,
) -> Result<()> {
    if !server_supports_generated_column_publication(client).await?
        || publishes_generated_columns(client, publication_name).await?
    {
        return Ok(());
    }

    let stmt = format!(
        "ALTER PUBLICATION {pub} SET (publish_generated_columns = stored)",
        pub = quote_ident(publication_name),
    );
    match client.simple_query(&stmt).await {
        Ok(_) => Ok(()),
        Err(e)
            if e.as_db_error()
                .is_some_and(|db| db.code().code() == "42501") =>
        {
            tracing::warn!(
                publication = %publication_name,
                "Cannot set publish_generated_columns on a publication Spice does not \
                 own; generated columns of the source tables will be NULL in replicated \
                 changes. Set publish_generated_columns = stored or grant ownership."
            );
            Ok(())
        }
        Err(e)
            if is_concurrent_catalog_update(&e)
                && publishes_generated_columns(client, publication_name).await? =>
        {
            Ok(())
        }
        Err(e) => Err(e).context(SetupExecSnafu),
    }
}

async fn server_supports_generated_column_publication(
    client: &tokio_postgres::Client,
) -> Result<bool> {
    let version: i32 = client
        .query_one("SELECT current_setting('server_version_num')::int4", &[])
        .await
        .context(SetupExecSnafu)?
        .get(0);
    Ok(version >= PG_18)
}

/// Whether the publication sends stored generated columns
/// (`pg_publication.pubgencols = 's'`, `PostgreSQL` 18+).
async fn publishes_generated_columns(
    client: &tokio_postgres::Client,
    publication_name: &str,
) -> Result<bool> {
    Ok(client
        .query_one(
            "SELECT pubgencols::text = 's' FROM pg_publication WHERE pubname = $1",
            &[&publication_name],
        )
        .await
        .context(SetupExecSnafu)?
        .get(0))
}

/// The generated columns the change stream still omits: all of them unless the
/// publication sends them.
async fn unpublished_generated_columns(
    client: &tokio_postgres::Client,
    publication_name: &str,
    generated_columns: Vec<String>,
) -> Result<Vec<String>> {
    if generated_columns.is_empty()
        || (server_supports_generated_column_publication(client).await?
            && publishes_generated_columns(client, publication_name).await?)
    {
        return Ok(Vec::new());
    }
    Ok(generated_columns)
}

/// Ensure an existing publication publishes partitioned-table changes under the
/// root (parent) relation. `CREATE PUBLICATION` sets this for publications we
/// create; this repairs a publication created without it by an older Spice
/// build or a DBA. It is a no-op once the option is set, and harmless for
/// publications carrying only regular tables.
///
/// The `ALTER` requires ownership of the publication. When Spice does not own a
/// pre-created publication the alter is skipped with a warning rather than
/// failing setup: leaving `publish_via_partition_root` off is only a problem
/// for partitioned source tables, so a non-owner with regular tables keeps
/// working exactly as before.
///
/// Two replicas can both find the option off and run the `ALTER` at once. The
/// one that loses fails with `tuple concurrently updated` (SQLSTATE XX000)
/// rather than waiting and succeeding; it re-reads the option and accepts the
/// other replica's update only when the option is now set.
async fn ensure_publish_via_partition_root(
    client: &tokio_postgres::Client,
    publication_name: &str,
) -> Result<()> {
    if publishes_via_partition_root(client, publication_name).await? {
        return Ok(());
    }

    let stmt = format!(
        "ALTER PUBLICATION {pub} SET (publish_via_partition_root = true)",
        pub = quote_ident(publication_name),
    );
    match client.simple_query(&stmt).await {
        Ok(_) => Ok(()),
        // 42501 insufficient_privilege: a publication Spice does not own.
        // Don't fail setup — only partitioned sources need the option.
        Err(e)
            if e.as_db_error()
                .is_some_and(|db| db.code().code() == "42501") =>
        {
            tracing::warn!(
                publication = %publication_name,
                "Cannot set publish_via_partition_root on a publication Spice \
                 does not own; changes to partitioned source tables may be \
                 dropped. Recreate the publication with \
                 WITH (publish_via_partition_root = true) or grant ownership."
            );
            Ok(())
        }
        Err(e)
            if is_concurrent_catalog_update(&e)
                && publishes_via_partition_root(client, publication_name).await? =>
        {
            Ok(())
        }
        Err(e) => Err(e).context(SetupExecSnafu),
    }
}

/// Whether `publication_name` publishes partitioned-table changes under the
/// root relation (`pg_publication.pubviaroot`).
async fn publishes_via_partition_root(
    client: &tokio_postgres::Client,
    publication_name: &str,
) -> Result<bool> {
    Ok(client
        .query_one(
            "SELECT pubviaroot FROM pg_publication WHERE pubname = $1",
            &[&publication_name],
        )
        .await
        .context(SetupExecSnafu)?
        .get(0))
}

/// Whether `e` is the error a catalog update gets when a concurrent transaction
/// updated the same catalog row first: SQLSTATE XX000 (`internal_error`), which
/// `PostgreSQL` raises for many unrelated faults, so the message is matched too.
fn is_concurrent_catalog_update(e: &tokio_postgres::Error) -> bool {
    e.as_db_error().is_some_and(|db| {
        db.code() == &tokio_postgres::error::SqlState::INTERNAL_ERROR
            && db.message() == "tuple concurrently updated"
    })
}

/// Every table in a publication, as `(schema, table)`. An absent publication
/// yields an empty list.
async fn list_publication_tables(
    client: &tokio_postgres::Client,
    publication_name: &str,
) -> Result<Vec<(String, String)>> {
    let rows = client
        .query(
            "SELECT schemaname, tablename FROM pg_publication_tables WHERE pubname = $1",
            &[&publication_name],
        )
        .await
        .context(SetupExecSnafu)?;
    Ok(rows
        .iter()
        .map(|row| (row.get::<_, String>(0), row.get::<_, String>(1)))
        .collect())
}

/// Whether `publication_name` publishes `schema_name.table_name`, however it
/// includes it — named, `FOR ALL TABLES`, or `FOR TABLES IN SCHEMA`.
async fn publication_has_table(
    client: &tokio_postgres::Client,
    publication_name: &str,
    schema_name: &str,
    table_name: &str,
) -> Result<bool> {
    Ok(client
        .query_one(
            "SELECT EXISTS(SELECT 1 FROM pg_publication_tables \
             WHERE pubname = $1 AND schemaname = $2 AND tablename = $3)",
            &[&publication_name, &schema_name, &table_name],
        )
        .await
        .context(SetupExecSnafu)?
        .get(0))
}

/// What [`remove_table_from_publication`] left the table as.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PublicationRemoval {
    /// The table is not in the publication (or the publication is gone).
    Removed,
    /// The publication includes the table through `FOR ALL TABLES` or
    /// `FOR TABLES IN SCHEMA`, which `ALTER PUBLICATION ... DROP TABLE` cannot
    /// undo, so its changes keep streaming on the slot.
    StillPublished,
}

/// Best-effort removal of a table from a (shared) publication. Used when a
/// member detaches while its initial snapshot is still running: tearing the
/// table out of the publication forces any future rejoin — in-process or after
/// a restart — back through the ADD TABLE + fresh-snapshot path, instead of
/// resuming over an accelerator that is missing base rows. Also used to retire
/// a published table no dataset ever subscribed to.
///
/// "Already absent" outcomes (publication or membership gone) are
/// [`PublicationRemoval::Removed`]. A table the publication includes without
/// naming it is [`PublicationRemoval::StillPublished`]: Postgres refuses the
/// `DROP TABLE` for a `FOR ALL TABLES` publication (55000), and answers a
/// schema publication's with the same 42704 it gives a table that is truly
/// absent — so membership is read back rather than inferred from the error.
pub async fn remove_table_from_publication(
    params: &ReplicationParams,
    schema_name: &str,
    table_name: &str,
) -> Result<PublicationRemoval> {
    let (client, conn_task) = connect_setup(params).await?;
    let outcome = async {
        let publishes_all_tables = client
            .query_opt(
                "SELECT puballtables FROM pg_publication WHERE pubname = $1",
                &[&params.publication_name],
            )
            .await
            .context(SetupExecSnafu)?
            .is_some_and(|row| row.get::<_, bool>(0));
        if publishes_all_tables {
            return Ok(PublicationRemoval::StillPublished);
        }
        let stmt = format!(
            "ALTER PUBLICATION {pub} DROP TABLE {schema}.{table}",
            pub = quote_ident(&params.publication_name),
            schema = quote_ident(schema_name),
            table = quote_ident(table_name),
        );
        match client.simple_query(&stmt).await {
            Ok(_) => {}
            // 42704 undefined_object: table is not a named member; 42P01
            // undefined_table: the publication (or table) no longer exists.
            // Whether it is still published is read back below.
            Err(e)
                if e.as_db_error()
                    .is_some_and(|db| matches!(db.code().code(), "42704" | "42P01")) => {}
            Err(e) => return Err(e).context(SetupExecSnafu),
        }
        let still_published =
            publication_has_table(&client, &params.publication_name, schema_name, table_name)
                .await?;
        Ok(if still_published {
            PublicationRemoval::StillPublished
        } else {
            PublicationRemoval::Removed
        })
    }
    .await;
    drop(client);
    let _ = conn_task.await;
    outcome
}

/// The unique index on `pg_publication.pubname`. A `CREATE PUBLICATION` that
/// loses a race to a concurrent one for the same name fails on this index.
const PUBLICATION_NAME_INDEX: &str = "pg_publication_pubname_index";

/// Like [`ignore_duplicate_object`], for `CREATE PUBLICATION`: `Ok(None)` when
/// the publication already exists, however `PostgreSQL` reports it.
///
/// A name that exists by the time the statement looks for it is SQLSTATE
/// 42710. A name a concurrent transaction is inserting at the same moment is
/// caught by the catalog's unique index instead: the statement waits for that
/// transaction and, once it commits, fails with SQLSTATE 23505 (`unique_violation`)
/// on [`PUBLICATION_NAME_INDEX`]. The publication exists in both cases. Any
/// other unique violation is still an error.
fn ignore_existing_publication<T>(
    res: std::result::Result<T, tokio_postgres::Error>,
) -> Result<Option<T>> {
    match res {
        Err(e) if is_publication_name_race(&e) => Ok(None),
        res => ignore_duplicate_object(res),
    }
}

/// Whether `e` is the unique violation a `CREATE PUBLICATION` gets when it
/// loses a race to a concurrent one for the same name.
fn is_publication_name_race(e: &tokio_postgres::Error) -> bool {
    e.as_db_error().is_some_and(|db| {
        db.code() == &tokio_postgres::error::SqlState::UNIQUE_VIOLATION
            && db.constraint() == Some(PUBLICATION_NAME_INDEX)
    })
}

/// Treats a `duplicate_object` SQLSTATE (42710) as success — some replica beat
/// us to the publication/ALTER. Any other Postgres error is surfaced through
/// `SetupExecSnafu`.
fn ignore_duplicate_object<T>(
    res: std::result::Result<T, tokio_postgres::Error>,
) -> Result<Option<T>> {
    match res {
        Ok(v) => Ok(Some(v)),
        Err(e) => {
            if e.as_db_error()
                .is_some_and(|db| db.code().code() == "42710")
            {
                Ok(None)
            } else {
                Err(e).context(SetupExecSnafu)
            }
        }
    }
}

/// The earliest LSN a slot can still stream from: its `restart_lsn`.
///
/// This is the authority on whether a gap is fillable. `confirmed_flush_lsn`
/// says how far a consumer acknowledged; `restart_lsn` says how far back the
/// server still holds WAL *for this slot*, and it is what `START_REPLICATION`
/// can be asked to resume from. A recorded watermark older than this is a gap no
/// stream can supply.
///
/// `Ok(None)` means the slot cannot be shown to reach *any* previously recorded
/// position, so a caller comparing against a watermark must treat it as an
/// unfillable gap. Two catalog states produce it:
///
///   * the slot does not exist — the widest possible gap; and
///   * the slot exists with a NULL `restart_lsn`, i.e. it was just created and
///     has never streamed. Its WAL reservation begins at its *creation point*,
///     which is later than anything a previous run could have recorded — so it
///     supplies nothing a watermark refers to.
///
/// That second case is easy to get backwards. Reporting it as `Some(0)` reads as
/// "reserved from the beginning of time, so it can supply anything", which
/// inverts the decision precisely when the slot was recreated after being
/// dropped — the case gap detection exists for.
pub async fn read_slot_restart_lsn(
    client: &tokio_postgres::Client,
    slot_name: &str,
) -> Result<Option<u64>> {
    let row = client
        .query_opt(
            "SELECT restart_lsn::text FROM pg_catalog.pg_replication_slots WHERE slot_name = $1",
            &[&slot_name],
        )
        .await
        .context(SetupExecSnafu)?;
    let Some(row) = row else {
        return Ok(None);
    };
    match row.get::<_, Option<String>>(0) {
        Some(lsn) => Ok(Some(parse_lsn(&lsn)?)),
        None => Ok(None),
    }
}

/// Look up an existing slot's `confirmed_flush_lsn`.
///
/// Returns:
/// - `Ok(None)` if no slot exists with that name — caller should create one.
/// - `Ok(Some(0))` if the slot exists but its catalog `confirmed_flush_lsn`
///   is NULL (brand-new slot before the first keepalive). This is rare but
///   valid; 0 is pgwire-replication's "server decides" sentinel so downstream
///   behavior is preserved.
/// - `Ok(Some(lsn))` with the catalog's LSN on the normal resume path.
async fn read_slot_confirmed_flush(
    client: &tokio_postgres::Client,
    slot_name: &str,
) -> Result<Option<u64>> {
    let row = client
        .query_opt(
            "SELECT confirmed_flush_lsn::text \
             FROM pg_replication_slots \
             WHERE slot_name = $1",
            &[&slot_name],
        )
        .await
        .context(SetupExecSnafu)?;
    let Some(row) = row else {
        return Ok(None);
    };
    let lsn_str: Option<String> = row.get(0);
    match lsn_str {
        Some(s) => Ok(Some(parse_lsn(&s)?)),
        None => Ok(Some(0)),
    }
}

/// Executes `CREATE_REPLICATION_SLOT` via a regular SQL function call rather
/// than the replication-connection command because we want the snapshot and
/// LSN to be usable from a normal (non-replication) connection afterwards for
/// the initial snapshot query.
///
/// The slot is always durable, which is a consequence of creating it here. A
/// temporary slot is owned by the session that creates it, and this is the
/// setup connection, which closes before the replication connection issues
/// `START_REPLICATION` — Postgres would drop the slot in between, leaving
/// nothing to attach to. Supporting a temporary slot would mean creating it
/// over the replication protocol (`CREATE_REPLICATION_SLOT … TEMPORARY`),
/// recreating it on every reconnect, and re-snapshotting every member each
/// time, since a session-scoped slot does not survive a transient blip.
///
/// Returns (`consistent_lsn`, `snapshot_name`).
async fn create_logical_slot(
    client: &tokio_postgres::Client,
    slot_name: &str,
) -> Result<(u64, String)> {
    /// Bound as the `temporary` argument below.
    const DURABLE_SLOT: bool = false;

    // `pg_create_logical_replication_slot(...)` has long returned
    // `(slot_name, lsn)` via SQL, and this query relies only on that stable
    // shape. The limitation here is not the returned columns but that the SQL
    // function path does not give us the equivalent of replication-protocol
    // `EXPORT_SNAPSHOT` for bootstrapping from an exported snapshot. We
    // capture the LSN as the starting position and use a REPEATABLE READ
    // transaction for the initial snapshot instead, which keeps this path
    // usable from a normal connection.
    let row = client
        .query_one(
            "SELECT slot_name, lsn::text FROM pg_create_logical_replication_slot($1, 'pgoutput', $2)",
            &[&slot_name, &DURABLE_SLOT],
        )
        .await
        .map_err(|e| {
            // SQLSTATE 55000 (object_not_in_prerequisite_state) is returned by Postgres when
            // wal_level is not 'logical'. Surface a clear, actionable message instead of the
            // raw "logical replication not enabled" Postgres error.
            if e.as_db_error()
                .is_some_and(|db| db.code().code() == "55000")
            {
                return super::Error::LogicalReplicationNotEnabled;
            }
            super::Error::SetupExec { source: e }
        })?;

    let lsn_str: String = row.get(1);
    let consistent_lsn = parse_lsn(&lsn_str)?;

    // Use the LSN itself as a pseudo-snapshot-name — it's unused downstream when
    // we do REPEATABLE READ bootstrap rather than SET TRANSACTION SNAPSHOT.
    Ok((consistent_lsn, lsn_str))
}

/// Total time [`drop_slot_after_shutdown`] will spend waiting for the server to
/// mark a just-released slot inactive. `PostgreSQL` clears the flag within
/// milliseconds of the walsender exiting; this only covers scheduling jitter,
/// and is deliberately short so a slow or unreachable source cannot stall a
/// graceful shutdown.
const DROP_SLOT_BUDGET: std::time::Duration = std::time::Duration::from_secs(5);
/// How long to wait for the setup connection used to drop the slot. Separate
/// from [`DROP_SLOT_BUDGET`], which only covers the retry loop *after* a
/// connection exists; without this an unreachable source would stall shutdown
/// for the OS connect timeout.
const DROP_SLOT_CONNECT_BUDGET: std::time::Duration = std::time::Duration::from_secs(5);
/// How often to retry the drop while the server still reports the slot active.
const DROP_SLOT_POLL_INTERVAL: std::time::Duration = std::time::Duration::from_millis(250);
/// SQLSTATE `55006` (`object_in_use`) — the slot is still marked active because
/// the walsender we just disconnected has not fully exited yet.
const SQLSTATE_OBJECT_IN_USE: &str = "55006";
/// SQLSTATE `42704` (`undefined_object`) — the slot is already gone.
const SQLSTATE_UNDEFINED_OBJECT: &str = "42704";

/// Drop `params.slot_name` on graceful shutdown, for a stream whose accelerator
/// does not survive a restart (see [`ReplicationParams::ephemeral_accelerator`]).
///
/// Such a slot has no resume value — the accelerator boots empty and re-snapshots
/// — but left behind it keeps pinning WAL on the source for as long as Spice is
/// down. Dropping it releases that WAL immediately.
///
/// Best-effort by construction: shutdown must not block on the source, and a slot
/// that survives (ungraceful exit, unreachable server, insufficient privilege)
/// costs only retained WAL, never correctness — the next start re-snapshots
/// either way. Every failure is therefore logged, not propagated.
///
/// Bounded end to end: [`DROP_SLOT_CONNECT_BUDGET`] caps establishing the
/// connection and [`DROP_SLOT_BUDGET`] caps the retry loop after it, so an
/// unreachable source delays shutdown by at most their sum. Bounding only the
/// retries would leave the connect itself free to hang for the OS timeout —
/// exactly the case where the source is gone and this cleanup matters least.
///
/// Call only *after* the replication connection has been closed; `PostgreSQL`
/// refuses to drop a slot an active walsender still holds.
pub async fn drop_slot_after_shutdown(params: &ReplicationParams) {
    // Bound the connect explicitly. Everything below is governed by
    // `DROP_SLOT_BUDGET`, but that budget only starts once a connection exists —
    // and a source that is unreachable at shutdown (the very case in which this
    // cleanup matters least) would otherwise hang here for the OS connect
    // timeout, blocking the pump's exit. Shutdown must never wait on the source.
    let connected = tokio::time::timeout(DROP_SLOT_CONNECT_BUDGET, connect_setup(params)).await;
    let (client, connection_task) = match connected {
        Ok(Ok(pair)) => pair,
        Ok(Err(e)) => {
            tracing::warn!(
                slot = %params.slot_name,
                "could not connect to drop the replication slot on shutdown; it will keep retaining WAL on the source until dropped manually: {e}"
            );
            return;
        }
        Err(_) => {
            tracing::warn!(
                slot = %params.slot_name,
                "timed out after {}s connecting to drop the replication slot on shutdown; it will keep retaining WAL on the source until dropped manually (DROP: `SELECT pg_drop_replication_slot('{}')`)",
                DROP_SLOT_CONNECT_BUDGET.as_secs(),
                params.slot_name,
            );
            return;
        }
    };

    let deadline = tokio::time::Instant::now() + DROP_SLOT_BUDGET;
    loop {
        let Err(error) = client
            .execute("SELECT pg_drop_replication_slot($1)", &[&params.slot_name])
            .await
        else {
            tracing::info!(
                slot = %params.slot_name,
                "dropped the replication slot on shutdown (non-persistent accelerator; the slot has no resume value and would otherwise retain WAL on the source)"
            );
            break;
        };

        match error.as_db_error().map(|db| db.code().code()) {
            // Already gone — a concurrent drop raced us.
            Some(SQLSTATE_UNDEFINED_OBJECT) => break,
            // The walsender has not finished exiting; retry within the budget.
            Some(SQLSTATE_OBJECT_IN_USE) if tokio::time::Instant::now() < deadline => {
                tokio::time::sleep(DROP_SLOT_POLL_INTERVAL).await;
            }
            _ => {
                // `pg_error_detail` rather than `{error}`: tokio_postgres renders
                // a server error as the opaque string "db error", which would
                // leave this line -- the only diagnostic an operator gets for a
                // slot still retaining WAL -- with nothing actionable in it.
                tracing::warn!(
                    slot = %params.slot_name,
                    "could not drop the replication slot on shutdown; it will keep retaining WAL on the source until dropped manually (DROP: `SELECT pg_drop_replication_slot('{}')`): {}",
                    params.slot_name,
                    super::pg_error_detail(&error),
                );
                break;
            }
        }
    }

    drop(client);
    connection_task.abort();
}

/// Parses a Postgres LSN string like "16/B374D848" into a u64.
/// Errors on malformed input rather than defaulting to 0, because 0 is also
/// the "server decides" sentinel downstream — silently coercing invalid input
/// would change the replication start position.
pub fn parse_lsn(s: &str) -> Result<u64> {
    let (hi_str, lo_str) = s
        .split_once('/')
        .ok_or_else(|| super::Error::InvalidLsn { lsn: s.to_string() })?;
    let hi = u64::from_str_radix(hi_str, 16)
        .map_err(|_| super::Error::InvalidLsn { lsn: s.to_string() })?;
    let lo = u64::from_str_radix(lo_str, 16)
        .map_err(|_| super::Error::InvalidLsn { lsn: s.to_string() })?;
    Ok((hi << 32) | lo)
}

// Keep an infallible helper for the tests that previously relied on `.unwrap_or(0)`
// semantics. Inline in tests only — prefer `parse_lsn` at call sites.
#[cfg(test)]
fn parse_lsn_or_zero(s: &str) -> u64 {
    parse_lsn(s).unwrap_or(0)
}

#[must_use]
pub fn format_lsn(lsn: u64) -> String {
    // Postgres LSN strings are intentionally "high32/low32" in hex, so truncating
    // the low 32 bits is exactly what we want here.
    #[expect(
        clippy::cast_possible_truncation,
        reason = "intentional: Postgres LSN format separates the low 32 bits"
    )]
    let low = lsn as u32;
    format!("{high:X}/{low:X}", high = lsn >> 32)
}

/// Minimal identifier quoting: double-quote and escape any embedded quotes.
/// Callers should already have passed identifiers through `sanitize`, but this
/// is belt-and-braces.
fn quote_ident(ident: &str) -> String {
    let escaped = ident.replace('"', "\"\"");
    format!("\"{escaped}\"")
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A slot dropped by an operator and one the server invalidated need different
    /// fixes, so the line that explains the replacement must not describe one as the
    /// other — and must not name a cause it never observed.
    #[test]
    fn the_replacement_names_the_cause_it_actually_observed() {
        let (cause, advice) = RefusedSlot::Present {
            wal_status: Some("lost".to_string()),
        }
        .explain();
        assert!(cause.contains("wal_status=lost"), "{cause}");
        assert!(advice.contains("max_slot_wal_keep_size"), "{advice}");

        let (cause, advice) = RefusedSlot::Absent.explain();
        assert!(cause.contains("no longer exists"), "{cause}");
        assert!(
            !cause.contains("invalidated"),
            "a slot someone dropped was not invalidated by the server: {cause}"
        );
        assert!(
            !advice.contains("max_slot_wal_keep_size"),
            "raising WAL retention does not address a slot that was dropped: {advice}"
        );

        // Neither shape may be asserted when the catalog could not be read — and that
        // applies to the *advice* as much as the cause, since each remedy implies a
        // cause and misdirects when it is the wrong one.
        let (cause, advice) = RefusedSlot::Unknown.explain();
        assert!(advice.contains("Either"), "{advice}");
        assert!(advice.contains("max_slot_wal_keep_size"), "{advice}");
        assert!(advice.contains("dropped"), "{advice}");
        assert!(cause.contains("could not be read"), "{cause}");
        assert!(!cause.contains("no longer exists"), "{cause}");
        assert!(!cause.contains("wal_status="), "{cause}");

        // A server too old to report `wal_status` still gets a usable line.
        let (cause, _) = RefusedSlot::Present { wal_status: None }.explain();
        assert!(cause.contains("no wal_status"), "{cause}");
    }

    /// The advance target is bound as `pg_lsn`, so it must round-trip through
    /// the exact textual form Postgres accepts.
    /// Setup is retried as a whole, and an attempt that replaced the slot has
    /// already changed the source when it fails. The attempt that follows finds an
    /// ordinary slot, and reporting *its* view would leave the members already
    /// attached on positions the replacement cannot reach, with nothing to rebuild
    /// them.
    #[test]
    fn a_later_attempt_cannot_report_away_what_an_earlier_one_did() {
        let latch = HistoryLatch::new();
        assert_eq!(
            latch.observe(SlotHistory::CreatedFromAbsent),
            SlotHistory::CreatedFromAbsent
        );
        assert_eq!(
            latch.observe(SlotHistory::Kept),
            SlotHistory::CreatedFromAbsent,
            "the slot this attempt found already there is the one the last attempt created"
        );
        assert_eq!(
            latch.observe(SlotHistory::ReplacedInvalidated),
            SlotHistory::ReplacedInvalidated,
            "replacing an invalidated slot outranks creating an absent one"
        );
        assert_eq!(
            latch.observe(SlotHistory::Kept),
            SlotHistory::ReplacedInvalidated
        );
    }

    /// A setup that changed nothing must still report what it found, or every
    /// resume would read as a replacement and rebuild members that are owed their
    /// changes instead (#12609).
    #[test]
    fn a_latch_no_attempt_wrote_reports_the_attempts_own_outcome() {
        assert_eq!(
            HistoryLatch::new().observe(SlotHistory::Kept),
            SlotHistory::Kept
        );
        assert_eq!(
            HistoryLatch::new().observe(SlotHistory::FastForwarded),
            SlotHistory::FastForwarded
        );
    }

    #[test]
    fn advance_target_renders_as_a_pg_lsn_literal() {
        let target = parse_lsn("1B/4E300F8").expect("parse");
        assert_eq!(format_lsn(target), "1B/4E300F8");
    }

    #[test]
    fn lsn_round_trip() {
        assert_eq!(parse_lsn("0/0").expect("parse"), 0);
        assert_eq!(
            parse_lsn("16/B374D848").expect("parse"),
            (0x16u64 << 32) | 0xB374_D848
        );
        assert_eq!(format_lsn((0x16u64 << 32) | 0xB374_D848), "16/B374D848");
    }

    #[test]
    fn parse_lsn_rejects_malformed() {
        assert!(matches!(
            parse_lsn("not-an-lsn"),
            Err(super::super::Error::InvalidLsn { .. })
        ));
        assert!(matches!(
            parse_lsn("16ZZ/00"),
            Err(super::super::Error::InvalidLsn { .. })
        ));
        // Missing slash.
        assert!(matches!(
            parse_lsn("16B374D848"),
            Err(super::super::Error::InvalidLsn { .. })
        ));
    }

    // `parse_lsn_or_zero` exists for one test-only call site; silence dead-code
    // warning by exercising it here.
    #[test]
    fn parse_lsn_or_zero_fallback() {
        assert_eq!(parse_lsn_or_zero("not-an-lsn"), 0);
        assert_eq!(parse_lsn_or_zero("16/1"), (0x16u64 << 32) | 0x1);
    }

    #[test]
    fn quote_ident_escapes_quotes() {
        assert_eq!(quote_ident("users"), "\"users\"");
        assert_eq!(quote_ident("we\"ird"), "\"we\"\"ird\"");
    }
}
