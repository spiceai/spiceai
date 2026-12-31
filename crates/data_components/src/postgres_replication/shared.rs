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

//! Share one Postgres replication slot across multiple `refresh_mode: changes`
//! datasets.
//!
//! Each logical replication slot runs its own walsender + decoder over the
//! entire WAL stream on the source server (publication filters apply
//! *post*-decode), and Postgres defaults to `max_replication_slots = 10`.
//! Deployments that CDC-mirror several small tables from one database — e.g.
//! a Spice Cloud per-customer cluster mirroring ~6 control tables — would
//! otherwise burn one slot + one decoder per table.
//!
//! Sharing is implicit: when a dataset names its slot explicitly
//! (`pg_replication_slot`), all datasets on the same
//! `(host, port, database, user, slot)` join a single *shared source* — one
//! replication connection, one slot, one publication covering every member
//! table, with decoded changes routed by `(schema, table)` to each member's
//! accelerator sink. A slot named by only one dataset degenerates to the
//! per-dataset behavior (single member). Datasets without an explicit slot
//! keep their dedicated per-dataset stream and generated slot name.
//!
//! # Consistency model
//!
//! Identical to the per-dataset path: at-least-once across the snapshot/WAL
//! boundary, made convergent by PK-based upsert (`on_conflict: upsert`).
//! A member takes an initial snapshot when the slot was created fresh in this
//! process, or when its table was newly added to the shared publication
//! (late-added dataset). pgoutput decodes with a historic catalog, so a
//! table's WAL on the slot begins at the `ALTER PUBLICATION ... ADD TABLE`
//! commit; the snapshot (taken after the ALTER) covers everything before it
//! and the overlap replays idempotently.
//!
//! While a member snapshots, the pump routes nothing at it (so a long
//! snapshot never back-pressures the other members through the bounded
//! channel); its ack floor is held at the join LSN instead. On clean snapshot
//! completion the pump reconnects from the held floor and *promotes* the
//! member at connect time — only a connection that provably starts at or
//! below a member's floor makes it routable and creditable, which closes the
//! window where changes decoded before the reconnect could be acknowledged
//! past an unrouted member. A snapshot that fails leaves an accelerator
//! missing base rows WAL can never provide, so a mid-snapshot detach removes
//! the table from the publication (best-effort), forcing any rejoin back
//! through the fresh-snapshot path.
//!
//! # Ack / WAL-retention model
//!
//! `confirmed_flush_lsn` is per-slot, so the shared slot acknowledges the
//! *minimum* durably-applied LSN across all members ([`AckTable`]). Members
//! with no traffic are credited forward on keepalives/commits whenever they
//! have no in-flight envelopes. A stalled or failed member therefore pins WAL
//! retention for the whole slot **by design** — acking past it would lose its
//! changes permanently. The detached state is observable directly via the
//! `dataset_postgres_replication_member_attached` gauge (1 attached / 0 detached)
//! and an ERROR log on a stalling detach; the resulting WAL growth also shows on
//! `dataset_postgres_replication_lag_bytes` (which, on a shared slot, grows for
//! the *surviving* members whose ack floor is pinned by the detached one — the
//! member gauge is the unambiguous signal for *which* dataset stalled).
//! Restarting spiced (or the member rejoining) heals it by replaying from the
//! held LSN, which every member applies idempotently.
//!
//! # Backpressure vs. server liveness
//!
//! Committed changes reach a member through two coalescing stages, both folding
//! raw pgoutput-message chunks without decoding a tuple:
//!
//! 1. The pump briefly holds one unpublished envelope **per member**
//!    ([`EagerHold`]) and folds consecutive commits for that table into it, until
//!    the eager row limit fills it or [`DEFAULT_MAX_ENVELOPE_AGE`] elapses from
//!    the *first* commit it absorbed. The age bound is what keeps a low-traffic
//!    table from being held indefinitely.
//! 2. Publishing appends to the member's bounded coalescing mailbox, folding into
//!    the unclaimed incoming tail with no age limit — a stalled sink therefore
//!    collapses envelopes rather than multiplying them. The receiver atomically
//!    swaps the published vector and drains it without pump involvement.
//!
//! The two stages are deliberately asymmetric. Stage 1 is the throughput lever
//! and carries the working limits; stage 2 only engages once a member's sink has
//! stopped draining, so its bounds
//! ([`DEFAULT_MAX_BACKPRESSURE_ROWS_PER_ENVELOPE`],
//! [`DEFAULT_MAX_MAILBOX_BYTES`]) ship low — enough to blunt a transient stall
//! without letting buffered memory drift far above what stage 1 already implies.
//! Once the mailbox can neither merge nor admit, `deliver_commit` backpressures
//! the pump, which stops it calling `client.recv()` and lets events pile up in
//! the `pgwire_replication` worker's channel. The worker keeps emitting standby
//! status feedback on `status_interval`, so Postgres never hits
//! `wal_sender_timeout`.
//!
//! Observability, per member:
//! `..._member_envelopes_delivered_total` against `..._wal_transactions_total`
//! gives the coalescing factor the accelerator's apply loop sees;
//! `..._envelope_{eager,mailbox}_merges_total` attribute it between the stages;
//! and `..._member_mailbox_coalesce_limited_total` reports when stage 2's low
//! bounds are what refused a fold — a flat zero means they never bind, a rising
//! value is the evidence for raising them.
//!
//! The pump-side [`MEMBER_SEND_STALL_WARN`] loop is therefore for
//! observability and shutdown responsiveness, not server-side liveness.
//!
//! # Lifecycle
//!
//! - A member whose receiver is dropped (dataset removed, sink task died) is
//!   detached: routing stops, but its ack floor is held (see above).
//! - A member rejoining in-process reuses its held floor and triggers a pump
//!   reconnect; Postgres resumes from `confirmed_flush_lsn`, replaying the gap
//!   to everyone (idempotent).
//! - Fatal errors (auth, decode, slot dropped) are broadcast to all members.
//! - The pump exits and deregisters once every member has detached; a later
//!   subscriber starts a fresh pump that resumes from the slot.
//! - *Not yet attached* is the same situation as detached and gets the same
//!   hold. On a resuming slot the first member to attach reserves a floor at
//!   the slot's resume LSN for every published table with no member, so a
//!   dataset that joins later is not seated at a position a slot-mate was
//!   credited to — above changes it never consumed (#12609). Its member takes
//!   the hold over on registration. A hold nothing claims within
//!   the configured unclaimed-reservation grace (a table left in the publication by a
//!   removed dataset) would pin WAL forever, so the table is dropped from the
//!   publication — which is what makes releasing its floor safe — and logged at
//!   ERROR. A publication that cannot drop it (`FOR ALL TABLES`, `FOR TABLES IN
//!   SCHEMA`) has its hold released anyway, logged at WARN: a dataset that joins
//!   the table later is rebuilt from the source, since the slot has acknowledged
//!   past anything it recorded.

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, AtomicU8, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, LazyLock, Mutex, PoisonError, RwLock};

use arrow::datatypes::SchemaRef;
use async_trait::async_trait;
use futures::{Stream, StreamExt, stream, task::AtomicWaker};
use parking_lot::Mutex as ParkingMutex;
use pgwire_replication::{Lsn, ReplicationClient, ReplicationEvent, TryRecvEvent};
use tokio::sync::Notify;

use bytes::Bytes;

use super::{
    AppliedLsn, AppliedLsnStore, Error, ReplicationMetricsCollector, ReplicationStreamInput,
    Result, SchemaEvolutionPolicy, XidRegistry, bootstrap, changes::PgChangeRows, client,
    config::ReplicationParams, pgoutput, resilience, retention,
    schema_evolution::RelationSchemaTracker, slot,
};
use rustc_hash::FxHashMap;

use crate::cdc::{
    ChangeEnvelope, ChangeRows, ChangesStream, CommitChange, CommitError, StreamError,
};
use crate::postgres_replication::pgoutput::RelationId;

/// A resolved route for one relation, cached at `Relation` time. Bundling the
/// member handle with its ack slot keeps the hot per-commit ack path
/// (`already_committed` / `deliver` / committer construction) off the
/// [`AckTable`] lock entirely — a pointer clone, no key hash or map lookup.
struct Route {
    key: MemberKey,
    member: Arc<MemberHandle>,
    slot: Arc<AckSlot>,
    /// The member's *current* working schema: its registered schema plus any
    /// mid-stream widening adopted by the per-member [`RelationSchemaTracker`]
    /// (see [`handle_relation`]). Under [`SchemaEvolutionPolicy::Block`] this is
    /// just the registered `member.schema`. `deliver_commit` builds each
    /// `PgChangeRows` against this so an adopted column reaches the accelerator.
    working_schema: SchemaRef,
}

/// Per-connection routing table: relation id -> resolved [`Route`]. `FxHashMap`
/// (not the `SipHash` default) since the keys are trusted internal relation ids
/// and this is on the per-event pump hot path — a `u32` `FxHash` is ~1-2ns vs
/// `SipHash`'s ~10-20ns, and bit-mixing keeps `hashbrown`'s SIMD filter
/// effective (unlike an identity `nohash`, whose zero high bits defeat it as the
/// map grows).
type RouteMap = FxHashMap<RelationId, Route>;

/// Per-transaction buffer of raw pgoutput change bytes, keyed by relation id.
/// `FxHashMap` for the same hot-path reason as [`RouteMap`].
type TxnBuffer = FxHashMap<RelationId, Vec<Bytes>>;

/// Pump-local, per-member schema-evolution state. Held in a map that PERSISTS
/// across reconnects (see `run_pump`, matching the former dedicated path): an
/// adopted mid-stream column add / lossless widening must survive a transient
/// disconnect, or the first `Relation` after reconnect (a tracker "first
/// observation") would fail to re-adopt it and silently drop the column's
/// values. A removed member's entry is cleared in [`handle_relation`].
#[derive(Default)]
struct MemberSchemaState {
    /// Adopts mid-stream widening under a non-[`SchemaEvolutionPolicy::Block`]
    /// policy; `None` under `Block`, where the working schema is fixed.
    tracker: Option<RelationSchemaTracker>,
    /// `Block`-mode observability only: the source column set last seen, so a
    /// mid-stream column add is warned about exactly once (under `Block` the
    /// new column is dropped because the working schema stays fixed).
    known_columns: Option<HashSet<String>>,
    /// The member registration this state was seeded from. Because the state
    /// persists across reconnects and is keyed only by source `(schema, table)`,
    /// a detach + re-subscribe for the same table with a *different* registered
    /// schema / policy / primary keys (e.g. a config reload while the shared
    /// pump keeps running) would otherwise reuse a tracker built on stale
    /// assumptions and mis-shape the `ChangeBatch`. [`handle_relation`] rebuilds
    /// the state whenever this no longer matches the current member.
    seed: Option<MemberSeed>,
}

/// Fingerprint of the member registration a [`MemberSchemaState`] was built for.
struct MemberSeed {
    dataset_name: String,
    schema: SchemaRef,
    policy: SchemaEvolutionPolicy,
    primary_keys: Vec<String>,
}

impl MemberSeed {
    fn of(member: &MemberHandle) -> Self {
        Self {
            dataset_name: member.dataset_name.clone(),
            schema: Arc::clone(&member.schema),
            policy: member.policy,
            primary_keys: member.primary_keys.clone(),
        }
    }

    fn matches(&self, member: &MemberHandle) -> bool {
        // `dataset_name` is included so a rename (same source table + schema)
        // rebuilds the tracker — it embeds the dataset name in its warnings, so a
        // reused tracker would misattribute schema-evolution logs to the old name.
        self.dataset_name == member.dataset_name
            && self.policy == member.policy
            && self.primary_keys == member.primary_keys
            && self.schema == member.schema
    }
}

/// Pump-local map of per-member schema state, keyed like [`RouteMap`].
type MemberSchemaStates = FxHashMap<MemberKey, MemberSchemaState>;

/// Default bounded per-member mailbox depth (envelopes), overridable via
/// `pg_replication_member_channel_capacity`
/// ([`ReplicationParams::member_channel_capacity`]). When one member's sink
/// stops draining, compatible source transactions continue coalescing into the
/// newest envelope. The pump blocks only when the mailbox can neither merge nor
/// admit another envelope. Bounded memory is preferred over unbounded buffering
/// behind a stalled sink.
pub const DEFAULT_MEMBER_CHANNEL_CAPACITY: usize = 1024;

/// Maximum time the pump holds an unpublished raw envelope for eager
/// coalescing, measured from the first source transaction it contains.
const DEFAULT_MAX_ENVELOPE_AGE: std::time::Duration = std::time::Duration::from_millis(10);
const MAX_MAX_ENVELOPE_AGE_MS: u64 = 60_000;

/// Output-row limit for the pump's eager hold: how large one envelope may grow
/// before it is published. A single source transaction may exceed it and is
/// still admitted intact; the limit only prevents folding in another.
const DEFAULT_MAX_ROWS_PER_ENVELOPE: usize = 8_192;
const MAX_MAX_ROWS_PER_ENVELOPE: usize = 1_048_576;

/// Row limit for mailbox-tail folding — deliberately a quarter of the eager
/// limit.
///
/// Mailbox folding is a back-pressure absorber, not a throughput lever: it only
/// engages once a member's sink has stopped draining, and measurement shows the
/// eager hold already collapses envelopes ~46x before anything reaches the
/// mailbox. So the default is set low enough to blunt a transient stall while
/// keeping buffered memory close to what the eager stage alone implies, and
/// `member_mailbox_coalesce_limited_total` reports when the bound actually binds
/// — that counter, not a guess, is the signal to raise it.
const DEFAULT_MAX_BACKPRESSURE_ROWS_PER_ENVELOPE: usize = 2_048;

/// Ceiling on the estimated Arrow bytes one member's mailbox may hold across
/// every buffered envelope (see [`MemberMailbox::buffered_bytes`]).
///
/// Two effects make an item count alone a poor memory bound. The eager hold
/// already puts tens of transactions in each queued envelope, so `max_items`
/// envelopes is tens of times more data than the one-transaction-per-envelope
/// shape it was sized for; and tail folding only ever targets the newest
/// unclaimed envelope, so a stalled sink fills each of `max_items` envelopes to
/// the row limit in turn. This budget bounds both, and is set to the same order
/// as the eager stage's natural footprint at measured transaction shapes rather
/// than to the accelerator's much larger `max_coalesced_bytes`. Raise it only
/// against evidence from `member_mailbox_coalesce_limited_total`.
const DEFAULT_MAX_MAILBOX_BYTES: usize = 32 * 1024 * 1024;
const MAX_MAX_MAILBOX_BYTES: usize = 8 * 1024 * 1024 * 1024;

#[derive(Clone, Copy)]
struct CoalescingLimits {
    max_envelope_age: std::time::Duration,
    eager_max_rows: usize,
    backpressure_max_rows: usize,
    max_mailbox_bytes: usize,
}

/// Process-wide coalescing limits, read once from the environment.
///
/// These are operator escape hatches for the shared pump's internal batching, not
/// dataset configuration — nothing about a Spicepod should need to name them, and
/// the defaults are what every deployment runs:
///
/// - `SPICE_POSTGRES_CDC_MAX_ENVELOPE_AGE_MS` (10, max 60000) — how long the pump
///   may hold a member's envelope open. `0` publishes every commit straight
///   through, disabling stage 1 entirely.
/// - `SPICE_POSTGRES_CDC_MAX_ROWS_PER_ENVELOPE` (8192, max 1048576) — rows at
///   which a held envelope is published.
/// - `SPICE_POSTGRES_CDC_MAX_BACKPRESSURE_ROWS_PER_ENVELOPE` (2048, max 1048576) —
///   rows at which mailbox-tail folding seals an envelope.
/// - `SPICE_POSTGRES_CDC_MAX_MAILBOX_BYTES` (32 MiB, max 8 GiB) — estimated Arrow
///   bytes one member's mailbox may hold in total.
///
/// The last two are the stage-2 bounds and ship low on purpose; raise them
/// against `..._member_mailbox_coalesce_limited_total`, not on a guess.
static COALESCING_LIMITS: LazyLock<CoalescingLimits> = LazyLock::new(|| CoalescingLimits {
    max_envelope_age: std::time::Duration::from_millis(env_u64_in_range(
        "SPICE_POSTGRES_CDC_MAX_ENVELOPE_AGE_MS",
        u64::try_from(DEFAULT_MAX_ENVELOPE_AGE.as_millis()).unwrap_or(10),
        MAX_MAX_ENVELOPE_AGE_MS,
    )),
    eager_max_rows: env_usize_in_range(
        "SPICE_POSTGRES_CDC_MAX_ROWS_PER_ENVELOPE",
        DEFAULT_MAX_ROWS_PER_ENVELOPE,
        MAX_MAX_ROWS_PER_ENVELOPE,
    ),
    backpressure_max_rows: env_usize_in_range(
        "SPICE_POSTGRES_CDC_MAX_BACKPRESSURE_ROWS_PER_ENVELOPE",
        DEFAULT_MAX_BACKPRESSURE_ROWS_PER_ENVELOPE,
        MAX_MAX_ROWS_PER_ENVELOPE,
    ),
    max_mailbox_bytes: env_usize_in_range(
        "SPICE_POSTGRES_CDC_MAX_MAILBOX_BYTES",
        DEFAULT_MAX_MAILBOX_BYTES,
        MAX_MAX_MAILBOX_BYTES,
    ),
});

fn env_u64_in_range(name: &'static str, default: u64, max: u64) -> u64 {
    let Ok(raw) = std::env::var(name) else {
        return default;
    };
    match raw.parse::<u64>() {
        Ok(value) if value <= max => value,
        _ => {
            tracing::warn!(
                environment_variable = name,
                value = %raw,
                default,
                max,
                "invalid shared Postgres CDC mailbox setting; using default"
            );
            default
        }
    }
}

fn env_usize_in_range(name: &'static str, default: usize, max: usize) -> usize {
    let Ok(raw) = std::env::var(name) else {
        return default;
    };
    match raw.parse::<usize>() {
        Ok(value) if value > 0 && value <= max => value,
        _ => {
            tracing::warn!(
                environment_variable = name,
                value = %raw,
                default,
                max,
                "invalid shared Postgres CDC mailbox setting; using default"
            );
            default
        }
    }
}

/// Upper bound on how long the pump blocks in `recv()` before re-checking
/// membership (joins, dropped receivers). Idle Postgres servers can go tens
/// of seconds between messages; this keeps membership changes responsive.
const RECV_POLL_INTERVAL: std::time::Duration = std::time::Duration::from_secs(1);

/// How long the shared slot holds its ack floor for a published table whose
/// dataset has not joined (see `SharedSource::install_reservations`) before
/// giving up on it: dropping the table from the publication and releasing the
/// hold. Sized to comfortably cover a runtime loading many datasets — and a
/// catalog that discovers and attaches its members over several refreshes —
/// since expiring a hold early costs that dataset a full re-snapshot.
pub const DEFAULT_UNCLAIMED_RESERVATION_GRACE: std::time::Duration =
    std::time::Duration::from_mins(5);

/// How often idle members' recorded applied positions are carried forward to the
/// slot's acknowledged position (see [`flush_idle_watermarks`]).
///
/// Sized against what it protects rather than against freshness: a graceful shutdown
/// flushes on its way out, so this only bounds how stale a *crash* leaves the record,
/// and a stale record costs one rebuild rather than a wrong resume. Long enough that
/// a slot with many quiet tables writes rarely, short enough that a crash-looping
/// process does not rebuild every table every time.
pub const DEFAULT_WATERMARK_FLUSH_INTERVAL: std::time::Duration =
    std::time::Duration::from_secs(30);

/// Yield to the Tokio scheduler after draining this many buffered events via the
/// non-blocking `try_recv` fast path. Most `handle_decoded` branches (Insert /
/// Update / Delete during a transaction) never reach a real `.await`, so a large
/// buffered transaction would otherwise be processed in a tight loop that never
/// yields — starving other tasks on the worker (including `/health`). The
/// blocking `recv()` path participates in Tokio's cooperative budget and needs
/// no explicit yield; only the sync `try_recv` drain does. Matches Tokio's own
/// coop budget (128) so the cadence is unchanged from the pre-`try_recv` loop.
const DRAIN_YIELD_INTERVAL: usize = 128;

/// How long a single member's committed-change delivery may block the pump
/// before we emit a WARN, bump the stall metric, and re-check for shutdown.
/// Server-side liveness is *not* at risk here — the `pgwire_replication` worker
/// keeps sending standby status feedback while its own channel backs up (see
/// its `send_event`); this bound is purely for observability and to keep the
/// pump's shutdown check responsive while one member's sink is slow.
const MEMBER_SEND_STALL_WARN: std::time::Duration = std::time::Duration::from_secs(5);

/// Identity of a shared replication source. Datasets whose connection params
/// and slot name produce the same key share one pump.
#[derive(Clone, PartialEq, Eq, Hash, Debug)]
struct SourceKey {
    host: String,
    port: u16,
    database: String,
    user: String,
    slot_name: String,
}

impl SourceKey {
    fn from_params(params: &ReplicationParams) -> Self {
        Self {
            host: params.host.clone(),
            port: params.port,
            database: params.database.clone(),
            user: params.user.clone(),
            slot_name: params.slot_name.clone(),
        }
    }
}

/// `(schema, table)` of a member's source table — the routing key for decoded
/// changes.
type MemberKey = (String, String);

static REGISTRY: LazyLock<Mutex<HashMap<SourceKey, Arc<SharedSource>>>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));

/// Lock helper that shrugs off poisoning: every critical section here is a
/// short read-modify-write over plain data, so a panicking peer cannot leave
/// the map in a logically broken state.
fn lock<T>(m: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    m.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Poison-shrugging read/write helpers for the [`AckTable`] `RwLock`, same
/// rationale as [`lock`]: every critical section is a short read-modify-write
/// over plain data behind refcounted slots, so a panicking peer cannot leave the
/// map logically broken.
fn read_lock<T>(m: &RwLock<T>) -> std::sync::RwLockReadGuard<'_, T> {
    m.read().unwrap_or_else(PoisonError::into_inner)
}

fn write_lock<T>(m: &RwLock<T>) -> std::sync::RwLockWriteGuard<'_, T> {
    m.write().unwrap_or_else(PoisonError::into_inner)
}

struct MemberHandle {
    dataset_name: String,
    schema: SchemaRef,
    primary_keys: Vec<String>,
    /// `GENERATED` columns of the member's source table — absent from
    /// pgoutput `Relation` messages by Postgres design; tolerated during
    /// schema validation and applied as NULL.
    generated_columns: Vec<String>,
    /// The source table's column type OIDs read when the member joined
    /// ([`slot::SharedMemberSetup::column_type_oids`]): the baseline the
    /// member's [`RelationSchemaTracker`] diffs the first `Relation` against.
    column_type_oids: HashMap<String, u32>,
    /// The dataset's `on_schema_change` policy. Drives the per-member
    /// [`RelationSchemaTracker`] in [`handle_relation`]: under a non-`Block`
    /// policy a mid-stream source column add / lossless type widening is adopted
    /// into the member's working schema (the runtime apply loop then reconciles
    /// the wider batch against the accelerator). Under `Block` the schema is
    /// fixed and a new source column is validated-then-dropped with a warning.
    policy: SchemaEvolutionPolicy,
    sender: MemberMailboxSender,
    metrics: Arc<ReplicationMetricsCollector>,
    /// Lag-based readiness threshold for this member's dataset. WAL envelopes
    /// and idle keepalive heartbeats are flagged `is_dataset_ready` when their
    /// source-commit time is within this of now, so the dataset becomes Ready
    /// only once it has caught up to the source head.
    ready_lag: std::time::Duration,
    /// Where this member's applied-LSN watermark is recorded. Producers never
    /// write it directly: only [`write_published_positions`] does, serialized by
    /// [`SharedSource::position_write_lock`], which is what keeps concurrent
    /// producers from landing out of order.
    applied_lsn_store: Arc<dyn AppliedLsnStore>,
    /// Wakes the applied-position writer when this member publishes a position.
    watermark_notify: Arc<Notify>,
    /// The dataset's outstanding-write-back-transaction registry — `Some` only for
    /// a durable-write-back dataset, the same `Arc` the connector's delivery path
    /// registers into. When a committed transaction's `xid` is a member of this
    /// registry, [`deliver_commit`] drops that member's changes (the echo of its
    /// own write-back) and acks the commit with a zero-row envelope instead of
    /// applying it. `None` members are never filtered. See
    /// `cdc-echo-drop-xid-design.md`.
    write_back_registry: Option<Arc<XidRegistry>>,
}

/// `LIVE`: the member is attached and routing to it is allowed. Cleared on
/// detach, at which point its `committed` becomes a held floor the shared ack
/// can never pass.
const LIVE: u8 = 0b001;
/// `SNAPSHOTTING`: the member's initial snapshot is still running. Cleared by
/// the snapshot-completion hook; a member that detaches with this still set has
/// an accelerator missing base rows.
const SNAPSHOTTING: u8 = 0b010;
/// `STREAMING`: the pump has (re)connected at or below this member's floor, so
/// it is now routed and creditable. Members are *held* (no routing, never
/// credited, floor pinned) from registration until this promotion: crediting a
/// member before a connection provably covers its gap would acknowledge WAL it
/// never received (changes decoded while it had no route), losing them
/// permanently. See [`AckTable::promote_ready_members`].
const STREAMING: u8 = 0b100;

/// Per-member LSN accounting — one cache-line-isolated slot per member. The
/// consumer commit path (the hot ~5.5M/run write) is a single lock-free atomic
/// advance on the member's own `committed`, never a shared mutex; the pump
/// advances `delivered` (and, for idle members, both — see
/// [`AckTable::credit_idle`]). During streaming both fields advance monotonically,
/// so a torn pair-read across a concurrent writer can only under-observe, never
/// invent a value that was never written. The one non-monotonic step is a
/// deliberate rejoin reset: [`AckTable::register`] lowers `delivered` back to the
/// held `committed` floor, but only under the table write lock while the member
/// is detached (not streaming), so no concurrent pump/committer read races it.
///
/// `#[repr(align(64))]` isolates each member's slot on its own cache line: with
/// up to ~8 members committing on different consumer threads, adjacent
/// `committed` writes would otherwise false-share one line. Load-bearing — do
/// not "clean up".
#[repr(align(64))]
struct AckSlot {
    /// Highest commit LSN durably applied by this member's sink.
    committed: AtomicU64,
    /// Highest commit LSN staged for this member, either in the pump-local eager
    /// coalescer or its mailbox.
    delivered: AtomicU64,
    /// [`LIVE`] | [`SNAPSHOTTING`] | [`STREAMING`] bitflags. Mutated only under
    /// the [`AckTable`] write lock (register/detach/promote/snapshot-finished);
    /// read lock-free everywhere else.
    state: AtomicU8,
    /// Highest LSN *durably recorded* in this member's applied-position store, or
    /// 0 when nothing has been recorded for it yet.
    ///
    /// Set only after a store write succeeds, which is what makes it usable as a
    /// durability gate: both committers that write it are either deferral-gated
    /// (`SharedLsnCommitter`, held until the covering checkpoint is durable) or
    /// deferral-refusing (`SnapshotWatermarkCommitter`, so the snapshot's rows are
    /// durable before its watermark claims them). A non-zero value therefore means
    /// "everything at or below this LSN is durably in the acceleration", which is
    /// the premise [`flush_idle_watermarks`] needs before it may carry the position
    /// forward over an interval that contained nothing to apply.
    ///
    /// Still within the one 64-byte line this type is aligned to (33 of 64 bytes
    /// used), so it adds no false sharing.
    recorded: AtomicU64,
    /// Whether a mid-stream rebuild request is outstanding for this member.
    ///
    /// [`SNAPSHOTTING`] is the *hold*, and two independent things take it: a
    /// member's initial snapshot, and a rebuild requested after the slot was
    /// replaced. One bit cannot say who holds it, so the snapshot's completion hook
    /// would release a hold the rebuild still needs — and a member released early
    /// is credited to the WAL head by [`AckTable::credit_idle`] and then *recorded*
    /// there by [`publish_idle_positions`], for contents its rebuild has not
    /// delivered. This distinguishes the two: while it is set, only the rebuild's
    /// own completion may release the hold.
    rebuild_pending: AtomicBool,
    /// Highest position *proven durable and eligible to record*, published by
    /// whichever producer established it — an envelope commit, a snapshot/rebuild
    /// boundary, or the idle carry-forward sweep — and drained by the single
    /// applied-position writer ([`run_applied_lsn_writer`]).
    ///
    /// Producers advance it with a monotonic max rather than a store, because they
    /// run on different tasks and can publish out of order; taking the max makes
    /// "the furthest position anyone has proven" observable at any instant without
    /// a lock, and makes a late straggler a no-op instead of a regression. Starts at
    /// 0: a position is only ever published by something that has proven it durable,
    /// never by registration.
    pending: AtomicU64,
}

impl AckSlot {
    fn new(at: u64, snapshotting: bool) -> Self {
        Self {
            committed: AtomicU64::new(at),
            delivered: AtomicU64::new(at),
            state: AtomicU8::new(LIVE | if snapshotting { SNAPSHOTTING } else { 0 }),
            recorded: AtomicU64::new(0),
            pending: AtomicU64::new(0),
            rebuild_pending: AtomicBool::new(false),
        }
    }

    /// A floor held for a published table that has no member yet — the same
    /// state a detached member is left in (no [`LIVE`], no [`STREAMING`]), so
    /// it is never routed to and never credited, but its `committed` counts
    /// toward the slot-level floor. See [`AckTable::reserve`].
    fn reserved(at: u64) -> Self {
        Self {
            committed: AtomicU64::new(at),
            delivered: AtomicU64::new(at),
            state: AtomicU8::new(0),
            recorded: AtomicU64::new(0),
            pending: AtomicU64::new(0),
            rebuild_pending: AtomicBool::new(false),
        }
    }

    fn committed(&self) -> u64 {
        self.committed.load(Ordering::Acquire)
    }

    /// How far the slot may be acknowledged on this member's behalf: its committed
    /// floor, but never past the position durably recorded for it once it has one.
    ///
    /// The recorded position is where the next writer resumes, on this process's
    /// restart or on another instance taking the acceleration over. A slot
    /// acknowledged past it holds no record of the changes in between, so the
    /// next writer cannot tell an interval with nothing to apply from changes
    /// acknowledged but never applied, and rebuilds the acceleration from the
    /// source. A member with no recorded position yet (still loading its initial
    /// snapshot, or never recorded) has no resume point to protect, and holds the
    /// slot at its committed floor.
    fn acknowledgeable(&self) -> u64 {
        let committed = self.committed();
        match self.recorded() {
            0 => committed,
            recorded => committed.min(recorded),
        }
    }

    fn delivered(&self) -> u64 {
        self.delivered.load(Ordering::Acquire)
    }

    /// The highest position durably recorded for this member, 0 if none.
    fn recorded(&self) -> u64 {
        self.recorded.load(Ordering::Acquire)
    }

    /// Note that `lsn` is now durably recorded for this member (monotonic). Called
    /// by the writer after a successful store write, and once at attach for a member
    /// resuming on a position a previous process recorded.
    fn note_recorded(&self, lsn: u64) {
        advance_monotonic(&self.recorded, lsn);
    }

    /// The highest position published for recording, 0 if none.
    fn pending(&self) -> u64 {
        self.pending.load(Ordering::Acquire)
    }

    /// Publish `lsn` as proven durable and eligible to record (monotonic). Cheap
    /// enough for the commit path: one atomic max, no I/O and no lock.
    fn note_pending(&self, lsn: u64) {
        advance_monotonic(&self.pending, lsn);
    }

    /// Seat a member resuming on a position a previous process durably recorded
    /// as applied. A recorded position means "everything at or below this LSN is
    /// durably in the acceleration" (see [`Self::recorded`]), which makes it two
    /// things at once:
    ///
    ///   * **recordable** — the idle carry-forward may extend it
    ///     ([`publish_idle_positions`]), hence `note_recorded`/`note_pending`;
    ///   * **the replay-suppression floor** — a reconnect replay must not
    ///     re-deliver anything at or below it ([`Self::already_committed`]),
    ///     hence `committed`/`delivered`.
    ///
    /// Seeding only the first half loses writes for a durable write-back dataset:
    /// its echo registry prunes entries against this same recorded position, so a
    /// crash while the slot's `confirmed_flush_lsn` lags it replays echoes whose
    /// entries are already pruned — re-applied as ordinary changes, they regress
    /// the acceleration to a stale echo image, and the next write-back delivery
    /// then regresses the source too (#13368).
    ///
    /// `committed` before `delivered`, per the torn-read invariant on
    /// [`AckTable::credit_idle`].
    fn seat_recorded(&self, lsn: u64) {
        self.note_recorded(lsn);
        self.note_pending(lsn);
        advance_monotonic(&self.committed, lsn);
        advance_monotonic(&self.delivered, lsn);
    }

    /// Advance this member's committed floor (monotonic). Called lock-free from
    /// the consumer commit path via [`SharedLsnCommitter`].
    fn commit(&self, lsn: u64) {
        advance_monotonic(&self.committed, lsn);
    }

    /// Record an envelope staged for this member (monotonic). The pump is the
    /// only caller; the CAS loop is kept for uniformity.
    fn deliver(&self, lsn: u64) {
        advance_monotonic(&self.delivered, lsn);
    }

    /// Whether the member has already durably applied this commit. A reconnect
    /// replay must not send it again; see [`deliver_commit`], which also skips
    /// what the member's current mailbox already received.
    fn already_committed(&self, lsn: u64) -> bool {
        self.committed.load(Ordering::Acquire) >= lsn
    }

    fn has(&self, flag: u8) -> bool {
        self.state.load(Ordering::Acquire) & flag != 0
    }
}

/// Per-member LSN accounting for a shared slot. The slot-level acknowledgment
/// (`shared_flush`) is the minimum `committed` over **all** members — live or
/// held — advanced monotonically and recomputed *lazily on read*
/// ([`Self::flush_lsn`]), not eagerly on every commit.
///
/// `members` is read-locked for the hot per-boundary sweeps (`credit_idle`,
/// `flush_lsn`), the `slot` lookup that caches a member's `Arc<AckSlot>` into the
/// route map, and the lock-free slot mutations they drive; the write lock is
/// taken only for the rare
/// structural/state transitions (register, detach, promote, snapshot-finished),
/// so in steady state the read path is an uncontended atomic. The per-member
/// `committed`/`delivered` atomics live behind the `Arc<AckSlot>`, so a committer
/// advances its floor without touching this lock at all.
#[derive(Default)]
struct AckTable {
    members: RwLock<HashMap<MemberKey, Arc<AckSlot>>>,
    shared_flush: AtomicU64,
    /// The position the slot is acknowledged at; see [`Self::acknowledged_lsn`].
    acknowledged: AtomicU64,
}

impl AckTable {
    /// Register a member (or revive a detached one) in the *held* state. A
    /// rejoining member keeps its held `committed` floor — everything after
    /// it is about to be replayed.
    fn register(&self, key: &MemberKey, snapshotting: bool) {
        let at = self.flush_lsn();
        let held = LIVE | if snapshotting { SNAPSHOTTING } else { 0 };
        let mut members = write_lock(&self.members);
        match members.get(key) {
            Some(slot) => {
                // Rejoin: keep the held `committed` floor, reset `delivered` to
                // it (everything after is about to be replayed), and drop back
                // to the held (non-streaming) state.
                slot.delivered.store(slot.committed(), Ordering::Release);
                slot.state.store(held, Ordering::Release);
            }
            None => {
                members.insert(key.clone(), Arc::new(AckSlot::new(at, snapshotting)));
            }
        }
    }

    /// Hold the floor at `at` for a published table that has no member on this
    /// source yet, so the slot cannot ack past changes nobody has consumed.
    /// Returns whether a new hold was installed (an existing entry — a member
    /// that already joined — is never disturbed).
    ///
    /// This is the *not yet attached* case of the same situation as a detached
    /// member, and gets the same treatment: the entry is inert for routing and
    /// crediting, and pins [`Self::flush_lsn`] until the real member arrives
    /// and [`Self::register`] takes it over through the rejoin branch. Without
    /// it, the first member to join a resuming slot is credited to the WAL head
    /// by the next keepalive, and a member joining after that is seated above
    /// its own unconsumed changes — which are then acked away (#12609).
    fn reserve(&self, key: &MemberKey, at: u64) -> bool {
        let mut members = write_lock(&self.members);
        if members.contains_key(key) {
            return false;
        }
        members.insert(key.clone(), Arc::new(AckSlot::reserved(at)));
        true
    }

    /// Drop a hold installed by [`Self::reserve`] that no member ever claimed,
    /// releasing the slot-level floor it pins. Only ever called for a table
    /// that has also been dropped from the publication, so nothing can arrive
    /// for it after this.
    fn release(&self, key: &MemberKey) {
        write_lock(&self.members).remove(key);
    }

    /// The member's initial snapshot finished cleanly. It stays *held* until
    /// the pump's next (re)connect promotes it — the caller must also request
    /// that reconnect.
    fn snapshot_finished(&self, key: &MemberKey) {
        if let Some(slot) = write_lock(&self.members).get(key) {
            // A rebuild requested after the slot was replaced holds the same bit,
            // and its contents are not in the acceleration until *it* commits. A
            // member whose initial snapshot finishes in that window must stay held:
            // releasing here would let the next connect promote it, `credit_idle`
            // carry its floor to the WAL head, and `publish_idle_positions` record
            // a position for rows the rebuild has not delivered. See
            // [`AckSlot::rebuild_pending`].
            if slot.rebuild_pending.load(Ordering::Acquire) {
                return;
            }
            slot.state.fetch_and(!SNAPSHOTTING, Ordering::AcqRel);
        }
    }

    /// Take the rebuild's hold on `key`, so only [`Self::rebuild_finished`] can
    /// release it. Idempotent, and safe on a member that is already holding for its
    /// initial snapshot — that snapshot's completion then becomes a no-op.
    fn mark_rebuild_pending(&self, key: &MemberKey) {
        if let Some(slot) = write_lock(&self.members).get(key) {
            slot.rebuild_pending.store(true, Ordering::Release);
        }
    }

    /// Release the hold taken by [`Self::mark_rebuild_pending`], once the consumer
    /// has committed the rebuild and its contents are durable.
    ///
    /// Clears the marker *before* the hold, so a concurrent `snapshot_finished`
    /// either sees the marker and defers (this call then does the release) or sees
    /// it clear and releases a hold this call has already given up. Neither order
    /// leaves the member held with nothing left to release it.
    fn rebuild_finished(&self, key: &MemberKey) {
        if let Some(slot) = write_lock(&self.members).get(key) {
            slot.rebuild_pending.store(false, Ordering::Release);
            slot.state.fetch_and(!SNAPSHOTTING, Ordering::AcqRel);
        }
    }

    /// Called by the pump immediately after a successful connect, whose
    /// `start_lsn` was the floor (min over all `committed`, held members
    /// included): every held, snapshot-complete member's gap is covered by
    /// this connection's replay, so they become routable and creditable.
    fn promote_ready_members(&self) {
        for slot in write_lock(&self.members).values() {
            let s = slot.state.load(Ordering::Acquire);
            if s & LIVE != 0 && s & SNAPSHOTTING == 0 {
                slot.state.fetch_or(STREAMING, Ordering::AcqRel);
            }
        }
    }

    /// Resolve a member's slot so the per-connection route map can cache it,
    /// keeping the hot commit/deliver paths off this lock entirely. The pump
    /// then reads streaming/committed state straight off the cached
    /// [`AckSlot`] — no further table lookups.
    fn slot(&self, key: &MemberKey) -> Option<Arc<AckSlot>> {
        read_lock(&self.members).get(key).map(Arc::clone)
    }

    /// Credit streaming members with no in-flight envelopes up to `upto` —
    /// the connection's in-order replay guarantees their routed changes below
    /// `upto` were already staged. Detached members are never credited
    /// (that's the point of the hold), and neither are held (not-yet-promoted)
    /// members — they have no route yet, so "no in-flight envelopes" says
    /// nothing about what they've missed.
    fn credit_idle(&self, upto: u64) {
        for slot in read_lock(&self.members).values() {
            let s = slot.state.load(Ordering::Acquire);
            if s & (LIVE | STREAMING) == (LIVE | STREAMING) && slot.delivered() == slot.committed()
            {
                // Advance `committed` BEFORE `delivered` (both Release): a torn
                // observation must never show `delivered > committed`. Writing
                // committed first means a concurrent sweep/credit can only
                // under-credit (skip one opportunity, corrected at the next
                // keepalive), never credit past an in-flight envelope. This is
                // the one memory-ordering subtlety here; any future edit MUST
                // preserve the order.
                // Routing may carry this interval forward immediately, but the
                // acknowledgement waits for `write_one` to save its position.
                advance_monotonic(&slot.committed, upto);
                advance_monotonic(&slot.delivered, upto);
            }
        }
    }

    /// Detach a member, returning whether it was still snapshotting (its
    /// snapshot never completed cleanly). The slot stays in the map with its
    /// `committed` frozen as a held floor — WAL retention by design.
    fn detach(&self, key: &MemberKey) -> bool {
        match write_lock(&self.members).get(key) {
            Some(slot) => {
                let prev = slot.state.fetch_and(!(LIVE | STREAMING), Ordering::AcqRel);
                prev & SNAPSHOTTING != 0
            }
            None => false,
        }
    }

    /// Move every *held* floor — an unclaimed reservation, or a detached member's
    /// frozen position — up to `at`, after the slot those floors were holding
    /// history in has been replaced.
    ///
    /// A held floor exists to stop the slot acknowledging changes nobody has
    /// consumed yet. A replacement slot has no such changes: everything before its
    /// creation point is gone from the source, and whatever claims the floor later
    /// has a watermark the slot cannot reach, so it is rebuilt from the source
    /// rather than replayed to. Leaving these floors where they were would pin
    /// [`Self::flush_lsn`] below the replacement for good, so the new slot would
    /// never acknowledge anything and would retain WAL without bound — trading the
    /// invalidation this just recovered from for a slow version of the same
    /// problem.
    ///
    /// Live members are deliberately untouched: their floors are still the
    /// authority on what they have applied, and their rebuild's committer is what
    /// moves them.
    fn reseat_held_floors(&self, at: u64) {
        for slot in write_lock(&self.members).values() {
            if slot.state.load(Ordering::Acquire) & (LIVE | STREAMING) != 0 {
                continue;
            }
            // `committed` before `delivered`, per [`AckSlot`]: a torn read must
            // never be able to show `delivered > committed`.
            advance_monotonic(&slot.committed, at);
            advance_monotonic(&slot.delivered, at);
        }
    }

    /// Seed the shared flush with the slot's consistent LSN so we never ack 0.
    fn seed(&self, lsn: u64) {
        advance_monotonic(&self.shared_flush, lsn);
        advance_monotonic(&self.acknowledged, lsn);
    }

    /// The position to acknowledge to the server as the slot's
    /// `confirmed_flush_lsn`: the minimum over all members of
    /// [`AckSlot::acknowledgeable`], advanced monotonically and never past
    /// [`Self::flush_lsn`].
    ///
    /// Separate from [`Self::flush_lsn`], which is how far every member has
    /// applied: the slot waits until that is also recorded, so whoever resumes it
    /// next — this process after a crash, or another instance taking over a
    /// shared acceleration — resumes from the recorded position instead of
    /// rebuilding the acceleration. An idle member's position is recorded by the
    /// next pass of the applied-position writer, so the slot trails the applied
    /// floor by at most one such pass.
    fn acknowledged_lsn(&self) -> u64 {
        let applied = self.flush_lsn();
        let floor = read_lock(&self.members)
            .values()
            .map(|slot| slot.acknowledgeable())
            .min();
        if let Some(floor) = floor {
            advance_monotonic(&self.acknowledged, floor.min(applied));
        }
        self.acknowledged.load(Ordering::Acquire)
    }

    /// Read-time slot-level floor: the minimum `committed` over all members
    /// (held members included — their frozen floor pins WAL by design), advanced
    /// monotonically into `shared_flush`. Recomputed on read, so nobody should
    /// cache the result expecting eager freshness. The monotonic CAS preserves
    /// the never-regress guarantee even if a `register` seeds a slot below the
    /// last reported floor mid-sweep. The sweep is one atomic load per entry
    /// under an uncontended read lock — typically ≤ 8 members, transiently more
    /// on a resuming slot that is still holding floors for tables whose
    /// datasets have not joined ([`Self::reserve`]) — and it replaces the old
    /// per-commit `recompute`.
    fn flush_lsn(&self) -> u64 {
        let floor = read_lock(&self.members)
            .values()
            .map(|slot| slot.committed())
            .min();
        if let Some(floor) = floor {
            advance_monotonic(&self.shared_flush, floor);
        }
        self.shared_flush.load(Ordering::Acquire)
    }

    /// Whether `key`'s member has been promoted to the streaming phase (past its
    /// initial snapshot). Cold-path only (idle-heartbeat readiness gating); the
    /// hot commit/deliver paths read `STREAMING` off the cached `AckSlot`.
    fn is_streaming(&self, key: &MemberKey) -> bool {
        self.slot(key).is_some_and(|slot| slot.has(STREAMING))
    }
}

/// Key-addressed conveniences for tests, mirroring the production paths that
/// operate on a resolved [`AckSlot`] (the committer holds its slot; the pump
/// caches it in the route map). Kept test-only so production never pays the
/// key→slot lookup on the hot path.
#[cfg(test)]
impl AckTable {
    fn commit(&self, key: &MemberKey, lsn: u64) {
        if let Some(slot) = self.slot(key) {
            slot.commit(lsn);
        }
    }

    fn deliver(&self, key: &MemberKey, lsn: u64) {
        if let Some(slot) = self.slot(key) {
            slot.deliver(lsn);
        }
    }

    fn committed(&self, key: &MemberKey) -> u64 {
        self.slot(key).map_or(0, |slot| slot.committed())
    }

    fn delivered(&self, key: &MemberKey) -> u64 {
        self.slot(key).map_or(0, |slot| slot.delivered())
    }
}

fn advance_monotonic(flush: &AtomicU64, to: u64) {
    let mut current = flush.load(Ordering::Relaxed);
    loop {
        if to <= current {
            return;
        }
        match flush.compare_exchange(current, to, Ordering::Release, Ordering::Relaxed) {
            Ok(_) => return,
            Err(actual) => current = actual,
        }
    }
}

/// `CommitChange` impl for shared-slot envelopes: advances this member's
/// committed LSN via its own cache-line-isolated [`AckSlot`] — a single
/// lock-free atomic, no shared mutex and no floor recompute (the floor is read
/// lazily at the next boundary by [`AckTable::flush_lsn`]).
struct SharedLsnCommitter {
    slot: Arc<AckSlot>,
    flush_to: u64,
    /// Member dataset name, for the committer-progress log line.
    dataset: String,
    /// Source-commit timestamp (ms since the Unix epoch) of the batch this
    /// commit acks; `None` when the transaction carried no commit time.
    source_commit_ts_ms: Option<i64>,
    /// Wakes the applied-position writer once this commit publishes its position.
    ///
    /// The position is published from [`CommitChange::commit`] specifically, which
    /// is the only point at which the acked changes are known durable: this
    /// committer supports deferral, so under an in-memory CDC durability tier the
    /// runtime holds it until the covering checkpoint is durable
    /// (`SlotAdvancer::on_checkpoint_durable`). Publishing anywhere earlier — when a
    /// batch reaches the memory tier — would claim rows a restart loses, and the
    /// next start would then resume *past* changes the acceleration never durably
    /// received.
    watermark_notify: Arc<Notify>,
    /// Writes this commit's position before the source is acknowledged, for an
    /// accelerator that commits it with the data it covers. `None` in tests.
    position: Option<PositionRecorder>,
}

/// A member's applied-position store and the source's write serialization, so a
/// position recorded by a committer and one written by
/// [`write_published_positions`] cannot land out of order.
#[derive(Clone)]
struct PositionRecorder {
    store: Arc<dyn AppliedLsnStore>,
    lock: Arc<tokio::sync::Mutex<()>>,
}

#[async_trait]
impl CommitChange for SharedLsnCommitter {
    async fn commit(&self) -> std::result::Result<(), CommitError> {
        self.slot.commit(self.flush_to);
        // Publish the position alongside the slot ack, never ahead of it, and let
        // the writer persist it. Publishing is an atomic max and a wakeup, so the
        // commit path does no I/O: positions established while a write is in flight
        // coalesce into that write's successor instead of queueing behind it.
        self.slot.note_pending(self.flush_to);
        self.watermark_notify.notify_one();
        crate::cdc::log_committer_progress(
            "postgres",
            &self.dataset,
            &format!("lsn={}", self.flush_to),
            self.source_commit_ts_ms,
        );
        Ok(())
    }

    /// The runtime may hold this commit until the covering checkpoint is durable;
    /// see `slot`'s and `watermark_notify`'s docs for why that gate is what makes a
    /// published position safe.
    fn supports_deferral(&self) -> bool {
        true
    }

    fn try_absorb(&mut self, other: &dyn CommitChange) -> bool {
        let Some(other) = other
            .as_any()
            .and_then(|other| other.downcast_ref::<Self>())
        else {
            return false;
        };
        if !Arc::ptr_eq(&self.slot, &other.slot)
            || !Arc::ptr_eq(&self.watermark_notify, &other.watermark_notify)
            || self.dataset != other.dataset
        {
            return false;
        }
        // Both source position updates are infallible monotonic maxima. The
        // caller must retain the maximum storage fence of the absorbed commits.
        if other.flush_to > self.flush_to {
            self.flush_to = other.flush_to;
            self.source_commit_ts_ms = other.source_commit_ts_ms;
        }
        true
    }

    fn as_any(&self) -> Option<&dyn std::any::Any> {
        Some(self)
    }

    fn record_position(
        &self,
    ) -> Option<futures::future::BoxFuture<'static, std::result::Result<(), CommitError>>> {
        let recorder = self.position.clone()?;
        let slot = Arc::clone(&self.slot);
        let lsn = self.flush_to;
        Some(Box::pin(async move {
            let _serialized = recorder.lock.lock().await;
            if lsn <= slot.recorded() {
                return Ok(());
            }
            recorder
                .store
                .save(AppliedLsn { lsn })
                .await
                .map_err(|source| CommitError::UnableToCommitChange { source })?;
            // The background writer now skips this position and anything older,
            // so it cannot overwrite it with an earlier one.
            slot.note_recorded(lsn);
            Ok(())
        }))
    }
}

/// A shared-slot `PostgreSQL` envelope before it crosses the member stream
/// boundary. It keeps pgoutput messages raw so adjacent source transactions can
/// be folded without tuple decoding or Arrow construction on the pump.
/// The zero-row boundary envelope that carries a
/// [`SnapshotWatermarkCommitter`], or the stream error if its (empty) batch
/// cannot be built.
fn snapshot_watermark_envelope(
    schema: &SchemaRef,
    watermark_notify: Arc<Notify>,
    slot: Option<Arc<AckSlot>>,
    lsn: u64,
    dataset: String,
    history_unavailable: bool,
) -> std::result::Result<ChangeEnvelope, StreamError> {
    let (_, batch, _, _, _) = crate::cdc::build_heartbeat_envelope(schema, None, false)
        .map_err(|e| StreamError::External(e.to_string()))?
        .into_parts()
        .map_err(|e| StreamError::External(e.to_string()))?;
    Ok(ChangeEnvelope::from_parts(
        Box::new(SnapshotWatermarkCommitter {
            watermark_notify,
            slot,
            lsn,
            dataset,
            // The join path chains a stream hook for this instead; see `live_flip`.
            live_flip: None,
        }),
        batch,
        // Readiness stays lag-based: an acceleration being loaded is not ready.
        false,
        history_unavailable,
        false,
    ))
}

/// [`snapshot_watermark_envelope`] for a rebuild requested *mid-stream*, whose
/// committer also releases the hold the request was enqueued behind.
///
/// The join path decides a rebuild before the member's stream exists, so it chains
/// a completion hook after the request. There is no such chaining point once the
/// member is streaming, and the mailbox is the only channel to it — so the hook
/// lives in the committer instead. See [`SnapshotWatermarkCommitter::live_flip`].
fn rebuild_request_envelope(
    source: &Arc<SharedSource>,
    member_key: &MemberKey,
    member: &Arc<MemberHandle>,
    lsn: u64,
) -> std::result::Result<ChangeEnvelope, StreamError> {
    let (_, batch, _, _, _) = crate::cdc::build_heartbeat_envelope(&member.schema, None, false)
        .map_err(|e| StreamError::External(e.to_string()))?
        .into_parts()
        .map_err(|e| StreamError::External(e.to_string()))?;
    Ok(ChangeEnvelope::from_parts(
        Box::new(SnapshotWatermarkCommitter {
            watermark_notify: Arc::clone(&source.watermark_notify),
            slot: source.ack.slot(member_key),
            lsn,
            dataset: member.dataset_name.clone(),
            live_flip: Some((Arc::clone(source), member_key.clone())),
        }),
        batch,
        // Readiness stays lag-based: an acceleration being reloaded is not ready.
        false,
        // The whole point of the envelope: the consumer replaces the acceleration's
        // contents from the source rather than applying anything onto them.
        true,
        false,
    ))
}

/// Records the watermark for a just-completed snapshot, as its own zero-row
/// boundary envelope.
///
/// Without this the watermark is first written by the acknowledgement of a *WAL*
/// change, so a restart in the window between "snapshot applied" and "first
/// change acked" reads no watermark at all and treats a fully populated
/// acceleration as a first load — appending a fresh snapshot over surviving rows,
/// which is the silent divergence the watermark exists to prevent.
///
/// Deliberately does **not** override `supports_deferral`, so it inherits the
/// conservative `false`: the consumer cannot hold this commit behind a later
/// in-memory durability fence, which is what guarantees the snapshot's rows are
/// durable before their watermark claims them. Same contract as
/// `mysql_replication`'s snapshot-boundary committer.
struct SnapshotWatermarkCommitter {
    watermark_notify: Arc<Notify>,
    /// The member's ack slot, so a successful write marks the position durable for
    /// [`flush_idle_watermarks`]. Carried by both boundary envelopes — a snapshot's
    /// and a rebuild's — because for a table that then sees no changes this is the
    /// only thing that ever records a position, and without it the member could never
    /// carry that position forward over idle intervals. `Option` only because the
    /// envelope is also built in tests without a slot.
    slot: Option<Arc<AckSlot>>,
    /// The LSN the snapshot's contents are complete as of: the slot's consistent
    /// point, which is at or before the snapshot's visibility. Undershooting is
    /// safe — replay from it re-delivers changes the snapshot already reflects —
    /// whereas a later LSN could skip a change the snapshot did not see.
    lsn: u64,
    dataset: String,
    /// Set only for a rebuild requested *mid-stream*, where there is no head
    /// stream to chain a completion hook onto. Releases the hold the request was
    /// enqueued behind and asks the pump to reconnect, so the member is promoted
    /// and its replay resumes.
    ///
    /// Later than the join path's equivalent hook, which fires when the consumer
    /// *polls* the request rather than when it commits it — deliberately, because
    /// the hold is what keeps the recorded position from running ahead of the
    /// rebuild, and only the commit proves the rebuild durable.
    ///
    /// A rebuild that never commits leaves the member held, which is the same
    /// conservative outcome a failed initial snapshot gets: it is not routed to
    /// and not credited until it detaches and rejoins from scratch.
    live_flip: Option<(Arc<SharedSource>, MemberKey)>,
}

#[async_trait]
impl CommitChange for SnapshotWatermarkCommitter {
    async fn commit(&self) -> std::result::Result<(), CommitError> {
        // This committer refuses deferral, so the rows this position describes are
        // durable by the time it runs; publishing it here is what lets the idle
        // carry-forward extend it later.
        if let Some(slot) = &self.slot {
            slot.note_pending(self.lsn);
        }
        self.watermark_notify.notify_one();
        // After the position is published, so a member that becomes routable cannot
        // be credited before the position covering its rebuild exists.
        if let Some((source, member_key)) = &self.live_flip {
            source.ack.rebuild_finished(member_key);
            source.restart_requested.store(true, Ordering::Release);
        }
        crate::cdc::log_committer_progress(
            "postgres",
            &self.dataset,
            &format!("snapshot-complete lsn={}", self.lsn),
            None,
        );
        Ok(())
    }
}

struct PendingPgEnvelope {
    rows: PgChangeRows,
    slot: Arc<AckSlot>,
    flush_to: u64,
    dataset: String,
    /// Cloned from the member; see [`run_applied_lsn_writer`].
    watermark_notify: Arc<Notify>,
    position: Option<PositionRecorder>,
    is_dataset_ready: bool,
    first_received_at: std::time::Instant,
}

/// Why a fold did not happen. The distinction matters for tuning: a `Limited`
/// refusal means raising a configured bound would have folded this transaction,
/// whereas `Incompatible` is a correctness boundary no bound can move.
enum MergeOutcome {
    Merged,
    Limited(PendingPgEnvelope),
    Incompatible(PendingPgEnvelope),
}

impl PendingPgEnvelope {
    fn try_merge(&mut self, other: Self, max_rows: usize) -> MergeOutcome {
        if !Arc::ptr_eq(&self.slot, &other.slot) {
            return MergeOutcome::Incompatible(other);
        }
        if self
            .rows
            .num_rows_hint()
            .saturating_add(other.rows.num_rows_hint())
            > max_rows
        {
            return MergeOutcome::Limited(other);
        }

        let Self {
            rows: other_rows,
            slot,
            flush_to,
            dataset,
            // Same member (the `slot` pointer check above proves it), so both
            // sides carry the same notify; either may be kept.
            watermark_notify,
            position,
            is_dataset_ready,
            first_received_at,
        } = other;
        // A differing relation generation or working schema: not foldable at any
        // limit (see `PgChangeRows::try_append`).
        if let Some(rows) = self.rows.try_append(other_rows) {
            return MergeOutcome::Incompatible(Self {
                rows,
                slot,
                flush_to,
                dataset,
                watermark_notify,
                position,
                is_dataset_ready,
                first_received_at,
            });
        }

        self.flush_to = self.flush_to.max(flush_to);
        // `other` is appended after `self`, so applying the merged envelope
        // advances the dataset to `other`'s commit — its readiness is the one that
        // describes the resulting state. (In practice readiness only ever rises
        // within a stream, since later commits are closer to now, but taking the
        // newest keeps the flag exact rather than relying on that.)
        self.is_dataset_ready = is_dataset_ready;
        MergeOutcome::Merged
    }

    fn into_envelope(self) -> ChangeEnvelope {
        let source_commit_ts_ms = self.rows.source_commit_ts_ms();
        ChangeEnvelope::new_from_rows(
            Box::new(SharedLsnCommitter {
                slot: self.slot,
                flush_to: self.flush_to,
                dataset: self.dataset,
                source_commit_ts_ms,
                watermark_notify: self.watermark_notify,
                position: self.position,
            }),
            Box::new(self.rows),
            self.is_dataset_ready,
        )
    }
}

enum PendingItem {
    Changes(PendingPgEnvelope),
    Envelope(std::result::Result<ChangeEnvelope, StreamError>),
}

impl PendingItem {
    fn into_stream_item(self) -> std::result::Result<ChangeEnvelope, StreamError> {
        match self {
            Self::Changes(pending) => Ok(pending.into_envelope()),
            Self::Envelope(item) => item,
        }
    }

    /// What this item contributed to [`MemberMailbox::buffered_bytes`]. Control
    /// items (heartbeats, terminal errors) buffer no rows and contribute nothing.
    fn buffered_bytes(&self) -> usize {
        match self {
            Self::Changes(pending) => pending.rows.encoded_len(),
            Self::Envelope(_) => 0,
        }
    }
}

struct EagerPendingEnvelope {
    member: Arc<MemberHandle>,
    envelope: PendingPgEnvelope,
}

#[derive(Clone, Copy)]
struct EagerSettings {
    limits: CoalescingLimits,
    shutdown_epoch: u64,
}

/// Pump-local envelopes held back briefly so consecutive commits for one table
/// coalesce before they ever cross a member boundary.
///
/// One hold per member rather than a single most-recently-used slot: a TPC-C-style
/// transaction touches several tables per commit, so a single slot would publish
/// on every relation switch and never fold anything on a slot carrying more than
/// one table. Per-member holds fold regardless of how the commits interleave.
///
/// Every hold is published within [`CoalescingLimits::max_envelope_age`] of the
/// *first* commit it absorbed: merging leaves `first_received_at` alone, so a
/// low-traffic table's envelope cannot be deferred indefinitely by a trickle of
/// later commits. [`Self::next_deadline`] caches the earliest of those deadlines
/// so the per-event expiry check and the receive timeout are both O(1) while
/// anything is held.
#[derive(Default)]
struct EagerHold {
    pending: FxHashMap<MemberKey, EagerPendingEnvelope>,
    next_deadline: Option<std::time::Instant>,
}

impl EagerHold {
    /// How long until the earliest held envelope must be published, or `None`
    /// when nothing is held. Zero means one is already due.
    fn next_flush_in(&self) -> Option<std::time::Duration> {
        self.next_deadline
            .map(|at| at.saturating_duration_since(std::time::Instant::now()))
    }

    /// Recompute the cached earliest deadline. Called after any change to the
    /// held set, so the O(members) scan is paid on publish, never per event.
    fn refresh_deadline(&mut self, max_age: std::time::Duration) {
        self.next_deadline = self
            .pending
            .values()
            .map(|held| held.envelope.first_received_at + max_age)
            .min();
    }

    /// Take every hold whose deadline has passed, with its member key.
    fn take_expired(
        &mut self,
        max_age: std::time::Duration,
    ) -> Vec<(MemberKey, EagerPendingEnvelope)> {
        let now = std::time::Instant::now();
        if self.next_deadline.is_none_or(|at| at > now) {
            return Vec::new();
        }
        let expired: Vec<(MemberKey, EagerPendingEnvelope)> = self
            .pending
            .extract_if(|_, held| held.envelope.first_received_at + max_age <= now)
            .collect();
        self.refresh_deadline(max_age);
        expired
    }
}

#[derive(Clone, Copy)]
struct CommitBoundary {
    end_lsn: u64,
    commit_time_micros: i64,
}

struct MemberMailbox {
    /// The only mergeable region. The receiver atomically swaps this vector
    /// into its private `draining` vector; that swap seals every claimed item.
    incoming: ParkingMutex<Vec<PendingItem>>,
    receiver_waker: AtomicWaker,
    capacity_notify: Notify,
    receiver_alive: AtomicBool,
    sender_closed: AtomicBool,
    /// Includes both `incoming` and the receiver's private `draining` vector.
    /// Capacity is released only when `poll_next` yields an item, not on swap.
    buffered_items: AtomicUsize,
    /// Estimated Arrow bytes buffered across the same two vectors, tracked
    /// alongside `buffered_items` so tail merging cannot grow memory without
    /// bound (see [`DEFAULT_MAX_MAILBOX_BYTES`]). Incremented by whatever a
    /// publish contributes — a fresh envelope's `encoded_len`, or just the merged
    /// operand's — and decremented on `pop` by the item's final `encoded_len`, so
    /// the two always agree.
    buffered_bytes: AtomicUsize,
    /// Highest commit LSN placed in this mailbox. Its receiver applies what it
    /// holds in order whether or not the pump reconnects, so a reconnect replay
    /// must not send those commits again (see [`deliver_commit`]).
    ///
    /// It belongs to the mailbox, not to the member's ack slot: a member that
    /// re-subscribes keeps its slot but gets a new mailbox, and a publish into
    /// the old one, which the old receiver then discards, must not count as
    /// held by the new one.
    handed: AtomicU64,
    max_items: usize,
    limits: CoalescingLimits,
}

impl MemberMailbox {
    /// Whether merging into the unclaimed tail is still allowed. Merging leaves
    /// the item count alone, so only the byte budget can forbid it — the item
    /// budget must not, since absorbing into the tail is exactly how a mailbox at
    /// its item ceiling keeps taking work instead of stalling the pump.
    fn may_merge(&self) -> bool {
        self.buffered_bytes.load(Ordering::Acquire) < self.limits.max_mailbox_bytes
    }

    /// Whether another item may be appended. A completely empty mailbox always
    /// admits: one source transaction can exceed any budget on its own, and
    /// refusing it would wedge the slot rather than back-pressure it.
    fn may_admit(&self) -> bool {
        let items = self.buffered_items.load(Ordering::Acquire);
        items == 0
            || (items < self.max_items
                && self.buffered_bytes.load(Ordering::Acquire) < self.limits.max_mailbox_bytes)
    }
}

struct MemberMailboxSender {
    shared: Arc<MemberMailbox>,
}

impl MemberMailboxSender {
    /// Whether this mailbox has already received this commit's changes, which
    /// its receiver applies in order.
    fn holds(&self, lsn: u64) -> bool {
        self.shared.handed.load(Ordering::Acquire) >= lsn
    }

    fn is_closed(&self) -> bool {
        !self.shared.receiver_alive.load(Ordering::Acquire)
    }

    fn close(&self) {
        self.shared.sender_closed.store(true, Ordering::Release);
        self.shared.receiver_waker.wake();
        // Also release anyone parked waiting for capacity. `send_control` blocks
        // on `capacity_notify` and only re-reads `sender_closed` after being
        // woken, so closing without this wake would leave that sender asleep
        // until the receiver happened to drain — and on a stalled sink, never.
        self.shared.capacity_notify.notify_waiters();
    }

    /// Publish a pending data envelope, appending it to the compatible,
    /// unclaimed incoming tail up to the backpressure row limit.
    ///
    /// A successful merge is reported as [`MailboxSendOutcome::Merged`] so the
    /// caller can meter how much of the envelope reduction came from this stage
    /// rather than the pump's eager hold.
    fn try_publish(
        &self,
        mut envelope: PendingPgEnvelope,
    ) -> MailboxSendOutcome<PendingPgEnvelope> {
        if self.is_closed() || self.shared.sender_closed.load(Ordering::Acquire) {
            return MailboxSendOutcome::Closed(envelope);
        }

        let mut incoming = self.shared.incoming.lock();
        // Close can race with the optimistic check above. Recheck while holding
        // the same lock the receiver takes when it clears pending work so a
        // sender can never enqueue behind a receiver that has already exited.
        if self.is_closed() || self.shared.sender_closed.load(Ordering::Acquire) {
            return MailboxSendOutcome::Closed(envelope);
        }
        // Whether a configured bound (not a correctness boundary) is what stopped
        // this transaction folding into the tail. Reported so operators can tell a
        // mailbox that is absorbing back-pressure from one that is being clipped
        // by its own limits.
        let mut coalesce_limited = false;
        if let Some(PendingItem::Changes(current)) = incoming.last_mut() {
            if self.shared.may_merge() {
                let merged_bytes = envelope.rows.encoded_len();
                match current.try_merge(envelope, self.shared.limits.backpressure_max_rows) {
                    MergeOutcome::Merged => {
                        self.shared
                            .buffered_bytes
                            .fetch_add(merged_bytes, Ordering::AcqRel);
                        // `flush_to` is now the later of the two commits.
                        advance_monotonic(&self.shared.handed, current.flush_to);
                        return MailboxSendOutcome::Merged;
                    }
                    MergeOutcome::Limited(returned) => {
                        coalesce_limited = true;
                        envelope = returned;
                    }
                    MergeOutcome::Incompatible(returned) => envelope = returned,
                }
            } else {
                // The byte budget, not the row limit, is what refused the fold.
                coalesce_limited = true;
            }
        }

        if !self.shared.may_admit() {
            // Counting the refused fold is left to the retry that finally lands,
            // so a long stall reports it once rather than once per wakeup.
            return MailboxSendOutcome::Full(envelope);
        }

        let bytes = envelope.rows.encoded_len();
        let wake_receiver = incoming.is_empty();
        advance_monotonic(&self.shared.handed, envelope.flush_to);
        incoming.push(PendingItem::Changes(envelope));
        self.shared.buffered_items.fetch_add(1, Ordering::AcqRel);
        self.shared
            .buffered_bytes
            .fetch_add(bytes, Ordering::AcqRel);
        drop(incoming);
        if wake_receiver {
            self.shared.receiver_waker.wake();
        }
        MailboxSendOutcome::Sent { coalesce_limited }
    }

    fn try_send_control(
        &self,
        item: std::result::Result<ChangeEnvelope, StreamError>,
    ) -> MailboxSendOutcome<std::result::Result<ChangeEnvelope, StreamError>> {
        if self.is_closed() || self.shared.sender_closed.load(Ordering::Acquire) {
            return MailboxSendOutcome::Closed(item);
        }
        let mut incoming = self.shared.incoming.lock();
        if self.is_closed() || self.shared.sender_closed.load(Ordering::Acquire) {
            return MailboxSendOutcome::Closed(item);
        }
        if !self.shared.may_admit() {
            return MailboxSendOutcome::Full(item);
        }
        // Control items (heartbeats, terminal errors) carry no buffered rows, so
        // they consume an item slot but no byte budget.
        let wake_receiver = incoming.is_empty();
        incoming.push(PendingItem::Envelope(item));
        self.shared.buffered_items.fetch_add(1, Ordering::AcqRel);
        drop(incoming);
        if wake_receiver {
            self.shared.receiver_waker.wake();
        }
        MailboxSendOutcome::Sent {
            coalesce_limited: false,
        }
    }

    async fn send_control(
        &self,
        mut item: std::result::Result<ChangeEnvelope, StreamError>,
    ) -> Option<std::result::Result<ChangeEnvelope, StreamError>> {
        loop {
            let notified = self.shared.capacity_notify.notified();
            match self.try_send_control(item) {
                // Control items never merge — `try_send_control` only appends.
                MailboxSendOutcome::Sent { .. } | MailboxSendOutcome::Merged => return None,
                MailboxSendOutcome::Closed(returned) => return Some(returned),
                MailboxSendOutcome::Full(returned) => {
                    item = returned;
                    notified.await;
                }
            }
        }
    }
}

impl Drop for MemberMailboxSender {
    fn drop(&mut self) {
        self.close();
    }
}

enum MailboxSendOutcome<T> {
    /// Appended as a new item. `coalesce_limited` marks that a configured bound —
    /// not a correctness boundary — is what kept it from folding into the tail,
    /// which is the signal that raising that bound would coalesce more.
    Sent {
        coalesce_limited: bool,
    },
    /// Folded into the unclaimed tail without consuming an item slot.
    Merged,
    Full(T),
    Closed(T),
}

#[cfg(test)]
impl<T> MailboxSendOutcome<T> {
    /// Whether the item reached the mailbox, however it got there.
    fn is_delivered(&self) -> bool {
        matches!(self, Self::Sent { .. } | Self::Merged)
    }
}

struct MemberMailboxReceiver {
    shared: Arc<MemberMailbox>,
    draining: Vec<PendingItem>,
    /// This member's echo filter, if it is a durable write-back dataset. `None`
    /// for every other dataset, which makes `pop`'s echo-drop check a single
    /// pointer read.
    echo_filter: Option<EchoFilter>,
}

/// A durable write-back member's view of its own change stream: the registry
/// that recognizes the echo of its deliveries, plus the once-per-dataset report
/// that someone *else* is writing the same table.
struct EchoFilter {
    registry: Arc<XidRegistry>,
    /// Named in the external-writer report, so an operator knows which dataset
    /// to act on.
    dataset_name: String,
    /// Whether [`external_write_warning`] has already been reported for this
    /// dataset. The receiver is owned by the single per-dataset consumer and
    /// `pop` takes `&mut self`, so a plain `bool` needs no synchronization.
    warned_external_write: bool,
}

impl EchoFilter {
    fn new(registry: Arc<XidRegistry>, dataset_name: String) -> Self {
        Self {
            registry,
            dataset_name,
            warned_external_write: false,
        }
    }

    /// The external-writer report to log for one envelope, or `None` — either no
    /// foreign transaction reached it, or the report has already been made for
    /// this dataset. Split out from the logging so the once-only behaviour is
    /// asserted directly rather than through a captured subscriber.
    fn external_write_report(&mut self, saw_foreign_txn: bool) -> Option<String> {
        if !saw_foreign_txn || self.warned_external_write {
            return None;
        }
        self.warned_external_write = true;
        Some(external_write_warning(&self.dataset_name))
    }
}

/// The one-time report a durable write-back dataset makes the first time a
/// change reaches it from a transaction Spice did not issue.
///
/// Durable write-back delivers each committed accelerator row to the source as an
/// unconditional `INSERT ... ON CONFLICT (pk) DO UPDATE` — it never compares
/// against what the source currently holds — so it is safe only while the
/// accelerator is the sole writer of the rows it delivers. A foreign transaction
/// on the table is the only evidence the runtime ever gets that a deployment has
/// left that regime, and it is worth saying out loud once.
///
/// Built here, and asserted in this module's tests, so a reword cannot silently
/// drop the dataset name, the consequence, or the docs link.
fn external_write_warning(dataset_name: &str) -> String {
    format!(
        "Dataset '{dataset_name}' received a change from a transaction Spice did not issue, so this table has a writer other than Spice and durable write-back may overwrite that writer's row on its next delivery: it upserts each committed row by primary key without comparing against the source. Write to '{dataset_name}' only through Spice, or use a different `write_mode` for its acceleration. Reported once per dataset per run. See: https://spiceai.org/docs/reference/spicepod/datasets#acceleration"
    )
}

impl MemberMailboxReceiver {
    fn refill(&mut self) {
        debug_assert!(self.draining.is_empty());
        let mut incoming = self.shared.incoming.lock();
        std::mem::swap(&mut self.draining, &mut *incoming);
        self.draining.reverse();
    }

    fn pop(&mut self) -> Option<std::result::Result<ChangeEnvelope, StreamError>> {
        let mut item = self.draining.pop()?;
        self.shared.buffered_items.fetch_sub(1, Ordering::AcqRel);
        // Release exactly what the publishes contributed: an envelope's final
        // `encoded_len` is the sum of its own and every operand merged into it.
        // Computed on the as-buffered size, before any echo-drop below — the
        // mailbox byte budget accounts for what was admitted, not what a
        // dataset-specific filter later discards.
        self.shared
            .buffered_bytes
            .fetch_sub(item.buffered_bytes(), Ordering::AcqRel);
        self.shared.capacity_notify.notify_one();
        // Echo suppression, decided here rather than in the shared pump: drop
        // the changes of this envelope whose xid this member's own registry
        // recognizes as one of its own write-back deliveries, except those to a
        // key that changed through the stream after the delivery read it
        // (#16505, see `PgChangeRows::drop_echoed`). `contains` is a
        // lock-free mirror read, so this never blocks; a member with no
        // registry (the overwhelming majority of datasets) skips straight past.
        if let (PendingItem::Changes(pending), Some(filter)) =
            (&mut item, self.echo_filter.as_mut())
        {
            let scan = pending.rows.drop_echoed(&filter.registry, pending.flush_to);
            // A change from a transaction this dataset did not issue means the
            // accelerator is not the only writer of this table, the one condition
            // durable write-back cannot make safe. Report it once: every later
            // foreign write says the same thing, and a per-envelope log would
            // drown the stream it is describing.
            if let Some(report) = filter.external_write_report(scan.saw_foreign_txn) {
                tracing::warn!(dataset = %filter.dataset_name, "{report}");
            }
            if !scan.dropped.is_empty() {
                // `flush_to` is this envelope's *latest* folded commit
                // (coalescing takes the max — see `try_merge`), which can be
                // at or after an earlier-folded dropped chunk's real commit
                // LSN. Recording too-high an observed LSN only delays that
                // entry's prune until the floor also reaches the later
                // commits, never prunes it early — safe, same direction as
                // `commit_lsn_upper_bound`'s existing best-effort tolerance.
                //
                // Best-effort persistence, matching every other bookkeeping
                // write in this registry (see `set_upper_bound`): a failure is
                // covered by GC, so it is logged there, not surfaced here.
                // Spawned rather than awaited because `pop` drives a sync
                // `Stream::poll_next` — `mark_commit_observed` cannot run
                // inline without blocking it on the registry's async state.
                let registry = Arc::clone(&filter.registry);
                let flush_to = pending.flush_to;
                let dropped = scan.dropped;
                tokio::spawn(async move {
                    for xid in dropped {
                        registry.mark_commit_observed(xid, flush_to).await;
                    }
                });
            }
        }
        Some(item.into_stream_item())
    }
}

impl Stream for MemberMailboxReceiver {
    type Item = std::result::Result<ChangeEnvelope, StreamError>;

    fn poll_next(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Self::Item>> {
        if let Some(item) = self.pop() {
            return std::task::Poll::Ready(Some(item));
        }
        self.refill();
        if let Some(item) = self.pop() {
            return std::task::Poll::Ready(Some(item));
        }
        if self.shared.sender_closed.load(Ordering::Acquire) {
            return std::task::Poll::Ready(None);
        }

        self.shared.receiver_waker.register(cx.waker());
        // Register-then-recheck closes the race where the sender pushes between
        // the empty check and waker registration.
        self.refill();
        if let Some(item) = self.pop() {
            return std::task::Poll::Ready(Some(item));
        }
        if self.shared.sender_closed.load(Ordering::Acquire) {
            return std::task::Poll::Ready(None);
        }
        std::task::Poll::Pending
    }
}

impl Drop for MemberMailboxReceiver {
    fn drop(&mut self) {
        self.shared.receiver_alive.store(false, Ordering::Release);
        let (incoming_len, incoming_bytes): (usize, usize) = {
            let mut incoming = self.shared.incoming.lock();
            let counts = (
                incoming.len(),
                incoming.iter().map(PendingItem::buffered_bytes).sum(),
            );
            incoming.clear();
            counts
        };
        let dropped_items = incoming_len.saturating_add(self.draining.len());
        let dropped_bytes: usize = incoming_bytes
            + self
                .draining
                .iter()
                .map(PendingItem::buffered_bytes)
                .sum::<usize>();
        self.shared
            .buffered_items
            .fetch_sub(dropped_items, Ordering::AcqRel);
        self.shared
            .buffered_bytes
            .fetch_sub(dropped_bytes, Ordering::AcqRel);
        self.draining.clear();
        self.shared.capacity_notify.notify_waiters();
    }
}

fn member_mailbox(capacity: usize) -> (MemberMailboxSender, MemberMailboxReceiver) {
    member_mailbox_with_limits(capacity, *COALESCING_LIMITS)
}

fn member_mailbox_with_limits(
    capacity: usize,
    limits: CoalescingLimits,
) -> (MemberMailboxSender, MemberMailboxReceiver) {
    let shared = Arc::new(MemberMailbox {
        incoming: ParkingMutex::new(Vec::new()),
        receiver_waker: AtomicWaker::new(),
        capacity_notify: Notify::new(),
        receiver_alive: AtomicBool::new(true),
        sender_closed: AtomicBool::new(false),
        buffered_items: AtomicUsize::new(0),
        buffered_bytes: AtomicUsize::new(0),
        handed: AtomicU64::new(0),
        max_items: capacity,
        limits,
    });
    (
        MemberMailboxSender {
            shared: Arc::clone(&shared),
        },
        MemberMailboxReceiver {
            shared,
            draining: Vec::new(),
            // Set by the caller after construction for a write-back dataset
            // (see the member registration call site); every other caller
            // (including every test that isn't exercising echo-drop) leaves
            // this `None`, so the filter costs one pointer read per envelope.
            echo_filter: None,
        },
    )
}

/// One shared replication source: registry entry + pump state.
struct SharedSource {
    key: SourceKey,
    /// Connection-level params from the first subscriber. Member-level params
    /// (snapshot batch size, `initial_snapshot`) stay per-member.
    params: ReplicationParams,
    /// Serializes member setup (slot/publication DDL) and pump spawn.
    setup_lock: tokio::sync::Mutex<()>,
    members: Mutex<HashMap<MemberKey, Arc<MemberHandle>>>,
    ack: Arc<AckTable>,
    pump_started: AtomicBool,
    /// The source's WAL position as read when the last member joined, for the
    /// next connection of the pump to catch up with (see [`CatchUp`]).
    joined_head: Mutex<Option<SourceHead>>,
    /// Asks the pump to drop its connection and reconnect from the current
    /// shared flush LSN — set when a member joins an already-running pump so
    /// Postgres re-sends `Relation` messages (and replays held WAL on rejoin).
    restart_requested: AtomicBool,
    /// Set when the pump has exited (fatal error or all members detached).
    /// Subscribers seeing this create a fresh source.
    dead: AtomicBool,
    /// Wakes [`run_applied_lsn_writer`] when a member publishes a position.
    watermark_notify: Arc<Notify>,
    /// Serializes [`write_published_positions`] between the writer task and the
    /// pump's final write, so a pass that read an older position cannot land after
    /// a newer one.
    position_write_lock: Arc<tokio::sync::Mutex<()>>,
    /// Positions published by members that have since detached, which the writer's
    /// member sweep can no longer reach. See [`OrphanedPosition`].
    orphaned_positions: Mutex<Vec<OrphanedPosition>>,
    /// Whether the slot was created fresh by this process. Members that join
    /// later must snapshot even if their table already sat in the publication:
    /// a fresh slot has no history for anyone.
    slot_created_fresh: AtomicBool,
    /// How many times the slot behind this source has been replaced, so an actor
    /// holding an observation of the *previous* slot can tell that it is stale.
    ///
    /// Only the pump reads it, and only to decide whether the refusal it is about
    /// to act on still describes the slot that is there — see
    /// [`recover_unusable_slot`].
    slot_generation: AtomicU64,
    /// Tables whose member detached during this pump's lifetime; a rejoin is
    /// resumed via held-floor replay instead of a snapshot.
    detached: Mutex<HashSet<MemberKey>>,
    /// Published tables this source is holding the ack floor for until their
    /// dataset joins, with the instant each hold was installed (see
    /// [`AckTable::reserve`] and [`Self::release_unclaimed_reservations`]).
    /// Installed once, on the first member to attach to a resuming slot.
    reservations: Mutex<HashMap<MemberKey, std::time::Instant>>,
    /// Whether [`Self::reservations`] has been populated — the decision is
    /// made once per source, by whichever member attaches first.
    reservations_installed: AtomicBool,
    /// `reservations.len()`, maintained under that mutex so the pump's
    /// per-event expiry sweep is one relaxed load in the steady state (holds
    /// exist only between a resume and the last member joining) instead of a
    /// lock acquisition.
    outstanding_reservations: AtomicUsize,
    /// What the source server does on its own about this slot, as read during the
    /// first member's setup.
    ///
    /// Kept here so the shutdown message can state what removes the slot without
    /// connecting to ask. A retained slot is not dropped at shutdown, so that path
    /// opens no connection at all — and shutdown must never wait on the source for
    /// a log line.
    retention_posture: Mutex<Option<retention::SlotRetentionPosture>>,
}

impl SharedSource {
    fn new(key: SourceKey, params: ReplicationParams) -> Self {
        Self {
            key,
            params,
            setup_lock: tokio::sync::Mutex::new(()),
            members: Mutex::new(HashMap::new()),
            ack: Arc::new(AckTable::default()),
            pump_started: AtomicBool::new(false),
            joined_head: Mutex::new(None),
            restart_requested: AtomicBool::new(false),
            dead: AtomicBool::new(false),
            watermark_notify: Arc::new(Notify::new()),
            position_write_lock: Arc::new(tokio::sync::Mutex::new(())),
            orphaned_positions: Mutex::new(Vec::new()),
            slot_created_fresh: AtomicBool::new(false),
            slot_generation: AtomicU64::new(0),
            detached: Mutex::new(HashSet::new()),
            reservations: Mutex::new(HashMap::new()),
            retention_posture: Mutex::new(None),
            reservations_installed: AtomicBool::new(false),
            outstanding_reservations: AtomicUsize::new(0),
        }
    }

    fn member(&self, key: &MemberKey) -> Option<Arc<MemberHandle>> {
        lock(&self.members).get(key).cloned()
    }

    fn live_members(&self) -> Vec<(MemberKey, Arc<MemberHandle>)> {
        lock(&self.members)
            .iter()
            .map(|(k, v)| (k.clone(), Arc::clone(v)))
            .collect()
    }

    /// The smallest `pg_replication_ready_lag` of the members.
    fn least_ready_lag(&self) -> std::time::Duration {
        lock(&self.members)
            .values()
            .map(|member| member.ready_lag)
            .min()
            .unwrap_or(self.params.ready_lag)
    }

    fn live_member_count(&self) -> usize {
        lock(&self.members).len()
    }

    fn for_each_member_metrics(&self, f: impl Fn(&ReplicationMetricsCollector)) {
        for (_, m) in self.live_members() {
            f(&m.metrics);
        }
    }

    /// Publish one boundary's accumulated metrics to every live member in a
    /// single pass. Replaces the several separate `for_each_member_metrics`
    /// walks a commit/keepalive used to do (reader timing + `confirmed_flush` +
    /// commit watermark) — one `live_members()` snapshot, one iteration. Skips
    /// the members lock entirely when there is nothing to report.
    fn flush_member_metrics(&self, b: &BoundaryMetrics) {
        if b.input_wait_us == 0
            && b.processing_us == 0
            && b.server_wal_end == 0
            && b.confirmed_flush_lsn == 0
            && b.commit_watermark.is_none()
        {
            return;
        }
        self.for_each_member_metrics(|m| {
            if b.input_wait_us > 0 {
                m.add_reader_input_wait_micros(b.input_wait_us);
            }
            if b.processing_us > 0 {
                m.add_reader_processing_micros(b.processing_us);
            }
            if b.server_wal_end > 0 {
                m.set_server_wal_end(b.server_wal_end);
            }
            if b.confirmed_flush_lsn > 0 {
                m.set_confirmed_flush_lsn(b.confirmed_flush_lsn);
            }
            if let Some(at) = b.commit_watermark {
                m.record_commit_watermark(at);
            }
        });
    }

    /// Detach a member: stop routing to it but hold its ack floor so the slot
    /// never acknowledges past what it durably applied. See the module docs
    /// for why the hold (and the WAL retention it causes) is intentional.
    ///
    /// A member that detaches while its initial snapshot was still running has
    /// an accelerator missing base rows that WAL replay can never provide, so
    /// its table is (best-effort) removed from the publication — any rejoin,
    /// in-process or after a restart, then re-adds the table and takes a fresh
    /// snapshot.
    /// Detach a member from the shared slot. `stalls_slot` distinguishes a
    /// genuine, unhealed stall (the member's changes stream died and its ack
    /// floor now pins WAL for every slot-mate until it rejoins or spiced
    /// restarts — a page-worthy, ERROR-level condition) from a self-healing
    /// supersede (an already-closed member being replaced by an incoming
    /// re-subscription, which re-attaches immediately — only WARN).
    fn detach_member(&self, key: &MemberKey, reason: &str, stalls_slot: bool) {
        let removed = lock(&self.members).remove(key);
        // A dataset another instance writes now left on purpose: the new
        // writer resumes the slot at once, so nothing is stalled.
        let released = removed
            .as_ref()
            .is_some_and(|member| crate::cdc::take_released_dataset(&member.dataset_name));
        let stalls_slot = stalls_slot && !released;
        // The writer sweeps members, so anything this one published but had not yet
        // had written would be dropped on the floor by the removal above. Hand it
        // over rather than writing it here, which would make a second writer.
        if let Some(member) = &removed
            && let Some(slot) = self.ack.slot(key)
            && slot.pending() > slot.recorded()
        {
            lock(&self.orphaned_positions).push(OrphanedPosition {
                dataset: member.dataset_name.clone(),
                store: Arc::clone(&member.applied_lsn_store),
                slot,
                write_back_registry: member.write_back_registry.clone(),
            });
            self.watermark_notify.notify_one();
        }
        let was_snapshotting = self.ack.detach(key);
        lock(&self.detached).insert(key.clone());
        if let Some(member) = removed {
            // Flip the membership-liveness gauge to detached (0) so the state is
            // observable, not only logged (#11644). A superseding re-subscription
            // re-attaches (back to 1) via `mark_member_attached` on rejoin.
            member.metrics.mark_member_detached();
            if released {
                tracing::info!(
                    "{}",
                    released_member_message(&member.dataset_name, &self.key.slot_name)
                );
            } else if stalls_slot {
                tracing::error!(
                    dataset = %member.dataset_name,
                    table = %format_member(key),
                    slot = %self.key.slot_name,
                    reason,
                    was_snapshotting,
                    "shared replication member detached; its last applied LSN now pins WAL \
                     retention for the shared slot until the dataset rejoins or spiced restarts \
                     (watch dataset_postgres_replication_member_attached and \
                     dataset_postgres_replication_lag_bytes)"
                );
            } else {
                tracing::warn!(
                    dataset = %member.dataset_name,
                    table = %format_member(key),
                    slot = %self.key.slot_name,
                    reason,
                    was_snapshotting,
                    "shared replication member detached and is being replaced by a new \
                     subscription (rejoin in progress)"
                );
            }
        }
        if was_snapshotting {
            let params = self.params.clone();
            let (schema_name, table_name) = key.clone();
            let slot_name = self.key.slot_name.clone();
            tokio::spawn(async move {
                let removal =
                    slot::remove_table_from_publication(&params, &schema_name, &table_name).await;
                let cause = match removal {
                    Ok(slot::PublicationRemoval::Removed) => return,
                    Ok(slot::PublicationRemoval::StillPublished) => {
                        "the publication includes it through FOR ALL TABLES or FOR TABLES IN \
                         SCHEMA, which cannot drop a single table"
                            .to_string()
                    }
                    Err(e) => e.to_string(),
                };
                tracing::warn!(
                    table = %format!("{schema_name}.{table_name}"),
                    slot = %slot_name,
                    "failed to remove mid-snapshot table from the shared publication; \
                     re-adding the dataset will resume WITHOUT a fresh snapshot — drop \
                     the table from the publication manually before re-adding: {cause}"
                );
            });
        }
    }

    /// Hold the ack floor at the slot's resume LSN for every published table
    /// that has no member yet, so the slot cannot acknowledge changes belonging
    /// to a dataset that has not joined this source yet (#12609).
    ///
    /// Decided once per source, by the first member to attach, under the setup
    /// lock and before the pump starts — so the floor is pinned before the
    /// first connect can credit anyone.
    fn install_reservations(&self, setup: &slot::SharedMemberSetup) {
        if self.reservations_installed.swap(true, Ordering::AcqRel) {
            return;
        }
        // Only a *resuming* slot is owed anything below a join point.
        // `created_fresh` covers both cases where nothing is: a slot this
        // process created, and one fast-forwarded past its history for a
        // re-bootstrap — that one only happens when every member re-snapshots
        // (`slot_is_disposable`), which is what makes discarding the history
        // safe there and holding a floor pointless. A slot whose
        // `confirmed_flush_lsn` the catalog has not published yet offers no
        // floor worth holding (0 would pin the ack forever).
        if setup.slot.created_fresh || setup.slot.consistent_lsn == 0 {
            return;
        }
        let resume_lsn = setup.slot.consistent_lsn;
        let held: Vec<MemberKey> = setup
            .publication_tables
            .iter()
            .filter(|key| self.ack.reserve(key, resume_lsn))
            .cloned()
            .collect();
        if held.is_empty() {
            return;
        }
        tracing::info!(
            slot = %self.key.slot_name,
            tables = held.len(),
            resume_lsn = %slot::format_lsn(resume_lsn),
            "holding the shared slot's ack floor for published tables whose dataset has not \
             joined yet"
        );
        let now = std::time::Instant::now();
        let mut reservations = lock(&self.reservations);
        for key in held {
            reservations.insert(key, now);
        }
        self.outstanding_reservations
            .store(reservations.len(), Ordering::Relaxed);
    }

    /// A member has taken over its reservation (or joined a table that never
    /// had one) — stop tracking it as unclaimed. The ack entry itself is kept:
    /// [`AckTable::register`] hands the held floor to the member.
    fn claim_reservation(&self, key: &MemberKey) {
        let mut reservations = lock(&self.reservations);
        reservations.remove(key);
        self.outstanding_reservations
            .store(reservations.len(), Ordering::Relaxed);
    }

    /// Holds no dataset has claimed within `grace`, removed from tracking as
    /// they are returned: the caller releases each one exactly once, rather
    /// than a per-second sweep re-spawning a release that is already in flight.
    fn take_expired_reservations(&self, grace: std::time::Duration) -> Vec<MemberKey> {
        // The pump sweeps per decoded event; nothing held is the steady state.
        if self.outstanding_reservations.load(Ordering::Relaxed) == 0 {
            return Vec::new();
        }
        let mut reservations = lock(&self.reservations);
        let expired: Vec<MemberKey> = reservations
            .iter()
            .filter(|(_, held_since)| held_since.elapsed() >= grace)
            .map(|(key, _)| key.clone())
            .collect();
        for key in &expired {
            reservations.remove(key);
        }
        self.outstanding_reservations
            .store(reservations.len(), Ordering::Relaxed);
        expired
    }

    /// Release holds no dataset claimed within `grace`.
    ///
    /// A table can sit in the publication with no dataset behind it — one
    /// removed from the spicepod, or renamed — and its hold would otherwise pin
    /// WAL retention for the whole slot forever. Dropping the table from the
    /// publication first is what makes releasing the floor safe rather than a
    /// second silent-loss path: an unpublished table produces no more changes,
    /// and if the dataset ever comes back, `table_added` sends it through the
    /// initial-snapshot path instead of a resume.
    ///
    /// A publication that includes the table without naming it (`FOR ALL
    /// TABLES`, `FOR TABLES IN SCHEMA`) cannot drop it, and a hold kept until it
    /// does would pin WAL for the life of the slot (#13032). There the floor is
    /// released with the table still published, which is safe for a different
    /// reason: the slot then acknowledges past anything a returning dataset
    /// recorded, and `super::rebuild_cause` rebuilds it from the source rather
    /// than resuming across the changes nobody consumed.
    fn release_unclaimed_reservations(self: &Arc<Self>, grace: std::time::Duration) {
        for key in self.take_expired_reservations(grace) {
            let params = self.params.clone();
            let slot_name = self.key.slot_name.clone();
            let publication = self.params.publication_name.clone();
            let grace_secs = grace.as_secs();
            let source = Arc::clone(self);
            tokio::spawn(async move {
                // The setup lock is what `attach_member` holds while it adds a
                // table to the publication and registers, so taking it here
                // makes "is this table still unsubscribed?" a decision the
                // attach path cannot land inside. A dataset that arrives first
                // wins and keeps its table published; one that arrives after
                // finds the table gone from the publication and takes a fresh
                // snapshot, which is correct either way.
                let _guard = source.setup_lock.lock().await;
                if source.member(&key).is_some() {
                    return;
                }
                let (schema_name, table_name) = key.clone();
                match slot::remove_table_from_publication(&params, &schema_name, &table_name).await
                {
                    // Only release the floor once the table is provably out of
                    // the publication: while it is still published its changes
                    // keep arriving with no member to route them to, and acking
                    // past them would be the very loss this hold exists to
                    // prevent.
                    Ok(slot::PublicationRemoval::Removed) => {
                        tracing::error!(
                            table = %format_member(&key),
                            slot = %slot_name,
                            publication = %publication,
                            grace_secs,
                            "no dataset subscribed to a published table on this shared slot \
                             within the grace period; it was pinning WAL retention for every \
                             dataset on the slot, so it is being dropped from the publication \
                             and the slot's acknowledgement released. Re-adding a dataset for \
                             this table will take a fresh initial snapshot"
                        );
                        source.ack.release(&key);
                    }
                    // The publication includes the table without naming it
                    // (`FOR ALL TABLES`, `FOR TABLES IN SCHEMA`), so no drop can
                    // ever succeed and holding on would pin WAL for the life of
                    // the slot. Release it anyway: a dataset that joins this
                    // table later finds the slot acknowledged past its recorded
                    // position and is rebuilt from the source
                    // (`RebuildCause::AcknowledgedPast`), and one with no record
                    // is loaded from the source — neither resumes over the
                    // changes acknowledged here.
                    Ok(slot::PublicationRemoval::StillPublished) => {
                        let table = format_member(&key);
                        tracing::warn!(
                            table = %table,
                            slot = %slot_name,
                            publication = %publication,
                            grace_secs,
                            "{}",
                            implicitly_published_release_message(
                                &table,
                                &slot_name,
                                &publication,
                                grace_secs,
                            )
                        );
                        source.ack.release(&key);
                    }
                    Err(e) => {
                        // Keep the hold and re-arm the grace period so the next
                        // sweep tries again, rather than leaving a table pinning
                        // WAL with nothing watching it.
                        let mut reservations = lock(&source.reservations);
                        reservations.insert(key, std::time::Instant::now());
                        source
                            .outstanding_reservations
                            .store(reservations.len(), Ordering::Relaxed);
                        tracing::warn!(
                            table = %format!("{schema_name}.{table_name}"),
                            slot = %slot_name,
                            "failed to drop an unsubscribed table from the shared publication; \
                             the shared slot keeps holding WAL for it and will retry. Drop it \
                             manually to release retention now: {e}"
                        );
                    }
                }
            });
        }
    }

    /// Lazily detach members whose receiving stream has been dropped.
    fn reap_closed_members(&self) {
        let closed: Vec<MemberKey> = lock(&self.members)
            .iter()
            .filter(|(_, m)| m.sender.is_closed())
            .map(|(k, _)| k.clone())
            .collect();
        for key in closed {
            self.detach_member(&key, "changes stream receiver dropped", true);
        }
    }
}

/// Logged when a dataset stops consuming its replication slot because this instance
/// no longer writes it ([`crate::cdc::release_dataset`]): another instance took it
/// over, or this instance's writer lease lapsed before it could renew it. The two
/// look the same here, so the message names both.
fn released_member_message(dataset: &str, slot: &str) -> String {
    format!(
        "Dataset '{dataset}' stopped consuming PostgreSQL replication slot '{slot}', because this instance no longer writes it: another Spice instance took it over, or this instance could not renew its writer lease in the state location in time. The instance that writes it next resumes the slot from the last saved change."
    )
}

fn format_member(key: &MemberKey) -> String {
    format!("{}.{}", key.0, key.1)
}

/// Logged when an unclaimed hold is released on a table its publication cannot
/// drop (see [`SharedSource::release_unclaimed_reservations`]).
fn implicitly_published_release_message(
    table: &str,
    slot: &str,
    publication: &str,
    grace_secs: u64,
) -> String {
    format!(
        "No dataset subscribed to table '{table}' on shared replication slot '{slot}' within \
         {grace_secs}s, and publication '{publication}' includes it through `FOR ALL TABLES` or \
         `FOR TABLES IN SCHEMA`, so it cannot be dropped from the publication; the slot stops \
         holding WAL for it so retention does not grow without bound. A dataset added for this \
         table later is reloaded from the source if the changes since it last ran are no longer \
         retained. See: https://spiceai.org/docs/components/data-connectors/postgres"
    )
}

/// Entry point: subscribe one dataset to its shared replication source.
///
/// Mirrors [`super::start_replication_stream`]'s lazy contract — setup runs on
/// first poll and setup errors surface through the stream.
pub fn subscribe(input: ReplicationStreamInput) -> ChangesStream {
    Box::pin(
        stream::once(async move { subscribe_inner(input).await }).flat_map(|result| match result {
            Ok(stream) => stream,
            Err(e) => stream::once(async move { Err(super::stream_error(&e)) }).boxed(),
        }),
    )
}

async fn subscribe_inner(input: ReplicationStreamInput) -> Result<ChangesStream> {
    let key = SourceKey::from_params(&input.params);

    // A source can die (pump exit) between us fetching it and acquiring its
    // setup lock; retry against a fresh registry entry.
    for _attempt in 0..3 {
        let source = get_or_create_source(&key, &input.params);
        let guard = source.setup_lock.lock().await;
        if source.dead.load(Ordering::Acquire) {
            drop(guard);
            continue;
        }
        return attach_member(&source, input).await;
    }
    Err(Error::SharedSourceUnavailable {
        slot: key.slot_name,
    })
}

fn get_or_create_source(key: &SourceKey, params: &ReplicationParams) -> Arc<SharedSource> {
    let mut registry = lock(&REGISTRY);
    if let Some(existing) = registry.get(key)
        && !existing.dead.load(Ordering::Acquire)
    {
        return Arc::clone(existing);
    }
    let source = Arc::new(SharedSource::new(key.clone(), params.clone()));
    registry.insert(key.clone(), Arc::clone(&source));
    source
}

/// Take on, for the source as a whole, what this member's slot setup established.
///
/// Runs before the joining member is registered, so everything here describes the
/// source as it was *without* it: the members already attached, and the floors
/// already held.
///
/// Callers must hold [`SharedSource::setup_lock`] — `attach_member` does, which is
/// also what keeps the replacement handling below from racing the pump's own
/// recovery of the same slot.
async fn apply_slot_setup(
    source: &Arc<SharedSource>,
    setup: &slot::SharedMemberSetup,
    metrics: &ReplicationMetricsCollector,
) {
    // Whichever member set the slot up read this; keep it for the shutdown
    // message, which has no connection of its own to ask on.
    *lock(&source.retention_posture) = Some(setup.slot.retention_posture);
    if setup.slot.created_fresh {
        source.slot_created_fresh.store(true, Ordering::Release);
    }
    if setup.slot.consistent_lsn > 0 {
        source.ack.seed(setup.slot.consistent_lsn);
        metrics.set_confirmed_flush_lsn(setup.slot.consistent_lsn);
    }
    // Did this setup put a different slot under the members already streaming here?
    // Their positions were measured against the one that was there before, and a
    // slot created at the current WAL position cannot reach them.
    let replaced = match setup.slot.history {
        slot::SlotHistory::ReplacedInvalidated => true,
        // Nothing existed to create a replacement *of* until this source has a
        // member: the first one to arrive is what creates the slot in the ordinary
        // case, and there is no history behind it.
        slot::SlotHistory::CreatedFromAbsent => !source.live_members().is_empty(),
        // `FastForwarded` discards history for every member too, but keying on it
        // needs to be measured against two held-floor tests (#12609) that this
        // cannot run — tracked in #13305.
        slot::SlotHistory::Kept | slot::SlotHistory::FastForwarded => false,
    };
    if replaced {
        install_replacement_slot(source, setup.slot.consistent_lsn).await;
    }
    // Before anything can be credited on this source, pin the floor for the
    // published tables whose datasets have not joined yet — including, when
    // this member is the first to arrive on a resuming slot, the ones that will
    // join after it.
    source.install_reservations(setup);
}

/// Register one member on the source (caller holds the setup lock):
/// validate + publication ADD TABLE + slot create-if-first, decide whether a
/// snapshot is needed, wire the routing channel, and start the pump if this is
/// the first member.
async fn attach_member(
    source: &Arc<SharedSource>,
    input: ReplicationStreamInput,
) -> Result<ChangesStream> {
    let ReplicationStreamInput {
        dataset_name,
        params,
        schema,
        primary_keys,
        schema_name,
        table_name,
        metrics,
        policy,
        applied_lsn_store,
        write_back_registry,
    } = input;
    let member_key: MemberKey = (schema_name.clone(), table_name.clone());

    // All members of a shared slot must agree on the publication — the pump
    // opens one replication connection with one publication name.
    if params.publication_name != source.params.publication_name {
        return Err(Error::SharedPublicationMismatch {
            dataset: dataset_name,
            expected: source.params.publication_name.clone(),
            got: params.publication_name,
        });
    }

    // The pump serves every member over ONE connection built from the first
    // subscriber's params. Reject members whose connection-level settings
    // differ rather than silently using someone else's — a mismatched
    // sslmode, for example, would otherwise quietly downgrade (or break) the
    // transport this dataset asked for. (host/port/database/user are already
    // part of the registry key; member-level knobs like the snapshot batch
    // size stay per-dataset.)
    if let Some(param) = connection_params_mismatch(&params, &source.params) {
        return Err(Error::SharedConnectionParamsMismatch {
            dataset: dataset_name,
            param,
        });
    }

    // Slot lifetime is not a connection parameter, but it *is* a property of
    // the slot rather than of one member: the slot is released on shutdown, and
    // its history discarded when re-bootstrapping, exactly when
    // `slot_is_disposable` holds. A member that needs the history retained --
    // because it does not re-snapshot, whether its accelerator persists or its
    // initial snapshot is disabled -- would resume from a `confirmed_flush_lsn`
    // no longer backed by retained WAL, and silently serve a gap.
    //
    // Compare the same predicate the two action sites use (`drop_slot_if_ephemeral`
    // and `slot::advance_slot_for_rebootstrap`) rather than `ephemeral_accelerator`
    // alone. Both act on the params of whichever member opened the source, so a
    // pair that agrees on ephemerality but disagrees on `snapshot_on_resume`
    // would otherwise have its slot's fate decided by join order -- and in one
    // order that discards history the non-snapshotting member depends on.
    if params.slot_is_disposable() != source.params.slot_is_disposable() {
        return Err(Error::SharedSlotDurabilityMismatch {
            dataset: dataset_name,
            slot: source.key.slot_name.clone(),
            joining: slot_lifetime_description(params.slot_is_disposable()),
            existing: slot_lifetime_description(source.params.slot_is_disposable()),
        });
    }

    if let Some(existing) = source.member(&member_key) {
        if existing.sender.is_closed() {
            // The previous subscription's receiver is gone (dataset reload,
            // failed sink) but the pump hasn't reaped it yet — detach it now
            // so this is a rejoin, not a duplicate.
            source.detach_member(&member_key, "superseded by a new subscription", false);
        } else {
            return Err(Error::SharedTableAlreadySubscribed {
                schema: schema_name,
                table: table_name,
                slot: source.key.slot_name.clone(),
            });
        }
    }

    // Slot + publication DDL (idempotent, retried on transient errors).
    let setup_started = std::time::Instant::now();
    let setup = slot::setup_shared_member(
        &source.params,
        &schema_name,
        &table_name,
        params.previous_slot.as_deref(),
    )
    .await?;
    apply_slot_setup(source, &setup, &metrics).await;
    *lock(&source.joined_head) = Some((setup.current_wal_lsn, setup_started));
    if let (Some(previous), Some(outcome)) = (&params.previous_slot, &setup.previous_slot) {
        super::previous_slot::report(&dataset_name, previous, outcome);
    }
    if let Some(found) = &setup.other_inactive_slots {
        super::previous_slot::report_inactive_generated_slots(&dataset_name, found);
    }

    let rejoining = lock(&source.detached).remove(&member_key);
    // Snapshot when this slot epoch has no usable history for the table:
    // table newly added to the publication (late-added dataset, or a rejoin
    // after a failed snapshot — mid-bootstrap detach removes the table from
    // the publication), or a slot created fresh this process (regardless of
    // leftover publication membership). A plain rejoin skips it — the held
    // ack floor guarantees the gap is still in WAL and will be replayed.
    //
    // `snapshot_on_resume` overrides all of that: a non-persistent
    // accelerator starts empty every boot, so WAL replay alone can never
    // reconstruct it — snapshot-then-replay is the only correct sequence.
    //
    // `super::creation_cause` holds that disjunction *and* the sentence that
    // explains it, so the reason logged below cannot describe a different rule
    // from the one that decided (the same reason `super::rebuild_cause` exists).
    let creation_cause = super::creation_cause(super::CreationInputs {
        source_read_policy: if params.snapshot_on_resume {
            if params.ephemeral_accelerator {
                super::SourceReadPolicy::EveryStartEphemeral
            } else {
                super::SourceReadPolicy::EveryStartConfigured
            }
        } else {
            super::SourceReadPolicy::WhenHistoryIsMissing
        },
        table_added: setup.table_added,
        slot_created_this_process: !rejoining && source.slot_created_fresh.load(Ordering::Acquire),
    });
    let need_snapshot = creation_cause.is_some();

    let snapshotting = need_snapshot && params.initial_snapshot;

    // How far a previous process advanced this acceleration. Whether that is a gap
    // this slot cannot supply — and what to tell the operator when it is — is
    // `super::rebuild_cause`'s, computed once the member is seated below. A gap
    // the stream cannot fill is handed to the consumer, which owns the accelerator
    // and can replace its contents atomically (see
    // `cdc::ChangeEnvelope::history_unavailable`).
    let watermark = match applied_lsn_store.load().await {
        Ok(watermark) => watermark,
        Err(e) => {
            // Reading it failed, so we cannot prove the gap is fillable — the
            // acceleration is rebuilt: a needless rebuild costs a re-read, while a
            // wrong resume silently keeps rows the source has deleted.
            tracing::warn!(
                dataset = %dataset_name,
                "could not read how far this acceleration has been advanced, so it will be rebuilt from the source rather than resumed on an unproven position: {e}"
            );
            super::RecordedPosition::Unusable(super::UnusableReason::Unreadable)
        }
    };
    // A recorded position ahead of the source's current WAL position cannot
    // belong to this server's history — the source was restored or rewound since
    // it was recorded (see `recorded_position_is_ahead_of_source`). Downgrade it
    // BEFORE classification and seating: resuming on it would keep pre-restore
    // rows, and seating it as the replay floor would silently suppress every
    // legitimate post-restore change at or below it.
    let watermark = if super::recorded_position_is_ahead_of_source(
        &watermark,
        setup.current_wal_lsn,
    ) {
        if let super::RecordedPosition::At(recorded) = &watermark {
            tracing::warn!(
                dataset = %dataset_name,
                recorded_lsn = recorded.lsn,
                current_wal_lsn = setup.current_wal_lsn,
                "Dataset '{dataset_name}' recorded its acceleration as applied up to a position ahead of the source's current WAL position, which means the source was restored or rewound (for example from a backup or point-in-time recovery) after the position was recorded, so the acceleration will be rebuilt from the source rather than resumed — resuming would keep pre-restore rows and skip post-restore changes. See: https://spiceai.org/docs/components/data-connectors/postgres"
            );
        }
        super::RecordedPosition::Unusable(super::UnusableReason::RewoundSource)
    } else {
        watermark
    };
    // Absence of a watermark is evidence of a gap only when the acceleration
    // could be holding rows this process did not load AND a position could have
    // been recorded. An ephemeral acceleration boots empty, so absence means
    // nothing is there; a store that cannot record (no durable sidecar) makes
    // absence permanent, and rebuilding on it would re-read the whole table on
    // every restart rather than once.
    let tracks_positions = applied_lsn_store.records_positions();
    if !params.ephemeral_accelerator && !tracks_positions {
        tracing::warn!(
            dataset = %dataset_name,
            "this acceleration persists across restarts but has nowhere to record how far it has been advanced, so a replication slot that is dropped or invalidated cannot be detected and rows deleted at the source while it was gone would survive here"
        );
    }
    // Seat the member *before* classifying it, and classify against the floor it was
    // actually seated at.
    //
    // `setup.slot.consistent_lsn` was read while the slot's DDL was being set up, and
    // the pump does not take `setup_lock` — so it can acknowledge more WAL between
    // that read and this registration. Classifying on the stale snapshot and then
    // seating the member at the current floor is a silent skip in exactly the shape
    // this change exists to fix: the watermark reads as reachable, while the member
    // starts above it. Registering first closes the window, because the floor it is
    // seated at is then a fact rather than a prediction.
    //
    // `register` also takes over any hold installed for this table through its rejoin
    // branch, keeping the held floor — so the replay this member is owed starts where
    // the slot resumed, not where a slot-mate was credited.
    let (sender, mut receiver) = member_mailbox(params.member_channel_capacity);
    // This member's own echo filter, if it is a durable write-back dataset (see
    // `MemberMailboxReceiver::pop`) — the registry is cloned here because
    // `write_back_registry` itself is moved into `MemberHandle` below.
    receiver.echo_filter = write_back_registry
        .clone()
        .map(|registry| EchoFilter::new(registry, dataset_name.clone()));
    // Grouping signal for the analysis: record which shared slot this dataset joined.
    // (Membership liveness is marked by `mark_member_attached` below.)
    metrics.set_slot_name(source.key.slot_name.clone());
    source.ack.register(&member_key, snapshotting);
    source.claim_reservation(&member_key);
    let ack_slot = source.ack.slot(&member_key);

    // Emptiness licenses skipping the rebuild only when something *else* is going
    // to load the table, hence the `snapshotting` gate. When no snapshot runs — a
    // pre-existing slot whose publication already carries this table, or snapshots
    // disabled outright — the rebuild is the only thing that would populate the
    // acceleration, and skipping it would resume from the slot's position and
    // leave every row that predates it missing for good.
    let acceleration_is_empty = params.acceleration.is_provably_empty();
    let load_runs_without_rebuild = acceleration_is_empty && snapshotting;
    // The same observation against a watermark that is *present*, which says the
    // opposite — see `super::rebuild_cause`, which owns the reasoning. The gate is
    // the one above inverted for the same reason it is there: a snapshot going to
    // populate the table leaves no gap, and nothing else loading it makes the
    // rebuild the only thing that will.
    //
    // Passed as the observed state, not as `is_provably_empty()`, because
    // inverting the question inverts which answer is the cautious one. Above, an
    // unproven probe answering `false` keeps the rebuild; here `false` would
    // *skip* one — so a probe that failed after the table was recreated would
    // resume on the surviving watermark and leave every row below it missing,
    // which is the hole this whole path exists to close. Only a positive
    // `NonEmpty` licenses the resume, and `rebuild_cause` reports `Empty` and
    // `Unknown` as the different events they are.
    let contents_implying_gap = (!snapshotting).then_some(params.acceleration);
    // The floor passed here is the one the member was *actually* seated at above,
    // not the snapshot `setup` was built from — see the registration comment for
    // why the difference is a silent skip rather than a rounding error.
    let seated_floor = ack_slot.as_ref().map_or(0, |slot| slot.committed());
    let rebuild_cause = super::rebuild_cause(
        &watermark,
        setup.slot_restart_lsn,
        setup.slot.consistent_lsn.max(seated_floor),
        super::absence_implies_gap(
            params.ephemeral_accelerator,
            tracks_positions,
            load_runs_without_rebuild,
            params.acceleration,
        ),
        contents_implying_gap,
    );
    let rebuild_via_consumer = rebuild_cause.is_some();
    // Recorded, not exported: the operator is told which cause fired by the
    // warning below, and this is the same fact in the form an integration test
    // can assert (see `ReplicationMetricsCollector::rebuild_cause`). Set
    // unconditionally, so a clean resume clears a cause an earlier attach left
    // behind on the reused collector.
    metrics.set_rebuild_cause(rebuild_cause.map(super::RebuildCause::label));

    // A member resuming on a position a previous process recorded already has a
    // durable position, even though nothing has been committed in *this* process.
    // Seeding it lets an idle member carry that position forward (see
    // `flush_idle_watermarks`) instead of waiting for a change that may never come
    // — and, through the member's `committed` floor, keeps the coming reconnect
    // replay from re-delivering commits the acceleration durably holds (see
    // `AckSlot::seat_recorded` for why re-delivery loses writes on a durable
    // write-back dataset).
    //
    // A rebuild whose position is still sound seats it too: the re-read already
    // holds every change at or below it, and replaying them after the dataset is
    // ready serves older states of the table (see
    // `RebuildCause::keeps_recorded_position`).
    if let (Some(slot), super::RecordedPosition::At(resumed)) = (&ack_slot, &watermark)
        && rebuild_cause.is_none_or(super::RebuildCause::keeps_recorded_position)
    {
        slot.seat_recorded(resumed.lsn);
    }
    lock(&source.members).insert(
        member_key.clone(),
        Arc::new(MemberHandle {
            dataset_name: dataset_name.clone(),
            schema: Arc::clone(&schema),
            primary_keys: primary_keys.clone(),
            generated_columns: setup.generated_columns.clone(),
            column_type_oids: setup.column_type_oids.clone(),
            policy,
            sender,
            metrics: Arc::clone(&metrics),
            ready_lag: params.ready_lag,
            applied_lsn_store: Arc::clone(&applied_lsn_store),
            watermark_notify: Arc::clone(&source.watermark_notify),
            write_back_registry,
        }),
    );
    // Membership liveness is now observable (`dataset_postgres_replication_member_attached`):
    // this dataset is an attached member of the shared slot. Covers both a fresh
    // join and an in-process rejoin (both reach here); the paired `mark_member_detached`
    // in `detach_member` flips it to 0 when the member leaves (#11644).
    metrics.mark_member_attached();
    crate::cdc::clear_released_dataset(&dataset_name);

    tracing::info!(
        dataset = %dataset_name,
        table = %format_member(&member_key),
        slot = %source.key.slot_name,
        publication = %source.params.publication_name,
        snapshot = need_snapshot,
        rejoining,
        members = source.live_member_count(),
        "dataset joined shared replication slot"
    );
    if !setup.generated_columns.is_empty() {
        tracing::warn!(
            dataset = %dataset_name,
            columns = ?setup.generated_columns,
            "source table has GENERATED column(s): Postgres does not publish generated \
             columns over logical replication, so they are populated by the initial \
             snapshot but will be NULL on replicated changes. Exclude them from the \
             dataset schema if NULLs are unacceptable."
        );
    }

    if !source.pump_started.swap(true, Ordering::AcqRel) {
        let pump_source = Arc::clone(source);
        tokio::spawn(run_pump(
            pump_source,
            crate::cdc::ShutdownDrainGuard::hold(),
        ));
        tokio::spawn(run_applied_lsn_writer(
            Arc::clone(source),
            params.watermark_flush_interval,
        ));
    } else if !snapshotting {
        // A resuming/rejoining member needs the pump to reconnect so Postgres
        // re-sends Relation messages (and replays its held WAL) — joins
        // coalesce; the flag is cleared once per reconnect. A snapshotting
        // member does NOT: it stays held until its snapshot completes, and
        // the completion hook requests the reconnect then. Skipping the
        // join-time reconnect also keeps a crash-looping member (e.g. a
        // snapshot that keeps failing on an unsupported column) from forcing
        // a reconnect storm on the healthy members.
        source.restart_requested.store(true, Ordering::Release);
    }

    // Head of the member's stream: initial snapshot (its last envelope flips
    // is_dataset_ready), or an immediate ready signal when resuming.
    //
    // While the snapshot runs, the pump does NOT route WAL to this member
    // (its `bootstrapping` ack entry both signals that and holds the join-LSN
    // floor), so one member's long snapshot never back-pressures the others
    // through its undrained channel. When the snapshot completes, the
    // `bootstrap_finished` hook flips the member live and asks the pump to
    // reconnect — Postgres resumes from the held floor and replays the
    // member's gap (idempotent for everyone).
    // Flips the member live and asks the pump to reconnect, so Postgres replays
    // from the held floor. Shared by the two held-at-join arms below: after a
    // clean snapshot, and after the consumer has been told to reload.
    let live_flip_hook = |source: &Arc<SharedSource>, key: &MemberKey| {
        let hook_source = Arc::clone(source);
        let hook_key = key.clone();
        let mut hook_fired = false;
        stream::poll_fn(move |_| {
            if !hook_fired {
                hook_fired = true;
                hook_source.ack.snapshot_finished(&hook_key);
                hook_source.restart_requested.store(true, Ordering::Release);
            }
            std::task::Poll::Ready(None)
        })
    };

    let head: ChangesStream = if rebuild_via_consumer {
        // One zero-row envelope asking the consumer to replace the accelerator's
        // contents from the source, then the same live-flip as a finished
        // snapshot. The consumer applies nothing further until the reload
        // completes, so the WAL that follows lands on top of it — back-pressure
        // in the member mailbox is what orders the two.
        // The signal carries the watermark committer, not a no-op one, so the
        // position is recorded when the consumer finishes the rebuild and commits
        // it. Without that, a rebuild would leave no watermark behind and the
        // very next start would rebuild again — re-reading the whole table on
        // every restart of a dataset whose source happens to be quiet.
        //
        // A real committer also keeps this envelope out of the consumer's
        // heartbeat stripping (which requires a no-op committer), so it reaches
        // the write path and is committed with the usual durability-then-commit
        // ordering.
        let signal_item = snapshot_watermark_envelope(
            &schema,
            Arc::clone(&source.watermark_notify),
            ack_slot,
            setup.slot.consistent_lsn,
            dataset_name.clone(),
            true,
        );
        let signal = stream::once(async move { signal_item });
        tracing::warn!(
            dataset = %dataset_name,
            table = %format_member(&member_key),
            slot = %source.key.slot_name,
            recorded_position = %match &watermark {
                super::RecordedPosition::At(watermark) => slot::format_lsn(watermark.lsn),
                _ => "none".to_string(),
            },
            slot_acknowledged_position = %slot::format_lsn(setup.slot.consistent_lsn),
            rebuild_cause = rebuild_cause.map_or("", super::RebuildCause::label),
            "{}",
            // `rebuild_via_consumer` is `rebuild_cause.is_some()`, so this arm
            // always has a cause; the fallback is unreachable rather than a
            // default worth reading.
            rebuild_cause.map_or_else(String::new, |cause| super::rebuild_log_message(
                &dataset_name,
                cause
            ))
        );
        // No snapshot runs on this path — the consumer's reload replaces it — so
        // the gauge's documented "finished, or skipped" state is reached here.
        // Leaving it at 0 would strand every readiness probe reading it.
        metrics.mark_bootstrap_complete();
        Box::pin(signal.chain(live_flip_hook(source, &member_key)))
    } else if snapshotting {
        // Reading a whole table is the most expensive thing an acceleration does,
        // and on this path the metrics say the least: the bootstrap counters
        // report rows and completion but never a duration (only a rebuild runs
        // through the timed refresh path), and none of them say why the read is
        // happening. So this line is the operator's whole account of it, and it
        // names the condition that fired rather than leaving them to infer it
        // from the slot and publication state.
        // `snapshotting` implies a cause, so the `if let` never falls through.
        if let Some(cause) = creation_cause {
            tracing::info!(
                dataset = %dataset_name,
                table = %format_member(&member_key),
                slot = %source.key.slot_name,
                creation_cause = cause.label(),
                "{}",
                super::creation_log_message(&dataset_name, cause)
            );
        }
        // Built before `dataset_name` is moved into the snapshot input below.
        let watermark_boundary = snapshot_watermark_envelope(
            &schema,
            Arc::clone(&source.watermark_notify),
            ack_slot,
            setup.slot.consistent_lsn,
            dataset_name.clone(),
            false,
        );
        let snapshot = bootstrap::snapshot_stream(bootstrap::SnapshotInput {
            params: params.clone(),
            schema_name,
            table_name,
            dataset_schema: Arc::clone(&schema),
            primary_keys,
            dataset_name,
            metrics,
        })?;
        // Flip the member live only on CLEAN snapshot completion. If the
        // snapshot errored, the member must stay `bootstrapping`: its
        // accelerator is missing base rows that WAL replay can never provide,
        // so the eventual detach tears its table out of the publication and a
        // rejoin re-snapshots from scratch.
        let saw_error = Arc::new(AtomicBool::new(false));
        let error_flag = Arc::clone(&saw_error);
        let snapshot = snapshot.inspect(move |item| {
            if item.is_err() {
                error_flag.store(true, Ordering::Release);
            }
        });
        let hook_source = Arc::clone(source);
        let hook_key = member_key.clone();
        let mut hook_fired = false;
        let flip_error_flag = Arc::clone(&saw_error);
        let bootstrap_finished = stream::poll_fn(move |_| {
            if !hook_fired {
                hook_fired = true;
                if !flip_error_flag.load(Ordering::Acquire) {
                    hook_source.ack.snapshot_finished(&hook_key);
                    hook_source.restart_requested.store(true, Ordering::Release);
                }
            }
            std::task::Poll::Ready(None)
        });
        // Record the snapshot's position, but ONLY for a snapshot that completed
        // cleanly — gated on the same flag as the live flip above.
        //
        // A failed snapshot ends its stream after yielding the error, so without
        // this gate the boundary would still be reached and could record a
        // watermark for an acceleration that is missing base rows. The next start
        // would then find that watermark reachable, resume, and never load the
        // rows the snapshot never delivered.
        //
        // The committer itself cannot be deferred, so when it does run, the
        // snapshot's rows are already durable.
        let mut boundary_item = Some(watermark_boundary);
        let boundary = stream::poll_fn(move |_| {
            let Some(item) = boundary_item.take() else {
                return std::task::Poll::Ready(None);
            };
            if saw_error.load(Ordering::Acquire) {
                return std::task::Poll::Ready(None);
            }
            std::task::Poll::Ready(Some(item))
        });
        Box::pin(snapshot.chain(boundary).chain(bootstrap_finished))
    } else {
        metrics.mark_bootstrap_complete();
        // Readiness is lag-based: a resuming member becomes Ready via lag-gated
        // WAL envelopes and the pump's keepalive heartbeats (see `deliver_commit`
        // and `run_pump`'s KeepAlive handling), not an immediate resume-time
        // ready signal that could mark a still-behind member Ready.
        Box::pin(stream::empty::<
            std::result::Result<ChangeEnvelope, StreamError>,
        >())
    };

    Ok(Box::pin(head.chain(receiver)))
}

/// Render the slot lifetime a member needs for
/// [`Error::SharedSlotDurabilityMismatch`], which describes both sides of the
/// disagreement in one sentence. Keyed on `slot_is_disposable`, so a member is
/// described by what it needs of the *slot*, not by its accelerator alone: a
/// dataset with `pg_replication_initial_snapshot: disabled` needs the history
/// retained even though its accelerator starts empty.
fn slot_lifetime_description(disposable: bool) -> &'static str {
    if disposable {
        "can be discarded at shutdown (an acceleration `mode` that starts empty on every restart, \
         and an initial snapshot that re-runs to rebuild it)"
    } else {
        "is retained across restarts so its history can be replayed (a file-backed acceleration \
         `mode`, or `pg_replication_initial_snapshot: disabled`)"
    }
}

/// Compare connection-level params of a joining member against the shared
/// source's. Returns the name of the first mismatched parameter, never its
/// value — passwords and certificate paths must not leak into error messages.
fn connection_params_mismatch(
    member: &ReplicationParams,
    source: &ReplicationParams,
) -> Option<&'static str> {
    use secrecy::ExposeSecret;
    if member.password.expose_secret() != source.password.expose_secret() {
        return Some("pg_pass");
    }
    if member.sslmode != source.sslmode {
        return Some("pg_sslmode");
    }
    if member.sslrootcert != source.sslrootcert {
        return Some("pg_sslrootcert");
    }
    None
}

/// How many times one pump will replace an invalidated slot inside
/// [`SLOT_INVALIDATION_WINDOW`] before giving up on the source.
const MAX_SLOT_REPLACEMENTS: usize = 3;
/// The window [`MAX_SLOT_REPLACEMENTS`] is counted over.
const SLOT_INVALIDATION_WINDOW: std::time::Duration = std::time::Duration::from_hours(1);

/// Bounds automatic replacement of an unusable slot.
///
/// Rate-limited rather than counted for the pump's lifetime. A process running for
/// months may legitimately be invalidated more than a handful of times — each one a
/// genuine recovery — whereas three inside an hour says the source cannot retain
/// enough WAL to cover this dataset, and replacing the slot again would only
/// repeat. That distinction matters because every replacement costs a full re-read
/// of every table on the slot, so an unbounded cycle turns a retention limit into
/// sustained load on the source it was protecting.
#[derive(Debug)]
struct SlotReplacementBudget {
    /// When each replacement inside the window happened, oldest first. Bounded by
    /// [`MAX_SLOT_REPLACEMENTS`].
    at: std::collections::VecDeque<std::time::Instant>,
}

impl SlotReplacementBudget {
    fn new() -> Self {
        Self {
            at: std::collections::VecDeque::with_capacity(MAX_SLOT_REPLACEMENTS),
        }
    }

    /// Whether another replacement is within budget, recording it when it is.
    fn admit(&mut self, now: std::time::Instant) -> bool {
        while self
            .at
            .front()
            .is_some_and(|at| now.duration_since(*at) >= SLOT_INVALIDATION_WINDOW)
        {
            self.at.pop_front();
        }
        if self.at.len() >= MAX_SLOT_REPLACEMENTS {
            return false;
        }
        self.at.push_back(now);
        true
    }
}

/// Replace a slot that can no longer supply changes, and ask every acceleration on
/// it to rebuild.
///
/// Called from the pump's connect path, which is what makes the ordering below
/// safe: nothing routes to a member until this returns and the pump reconnects, so
/// the rebuild request is the first thing each member sees, and the WAL that
/// follows lands on top of it in mailbox order. This is the same ordering the join
/// path relies on for a rebuild decided at startup — back-pressure in the member
/// mailbox, not a wait here.
///
/// What the members are then owed — a rebuild each, held until its contents are
/// durable — is [`install_replacement_slot`]'s, which the join path shares.
///
/// On failure returns a message describing what could not be done, for the caller
/// to surface.
async fn recover_unusable_slot(
    source: &Arc<SharedSource>,
    refused_generation: u64,
) -> std::result::Result<(), String> {
    // The same lock `attach_member` holds for slot DDL, which is what makes the
    // member set stable across `install_replacement_slot` (see there) and what
    // serializes this against a join replacing the same slot. Safe to take from the
    // pump: `attach_member` holds it only across synchronous setup and never waits
    // on the pump, and the pump already takes it in `try_finish_if_empty`.
    let _setup = source.setup_lock.lock().await;
    // The refusal describes the slot as it was when this connection ended, and a
    // join can replace an invalidated slot during the reconnect backoff that
    // follows — the only window in which it can, since `PostgreSQL` refuses to drop
    // a slot an active walsender holds. That join adopts its replacement through
    // the same path below, so replacing again would drop a healthy slot and leave
    // every member holding *two* rebuild requests against one
    // [`AckSlot::rebuild_pending`] flag: the first to commit would clear the hold
    // the second still needs, and the member would be credited and its position
    // recorded for contents that rebuild has not delivered.
    if source.slot_generation.load(Ordering::Acquire) != refused_generation {
        tracing::info!(
            slot = %source.key.slot_name,
            "the replication slot was replaced while this stream was reconnecting, and every acceleration on it was already asked to rebuild; streaming resumes on the replacement"
        );
        return Ok(());
    }
    let new_lsn = slot::replace_unusable_slot(&source.params)
        .await
        .map_err(|e| e.to_string())?;

    install_replacement_slot(source, new_lsn).await;
    Ok(())
}

/// Take on a slot that replaced the one this source's positions were measured
/// against, and which starts at `new_lsn` carrying no history.
///
/// Two paths put a replacement under a live source, and both owe it everything
/// here: the pump's recovery from a stream the slot refused, and a joining member
/// whose setup found the slot invalidated and recreated it. One function is what
/// keeps them from drifting, because a replacement adopted without this leaves the
/// members already streaming resuming from a position it cannot reach — and a row
/// deleted at the source in between has no change event left to carry the
/// deletion, so it survives in the acceleration and in every later query (#13229).
///
/// Each member is *held* before its request is enqueued — not routed to, never
/// credited, floor pinned — and released only when the consumer commits the
/// rebuild. That is load-bearing rather than tidy. [`AckTable::credit_idle`]
/// advances a streaming member's floor to the WAL head whenever it has nothing in
/// flight, and a queued control envelope is not in flight by that measure, so a
/// member left streaming would be credited past the replacement's start while its
/// rebuild was still sitting in its mailbox. [`publish_idle_positions`] would then
/// *record* that position, and a crash in the window would resume on a watermark
/// describing contents the acceleration never received.
///
/// Members' `committed` floors are otherwise left where they are. The recorded
/// position only moves forward through the rebuild's own committer, which runs
/// after the consumer has made those contents durable.
///
/// Callers must hold [`SharedSource::setup_lock`], so the member set is stable
/// across the walk below — see [`request_rebuild_of_attached_members`].
async fn install_replacement_slot(source: &Arc<SharedSource>, new_lsn: u64) {
    // The replacement carries no history, so a member joining after this cannot
    // resume either — it snapshots, exactly as it would on a slot this process had
    // just created.
    source.slot_created_fresh.store(true, Ordering::Release);
    // Pin the shared flush at the replacement's start: the pump must not ask for a
    // position the new slot cannot honour, and `flush_lsn` only ever raises, so the
    // ack cannot move past it until members actually commit past it.
    source.ack.seed(new_lsn);

    request_rebuild_of_attached_members(source, new_lsn).await;
    source.ack.reseat_held_floors(new_lsn);
    // Last, so this reads as adopted only once every member has been asked to
    // rebuild: the join reaches here from a stream future the consumer can drop, and
    // publishing the new generation first would let a cancellation leave members
    // unasked while [`recover_unusable_slot`] skipped the recovery that would have
    // asked them.
    source.slot_generation.fetch_add(1, Ordering::AcqRel);
}

/// Ask every already-attached member to rebuild from the source, because the slot
/// their recorded positions were measured against has been replaced by one that
/// starts at `new_lsn` and carries no history.
///
/// Callers must hold [`SharedSource::setup_lock`], and reach this through
/// [`install_replacement_slot`], which needs the set of attached members to be stable
/// across the walk: a member registering between the snapshot below and the reseat
/// that follows would be neither asked to rebuild nor reseated, and would then
/// resume on a watermark the replacement cannot reach.
///
/// Ordering is carried by the member mailbox rather than by waiting here. Changes
/// already staged for a member sit *ahead* of its request and are applied first,
/// then the rebuild replaces the contents wholesale; that ordering matters, because
/// a staged insert applied *after* the rebuild would resurrect a row the source has
/// since deleted, and the replacement slot has no delete event left to correct it.
async fn request_rebuild_of_attached_members(source: &Arc<SharedSource>, new_lsn: u64) {
    let members = source.live_members();
    // Every member is held before *any* request is enqueued, and without an await in
    // between. `AckTable::credit_idle` advances a streaming member's floor to the WAL
    // head whenever it has nothing in flight, and a queued control envelope does not
    // count as in flight — so a member still streaming would be credited, and then
    // recorded, past contents its rebuild had not delivered. The send below can park
    // on a full mailbox, and the pump reconnects without taking `setup_lock`, so
    // holding as each member's turn came would leave the ones later in the walk
    // promotable and creditable for the length of that park.
    for (member_key, _) in &members {
        source.ack.register(member_key, true);
        // Claim the hold as the rebuild's, so the member's own initial-snapshot
        // completion cannot release it out from under the rebuild.
        source.ack.mark_rebuild_pending(member_key);
    }
    for (member_key, member) in members {
        let envelope = rebuild_request_envelope(source, &member_key, &member, new_lsn);
        if member.sender.send_control(envelope).await.is_some() {
            // The consumer is gone, so there is no acceleration left to rebuild.
            // Detaching freezes its floor, which the caller's `reseat_held_floors`
            // then moves to the replacement — it has no history left to be owed.
            source.ack.rebuild_finished(&member_key);
            source.detach_member(
                &member_key,
                "receiver gone while replacing an unusable replication slot",
                true,
            );
            continue;
        }
        tracing::warn!(
            dataset = %member.dataset_name,
            table = %format_member(&member_key),
            slot = %source.key.slot_name,
            rebuild_as_of = %slot::format_lsn(new_lsn),
            "this acceleration will be rebuilt from the source before further changes are applied: the replication slot it was streaming from was replaced, so the changes since the position it recorded as applied are no longer available to stream"
        );
    }
}

/// Send a fatal error to every member and terminate the source.
async fn fatal_broadcast(source: &Arc<SharedSource>, message: String) {
    tracing::error!(
        slot = %source.key.slot_name,
        "shared replication stream failed: {message}"
    );
    for (_, member) in source.live_members() {
        let _ = member
            .sender
            .send_control(Err(StreamError::External(message.clone())))
            .await;
        member.sender.close();
    }
}

/// Send a member-scoped fatal error and detach the member (holding its ack
/// floor — see module docs).
async fn member_fatal(source: &Arc<SharedSource>, key: &MemberKey, message: String) {
    if let Some(member) = source.member(key) {
        let _ = member
            .sender
            .send_control(Err(StreamError::External(message)))
            .await;
        member.sender.close();
    }
    source.detach_member(key, "fatal member error", true);
}

/// Mark the source dead and drop it from the registry (only if the registry
/// still points at this instance — a replacement may already exist).
/// A member's applied position that outlived its member, kept so the last thing it
/// proved durable is still written. A detached member is removed from the source's
/// member map, so the writer's normal sweep can no longer see it.
struct OrphanedPosition {
    dataset: String,
    store: Arc<dyn AppliedLsnStore>,
    slot: Arc<AckSlot>,
    /// The detached member's write-back registry, so a position written for it
    /// still prunes any echo entry the durable floor has now passed.
    write_back_registry: Option<Arc<XidRegistry>>,
}

/// The background writer of applied positions for a source.
///
/// Producers publish a position onto their member's [`AckSlot::pending`] with an
/// atomic max and wake this task; it persists whatever the furthest published
/// position is when it gets there. The pump's shutdown also writes, through the same
/// [`write_published_positions`]. Two properties follow, and both matter:
///
///   * **No reordering.** [`AppliedLsnStore::save`] overwrites rather than taking a
///     maximum, so concurrent writes could land out of order and move a recorded
///     position backwards — costing a rebuild that does not self-correct until the
///     member advances past the lost value. Every write pass holds
///     [`SharedSource::position_write_lock`], which makes that unrepresentable.
///   * **Coalescing.** Positions published while a write is in flight collapse into
///     that write's successor, so a busy member costs writes at the store's pace
///     rather than one per commit.
///
/// It also wakes on a timer for the idle carry-forward, which has no producer to
/// wake it: see [`publish_idle_positions`].
async fn run_applied_lsn_writer(source: Arc<SharedSource>, interval: std::time::Duration) {
    loop {
        tokio::select! {
            () = source.watermark_notify.notified() => {}
            () = tokio::time::sleep(interval) => {}
        }
        publish_idle_positions(&source);
        write_published_positions(&source).await;
        if source.dead.load(Ordering::Acquire) {
            // Nothing will retry after this, so an unwritten position is final.
            let stranded: Vec<String> = lock(&source.orphaned_positions)
                .iter()
                .map(|orphan| orphan.dataset.clone())
                .collect();
            if !stranded.is_empty() {
                tracing::warn!(
                    datasets = ?stranded,
                    "the shared replication slot is shutting down with how far these accelerations were advanced still unrecorded; each will be rebuilt from the source on the next start rather than resumed"
                );
            }
            return;
        }
    }
}

/// Publish each idle member's carried-forward position for recording before
/// the slot may acknowledge it.
///
/// [`AckTable::credit_idle`] advances the committed floor of a member that had
/// nothing to apply, routing no envelope and running no committer. The slot is
/// acknowledged no further than the member's recorded position
/// ([`AckSlot::acknowledgeable`]), so it advances past that only once the writer
/// has saved the position, and a failed save leaves the source retaining the
/// interval after it.
///
/// Publishing here claims nothing new: crediting requires `delivered == committed`,
/// so everything routed to the member has been committed (durability-gated), and the
/// interval carried over contained no changes for it. Two conditions keep that
/// reasoning honest:
///
///   * the member must be **streaming** — one still bootstrapping has a held floor
///     rather than an applied position;
///   * a position must already have been **recorded** for it ([`AckSlot::recorded`]
///     non-zero) — otherwise there is no established durable prefix to extend, and a
///     snapshot whose rows are not durable yet would have its floor recorded as
///     though they were (#11896).
fn publish_idle_positions(source: &Arc<SharedSource>) {
    for (member_key, _) in source.live_members() {
        let Some(slot) = source.ack.slot(&member_key) else {
            continue;
        };
        if !slot.has(STREAMING) || slot.recorded() == 0 {
            continue;
        }
        slot.note_pending(slot.committed());
    }
}

/// Persist every member whose published position has moved past what is recorded,
/// plus any left behind by a detached member. Called from the writer task and from
/// the pump's shutdown. The pump sets `dead` before its final flush and the writer
/// exits on seeing it, but a writer pass already inside a store write when the pump
/// stops is still in flight, so every pass holds
/// [`SharedSource::position_write_lock`]: a pass reads each position only after the
/// previous pass has landed, and the pump's final write is the last to land.
async fn write_published_positions(source: &Arc<SharedSource>) {
    let _serialized = source.position_write_lock.lock().await;
    // An orphan has no member left for the next sweep to rediscover, so a failed
    // write has to be put back or the detached member's last position is lost to a
    // transient sidecar error. Extend rather than assign, so a detach racing this
    // pass is not clobbered.
    let orphans = std::mem::take(&mut *lock(&source.orphaned_positions));
    let mut unwritten = Vec::new();
    for orphan in orphans {
        write_one(
            &orphan.dataset,
            &orphan.store,
            &orphan.slot,
            orphan.write_back_registry.as_ref(),
        )
        .await;
        if orphan.slot.pending() > orphan.slot.recorded() {
            unwritten.push(orphan);
        }
    }
    if !unwritten.is_empty() {
        lock(&source.orphaned_positions).extend(unwritten);
    }
    for (member_key, member) in source.live_members() {
        let Some(slot) = source.ack.slot(&member_key) else {
            continue;
        };
        write_one(
            &member.dataset_name,
            &member.applied_lsn_store,
            &slot,
            member.write_back_registry.as_ref(),
        )
        .await;
    }
}

async fn write_one(
    dataset: &str,
    store: &Arc<dyn AppliedLsnStore>,
    slot: &Arc<AckSlot>,
    write_back_registry: Option<&Arc<XidRegistry>>,
) {
    let pending = slot.pending();
    if pending == 0 || pending <= slot.recorded() {
        return;
    }
    match store.save(AppliedLsn { lsn: pending }).await {
        Ok(()) => {
            slot.note_recorded(pending);
            // The durable applied floor for this member has advanced to `pending`.
            // Any registered write-back whose echo committed at or below it is now
            // durably consumed and can never be replayed, so drop it — the only
            // steady-state removal path (GC covers the rest). Persisting here is
            // best-effort inside `prune_acked`; a failure leaves the entry for the
            // next prune or startup GC.
            if let Some(registry) = write_back_registry {
                registry.prune_acked(pending).await;
            }
        }
        Err(e) => tracing::warn!(
            dataset = %dataset,
            "could not record how far this acceleration has been advanced (lsn={pending}); a restart before it is recorded rebuilds from the source rather than resuming: {e}"
        ),
    }
}

fn finish_pump(source: &Arc<SharedSource>) {
    source.dead.store(true, Ordering::Release);
    for (_, member) in source.live_members() {
        member.sender.close();
    }
    let mut registry = lock(&REGISTRY);
    if let Some(current) = registry.get(&source.key)
        && Arc::ptr_eq(current, source)
    {
        registry.remove(&source.key);
    }
}

/// The longest [`close_replication`] waits. Longer than the client's own wait
/// for the server to answer the end of the stream, so it cuts short only a
/// client stuck before that wait, such as on a write the source does not accept.
const CLOSE_REPLICATION_BUDGET: std::time::Duration = std::time::Duration::from_secs(10);

/// End `client`'s replication stream and wait until the server has released the
/// slot, so that the next `START_REPLICATION`, the drop of a disposable slot, or
/// an operator's `pg_drop_replication_slot` after Spice stops does not find the
/// slot still held by this connection's walsender. Bounded, so a source that
/// does not answer cannot stall a reconnect or shutdown: the connection is then
/// cut, and its walsender releases the slot when it notices.
async fn close_replication(mut client: ReplicationClient, slot_name: &str) {
    if tokio::time::timeout(CLOSE_REPLICATION_BUDGET, client.shutdown())
        .await
        .is_err()
    {
        client.abort();
        tracing::debug!(
            slot = %slot_name,
            "timed out after {}s waiting for the replication connection to close; closed it",
            CLOSE_REPLICATION_BUDGET.as_secs(),
        );
    }
}

/// State what removes the shared slot, and drop it when the pump stops for runtime
/// shutdown and no member needs it to survive.
///
/// Reading the source's own params is authoritative for every member: a member
/// whose accelerator durability disagrees is rejected at join time with
/// [`Error::SharedSlotDurabilityMismatch`], so all members of a live slot share
/// this value.
///
/// The drop is best-effort and time-bounded — shutdown never blocks on the source,
/// and a surviving slot costs retained WAL, not correctness.
///
/// The lifetime message is repeated here because this is the moment it is
/// actionable: at creation an operator can do least about the slot, and by the time
/// Spice is being decommissioned — which is exactly when an abandoned slot starts
/// costing disk — the creation-time line is behind log rotation. It is emitted even
/// for a slot about to be dropped, precisely because that drop is best-effort: an
/// unreachable source or a missing privilege leaves the slot behind, and the
/// operator then needs to know what it is and how to find it.
async fn drop_slot_if_ephemeral(source: &Arc<SharedSource>) {
    let disposable = source.params.slot_is_disposable();
    // A source whose first member never finished setup has no posture recorded.
    // Assume the server does nothing for us rather than claim a timeout that may
    // not exist: the resulting message tells the operator how to find and drop
    // the slot, which is true regardless.
    let recorded = *lock(&source.retention_posture);
    let posture = recorded.unwrap_or(retention::SlotRetentionPosture {
        server_version_num: 0,
        idle_timeout_seconds: None,
    });
    tracing::info!(
        "{}",
        retention::slot_lifetime_message(
            &source.key.slot_name,
            retention::SlotRemoval::resolve(disposable, posture),
        )
    );
    if disposable {
        slot::drop_slot_after_shutdown(&source.params).await;
    }
}

/// Atomically decide whether the pump should exit because every member has
/// detached. Takes the same `setup_lock` that `attach_member` holds while
/// registering, so a subscriber can never register on a source that is
/// concurrently finalizing its own death: either it registers first (we see
/// the member and keep running) or we die first (it observes `dead` under the
/// lock and retries against a fresh source).
async fn try_finish_if_empty(source: &Arc<SharedSource>) -> bool {
    let _guard = source.setup_lock.lock().await;
    source.reap_closed_members();
    if source.live_member_count() == 0 {
        finish_pump(source);
        true
    } else {
        false
    }
}

/// The shared pump: one replication connection driving every member.
///
/// Structure mirrors the per-dataset `client::wal_stream` (reconnect loop with
/// backoff around a recv loop), with three differences: transactions buffer
/// per relation and route per member at Commit, acknowledgment is the
/// [`AckTable`] floor instead of a single atomic, and member joins trigger a
/// reconnect instead of a new connection.
/// Per-boundary metric snapshot fanned out to every live member in a single
/// pass (see [`SharedSource::flush_member_metrics`]). #11610 already moved the
/// reader-timing fan-out off the per-`XLogData` path onto commit/keepalive
/// boundaries; this collapses the *several* separate `for_each_member_metrics`
/// walks a boundary still did (reader timing, `confirmed_flush`, commit
/// watermark) into one members-lock + one iteration. All fields are optional:
/// an idle tick reports only the reader timing, a keepalive adds
/// `confirmed_flush`, and a commit adds the watermark too.
#[derive(Default)]
struct BoundaryMetrics {
    /// Microseconds blocked awaiting the source socket since the last flush.
    input_wait_us: u64,
    /// Microseconds spent decoding/routing since the last flush, with member
    /// send-wait already subtracted (see `deliver_commit`).
    processing_us: u64,
    /// Running max of the server's reported WAL end (monotonic; exact to flush).
    server_wal_end: u64,
    /// Shared ack floor to publish as each member's `confirmed_flush_lsn`, or
    /// `0` to leave it unchanged (idle ticks do not advance the ack).
    confirmed_flush_lsn: u64,
    /// Commit time of the transaction just routed, for the freshness
    /// watermark; `None` on keepalive/idle boundaries.
    commit_watermark: Option<std::time::SystemTime>,
}

/// A WAL position of the source, and the time just before it was read.
type SourceHead = (u64, std::time::Instant);

/// Longest wait for a new connection to the source to say its WAL position. The
/// stream pauses meanwhile; the read is tried again at a later keepalive.
const SOURCE_HEAD_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(3);

/// Shortest time between two requests for a keepalive while a connection has not
/// proven that it caught up. The first one for a new position does not wait.
const KEEPALIVE_REQUEST_EVERY: std::time::Duration = std::time::Duration::from_millis(100);

/// How far one replication connection is known to be behind the source.
///
/// A keepalive says how far the server has read its WAL for this connection, not
/// how much is left: the server also sends one in the middle of a backlog, first
/// of all right after the connection starts. What bounds the lag is a WAL
/// position read from the source: once the stream passes it, everything durably
/// committed before that read has been delivered.
#[derive(Default)]
struct CatchUp {
    /// The position the stream has yet to pass.
    head: Option<SourceHead>,
    /// When the position was last read, whether or not that succeeded.
    tried_at: Option<std::time::Instant>,
    /// Whether that failed.
    read_failed: bool,
    /// The smallest lag proven so far on this connection.
    lag: Option<std::time::Duration>,
    /// When to have a keepalive for telling the tables that this lag makes ready.
    /// Cleared by the next heartbeats, and set again for later if one of them did
    /// not reach its table (the mailbox was full) or was too old to make it ready.
    tell_at: Option<std::time::Instant>,
    /// When to ask the server for the next keepalive.
    ask_at: Option<std::time::Instant>,
    /// When the server was last asked for one.
    asked_at: Option<std::time::Instant>,
}

impl CatchUp {
    /// Take note that everything below `wal_end` has been sent, on this
    /// connection or before it. Whether that proves a smaller lag than known.
    fn passed(&mut self, wal_end: u64) -> bool {
        let Some((_, read_at)) = self.head.take_if(|(lsn, _)| wal_end >= *lsn) else {
            return false;
        };
        let lag = read_at.elapsed();
        let smaller = self.lag.is_none_or(|least| lag < least);
        if smaller {
            self.lag = Some(lag);
        }
        smaller
    }

    /// Whether the connection has been less than `ready_lag` behind the source.
    fn within(&self, ready_lag: std::time::Duration) -> bool {
        self.lag.is_some_and(|lag| lag < ready_lag)
    }

    /// Whether to read the source's position (again), at most once per `every`,
    /// to prove a lag below `ready_lag`.
    fn needs_head(&self, ready_lag: std::time::Duration, every: std::time::Duration) -> bool {
        self.head.is_none()
            && !self.within(ready_lag)
            && self.tried_at.is_none_or(|at| at.elapsed() >= every)
    }

    /// After a keepalive: plan to ask for the next one, unless a lag below
    /// `ready_lag` is proven and the tables know. The server need not send one by
    /// itself when it reaches the position: it does not if that much is
    /// confirmed already, as after a restart with no new changes.
    ///
    /// Without a position, the next keepalive is for when it may be read again.
    /// After a failed read that is left to the client's periodic request, so a
    /// source in trouble is not asked more often.
    fn plan_request(&mut self, ready_lag: std::time::Duration, every: std::time::Duration) {
        let now = std::time::Instant::now();
        let prove_at = if self.within(ready_lag) {
            None
        } else if self.head.is_some() {
            Some(now)
        } else if self.read_failed {
            None
        } else {
            Some(self.tried_at.map_or(now, |at| at + every))
        };
        let at = prove_at.into_iter().chain(self.tell_at).min();
        let spaced = self.asked_at.map(|at| at + KEEPALIVE_REQUEST_EVERY);
        self.ask_at = at.map(|at| spaced.map_or(at, |spaced| at.max(spaced)));
    }

    /// The time left until the server is to be asked for a keepalive.
    fn request_in(&self) -> Option<std::time::Duration> {
        self.ask_at
            .map(|at| at.saturating_duration_since(std::time::Instant::now()))
    }

    /// Whether to ask the server for a keepalive now; if so, that is noted.
    fn request_due(&mut self) -> bool {
        let due = self.request_in().is_some_and(|left| left.is_zero());
        if due {
            self.ask_at = None;
            self.asked_at = Some(std::time::Instant::now());
        }
        due
    }

    /// Take note of a read of the source's position. The first request for a new
    /// one does not wait: that would count towards the lag it is to prove.
    fn read(&mut self, head: Option<SourceHead>) {
        self.tried_at = Some(std::time::Instant::now());
        self.read_failed = head.is_none();
        self.head = head;
        self.asked_at = None;
    }

    /// Read the source's WAL position.
    async fn read_head(&mut self, params: &ReplicationParams) {
        let (head, error) = match slot::read_source_head(params, SOURCE_HEAD_TIMEOUT).await {
            Ok(Some(head)) => (Some(head), None),
            Ok(None) => (None, Some("the source did not answer in time".to_string())),
            Err(error) => (None, Some(error.to_string())),
        };
        self.read(head);
        if let Some(error) = error {
            tracing::warn!(
                "Could not read the current WAL position of the PostgreSQL source of replication slot '{}', so datasets on it that are still loading may become ready later. Retrying: {error}",
                params.slot_name
            );
        }
    }
}

/// Outcome of one acquisition step in the pump's recv loop. Unifies the
/// non-blocking `try_recv` fast path and the timed blocking `recv` so their
/// error handling lives in exactly one place.
enum Acquired {
    /// An event to process.
    Event(ReplicationEvent),
    /// The poll timed out with the buffer empty — flush accumulated timing and
    /// re-check membership.
    Idle,
    /// The server closed the stream cleanly; reconnect.
    CleanClose,
    /// A recv error (transient → reconnect, else fatal broadcast).
    RecvError(pgwire_replication::PgWireError),
}

async fn run_pump(source: Arc<SharedSource>, shutdown_drain: crate::cdc::ShutdownDrainGuard) {
    // Captured when the pump was spawned: the pump stops when the epoch advances
    // (this Runtime began shutting down); a pump started by a later Runtime in
    // the same process captures the newer epoch and is unaffected. The guard is
    // held until this returns — on a runtime shutdown, after the final position
    // write below — and the runtime waits for it before closing the
    // accelerations that write goes into.
    let shutdown_epoch = shutdown_drain.epoch();
    let params = source.params.clone();
    let slot_name = source.key.slot_name.clone();
    let publication_name = params.publication_name.clone();
    let coalescing_limits = *COALESCING_LIMITS;
    let eager_settings = EagerSettings {
        limits: coalescing_limits,
        shutdown_epoch,
    };
    let mut backoff = resilience::Backoff::default_for_stream();
    let mut reconnect_attempts: u32 = 0;
    // Declared outside the reconnect loop so the bound is over the pump's life,
    // not per attempt.
    let mut slot_replacements = SlotReplacementBudget::new();
    // Set to the slot generation *this connection* was streaming when it reports the
    // slot unusable, and acted on at the top of the reconnect loop — see there for
    // why the two are separated, and `recover_unusable_slot` for why the generation
    // rather than a bare flag. Read at connect rather than when the refusal is
    // dequeued: the error can sit in the client's queue while a join replaces the
    // slot, and tagging it with the generation of the replacement would make a stale
    // refusal look current and drop a healthy slot.
    let mut unusable_slot_generation: Option<u64> = None;
    // Throttle idle-heartbeat fan-out: keepalives arrive in bursts (one per
    // chunk of filtered/unrelated WAL the slot decodes), so emit at most one
    // heartbeat round per `heartbeat_every`. The per-keepalive `credit_idle`
    // ACK is unaffected. Members share the slot's connection params, so the
    // interval is derived from the source's ready_lag. Set to `None` on every
    // successful connect, below, so a heartbeat sent on an earlier connection
    // never throttles the next one.
    let heartbeat_every = crate::cdc::heartbeat_interval(params.ready_lag);
    let mut last_heartbeat_at: Option<std::time::Instant>;
    // When the stream dropped (set as the inner loop breaks to reconnect); consumed
    // on the next successful connect to attribute the disconnected duration.
    let mut disconnect_at: Option<std::time::Instant> = None;
    // Per-member schema-evolution state. PERSISTS across reconnects (declared
    // OUTSIDE the reconnect loop, matching the former dedicated path). A
    // mid-stream column add / lossless widening is adopted only on the *second*
    // `Relation` for a member — the first is the baseline. If this were rebuilt
    // per reconnect, the first `Relation` after a transient disconnect would be
    // a fresh "first observation" and would NOT re-adopt an already-adopted
    // column, silently dropping its values until the next schema change. Keeping
    // the tracker (and its widened working schema) across reconnects means
    // `handle_relation` reseeds each rebuilt route's `working_schema` from it, so
    // an adopted column survives a reconnect; pre-evolution WAL replayed after a
    // reconnect null-fills the (nullable) added column correctly. `routes` is
    // still rebuilt per connection; a removed member's entry is cleared in
    // `handle_relation`.
    let mut schema_state: MemberSchemaStates = MemberSchemaStates::default();

    'reconnect: loop {
        if crate::cdc::shutdown_epoch() != shutdown_epoch {
            tracing::info!(
                slot = %slot_name,
                "runtime shutdown; releasing shared replication connection and slot"
            );
            publish_idle_positions(&source);
            finish_pump(&source);
            write_published_positions(&source).await;
            drop_slot_if_ephemeral(&source).await;
            return;
        }
        // Replace a slot the previous connection reported unusable, before building
        // a config that would ask the same dead slot for changes.
        //
        // Deliberately here rather than where the refusal surfaces.
        // `ReplicationClient::connect` only spawns a worker — `START_REPLICATION`
        // runs inside it, so the refusal always arrives through `recv`, with that
        // connection still live. `PostgreSQL` refuses to drop a slot an active
        // walsender holds, and the client is closed when the recv loop exits, so
        // this is the first point at which the drop can succeed.
        if let Some(refused_generation) = unusable_slot_generation.take() {
            disconnect_at.get_or_insert_with(std::time::Instant::now);
            // The budget counts slot replacements *observed* in the window, not the
            // ones this path performed: a refusal `recover_unusable_slot` skips is
            // one a join already replaced the slot for, and a source burning through
            // replacements is the condition the budget exists to stop either way.
            if slot_replacements.admit(std::time::Instant::now()) {
                if let Err(reason) = recover_unusable_slot(&source, refused_generation).await {
                    fatal_broadcast(
                        &source,
                        format!(
                            "Failed to replace PostgreSQL replication slot `{slot_name}` after the server stopped streaming from it: {reason}. The slot cannot supply changes and cannot be replaced, so this dataset has no source of changes. Check that the replication user may drop and create replication slots, then reload the dataset. See: https://spiceai.org/docs/components/data-connectors/postgres"
                        ),
                    )
                    .await;
                    break 'reconnect;
                }
                backoff.reset();
            } else {
                fatal_broadcast(
                    &source,
                    format!(
                        "Failed to stream changes from PostgreSQL replication slot `{slot_name}`: it has stopped supplying changes {MAX_SLOT_REPLACEMENTS} times within {window_minutes} minutes, so the source is not retaining enough WAL to cover this dataset and replacing the slot again would only repeat. Raise max_slot_wal_keep_size on the source, or reduce replication lag, then reload the dataset. See: https://spiceai.org/docs/components/data-connectors/postgres",
                        window_minutes = SLOT_INVALIDATION_WINDOW.as_secs() / 60,
                    ),
                )
                .await;
                break 'reconnect;
            }
        }
        source.reap_closed_members();
        if source.live_member_count() == 0 && try_finish_if_empty(&source).await {
            tracing::info!(
                slot = %slot_name,
                "all members detached; shutting down shared replication stream"
            );
            // Same release as a runtime shutdown. This source is finished and about
            // to leave the registry, so nothing later can do it: without this, a
            // slot whose acceleration does not survive a restart keeps retaining WAL
            // on the source from the moment its dataset is removed, which is exactly
            // what the lifetime message promises it will not do.
            drop_slot_if_ephemeral(&source).await;
            return;
        }
        // Joins that happened before this (re)connect are picked up by it.
        source.restart_requested.store(false, Ordering::Release);

        // The slot epoch this connection streams, read before the config is built
        // from it: a replacement installed after this point is one this connection
        // never saw, and a refusal it reports must not be attributed to it.
        let connection_generation = source.slot_generation.load(Ordering::Acquire);
        // Start at the acknowledged position, not the applied floor: the client
        // seeds the slot's acknowledgement from its start position and never
        // lowers it, so starting at the applied floor would acknowledge the slot
        // past positions not yet recorded. The commits in between are replayed
        // and skipped by every member that already applied them.
        let config = client::build_replication_config(
            &params,
            &slot_name,
            &publication_name,
            source.ack.acknowledged_lsn(),
        );
        let mut client = match ReplicationClient::connect(config).await {
            Ok(c) => {
                backoff.reset();
                // Attribute the disconnected duration (drop → resume) to every member.
                if let Some(dropped_at) = disconnect_at.take() {
                    let down_ms =
                        u64::try_from(dropped_at.elapsed().as_millis()).unwrap_or(u64::MAX);
                    source.for_each_member_metrics(|m| m.add_disconnected_ms(down_ms));
                }
                if reconnect_attempts > 0 {
                    tracing::info!(
                        slot = %slot_name,
                        attempts = reconnect_attempts,
                        "shared replication connection resumed"
                    );
                    reconnect_attempts = 0;
                }
                // This connection starts at the floor (min over every held
                // member), so it covers every snapshot-complete member's gap:
                // promote them to routable + creditable.
                source.ack.promote_ready_members();
                // A just-promoted member is ready on the next keepalive, which the
                // client asks the server for (#15038), once the connection has
                // caught up (see `CatchUp`); a heartbeat sent on the previous
                // connection, before the member streamed, must not hold it back.
                // Readiness follows the snapshot's publication, and the
                // accelerator does not serve a view captured before that load.
                last_heartbeat_at = None;
                c
            }
            Err(e) if resilience::is_transient_pgwire(&e) => {
                // Mark the outage start on the first failed attempt so a boot-time /
                // never-yet-connected outage (no prior success set `disconnect_at`) still
                // contributes to `replication_disconnected_ms_total`. `get_or_insert_with`
                // preserves an earlier drop timestamp (an established connection that fell
                // over then failed to reconnect), so the full outage span is attributed.
                disconnect_at.get_or_insert_with(std::time::Instant::now);
                source.for_each_member_metrics(ReplicationMetricsCollector::inc_reconnect);
                reconnect_attempts = reconnect_attempts.saturating_add(1);
                client::log_transient_reconnect(
                    reconnect_attempts,
                    &slot_name,
                    &e.to_string(),
                    backoff.current().as_millis(),
                );
                crate::cdc::until_shutdown(shutdown_epoch, backoff.wait()).await;
                continue 'reconnect;
            }
            Err(e) => {
                fatal_broadcast(&source, format!("fatal replication connect failed: {e}")).await;
                break 'reconnect;
            }
        };

        // Per-connection state: Postgres re-sends Relation messages on a new
        // connection, rebuilding the routes.
        let mut decoder = pgoutput::Decoder::new();
        // Relation id -> (member key, resolved handle). Caching the `Arc<MemberHandle>`
        // here (once, at Relation time) keeps the per-event route lookup a bare
        // `u32` hash — no `members` mutex, no `(String, String)` hash on the hot path.
        let mut routes: RouteMap = RouteMap::default();
        // Raw pgoutput change-message bytes, buffered per relation as the pump
        // routes them (no tuple decode on this shared task). The per-dataset
        // consumer decodes + builds them (see `PgChangeRows`).
        let mut txn: TxnBuffer = TxnBuffer::default();
        let mut txn_open = false;
        // The `xid` of the open transaction, captured at its Begin and held across
        // the transaction exactly like `txn_open` (Commit carries no xid). At Commit
        // this is matched against each member's write-back registry to drop the
        // echo of that member's own delivery. A fresh binding per connection resets
        // it on reconnect, and it is cleared at every Commit.
        let mut current_txn_xid: Option<u32> = None;
        // Unpublished envelopes, one per member, folding consecutive commits for
        // the same table. Dropped on reconnect: a held envelope was `deliver`ed
        // but never `commit`ted, so it pins this member's ack floor and the slot
        // replays it from `confirmed_flush_lsn` (applied idempotently).
        let mut eager_hold = EagerHold::default();
        let mut catch_up = CatchUp {
            head: lock(&source.joined_head).take(),
            ..CatchUp::default()
        };

        // Reader-timing accumulators (see `BoundaryMetrics` /
        // `flush_member_metrics`): summed per decoded event, fanned out to
        // members once per commit/keepalive/idle tick rather than per row. Reset
        // per connection; the partial tail on a mid-txn reconnect is a negligible
        // loss for a diagnostic metric.
        let mut input_us_acc: u64 = 0;
        let mut proc_us_acc: u64 = 0;
        let mut max_wal_end: u64 = 0;
        // Set on a Commit boundary so the consolidated flush also refreshes the
        // freshness watermark; cleared on each flush.
        let mut commit_watermark: Option<std::time::SystemTime> = None;
        // Buffered events processed via the non-blocking `try_recv` fast path
        // since the last cooperative yield (see `DRAIN_YIELD_INTERVAL`).
        let mut drained_since_yield: usize = 0;

        'recv: loop {
            if crate::cdc::shutdown_epoch() != shutdown_epoch {
                tracing::info!(
                    slot = %slot_name,
                    "runtime shutdown; releasing shared replication connection and slot"
                );
                // End the stream now rather than at process exit — the
                // graceful-shutdown drain phase can hold the process alive for
                // tens of seconds — and wait for the server only after the
                // position write, which must not wait on the source.
                client.stop();
                publish_idle_positions(&source);
                finish_pump(&source);
                write_published_positions(&source).await;
                close_replication(client, &slot_name).await;
                drop_slot_if_ephemeral(&source).await;
                return;
            }
            if source.restart_requested.swap(false, Ordering::AcqRel) {
                tracing::debug!(
                    slot = %slot_name,
                    "reconnecting shared replication stream to pick up membership change"
                );
                break 'recv;
            }
            source.reap_closed_members();
            if source.live_member_count() == 0 && try_finish_if_empty(&source).await {
                tracing::info!(
                    slot = %slot_name,
                    "all members detached; shutting down shared replication stream"
                );
                close_replication(client, &slot_name).await;
                drop_slot_if_ephemeral(&source).await;
                return;
            }
            source.release_unclaimed_reservations(params.unclaimed_reservation_grace);
            // Busy streams may never enter the blocking receive path, so check
            // eager deadlines once per decoded event as well as through the
            // receive timeout below. `EagerHold` caches the earliest deadline, so
            // the common (nothing due) case is one comparison.
            let _ = flush_expired_eager_envelopes(&source, &mut eager_hold, eager_settings).await;
            if catch_up.request_due() {
                client.request_keepalive();
            }

            // Acquire the next event. Fast path: drain events the worker has
            // already buffered via the non-blocking `try_recv`, which arms no
            // timer — so the per-message `timeout(..)` cost is paid once per
            // idle gap, not once per event. Only when the buffer is empty (or
            // the worker closed) do we block on the timed `recv()`; that bounds
            // the wait so membership changes (joins via the restart flag,
            // receiver drops via the reap above) are noticed within
            // ~`RECV_POLL_INTERVAL` even on a quiet server.
            //
            // A `try_recv` hit adds no input-wait (there was nothing to wait
            // for); only the blocking wait feeds `input_us_acc`. That keeps the
            // input-wait vs. processing split (the source-bound vs. our-decode
            // discriminator) honest. Both `recv`/`try_recv` read an internal
            // channel and are cancel-safe.
            let mut should_flush = false;
            let acquired = match client.try_recv() {
                Ok(TryRecvEvent::Event(e)) => {
                    drained_since_yield += 1;
                    Acquired::Event(e)
                }
                Err(e) => Acquired::RecvError(e),
                // Buffer drained (or worker gone): block for the next event.
                // `Closed` falls here too so the blocking `recv()` reaps the
                // worker's terminal `Ok(None)`/`Err`. The blocking `recv()`
                // participates in Tokio's cooperative budget, so reaching here
                // is itself a yield opportunity — reset the drain counter.
                Ok(TryRecvEvent::Empty | TryRecvEvent::Closed) => {
                    drained_since_yield = 0;
                    let recv_start = std::time::Instant::now();
                    let wait_for = [eager_hold.next_flush_in(), catch_up.request_in()]
                        .into_iter()
                        .flatten()
                        .fold(RECV_POLL_INTERVAL, std::time::Duration::min);
                    let polled = tokio::select! {
                        polled = tokio::time::timeout(wait_for, client.recv()) => Some(polled),
                        // Wake for a shutdown as it is signalled, so the position
                        // flush at the head of the loop runs now rather than at the
                        // next poll — the runtime is waiting for it. `recv` is
                        // cancel-safe (see above).
                        () = crate::cdc::shutdown_signalled(shutdown_epoch) => None,
                    };
                    input_us_acc = input_us_acc.saturating_add(
                        u64::try_from(recv_start.elapsed().as_micros()).unwrap_or(u64::MAX),
                    );
                    match polled {
                        // The poll elapsed, or shutdown was signalled: either way
                        // re-enter the loop, whose head checks the epoch.
                        None | Some(Err(_)) => Acquired::Idle,
                        Some(Ok(Ok(Some(e)))) => Acquired::Event(e),
                        // Server closed cleanly (e.g. orderly Postgres shutdown):
                        // treat like a transient drop and reconnect — the shared
                        // stream is meant to run for the process lifetime.
                        Some(Ok(Ok(None))) => Acquired::CleanClose,
                        Some(Ok(Err(e))) => Acquired::RecvError(e),
                    }
                }
            };
            let event = match acquired {
                Acquired::Event(e) => e,
                Acquired::Idle => {
                    // Idle tick: flush the accumulated reader timing so idle
                    // time is attributed even when no server event arrives for a
                    // while. No ack/watermark change on an idle boundary.
                    source.flush_member_metrics(&BoundaryMetrics {
                        input_wait_us: input_us_acc,
                        processing_us: proc_us_acc,
                        server_wal_end: max_wal_end,
                        ..BoundaryMetrics::default()
                    });
                    input_us_acc = 0;
                    proc_us_acc = 0;
                    max_wal_end = 0;
                    continue 'recv;
                }
                Acquired::CleanClose => break 'recv,
                Acquired::RecvError(e) => {
                    source.for_each_member_metrics(ReplicationMetricsCollector::inc_recv_error);
                    // The slot can no longer supply changes. Note it and break to
                    // the reconnect loop, which replaces it *before* connecting
                    // again — the replacement cannot happen here, because this
                    // connection's walsender must be gone first and `client` is
                    // closed when this loop exits. Reconnecting without replacing
                    // would ask the same dead slot for changes forever.
                    if resilience::is_slot_unusable(&e) {
                        unusable_slot_generation = Some(connection_generation);
                        source.for_each_member_metrics(ReplicationMetricsCollector::inc_reconnect);
                        break 'recv;
                    }
                    if resilience::is_transient_pgwire(&e) {
                        source.for_each_member_metrics(ReplicationMetricsCollector::inc_reconnect);
                        reconnect_attempts = reconnect_attempts.saturating_add(1);
                        client::log_transient_reconnect(
                            reconnect_attempts,
                            &slot_name,
                            &e.to_string(),
                            backoff.current().as_millis(),
                        );
                        break 'recv;
                    }
                    fatal_broadcast(&source, format!("replication recv failed: {e}")).await;
                    break 'reconnect;
                }
            };

            // Stay cooperative while draining a long run of buffered events off
            // the sync `try_recv` fast path: most `handle_decoded` branches never
            // reach a real `.await`, so a large buffered transaction would
            // otherwise monopolize this worker thread and starve other tasks
            // (including `/health`). Yield every `DRAIN_YIELD_INTERVAL` events;
            // the blocking `recv()` path already resets the counter to 0.
            if drained_since_yield >= DRAIN_YIELD_INTERVAL {
                drained_since_yield = 0;
                tokio::task::yield_now().await;
            }

            let processing_start = std::time::Instant::now();
            // Microseconds spent blocked delivering this event's committed
            // changes into slow member mailboxes (set only by a Commit). Kept
            // separate so it can be subtracted from processing below —
            // downstream back-pressure is not our decode cost.
            let mut send_wait_us: u64 = 0;
            match event {
                ReplicationEvent::Begin { xid, .. } => {
                    txn_open = true;
                    txn.clear();
                    // Held until this transaction's Commit, where it selects the
                    // arbitrated member whose echo is dropped.
                    current_txn_xid = Some(xid);
                }
                ReplicationEvent::XLogData { data, wal_end, .. } => {
                    max_wal_end = max_wal_end.max(wal_end.0);
                    // Peek the message type to route WITHOUT decoding the tuple:
                    // Relation/Truncate are fully decoded here (rare, and they
                    // carry routing state — the relation cache / a relation-id
                    // list); Insert/Update/Delete are only peeked for their
                    // relation id and buffered raw, so the per-dataset consumer
                    // pays the tuple decode + Arrow build off this shared task.
                    match pgoutput::message_type(&data) {
                        // Relation and Truncate are fully decoded here (rare, and
                        // they carry routing state — the relation cache / a
                        // relation-id list). Clone the frame first so a TRUNCATE
                        // can still buffer its raw bytes after the decoder consumes
                        // `data` (O(1) Bytes refcount; R/T are rare).
                        Some(b'R' | b'T') => {
                            let raw = data.clone();
                            let msg = match decoder.decode(data) {
                                Ok(msg) => msg,
                                Err(e) => {
                                    source.for_each_member_metrics(
                                        ReplicationMetricsCollector::inc_decode_error,
                                    );
                                    fatal_broadcast(
                                        &source,
                                        format!("pgoutput decode failed: {e}"),
                                    )
                                    .await;
                                    break 'reconnect;
                                }
                            };
                            match msg {
                                pgoutput::DecodedMessage::Relation(rel) => {
                                    handle_relation(
                                        &source,
                                        &mut decoder,
                                        &mut routes,
                                        &mut schema_state,
                                        rel,
                                    )
                                    .await;
                                }
                                pgoutput::DecodedMessage::Truncate { relation_ids } => {
                                    buffer_raw_truncate(&routes, &mut txn, &relation_ids, &raw);
                                }
                                // A non-R/T body under an R/T tag is impossible
                                // from a well-formed server; ignore.
                                _ => {}
                            }
                        }
                        // Insert/Update/Delete: peek the relation id to route +
                        // meter, then buffer the raw bytes; the per-dataset
                        // consumer pays the tuple decode + Arrow build off this
                        // shared task.
                        Some(tag @ (b'I' | b'U' | b'D')) => {
                            buffer_raw_change(&routes, &mut txn, tag, data);
                        }
                        // Type / Origin / Message / Stream* — safe to ignore.
                        _ => {}
                    }
                }
                ReplicationEvent::Commit {
                    end_lsn,
                    commit_time_micros,
                    ..
                } => {
                    txn_open = false;
                    let txn_xid = current_txn_xid.take();
                    send_wait_us = deliver_commit(
                        &source,
                        &mut eager_hold,
                        eager_settings,
                        &decoder,
                        &routes,
                        std::mem::take(&mut txn),
                        CommitBoundary {
                            end_lsn: end_lsn.0,
                            commit_time_micros,
                        },
                        txn_xid,
                    )
                    .await;
                    // The ack floor + freshness watermark are published to every
                    // member by the single consolidated boundary flush below, not
                    // a separate per-member pass.
                    commit_watermark = Some(client::pg_epoch_to_system_time(commit_time_micros));
                    client.update_applied_lsn(Lsn(source.ack.acknowledged_lsn()));
                    should_flush = true;
                }
                ReplicationEvent::KeepAlive {
                    wal_end,
                    server_time_micros,
                    ..
                } => {
                    // Accumulate the server WAL end; the per-member fan-out
                    // (server_wal_end + confirmed_flush) happens once in the
                    // consolidated boundary flush below, not inline per event.
                    max_wal_end = max_wal_end.max(wal_end.0);
                    should_flush = true;
                    if !txn_open {
                        source.ack.credit_idle(wal_end.0);
                        // A smaller lag can make more members ready, so it is
                        // passed on at once.
                        if catch_up.passed(wal_end.0) {
                            last_heartbeat_at = None;
                        }
                        // `server_time_micros` is Postgres-epoch microseconds; 0
                        // marks a synthetic keepalive.
                        let heartbeat_due = server_time_micros > 0
                            && last_heartbeat_at.is_none_or(|at| at.elapsed() >= heartbeat_every);
                        // Idle heartbeat for lag-based readiness. Once the
                        // connection has caught up (see `CatchUp`), a streaming
                        // member with a drained channel is caught up too. Fan
                        // out a zero-row heartbeat stamped with the
                        // source-attested keepalive clock via NON-BLOCKING
                        // publish: a member whose bounded mailbox is full is
                        // behind, so dropping its heartbeat is both harmless (a
                        // later keepalive re-sends) and correct, and — the fix
                        // for the reverted #11554 heartbeat regression — a slow
                        // member can never block this fan-out and starve another
                        // member's Ready signal. Only streaming members (promoted
                        // past their snapshot) are eligible; a still-snapshotting
                        // member has not caught up.
                        if heartbeat_due && catch_up.lag.is_some() {
                            last_heartbeat_at = Some(std::time::Instant::now());
                            catch_up.tell_at = None;
                            let tell_again_at = last_heartbeat_at.map(|at| at + heartbeat_every);
                            let heartbeat_ts_ms =
                                client::pg_epoch_to_system_time(server_time_micros)
                                    .duration_since(std::time::UNIX_EPOCH)
                                    .ok()
                                    .and_then(|d| i64::try_from(d.as_millis()).ok());
                            for (member_key, member) in source.live_members() {
                                if !source.ack.is_streaming(&member_key)
                                    || !catch_up.within(member.ready_lag)
                                {
                                    continue;
                                }
                                // A heartbeat must not overtake data still held
                                // for this member. Publish that data
                                // non-blockingly first; if its mailbox can
                                // neither merge nor admit it, put the data back
                                // and skip only this member's heartbeat so one
                                // slow member cannot starve another's Ready
                                // signal.
                                if let Some(held) = eager_hold.pending.remove(&member_key) {
                                    let EagerPendingEnvelope {
                                        member: held_member,
                                        envelope,
                                    } = held;
                                    let published = match held_member.sender.try_publish(envelope) {
                                        MailboxSendOutcome::Sent { coalesce_limited } => {
                                            held_member.metrics.inc_envelope_delivered();
                                            if coalesce_limited {
                                                held_member.metrics.inc_mailbox_coalesce_limited();
                                            }
                                            true
                                        }
                                        MailboxSendOutcome::Merged => {
                                            held_member.metrics.inc_envelope_merged_mailbox();
                                            true
                                        }
                                        MailboxSendOutcome::Full(envelope) => {
                                            eager_hold.pending.insert(
                                                member_key.clone(),
                                                EagerPendingEnvelope {
                                                    member: held_member,
                                                    envelope,
                                                },
                                            );
                                            false
                                        }
                                        // Receiver gone. Drop it and let
                                        // `reap_closed_members` detach the
                                        // member at the top of the loop; the
                                        // ack floor stays held, so the slot
                                        // replays these changes.
                                        MailboxSendOutcome::Closed(_) => false,
                                    };
                                    eager_hold.refresh_deadline(coalescing_limits.max_envelope_age);
                                    if !published {
                                        catch_up.tell_at = tell_again_at;
                                        continue;
                                    }
                                }
                                let is_ready = crate::cdc::source_commit_within_ready_lag(
                                    heartbeat_ts_ms,
                                    member.ready_lag,
                                );
                                if !is_ready {
                                    catch_up.tell_at = tell_again_at;
                                }
                                // Build the heartbeat against the member's CURRENT
                                // working schema — which may have widened under
                                // non-`Block` schema evolution (see
                                // `handle_relation`) — so an idle heartbeat carries
                                // the same schema `deliver_commit` builds data
                                // batches against, never a stale narrower one.
                                let heartbeat_schema = schema_state
                                    .get(&member_key)
                                    .and_then(|s| s.tracker.as_ref())
                                    .map_or_else(
                                        || Arc::clone(&member.schema),
                                        |t| Arc::clone(t.working_schema()),
                                    );
                                match crate::cdc::build_heartbeat_envelope(
                                    &heartbeat_schema,
                                    heartbeat_ts_ms,
                                    is_ready,
                                ) {
                                    Ok(heartbeat) => {
                                        // Log the idle heartbeat (per member) so
                                        // lag-based readiness can be verified from
                                        // the logs (target spice_cdc::heartbeat).
                                        let heartbeat_lag_ms =
                                            crate::cdc::replication_lag_ms(heartbeat_ts_ms);
                                        tracing::debug!(
                                            target: "spice_cdc::heartbeat",
                                            connector = "postgres",
                                            dataset = %member.dataset_name,
                                            source_commit_ts_ms = ?heartbeat_ts_ms,
                                            is_dataset_ready = is_ready,
                                            lag_ms = ?heartbeat_lag_ms,
                                            "CDC idle heartbeat emitted"
                                        );
                                        // Drop-if-full / drop-if-closed: never
                                        // block the pump on a slow member.
                                        if let MailboxSendOutcome::Full(_) =
                                            member.sender.try_send_control(Ok(heartbeat))
                                        {
                                            catch_up.tell_at = tell_again_at;
                                        }
                                    }
                                    Err(e) => {
                                        tracing::warn!(
                                            dataset = %member.dataset_name,
                                            error = %e,
                                            "failed to build shared Postgres CDC heartbeat envelope; skipping"
                                        );
                                    }
                                }
                            }
                        }
                        // After the heartbeats: reading can take longer than a ready
                        // lag, and a heartbeat carries its keepalive's time. If this
                        // keepalive passes the new position, the next one tells the
                        // members.
                        if server_time_micros > 0
                            && catch_up.needs_head(source.least_ready_lag(), heartbeat_every)
                        {
                            tokio::select! {
                                () = catch_up.read_head(&params) => {}
                                () = crate::cdc::shutdown_signalled(shutdown_epoch) => {
                                    continue 'recv;
                                }
                            }
                            if catch_up.passed(wal_end.0) {
                                last_heartbeat_at = None;
                                catch_up.tell_at = Some(std::time::Instant::now());
                            }
                        }
                    }
                    catch_up.plan_request(source.least_ready_lag(), heartbeat_every);
                    client.update_applied_lsn(Lsn(source.ack.acknowledged_lsn()));
                }
                ReplicationEvent::Message { .. } => {}
                ReplicationEvent::StoppedAt { reached } => {
                    tracing::info!(
                        slot = %slot_name,
                        reached = ?reached,
                        "shared replication stream stopped at upper bound"
                    );
                    break 'reconnect;
                }
            }
            // Processing (decode + route) for this event, paired with the
            // input-wait above. Accumulated locally; fanned out to members only
            // on a commit/keepalive boundary (`should_flush`) — the frequent
            // per-row XLogData events just accumulate, keeping the hot decode
            // path free of the per-event member-iteration fan-out.
            //
            // `send_wait_us` — time the Commit spent BLOCKED `await`ing a slow
            // member's bounded mailbox in `deliver_commit` — is subtracted here:
            // that is downstream back-pressure, not our decode cost, and is
            // carried per dataset by `member_send_wait_micros_total` instead. So
            // the reader-processing bucket stays honest (decode + route only) and
            // the classifier no longer reads READER-decode-bound when the truth
            // is apply-bound. (Resolves the earlier reader-split caveat.)
            let processed_us =
                u64::try_from(processing_start.elapsed().as_micros()).unwrap_or(u64::MAX);
            proc_us_acc = proc_us_acc.saturating_add(processed_us.saturating_sub(send_wait_us));
            // Flush on a commit/keepalive boundary, or periodically (~1s of
            // accumulated wait+processing) so a long transaction still reports
            // before its commit. A periodic flush carries no commit watermark
            // (commit_watermark stays None) and does not call `credit_idle`, but
            // it may still publish a higher confirmed_flush if members advanced
            // the shared ack floor asynchronously.
            let us_since_flush = input_us_acc.saturating_add(proc_us_acc);
            if should_flush || us_since_flush >= 1_000_000 {
                source.flush_member_metrics(&BoundaryMetrics {
                    input_wait_us: input_us_acc,
                    processing_us: proc_us_acc,
                    server_wal_end: max_wal_end,
                    confirmed_flush_lsn: source.ack.acknowledged_lsn(),
                    commit_watermark,
                });
                input_us_acc = 0;
                proc_us_acc = 0;
                max_wal_end = 0;
                commit_watermark = None;
            }
        } // end 'recv

        // Inner loop broke for reconnect (transient error or membership
        // change). On membership change the backoff was just reset by the
        // successful connect, so the wait is the minimal initial delay.
        // Mark the drop so the next successful connect can attribute the
        // disconnected duration (closing the connection, this wait, and the
        // reconnect handshake).
        disconnect_at = Some(std::time::Instant::now());
        close_replication(client, &slot_name).await;
        crate::cdc::until_shutdown(shutdown_epoch, backoff.wait()).await;
    } // end 'reconnect

    // Fatal exit. Take the setup lock so no subscriber is mid-registration,
    // then error any member that registered after the fatal broadcast — it
    // must not be left with a silently idle stream on a dead source.
    let _guard = source.setup_lock.lock().await;
    for (_, member) in source.live_members() {
        let _ = member
            .sender
            .send_control(Err(StreamError::External(
                "shared replication stream terminated".to_string(),
            )))
            .await;
        member.sender.close();
    }
    finish_pump(&source);
    // A slot left behind by a source that died is the mystery slot this is all meant
    // to prevent, so release it on this path too. The connection is already gone —
    // it lived inside the reconnect loop.
    drop_slot_if_ephemeral(&source).await;
}

/// Validate a (re)decoded Relation against its subscribed dataset and (re)build
/// its route. Members that are held (snapshotting, or joined after this
/// connection started) are left unrouted until the next reconnect promotes
/// them. Runs on the pump — Relations are rare (once per (slot, relation) and
/// on schema change).
async fn handle_relation(
    source: &Arc<SharedSource>,
    decoder: &mut pgoutput::Decoder,
    routes: &mut RouteMap,
    schema_state: &mut MemberSchemaStates,
    rel: pgoutput::Relation,
) {
    let member_key: MemberKey = (rel.namespace.clone(), rel.name.clone());
    let Some(member) = source.member(&member_key) else {
        // No member for this table (e.g. publication membership left over from
        // a removed dataset). Its changes are dropped (never routed).
        routes.remove(&rel.relation_id);
        schema_state.remove(&member_key);
        tracing::debug!(
            table = %format_member(&member_key),
            slot = %source.key.slot_name,
            "relation in shared publication has no subscribed dataset; ignoring its changes"
        );
        return;
    };
    // Resolve the member's ack slot once (reused for the streaming gate below and
    // cached in the route), so the per-commit ack path is a pointer, not a lock.
    let Some(slot) = source.ack.slot(&member_key) else {
        routes.remove(&rel.relation_id);
        return;
    };
    if !slot.has(STREAMING) {
        // The member is still held — snapshotting, or joined after this
        // connection started. Don't route WAL at it (a snapshotting member's
        // channel isn't drained until the snapshot ends). Its held ack floor
        // keeps this WAL replayable; the next (re)connect promotes it and
        // re-sends this Relation.
        routes.remove(&rel.relation_id);
        tracing::debug!(
            dataset = %member.dataset_name,
            table = %format_member(&member_key),
            "member is not yet streaming; deferring WAL routing until the next reconnect"
        );
        return;
    }

    // Reconcile the Relation against the member's working schema, mirroring the
    // former per-dataset path so slot-consolidated datasets keep their schema
    // evolution. Under `block` the schema is fixed (validate, then warn if the
    // source added a column whose values are being dropped). Otherwise a
    // per-member `RelationSchemaTracker` adopts a mid-stream column add / lossless
    // type widening into the working schema, so the built `ChangeBatch` carries
    // the wider data struct — the runtime apply loop then reconciles it against
    // the accelerator per the policy. `schema_state` persists across reconnects
    // (declared outside the reconnect loop in `run_pump`), so an adopted column
    // survives a transient disconnect rather than being dropped as a fresh
    // "first observation".
    let state = schema_state.entry(member_key.clone()).or_default();
    // Guard the persistence against a re-subscribe: if this member was
    // re-registered for the same source table with a different schema / policy /
    // primary keys (config reload), the persisted tracker's assumptions are
    // stale — rebuild the state from the current registration so it never
    // mis-shapes the `ChangeBatch`.
    if !state.seed.as_ref().is_some_and(|s| s.matches(&member)) {
        *state = MemberSchemaState {
            seed: Some(MemberSeed::of(&member)),
            ..MemberSchemaState::default()
        };
    }
    let working_schema = if member.policy == SchemaEvolutionPolicy::Block {
        if let Err(e) = client::validate_relation_against_schema(
            &member.schema,
            &rel,
            &member.primary_keys,
            &member.generated_columns,
        ) {
            member.metrics.inc_schema_mismatch_error();
            routes.remove(&rel.relation_id);
            member_fatal(
                source,
                &member_key,
                format!("schema mismatch for {}: {e}", member.dataset_name),
            )
            .await;
            return;
        }
        // Observability-only (behavior unchanged under `block`): a mid-stream
        // column add is silently dropped — say so loudly once per change.
        client::warn_on_new_relation_columns(
            &rel,
            &mut state.known_columns,
            &member.dataset_name,
            &member.metrics,
        );
        Arc::clone(&member.schema)
    } else {
        // PK columns must exist and be part of the replica identity for every
        // policy — UPDATE/DELETE cannot route without them. (The tracker does
        // not re-check this.)
        if let Err(e) = client::validate_relation_primary_keys(&rel, &member.primary_keys) {
            member.metrics.inc_schema_mismatch_error();
            routes.remove(&rel.relation_id);
            member_fatal(
                source,
                &member_key,
                format!("schema mismatch for {}: {e}", member.dataset_name),
            )
            .await;
            return;
        }
        let tracker = state.tracker.get_or_insert_with(|| {
            RelationSchemaTracker::new(
                Arc::clone(&member.schema),
                member.policy,
                member.dataset_name.clone(),
                member.primary_keys.clone(),
            )
            .with_column_type_oids(member.column_type_oids.clone())
        });
        match tracker.observe_relation(&rel) {
            Ok(observation) => {
                let widened = observation.schema_changed;
                let working = Arc::clone(tracker.working_schema());
                if widened {
                    member.metrics.inc_schema_evolution();
                    tracing::info!(
                        dataset = %member.dataset_name,
                        "adopted source schema change: {}",
                        observation.summary
                    );
                }
                working
            }
            Err(e) => {
                member.metrics.inc_schema_evolution_rejected();
                member.metrics.inc_schema_mismatch_error();
                routes.remove(&rel.relation_id);
                member_fatal(
                    source,
                    &member_key,
                    format!(
                        "schema change for {} cannot be applied: {e}",
                        member.dataset_name
                    ),
                )
                .await;
                return;
            }
        }
    };

    decoder.apply_declared_primary_keys(rel.relation_id, &member.primary_keys);
    // Cache the resolved handle + ack slot + current working schema alongside the
    // key so the per-event path skips the `members` lock + string hash (see
    // `buffer_raw_change`) and `deliver_commit` builds against the working schema.
    routes.insert(
        rel.relation_id,
        Route {
            key: member_key,
            member,
            slot,
            working_schema,
        },
    );
}

/// Route an Insert/Update/Delete by its peeked relation id and buffer the raw
/// pgoutput bytes for the per-dataset consumer to decode. The tuple is NOT
/// decoded here — only the relation id (routing) and `tag` (per-op metric) are
/// read. A change for a relation with no streaming member is dropped, matching
/// the eager path. The "change before Relation" invariant is still enforced at
/// commit (`deliver_commit` fatals if the relation isn't cached).
fn buffer_raw_change(routes: &RouteMap, txn: &mut TxnBuffer, tag: u8, data: Bytes) {
    let Some(relation_id) = pgoutput::relation_id(&data) else {
        return;
    };
    // Cached at Relation time: a `u32` lookup yields the member handle directly,
    // so the per-event hot path takes no `members` lock and hashes no strings.
    let Some(Route { member, .. }) = routes.get(&relation_id) else {
        return;
    };
    match tag {
        b'I' => member.metrics.inc_insert(),
        b'U' => member.metrics.inc_update(),
        b'D' => member.metrics.inc_delete(),
        _ => {}
    }
    txn.entry(relation_id).or_default().push(data);
}

/// Route a Truncate to every subscribed relation in its id list and buffer the
/// raw bytes per relation. Unlike the per-dataset path, multi-relation
/// TRUNCATEs are fine here: each relation routes to its own member.
fn buffer_raw_truncate(
    routes: &RouteMap,
    txn: &mut TxnBuffer,
    relation_ids: &[RelationId],
    data: &Bytes,
) {
    for &relation_id in relation_ids {
        if let Some(Route { member, .. }) = routes.get(&relation_id) {
            member.metrics.inc_truncate();
            txn.entry(relation_id).or_default().push(data.clone());
            tracing::info!(
                dataset = %member.dataset_name,
                relation_id,
                "TRUNCATE from shared postgres replication queued for accelerator"
            );
        }
    }
}

/// Outcome of delivering one envelope into a member's mailbox. Every variant
/// carries the microseconds spent `await`ing the channel (already recorded into
/// the member's `member_send_wait_micros_total`), which the caller folds into
/// the commit total it subtracts from reader-processing.
enum SendOutcome {
    /// Delivered.
    Sent(u64),
    /// The member's receiver was dropped — the caller should detach it.
    ReceiverGone(u64),
    /// The runtime began shutting down mid-wait — the caller should abandon the
    /// rest of the commit and let the pump release the slot.
    ShutdownAbandon(u64),
}

/// Must-deliver one envelope into a member's bounded mailbox, timing the wait.
///
/// The envelope carries committed changes and a `SharedLsnCommitter` that
/// advances the ack floor, so it cannot be dropped under back-pressure. But one
/// slow member must not block the pump (and thus every other member)
/// indefinitely or wedge shutdown, so the wait is bounded: on each
/// `MEMBER_SEND_STALL_WARN` tick we WARN + bump the stall metric, and abandon if
/// the runtime is shutting down. Server-side liveness is handled a layer down by
/// the worker. Records the full awaited time into `member_send_wait_micros_total`
/// (≈0 when the mailbox had spare capacity) and returns it in the outcome.
async fn deliver_to_member(
    metrics: &ReplicationMetricsCollector,
    dataset_name: &str,
    sender: &MemberMailboxSender,
    envelope: PendingPgEnvelope,
    shutdown_epoch: u64,
) -> SendOutcome {
    let send_start = std::time::Instant::now();
    let waited =
        |start: std::time::Instant| u64::try_from(start.elapsed().as_micros()).unwrap_or(u64::MAX);
    let mut pending = envelope;
    loop {
        let notified = sender.shared.capacity_notify.notified();
        match sender.try_publish(pending) {
            MailboxSendOutcome::Merged => {
                metrics.inc_envelope_merged_mailbox();
                let w = waited(send_start);
                metrics.add_member_send_wait_micros(w);
                return SendOutcome::Sent(w);
            }
            MailboxSendOutcome::Sent { coalesce_limited } => {
                metrics.inc_envelope_delivered();
                if coalesce_limited {
                    metrics.inc_mailbox_coalesce_limited();
                }
                let w = waited(send_start);
                metrics.add_member_send_wait_micros(w);
                return SendOutcome::Sent(w);
            }
            MailboxSendOutcome::Closed(_) => {
                let w = waited(send_start);
                metrics.add_member_send_wait_micros(w);
                return SendOutcome::ReceiverGone(w);
            }
            MailboxSendOutcome::Full(returned) => {
                pending = returned;
                match tokio::time::timeout(MEMBER_SEND_STALL_WARN, notified).await {
                    Ok(()) => {}
                    Err(_elapsed) => {
                        if crate::cdc::shutdown_epoch() != shutdown_epoch {
                            let w = waited(send_start);
                            metrics.add_member_send_wait_micros(w);
                            return SendOutcome::ShutdownAbandon(w);
                        }
                        metrics.add_send_stalled(MEMBER_SEND_STALL_WARN.as_secs());
                        // Log the cumulative wait for THIS delivery, not the
                        // constant poll interval: a monotonically growing value
                        // distinguishes one long continuous stall from scattered
                        // brief ones.
                        tracing::warn!(
                            dataset = %dataset_name,
                            stalled_for = ?send_start.elapsed(),
                            "shared Postgres CDC member sink is not draining; the pump is \
                             waiting to deliver committed changes (watch \
                             dataset_postgres_replication_member_send_stalled_seconds_total)"
                        );
                    }
                }
            }
        }
    }
}

/// Deliver one held envelope into its member's mailbox, detaching the member if
/// its receiver is gone. Returns the microseconds spent awaiting the mailbox.
async fn publish_eager_envelope(
    source: &Arc<SharedSource>,
    member_key: &MemberKey,
    held: EagerPendingEnvelope,
    shutdown_epoch: u64,
) -> u64 {
    let EagerPendingEnvelope { member, envelope } = held;
    match deliver_to_member(
        &member.metrics,
        &member.dataset_name,
        &member.sender,
        envelope,
        shutdown_epoch,
    )
    .await
    {
        SendOutcome::Sent(waited) | SendOutcome::ShutdownAbandon(waited) => waited,
        SendOutcome::ReceiverGone(waited) => {
            source.detach_member(member_key, "changes stream receiver dropped", true);
            waited
        }
    }
}

/// Fold a freshly-committed envelope into this member's eager hold, publishing
/// whatever the row limit or a disabled hold makes ready. Returns the
/// microseconds spent awaiting a member mailbox.
async fn push_eager_envelope(
    source: &Arc<SharedSource>,
    hold: &mut EagerHold,
    member_key: &MemberKey,
    next: EagerPendingEnvelope,
    settings: EagerSettings,
) -> u64 {
    let limits = settings.limits;
    // Eager holding disabled, or this transaction alone already fills an
    // envelope: publish straight through rather than paying the hold.
    //
    // Whatever this member already holds absorbed earlier commits, so it is
    // sealed and published FIRST. Changes are applied in delivery order and
    // nothing downstream re-sorts by LSN, so letting this transaction overtake
    // the hold would apply an older commit's rows over a newer one's; and
    // because `SharedLsnCommitter` takes a monotonic max, the overtaking
    // envelope acks the higher LSN, so the skipped WAL is recyclable and never
    // replayed. This is the same invariant the idle-heartbeat path keeps, and
    // the one `MergeOutcome::Limited` keeps below. The sealed hold carries its
    // own member handle, so it stays correct across a detach + re-subscribe
    // that installs a new handle under the same key.
    if limits.max_envelope_age.is_zero()
        || next.envelope.rows.num_rows_hint() >= limits.eager_max_rows
    {
        let mut waited: u64 = 0;
        if let Some(sealed) = hold.pending.remove(member_key) {
            hold.refresh_deadline(limits.max_envelope_age);
            waited =
                publish_eager_envelope(source, member_key, sealed, settings.shutdown_epoch).await;
        }
        return waited.saturating_add(
            publish_eager_envelope(source, member_key, next, settings.shutdown_epoch).await,
        );
    }

    let Some(current) = hold.pending.get_mut(member_key) else {
        hold.pending.insert(member_key.clone(), next);
        hold.refresh_deadline(limits.max_envelope_age);
        return 0;
    };

    let EagerPendingEnvelope {
        member: next_member,
        envelope: next_envelope,
    } = next;
    // A detach + re-subscribe for the same source table installs a NEW handle
    // (and mailbox) under the same key. Folding across that boundary would send
    // the older handle's changes to the newer one, so require the same handle;
    // the stale hold is sealed and published to the mailbox it was built for.
    // (In practice a re-subscribe also forces a pump reconnect, which discards
    // the whole hold — this keeps the invariant local rather than inherited.)
    let merge_result = if Arc::ptr_eq(&current.member, &next_member) {
        current
            .envelope
            .try_merge(next_envelope, limits.eager_max_rows)
    } else {
        MergeOutcome::Incompatible(next_envelope)
    };
    // Either refusal seals the hold and starts a new one. `Limited` is normal
    // operation here (a full envelope is exactly what we want to publish), so
    // unlike the mailbox it is not a tuning signal.
    let unmerged = match merge_result {
        MergeOutcome::Merged => {
            current.member.metrics.inc_envelope_merged_eager();
            // Keep holding unless the fold filled the envelope. The deadline is
            // unchanged either way — merging never extends it.
            if current.envelope.rows.num_rows_hint() < limits.eager_max_rows {
                return 0;
            }
            None
        }
        MergeOutcome::Limited(returned) | MergeOutcome::Incompatible(returned) => {
            Some(EagerPendingEnvelope {
                member: next_member,
                envelope: returned,
            })
        }
    };

    let Some(sealed) = hold.pending.remove(member_key) else {
        return 0;
    };
    if let Some(replacement) = unmerged {
        hold.pending.insert(member_key.clone(), replacement);
    }
    hold.refresh_deadline(limits.max_envelope_age);
    publish_eager_envelope(source, member_key, sealed, settings.shutdown_epoch).await
}

/// Publish every hold whose age deadline has passed. This is what guarantees a
/// low-traffic table's coalesced envelope still reaches its member promptly
/// instead of waiting on traffic that may not come.
async fn flush_expired_eager_envelopes(
    source: &Arc<SharedSource>,
    hold: &mut EagerHold,
    settings: EagerSettings,
) -> u64 {
    let mut waited: u64 = 0;
    for (member_key, held) in hold.take_expired(settings.limits.max_envelope_age) {
        waited = waited.saturating_add(
            publish_eager_envelope(source, &member_key, held, settings.shutdown_epoch).await,
        );
    }
    waited
}

/// Route a committed transaction's buffered changes to their members, then
/// credit idle members and recompute the shared ack floor. Returns the total
/// microseconds spent `await`ing slow member mailboxes during this commit — the
/// caller subtracts it from the reader-processing accumulator so downstream
/// back-pressure is not misattributed to decode cost (it is carried per dataset
/// by `member_send_wait_micros_total`). Returns ~0 whenever every member's
/// mailbox had spare capacity.
#[expect(clippy::too_many_arguments)]
async fn deliver_commit(
    source: &Arc<SharedSource>,
    eager_hold: &mut EagerHold,
    eager_settings: EagerSettings,
    decoder: &pgoutput::Decoder,
    routes: &RouteMap,
    txn: TxnBuffer,
    boundary: CommitBoundary,
    current_txn_xid: Option<u32>,
) -> u64 {
    let commit_time = client::pg_epoch_to_system_time(boundary.commit_time_micros);
    // Unix-epoch ms for the per-batch replication-lag signal carried into the
    // accelerator (distinct from the `SystemTime` watermark published by the
    // caller's boundary flush).
    let commit_ts_ms = commit_time
        .duration_since(std::time::UNIX_EPOCH)
        .ok()
        .and_then(|d| i64::try_from(d.as_millis()).ok());
    // Total time blocked awaiting member mailboxes this commit, returned to the
    // caller for the reader-processing subtraction.
    let mut total_send_wait_us: u64 = 0;

    for (relation_id, raw) in txn {
        if raw.is_empty() {
            continue;
        }
        // The handle is the one cached at Relation time. A member can detach
        // mid-connection (via `member_fatal` or a re-subscribe) while its route
        // entry lingers until the next reconnect rebuilds `routes`, so re-check
        // it's still streaming before delivering. Skipping this would keep
        // routing committed changes to a detached member and — because
        // `AckTable::commit` doesn't check `live` — advance its ack floor past
        // its last applied LSN, breaking the "stop routing but hold the floor"
        // detach contract (and delivering changes after a fatal error). This is
        // a per-commit gate, not the per-event hot path, so the lookup is fine.
        let Some(Route {
            key: member_key,
            member,
            slot,
            working_schema,
        }) = routes.get(&relation_id)
        else {
            continue;
        };
        if !slot.has(STREAMING) {
            continue;
        }
        if slot.already_committed(boundary.end_lsn) || member.sender.holds(boundary.end_lsn) {
            // Reconnect replay of a commit this member already holds: durably
            // applied, or in its mailbox to be applied in order. Replays start
            // at the minimum floor across members, and at or below this
            // member's own `committed`, which trails what it has applied until
            // a checkpoint. Sending it again would apply an older change after
            // newer ones; and once a checkpoint moved `committed` past those,
            // their own resend would be skipped, leaving the older change in
            // place: a deleted key kept, a row back to an older value (#16625).
            continue;
        }
        let Some(rel) = decoder.relation(relation_id) else {
            member_fatal(
                source,
                member_key,
                format!(
                    "change event before Relation for id {relation_id} \
                     (dataset {})",
                    member.dataset_name
                ),
            )
            .await;
            continue;
        };
        // Defer the entire tuple decode + O(rows x columns) Arrow-typing/UTF-8
        // build off this shared pump task onto the per-dataset consumer: the
        // pump only peeked + buffered the raw bytes, and `PgChangeRows::build`
        // decodes + builds later on the consumer (see `ChangeRows`), so neither
        // decode nor build serializes every member behind one thread. The rows
        // hold the decoder's refcounted relation generation, so they own their
        // decoding contract without copying the column layout — and two commits
        // sharing that pointer are exactly the pair `try_append` may fold. A
        // decode/build failure (e.g. an unmergeable unchanged-TOAST column) then
        // surfaces as a `StreamError` on this dataset's stream at consume time
        // rather than a pump-side `member_fatal`, isolating it to the one dataset.
        // Build against the member's *working* schema (registered schema plus any
        // adopted mid-stream widening — see `handle_relation`), not the fixed
        // registered schema, so an adopted column reaches the accelerator.
        //
        // Echo suppression is tagged, not decided, here: every relation's changes
        // are always forwarded, tagged with this commit's xid. Whether a tagged
        // chunk is actually this member's own write-back echo is decided by
        // `MemberMailboxReceiver::pop` against that member's own registry, off
        // this shared per-commit loop — a member with no registry never matches,
        // so a non-write-back dataset pays only the tag itself (an `Option<u32>`
        // copy), never a lookup.
        let rows = PgChangeRows::new(
            Arc::clone(working_schema),
            Arc::clone(rel),
            raw,
            commit_ts_ms,
        );
        // Tag only a member that holds a registry: one without it can never match
        // an xid, so tagging would buy nothing and cost an allocation per relation
        // per commit. A slot with no write-back member therefore does no xid
        // bookkeeping at all, and on a mixed slot only the write-back table pays.
        let rows = if member.write_back_registry.is_some() {
            rows.with_source_xid(current_txn_xid)
        } else {
            rows
        };
        member.metrics.inc_transaction();
        // Lag-based readiness: this WAL envelope marks the dataset Ready only if
        // its source commit time is within the member's `ready_lag` of now, i.e.
        // the member has caught up to the source head. A backlog (post-snapshot
        // gap replay, resume catch-up) keeps the dataset not-ready until closed.
        let is_ready = crate::cdc::source_commit_within_ready_lag(commit_ts_ms, member.ready_lag);
        let envelope = PendingPgEnvelope {
            rows,
            slot: Arc::clone(slot),
            flush_to: boundary.end_lsn,
            dataset: member.dataset_name.clone(),
            watermark_notify: Arc::clone(&member.watermark_notify),
            position: Some(PositionRecorder {
                store: Arc::clone(&member.applied_lsn_store),
                lock: Arc::clone(&source.position_write_lock),
            }),
            is_dataset_ready: is_ready,
            first_received_at: std::time::Instant::now(),
        };
        slot.deliver(boundary.end_lsn);
        total_send_wait_us = total_send_wait_us.saturating_add(
            push_eager_envelope(
                source,
                eager_hold,
                member_key,
                EagerPendingEnvelope {
                    member: Arc::clone(member),
                    envelope,
                },
                eager_settings,
            )
            .await,
        );
    }

    // The slot-level freshness watermark for this commit is published to every
    // member by the caller's consolidated boundary flush
    // (`BoundaryMetrics::commit_watermark`), not a separate per-member pass.
    source.ack.credit_idle(boundary.end_lsn);

    total_send_wait_us
}

#[cfg(test)]
mod tests {
    /// A keepalive by itself says nothing about the lag, as the server sends one
    /// in the middle of a backlog: only passing a position read from the source
    /// does, and then for no smaller lag than the time since it was read.
    #[test]
    fn the_lag_of_a_connection_is_known_once_it_passes_a_position_of_the_source() {
        use super::CatchUp;
        use std::time::{Duration, Instant};
        let (lag, every) = (Duration::from_secs(20), Duration::from_mins(1));

        let mut catch_up = CatchUp::default();
        assert!(!catch_up.passed(100));
        assert!(!catch_up.within(lag), "no position of the source is known");
        assert!(catch_up.needs_head(lag, every));

        catch_up.head = Some((500, Instant::now()));
        assert!(!catch_up.passed(499));
        assert!(!catch_up.within(lag), "behind the source");
        assert!(!catch_up.needs_head(lag, every), "on its way to a position");
        assert!(catch_up.passed(500));
        assert!(catch_up.within(lag));
        assert!(!catch_up.needs_head(lag, every));

        // Passed after a drain longer than the lag: enough for a dataset that
        // allows a larger one, while the others need a later position.
        let read_at = Instant::now().checked_sub(Duration::from_secs(40));
        let mut catch_up = CatchUp {
            head: Some((500, read_at.expect("a clock older than 40 s"))),
            ..CatchUp::default()
        };
        assert!(catch_up.passed(700));
        assert!(!catch_up.within(lag));
        assert!(catch_up.within(Duration::from_mins(1)));
        assert!(catch_up.needs_head(lag, every));
        catch_up.tried_at = Some(Instant::now());
        assert!(!catch_up.needs_head(lag, every), "not again so soon");
        catch_up.head = Some((900, Instant::now()));
        assert!(catch_up.passed(900), "a smaller lag than before");
        assert!(catch_up.within(lag));
        catch_up.head = catch_up.lag.and_then(|least| {
            let read_at = Instant::now().checked_sub(least + lag);
            read_at.map(|read_at| (950, read_at))
        });
        assert!(!catch_up.passed(950), "no smaller lag");
        assert!(catch_up.within(lag), "what was proven stays so");
    }

    /// Until a lag is proven, each keepalive leads to a request for the next one:
    /// at once the first time and for a new position, else never sooner after the
    /// last request than the limit.
    #[test]
    fn a_connection_that_has_not_caught_up_asks_for_the_next_keepalive() {
        use super::{CatchUp, KEEPALIVE_REQUEST_EVERY};
        use std::time::{Duration, Instant};
        let (lag, every) = (Duration::from_secs(20), Duration::from_mins(1));
        let ago = |secs| {
            let at = Instant::now().checked_sub(Duration::from_secs(secs));
            Some(at.expect("a clock older than that"))
        };

        let mut catch_up = CatchUp {
            head: Some((500, Instant::now())),
            ..CatchUp::default()
        };
        assert!(!catch_up.request_due(), "the client asks for the first one");
        assert!(!catch_up.passed(499));
        catch_up.plan_request(lag, every);
        assert!(catch_up.request_due());
        assert!(!catch_up.request_due(), "one request per keepalive");
        let limit = catch_up.asked_at.map(|at| at + KEEPALIVE_REQUEST_EVERY);
        catch_up.plan_request(lag, every);
        assert!(catch_up.ask_at >= limit, "on its way to the position");

        assert!(catch_up.passed(500));
        catch_up.tell_at = Some(Instant::now() + every);
        catch_up.plan_request(lag, every);
        assert_eq!(
            catch_up.ask_at, catch_up.tell_at,
            "caught up, but a table with a full mailbox does not know"
        );
        catch_up.tell_at = None;
        catch_up.plan_request(lag, every);
        assert_eq!(catch_up.ask_at, None, "caught up");

        // No position, and none was read on this connection, as in a transaction
        // that was open since it started.
        let mut catch_up = CatchUp {
            asked_at: ago(0),
            ..CatchUp::default()
        };
        let limit = catch_up.asked_at.map(|at| at + KEEPALIVE_REQUEST_EVERY);
        catch_up.plan_request(lag, every);
        assert!(catch_up.ask_at.is_some() && catch_up.ask_at >= limit);

        // Passed too late to prove enough. The next read is allowed after `every`,
        // or already was while a transaction was open.
        catch_up.lag = Some(Duration::from_secs(30));
        catch_up.tried_at = ago(30);
        catch_up.plan_request(lag, every);
        assert_eq!(catch_up.ask_at, catch_up.tried_at.map(|at| at + every));
        catch_up.tell_at = ago(1);
        catch_up.plan_request(lag, every);
        assert_eq!(catch_up.ask_at, limit, "a table with a longer ready lag");
        catch_up.tell_at = None;
        catch_up.tried_at = ago(90);
        catch_up.plan_request(lag, every);
        assert_eq!(catch_up.ask_at, limit);

        catch_up.read(None);
        catch_up.plan_request(lag, every);
        assert_eq!(catch_up.ask_at, None, "left to the periodic request");

        // The limit would hide a lag shorter than itself.
        catch_up.asked_at = ago(0);
        catch_up.read(Some((900, Instant::now())));
        catch_up.plan_request(lag, every);
        assert!(
            catch_up.request_due(),
            "a new position is asked for at once"
        );
    }

    /// A dataset that leaves its slot on purpose says so, naming the dataset,
    /// the slot and what happens next, and a member that leaves without being
    /// released still counts as a stall.
    #[test]
    fn a_released_member_departs_without_a_stall() {
        assert_eq!(
            super::released_member_message("orders", "spice_orders_ab12"),
            "Dataset 'orders' stopped consuming PostgreSQL replication slot 'spice_orders_ab12', because this instance no longer writes it: another Spice instance took it over, or this instance could not renew its writer lease in the state location in time. The instance that writes it next resumes the slot from the last saved change."
        );
        let dataset = "released_member_departs_without_a_stall";
        assert!(
            !crate::cdc::take_released_dataset(dataset),
            "nothing released yet"
        );
        crate::cdc::release_dataset(dataset);
        assert!(
            crate::cdc::take_released_dataset(dataset),
            "the mark is seen once"
        );
        assert!(!crate::cdc::take_released_dataset(dataset), "and consumed");
        crate::cdc::release_dataset(dataset);
        crate::cdc::clear_released_dataset(dataset);
        assert!(
            !crate::cdc::take_released_dataset(dataset),
            "rejoining clears a mark, so a later stall is reported"
        );
    }

    use super::*;

    fn key(s: &str) -> MemberKey {
        ("public".to_string(), s.to_string())
    }

    /// A one-column schema — `build_ready_signal_envelope` cannot build a
    /// zero-field struct array, so tests that emit a ready envelope need at
    /// least one field.
    ///
    /// Shared across calls so envelopes built by [`pending_change`] carry the same
    /// working-schema pointer, matching the pump (where consecutive commits take
    /// the schema from one cached route). Merge compatibility is decided by
    /// pointer, so a fresh allocation per call would make every merge decline.
    static TINY_SCHEMA: LazyLock<SchemaRef> = LazyLock::new(|| {
        Arc::new(arrow::datatypes::Schema::new(vec![
            arrow::datatypes::Field::new("id", arrow::datatypes::DataType::Int32, false),
        ]))
    });

    /// One relation generation, shared for the same reason as [`TINY_SCHEMA`].
    static TINY_RELATION: LazyLock<Arc<pgoutput::Relation>> = LazyLock::new(|| {
        Arc::new(pgoutput::Relation {
            relation_id: 1,
            namespace: "public".to_string(),
            name: "t".to_string(),
            replica_identity: b'd',
            columns: vec![],
        })
    });

    fn tiny_schema() -> SchemaRef {
        Arc::clone(&TINY_SCHEMA)
    }

    /// A pending envelope buffering `rows` change messages, for a transaction big
    /// enough to reach `eager_max_rows` on its own.
    fn pending_change_rows(
        slot: &Arc<AckSlot>,
        flush_to: u64,
        source_commit_ts_ms: i64,
        rows: usize,
    ) -> PendingPgEnvelope {
        PendingPgEnvelope {
            rows: PgChangeRows::new(
                tiny_schema(),
                Arc::clone(&TINY_RELATION),
                vec![Bytes::from_static(b"I"); rows],
                Some(source_commit_ts_ms),
            ),
            ..pending_change(slot, flush_to, source_commit_ts_ms, false)
        }
    }

    fn pending_change(
        slot: &Arc<AckSlot>,
        flush_to: u64,
        source_commit_ts_ms: i64,
        ready: bool,
    ) -> PendingPgEnvelope {
        PendingPgEnvelope {
            rows: PgChangeRows::new(
                tiny_schema(),
                Arc::clone(&TINY_RELATION),
                vec![Bytes::from_static(b"I")],
                Some(source_commit_ts_ms),
            ),
            slot: Arc::clone(slot),
            watermark_notify: Arc::new(Notify::new()),
            position: None,
            flush_to,
            dataset: "ds".to_string(),
            is_dataset_ready: ready,
            first_received_at: std::time::Instant::now(),
        }
    }

    /// Minimal shared params for tests that only exercise members/metrics; the
    /// connection fields are never dialed.
    fn test_params() -> ReplicationParams {
        ReplicationParams {
            host: "localhost".to_string(),
            port: 5432,
            user: "u".to_string(),
            password: secrecy::SecretString::from(String::new()),
            database: "db".to_string(),
            sslmode: crate::postgres_replication::config::SslMode::Disable,
            sslrootcert: None,
            slot_name: "slot".to_string(),
            publication_name: "pub".to_string(),
            initial_snapshot: true,
            snapshot_on_resume: false,
            ephemeral_accelerator: false,
            acceleration: crate::cdc::AccelerationContents::Unknown,
            status_interval: std::time::Duration::from_secs(5),
            watermark_flush_interval: std::time::Duration::from_secs(30),
            bootstrap_batch_size: 8192,
            unclaimed_reservation_grace: DEFAULT_UNCLAIMED_RESERVATION_GRACE,
            shared: true,
            member_channel_capacity: DEFAULT_MEMBER_CHANNEL_CAPACITY,
            pg_output_format: crate::postgres_replication::PgOutputFormat::Binary,
            ready_lag: crate::cdc::DEFAULT_READY_LAG,
            previous_slot: None,
        }
    }

    /// A `setup_shared_member` outcome for a slot holding `tables` in its
    /// publication.
    fn shared_setup(
        consistent_lsn: u64,
        created_fresh: bool,
        tables: &[&str],
    ) -> slot::SharedMemberSetup {
        slot::SharedMemberSetup {
            slot_restart_lsn: Some(0),
            // Far ahead of every LSN these tests use, so no test watermark ever
            // reads as a rewound source (see `recorded_position_is_ahead_of_source`).
            current_wal_lsn: u64::MAX,
            slot: slot::SlotInfo {
                slot_name: "slot".to_string(),
                publication_name: "pub".to_string(),
                consistent_lsn,
                snapshot_name: None,
                created_fresh,
                history: slot::SlotHistory::Kept,
                generated_columns: vec![],
                retention_posture: retention::SlotRetentionPosture {
                    server_version_num: 170_000,
                    idle_timeout_seconds: None,
                },
            },
            table_added: false,
            generated_columns: vec![],
            column_type_oids: HashMap::new(),
            publication_tables: tables.iter().map(|t| key(t)).collect(),
            previous_slot: None,
            other_inactive_slots: None,
        }
    }

    /// A member can be mid-initial-snapshot when the slot is replaced, and then two
    /// independent things hold it: its snapshot, and its rebuild. They share one
    /// [`SNAPSHOTTING`] bit, so whichever finishes first would release the other's
    /// hold — and a member released before its rebuild commits is credited to the
    /// WAL head by `credit_idle` and then recorded there by
    /// `publish_idle_positions`, for rows the rebuild has not delivered.
    #[test]
    fn a_snapshot_finishing_does_not_release_a_pending_rebuilds_hold() {
        let ack = AckTable::default();
        let member = key("orders");

        // The member joins and starts its initial snapshot: held.
        ack.register(&member, true);
        assert!(!ack.is_streaming(&member));

        // The slot is replaced mid-snapshot, so the member is also asked to rebuild.
        ack.register(&member, true);
        ack.mark_rebuild_pending(&member);

        // Its snapshot completes. That must NOT release the hold, because the
        // rebuild's contents are not in the acceleration yet.
        ack.snapshot_finished(&member);
        ack.promote_ready_members();
        assert!(
            !ack.is_streaming(&member),
            "the snapshot's completion released the rebuild's hold: the member is routable and \
             creditable while the rows its rebuild will deliver are still in its mailbox"
        );

        // Only the rebuild's own commit releases it.
        ack.rebuild_finished(&member);
        ack.promote_ready_members();
        assert!(
            ack.is_streaming(&member),
            "a committed rebuild must release the hold, or the member never streams again"
        );
    }

    /// The reverse order has to work too: nothing may leave a member held with no
    /// remaining path to release it.
    #[test]
    fn a_rebuild_finishing_first_still_lets_the_member_stream() {
        let ack = AckTable::default();
        let member = key("orders");
        ack.register(&member, true);
        ack.mark_rebuild_pending(&member);

        ack.rebuild_finished(&member);
        // A late snapshot hook now finds no rebuild pending and releases a hold that
        // is already given up — a no-op, not a re-hold.
        ack.snapshot_finished(&member);
        ack.promote_ready_members();
        assert!(ack.is_streaming(&member));
    }

    /// Every replacement costs a full re-read of every table on the slot, so the
    /// bound is what keeps a source that cannot retain enough WAL from turning
    /// into sustained load on itself.
    #[test]
    fn slot_replacement_is_bounded_per_window_not_per_lifetime() {
        let mut budget = SlotReplacementBudget::new();
        let start = std::time::Instant::now();
        for n in 0..MAX_SLOT_REPLACEMENTS {
            assert!(budget.admit(start), "replacement {n} is within budget");
        }
        assert!(
            !budget.admit(start),
            "the replacement past the bound must be refused rather than rebuilding on a cycle"
        );

        // Once the window has passed, the source has demonstrably been healthy
        // across it, so a later invalidation is a fresh recovery rather than a
        // continuation. Counting for the pump's lifetime instead would eventually
        // fail a long-running process for being long-running.
        let later = start + SLOT_INVALIDATION_WINDOW;
        assert!(budget.admit(later));

        // Entries expiring one at a time must free exactly one slot, not reset the
        // budget: a source invalidating every 20 minutes stays bounded.
        let mut budget = SlotReplacementBudget::new();
        for n in 0..MAX_SLOT_REPLACEMENTS {
            assert!(budget.admit(start + std::time::Duration::from_mins(n as u64)));
        }
        let first_expired = start + SLOT_INVALIDATION_WINDOW;
        assert!(budget.admit(first_expired), "the oldest entry has expired");
        assert!(
            !budget.admit(first_expired),
            "only the expired entry was freed"
        );
    }

    /// The two slot lifetimes must render as distinguishable prose -- the
    /// mismatch error states both sides in one sentence, and identical (or
    /// vague) text would leave an operator unable to tell which dataset to move.
    #[test]
    fn slot_lifetime_descriptions_distinguish_the_two_cases() {
        let disposable = slot_lifetime_description(true);
        let retained = slot_lifetime_description(false);
        assert_ne!(disposable, retained);
        assert!(disposable.contains("discarded at shutdown"), "{disposable}");
        assert!(retained.contains("retained across restarts"), "{retained}");
        // Both name a setting an operator would actually change.
        assert!(disposable.contains("`mode`"), "{disposable}");
        assert!(retained.contains("`mode`"), "{retained}");
        // The retained side must surface the non-obvious half of the predicate:
        // a disabled initial snapshot needs the history even though the
        // accelerator starts empty.
        assert!(
            retained.contains("pg_replication_initial_snapshot"),
            "{retained}"
        );
    }

    /// The mismatch error must name the slot and describe both lifetimes, so an
    /// operator can tell which dataset to move without reading the source.
    #[test]
    fn durability_mismatch_error_is_actionable() {
        let message = Error::SharedSlotDurabilityMismatch {
            dataset: "orders".to_string(),
            slot: "spice_shared".to_string(),
            joining: slot_lifetime_description(false),
            existing: slot_lifetime_description(true),
        }
        .to_string();

        assert!(message.contains("orders"), "{message}");
        assert!(message.contains("spice_shared"), "{message}");
        assert!(message.contains("pg_replication_slot"), "{message}");
        assert!(message.contains("acceleration `mode`"), "{message}");
        assert!(message.contains("https://spiceai.org/docs"), "{message}");
    }

    /// The guard must key on the SAME predicate that releases the slot at
    /// shutdown and fast-forwards it on re-bootstrap (`slot_is_disposable`), not
    /// on `ephemeral_accelerator` alone.
    ///
    /// Two members can agree on ephemerality and still want opposite slot
    /// lifetimes: `pg_replication_initial_snapshot: disabled` leaves an
    /// empty-starting accelerator with no way to rebuild itself, so it needs the
    /// slot's history replayed. Both action sites read the params of whichever
    /// member opened the source, so admitting that pair would let join order
    /// decide whether the history survives -- and one order silently drops the
    /// non-snapshotting member's changes.
    #[test]
    fn slot_lifetime_conflicts_are_keyed_on_disposability_not_ephemerality() {
        let member = |ephemeral, snapshot_on_resume| {
            let mut p = test_params();
            p.ephemeral_accelerator = ephemeral;
            p.snapshot_on_resume = snapshot_on_resume;
            p
        };

        // Same ephemerality, opposite disposability -- the case the old
        // `ephemeral_accelerator` comparison waved through.
        let re_snapshots = member(true, true);
        let needs_history = member(true, false);
        assert!(re_snapshots.slot_is_disposable());
        assert!(!needs_history.slot_is_disposable());
        assert_eq!(
            re_snapshots.ephemeral_accelerator, needs_history.ephemeral_accelerator,
            "the pair must be indistinguishable to the old comparison for this to be a regression test"
        );

        // Opposite ephemerality, same disposability: neither can discard the
        // slot's history, so they can share it.
        let durable = member(false, false);
        assert_eq!(
            durable.slot_is_disposable(),
            needs_history.slot_is_disposable()
        );
    }

    type MemberProbe = (
        MemberKey,
        Arc<ReplicationMetricsCollector>,
        MemberMailboxReceiver,
    );

    /// Build a `SharedSource` with `n` members wired to fresh metrics collectors
    /// and (capacity-4) channels, returning a probe per member so tests can read
    /// its metrics and drive its channel.
    fn test_source_with_members(n: usize) -> (Arc<SharedSource>, Vec<MemberProbe>) {
        test_source_with_member_limits(n, *COALESCING_LIMITS)
    }

    /// As [`test_source_with_members`], with the member mailboxes' coalescing
    /// limits chosen by the caller. A `backpressure_max_rows` low enough to
    /// refuse the fold keeps each delivery a distinct mailbox item, which is how
    /// a test observes *delivery order* rather than a merged result.
    fn test_source_with_member_limits(
        n: usize,
        limits: CoalescingLimits,
    ) -> (Arc<SharedSource>, Vec<MemberProbe>) {
        let source_key = SourceKey::from_params(&test_params());
        let source = Arc::new(SharedSource::new(source_key, test_params()));
        // One column rather than none: a zero-row envelope carries a struct array,
        // which cannot be built over zero fields. See [`TINY_SCHEMA`].
        let schema = tiny_schema();
        let mut probes = Vec::with_capacity(n);
        for i in 0..n {
            let member_key = key(&format!("t{i}"));
            let metrics = ReplicationMetricsCollector::new();
            let (sender, receiver) = member_mailbox_with_limits(4, limits);
            lock(&source.members).insert(
                member_key.clone(),
                Arc::new(MemberHandle {
                    applied_lsn_store: Arc::new(crate::postgres_replication::NoopAppliedLsnStore),
                    watermark_notify: Arc::new(Notify::new()),
                    dataset_name: format!("ds{i}"),
                    schema: Arc::clone(&schema),
                    primary_keys: vec![],
                    generated_columns: vec![],
                    column_type_oids: HashMap::new(),
                    policy: SchemaEvolutionPolicy::Block,
                    sender,
                    metrics: Arc::clone(&metrics),
                    ready_lag: crate::cdc::DEFAULT_READY_LAG,
                    write_back_registry: None,
                }),
            );
            probes.push((member_key, metrics, receiver));
        }
        (source, probes)
    }

    /// The ported schema-evolution wiring: under a non-`Block` policy, a
    /// mid-stream source column add must be adopted into the member's working
    /// schema (which `deliver_commit` then builds the `ChangeBatch` against), so
    /// the runtime evolution layer sees the wider batch. A new column is adopted
    /// only on the *second* Relation (the first establishes the baseline), so
    /// this drives a baseline Relation then an ALTER-widened one.
    #[tokio::test]
    async fn handle_relation_adopts_mid_stream_column_add_into_working_schema() {
        use crate::postgres_replication::pgoutput::{Column, Relation};
        use arrow::datatypes::{DataType, Field, Schema};

        let source = Arc::new(SharedSource::new(
            SourceKey::from_params(&test_params()),
            test_params(),
        ));
        let member_key: MemberKey = ("public".to_string(), "users".to_string());
        let schema: SchemaRef =
            Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]));
        let (sender, _rx) = member_mailbox(4);
        lock(&source.members).insert(
            member_key.clone(),
            Arc::new(MemberHandle {
                applied_lsn_store: Arc::new(crate::postgres_replication::NoopAppliedLsnStore),
                watermark_notify: Arc::new(Notify::new()),
                dataset_name: "users".into(),
                schema,
                primary_keys: vec!["id".into()],
                generated_columns: vec![],
                column_type_oids: HashMap::new(),
                policy: SchemaEvolutionPolicy::AppendNewColumns,
                sender,
                metrics: ReplicationMetricsCollector::new(),
                ready_lag: crate::cdc::DEFAULT_READY_LAG,
                write_back_registry: None,
            }),
        );
        source.ack.register(&member_key, false);
        source.ack.promote_ready_members();

        let mut decoder = pgoutput::Decoder::new();
        let mut routes = RouteMap::default();
        let mut schema_state = MemberSchemaStates::default();

        let id_col = || Column {
            is_key: true,
            name: "id".into(),
            type_oid: 23,
            type_modifier: -1,
        };
        let rel = |cols: Vec<Column>| Relation {
            relation_id: 42,
            namespace: "public".into(),
            name: "users".into(),
            replica_identity: b'd',
            columns: cols,
        };
        let working = |routes: &RouteMap| -> Vec<String> {
            routes
                .get(&42)
                .expect("route built")
                .working_schema
                .fields()
                .iter()
                .map(|f| f.name().clone())
                .collect()
        };

        // Baseline Relation: working schema unchanged (id only).
        handle_relation(
            &source,
            &mut decoder,
            &mut routes,
            &mut schema_state,
            rel(vec![id_col()]),
        )
        .await;
        assert_eq!(working(&routes), vec!["id".to_string()]);

        // Mid-stream ALTER adds `name` (text): the shared pump must adopt it.
        let name_col = || Column {
            is_key: false,
            name: "name".into(),
            type_oid: 25,
            type_modifier: -1,
        };
        handle_relation(
            &source,
            &mut decoder,
            &mut routes,
            &mut schema_state,
            rel(vec![id_col(), name_col()]),
        )
        .await;
        assert_eq!(
            working(&routes),
            vec!["id".to_string(), "name".to_string()],
            "shared pump adopted the mid-stream column add under append_new_columns"
        );

        // Simulate a transient reconnect: the pump rebuilds `routes` per
        // connection but `schema_state` PERSISTS (declared outside the reconnect
        // loop in run_pump). The first Relation after reconnect already carries
        // `name` (the stream resumed past the ALTER) — a tracker "first
        // observation" that on its own would NOT adopt an added column. The
        // persisted tracker must keep the adoption so the column is not dropped.
        routes.clear();
        handle_relation(
            &source,
            &mut decoder,
            &mut routes,
            &mut schema_state,
            rel(vec![id_col(), name_col()]),
        )
        .await;
        assert_eq!(
            working(&routes),
            vec!["id".to_string(), "name".to_string()],
            "adopted column survives a reconnect because schema_state persists across the WAL gap"
        );
    }

    /// The persisted `schema_state` must not carry stale assumptions across a
    /// re-subscribe: if the same source table is re-registered with a different
    /// schema (config reload while the pump keeps running), the tracker is
    /// rebuilt from the new registration rather than reusing the old widened
    /// working schema.
    #[tokio::test]
    async fn handle_relation_rebuilds_state_on_resubscribe_with_changed_schema() {
        use crate::postgres_replication::pgoutput::{Column, Relation};
        use arrow::datatypes::{DataType, Field, Schema};

        let source = Arc::new(SharedSource::new(
            SourceKey::from_params(&test_params()),
            test_params(),
        ));
        let member_key: MemberKey = ("public".to_string(), "users".to_string());
        // Keep receivers alive so the members' senders stay open for the test.
        let mut keepalive = Vec::new();
        let mut register = |schema: SchemaRef| {
            let (sender, rx) = member_mailbox(4);
            keepalive.push(rx);
            lock(&source.members).insert(
                member_key.clone(),
                Arc::new(MemberHandle {
                    applied_lsn_store: Arc::new(crate::postgres_replication::NoopAppliedLsnStore),
                    watermark_notify: Arc::new(Notify::new()),
                    dataset_name: "users".into(),
                    schema,
                    primary_keys: vec!["id".into()],
                    generated_columns: vec![],
                    column_type_oids: HashMap::new(),
                    policy: SchemaEvolutionPolicy::AppendNewColumns,
                    sender,
                    metrics: ReplicationMetricsCollector::new(),
                    ready_lag: crate::cdc::DEFAULT_READY_LAG,
                    write_back_registry: None,
                }),
            );
            source.ack.register(&member_key, false);
            source.ack.promote_ready_members();
        };

        let id_col = || Column {
            is_key: true,
            name: "id".into(),
            type_oid: 23,
            type_modifier: -1,
        };
        let text_col = |name: &str| Column {
            is_key: false,
            name: name.into(),
            type_oid: 25,
            type_modifier: -1,
        };
        let rel = |cols: Vec<Column>| Relation {
            relation_id: 42,
            namespace: "public".into(),
            name: "users".into(),
            replica_identity: b'd',
            columns: cols,
        };
        let working = |routes: &RouteMap| -> Vec<String> {
            routes
                .get(&42)
                .expect("route built")
                .working_schema
                .fields()
                .iter()
                .map(|f| f.name().clone())
                .collect()
        };

        let mut decoder = pgoutput::Decoder::new();
        let mut routes = RouteMap::default();
        let mut schema_state = MemberSchemaStates::default();

        // First registration: schema [id]; adopt `name` mid-stream → [id, name].
        register(Arc::new(Schema::new(vec![Field::new(
            "id",
            DataType::Int32,
            false,
        )])));
        handle_relation(
            &source,
            &mut decoder,
            &mut routes,
            &mut schema_state,
            rel(vec![id_col()]),
        )
        .await;
        handle_relation(
            &source,
            &mut decoder,
            &mut routes,
            &mut schema_state,
            rel(vec![id_col(), text_col("name")]),
        )
        .await;
        assert_eq!(working(&routes), vec!["id".to_string(), "name".to_string()]);

        // Re-subscribe for the same table with a DIFFERENT registered schema
        // ([id, email]). The stale tracker (which had adopted `name`) must be
        // discarded and rebuilt from the new registration, so the first Relation
        // is a fresh baseline that yields exactly the new schema — not the old
        // widened [id, name] or a mash-up.
        register(Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("email", DataType::Utf8, true),
        ])));
        handle_relation(
            &source,
            &mut decoder,
            &mut routes,
            &mut schema_state,
            rel(vec![id_col(), text_col("email")]),
        )
        .await;
        assert_eq!(
            working(&routes),
            vec!["id".to_string(), "email".to_string()],
            "re-subscribe with a new schema rebuilds the tracker; the stale `name` adoption is dropped"
        );
    }

    /// Item 1: one boundary flush publishes every field to every member.
    #[test]
    fn flush_member_metrics_fans_all_fields_to_every_member() {
        let (source, probes) = test_source_with_members(3);
        let watermark =
            std::time::SystemTime::UNIX_EPOCH + std::time::Duration::from_secs(1_700_000_000);
        source.flush_member_metrics(&BoundaryMetrics {
            input_wait_us: 11,
            processing_us: 22,
            server_wal_end: 500,
            confirmed_flush_lsn: 400,
            commit_watermark: Some(watermark),
        });
        for (_, collector, _rx) in &probes {
            let m = crate::postgres_replication::ReplicationMetrics::new(Arc::clone(collector));
            assert_eq!(m.reader_input_wait_micros_total(), 11);
            assert_eq!(m.reader_processing_micros_total(), 22);
            assert_eq!(m.server_wal_end_lsn(), 500);
            assert_eq!(m.confirmed_flush_lsn(), 400);
            assert!(
                m.replication_lag_ms().is_some(),
                "watermark should set lag_ms"
            );
        }
    }

    /// Item 1: an all-zero boundary touches nothing (the members-lock fast path).
    #[test]
    fn flush_member_metrics_empty_boundary_is_a_noop() {
        let (source, probes) = test_source_with_members(2);
        source.flush_member_metrics(&BoundaryMetrics::default());
        for (_, collector, _rx) in &probes {
            let m = crate::postgres_replication::ReplicationMetrics::new(Arc::clone(collector));
            assert_eq!(m.reader_input_wait_micros_total(), 0);
            assert_eq!(m.reader_processing_micros_total(), 0);
            assert_eq!(m.server_wal_end_lsn(), 0);
            assert_eq!(m.confirmed_flush_lsn(), 0);
        }
    }

    /// Coalescing limits for a test, defaulting the mailbox byte budget high
    /// enough that only the limit under test can bind.
    fn test_limits(eager_max_rows: usize, backpressure_max_rows: usize) -> CoalescingLimits {
        CoalescingLimits {
            max_envelope_age: std::time::Duration::from_secs(1),
            eager_max_rows,
            backpressure_max_rows,
            max_mailbox_bytes: usize::MAX,
        }
    }

    /// Estimated bytes one [`pending_change`] contributes to the mailbox byte
    /// budget: one 1-byte pgoutput message floored at the fixed-width Arrow
    /// footprint of [`TINY_SCHEMA`]'s single `Int32`.
    const PENDING_CHANGE_BYTES: usize = 4;

    #[tokio::test]
    async fn mailbox_merges_compatible_tail_and_commits_latest_lsn() {
        let (tx, mut rx) = member_mailbox_with_limits(4, test_limits(8, 8));
        let slot = Arc::new(AckSlot::new(0, false));

        assert!(matches!(
            tx.try_publish(pending_change(&slot, 10, 100, false)),
            MailboxSendOutcome::Sent {
                coalesce_limited: false
            }
        ));
        assert!(
            matches!(
                tx.try_publish(pending_change(&slot, 20, 200, true)),
                MailboxSendOutcome::Merged
            ),
            "a compatible transaction should fold into the unclaimed tail"
        );
        assert_eq!(
            tx.shared.buffered_items.load(Ordering::Acquire),
            1,
            "compatible source transactions should occupy one mailbox item"
        );
        assert_eq!(
            tx.shared.buffered_bytes.load(Ordering::Acquire),
            2 * PENDING_CHANGE_BYTES,
            "a merge must still charge the byte budget for what it absorbed"
        );

        let envelope = rx
            .next()
            .await
            .expect("coalesced envelope")
            .expect("valid envelope");
        assert_eq!(envelope.num_rows_hint(), 2);
        assert_eq!(envelope.source_commit_ts_ms(), Some(200));
        assert!(envelope.is_dataset_ready());
        envelope.commit().await.expect("commit coalesced envelope");
        assert_eq!(slot.committed(), 20);
        assert_eq!(
            tx.shared.buffered_bytes.load(Ordering::Acquire),
            0,
            "yielding the coalesced envelope must release everything it absorbed"
        );
    }

    #[tokio::test]
    async fn mailbox_row_limit_seals_tail_and_preserves_fifo() {
        let (tx, mut rx) = member_mailbox_with_limits(4, test_limits(8, 1));
        let slot = Arc::new(AckSlot::new(0, false));

        assert!(
            tx.try_publish(pending_change(&slot, 10, 100, false))
                .is_delivered()
        );
        assert!(
            tx.try_publish(pending_change(&slot, 20, 200, false))
                .is_delivered()
        );
        assert_eq!(tx.shared.buffered_items.load(Ordering::Acquire), 2);

        let first = rx
            .next()
            .await
            .expect("first envelope")
            .expect("valid first envelope");
        let second = rx
            .next()
            .await
            .expect("second envelope")
            .expect("valid second envelope");
        assert_eq!(first.source_commit_ts_ms(), Some(100));
        assert_eq!(second.source_commit_ts_ms(), Some(200));
    }

    fn eager_settings(limits: CoalescingLimits) -> EagerSettings {
        EagerSettings {
            limits,
            shutdown_epoch: crate::cdc::shutdown_epoch(),
        }
    }

    #[tokio::test]
    async fn eager_age_limit_flushes_unpublished_envelope() {
        let mut limits = test_limits(8, 8);
        limits.max_envelope_age = std::time::Duration::from_millis(10);
        let (source, mut probes) = test_source_with_members(1);
        let (member_key, _metrics, mut rx) = probes.remove(0);
        let member = source.member(&member_key).expect("member");
        let slot = Arc::new(AckSlot::new(0, false));
        let mut first = pending_change(&slot, 10, 100, false);
        first.first_received_at -= std::time::Duration::from_secs(1);
        let mut hold = EagerHold::default();
        hold.pending.insert(
            member_key.clone(),
            EagerPendingEnvelope {
                member: Arc::clone(&member),
                envelope: first,
            },
        );
        hold.refresh_deadline(limits.max_envelope_age);

        let waited =
            flush_expired_eager_envelopes(&source, &mut hold, eager_settings(limits)).await;
        assert!(waited < 100_000);
        assert!(
            hold.pending.is_empty() && hold.next_deadline.is_none(),
            "expired envelope should be published and its deadline cleared"
        );
        assert_eq!(
            rx.next()
                .await
                .expect("first envelope")
                .expect("valid envelope")
                .source_commit_ts_ms(),
            Some(100)
        );
    }

    /// A trickle of later commits must not defer a table's envelope past the age
    /// limit: merging keeps the deadline anchored at the FIRST commit absorbed, so
    /// a low-traffic member always publishes within `max_envelope_age`.
    #[tokio::test]
    async fn eager_merge_does_not_extend_the_age_deadline() {
        let mut limits = test_limits(64, 64);
        limits.max_envelope_age = std::time::Duration::from_millis(50);
        let settings = eager_settings(limits);
        let (source, mut probes) = test_source_with_members(1);
        let (member_key, _metrics, mut rx) = probes.remove(0);
        let member = source.member(&member_key).expect("member");
        let slot = Arc::new(AckSlot::new(0, false));
        let mut hold = EagerHold::default();

        // First commit starts the hold, and is already 40ms old.
        let mut first = pending_change(&slot, 10, 100, false);
        first.first_received_at -= std::time::Duration::from_millis(40);
        let deadline = first.first_received_at + limits.max_envelope_age;
        let _ = push_eager_envelope(
            &source,
            &mut hold,
            &member_key,
            EagerPendingEnvelope {
                member: Arc::clone(&member),
                envelope: first,
            },
            settings,
        )
        .await;
        assert_eq!(hold.next_deadline, Some(deadline));

        // A later commit folds in but must not push the deadline out.
        let _ = push_eager_envelope(
            &source,
            &mut hold,
            &member_key,
            EagerPendingEnvelope {
                member: Arc::clone(&member),
                envelope: pending_change(&slot, 20, 200, false),
            },
            settings,
        )
        .await;
        assert_eq!(
            hold.next_deadline,
            Some(deadline),
            "a merge must leave the original deadline in place"
        );

        tokio::time::sleep(std::time::Duration::from_millis(15)).await;
        let _ = flush_expired_eager_envelopes(&source, &mut hold, settings).await;
        assert!(hold.pending.is_empty(), "the original deadline should fire");
        let envelope = rx
            .next()
            .await
            .expect("coalesced envelope")
            .expect("valid envelope");
        assert_eq!(envelope.num_rows_hint(), 2);
        assert_eq!(envelope.source_commit_ts_ms(), Some(200));
    }

    #[tokio::test]
    async fn eager_row_limit_publishes_completed_envelope() {
        let settings = eager_settings(test_limits(2, 8));
        let (source, mut probes) = test_source_with_members(1);
        let (member_key, _metrics, mut rx) = probes.remove(0);
        let member = source.member(&member_key).expect("member");
        let slot = Arc::new(AckSlot::new(0, false));
        let mut hold = EagerHold::default();

        for (lsn, timestamp) in [(10, 100), (20, 200)] {
            let _ = push_eager_envelope(
                &source,
                &mut hold,
                &member_key,
                EagerPendingEnvelope {
                    member: Arc::clone(&member),
                    envelope: pending_change(&slot, lsn, timestamp, false),
                },
                settings,
            )
            .await;
        }

        assert!(
            hold.pending.is_empty(),
            "reaching the eager row limit should publish immediately"
        );
        let envelope = rx
            .next()
            .await
            .expect("eager envelope")
            .expect("valid envelope");
        assert_eq!(envelope.num_rows_hint(), 2);
    }

    /// Regression test for #12311. A transaction that fills an envelope on its own
    /// publishes straight through, but it must not overtake what this member
    /// already holds: changes are applied in delivery order, so the earlier
    /// commit arriving second would apply its rows over the later commit's — and
    /// since `SharedLsnCommitter` takes a monotonic max, the overtaking envelope
    /// acks the higher LSN, so the skipped WAL is recyclable and never replayed.
    #[tokio::test]
    async fn eager_oversized_transaction_does_not_overtake_the_held_envelope() {
        // `backpressure_max_rows` 1 stops the mailbox folding the two deliveries
        // into one item, leaving the order directly observable.
        let limits = test_limits(2, 1);
        let settings = eager_settings(limits);
        let (source, mut probes) = test_source_with_member_limits(1, limits);
        let (member_key, _metrics, mut rx) = probes.remove(0);
        let member = source.member(&member_key).expect("member");
        let slot = Arc::new(AckSlot::new(0, false));
        let mut hold = EagerHold::default();

        // A small commit starts the hold.
        let _ = push_eager_envelope(
            &source,
            &mut hold,
            &member_key,
            EagerPendingEnvelope {
                member: Arc::clone(&member),
                envelope: pending_change(&slot, 100, 100, false),
            },
            settings,
        )
        .await;
        assert_eq!(hold.pending.len(), 1, "the small commit should be held");

        // A bulk transaction reaching `eager_max_rows` on its own takes the
        // straight-through path.
        let _ = push_eager_envelope(
            &source,
            &mut hold,
            &member_key,
            EagerPendingEnvelope {
                member: Arc::clone(&member),
                envelope: pending_change_rows(&slot, 120, 120, 2),
            },
            settings,
        )
        .await;

        assert!(
            hold.pending.is_empty() && hold.next_deadline.is_none(),
            "the hold should be sealed and its deadline cleared"
        );
        let first = rx
            .next()
            .await
            .expect("first envelope")
            .expect("valid first envelope");
        let second = rx
            .next()
            .await
            .expect("second envelope")
            .expect("valid second envelope");
        assert_eq!(
            (first.source_commit_ts_ms(), second.source_commit_ts_ms()),
            (Some(100), Some(120)),
            "the held commit must be delivered before the bulk transaction"
        );
        assert_eq!(first.num_rows_hint(), 1);
        assert_eq!(second.num_rows_hint(), 2);
    }

    /// Sealing the hold is scoped to the member being published to: a bulk
    /// transaction on one table must not flush another table's coalescing
    /// envelope, whose age deadline has to survive intact.
    #[tokio::test]
    async fn eager_oversized_transaction_leaves_other_members_held() {
        let limits = test_limits(2, 1);
        let settings = eager_settings(limits);
        let (source, mut probes) = test_source_with_member_limits(2, limits);
        let (first_key, _first_metrics, mut first_rx) = probes.remove(0);
        let (second_key, _second_metrics, mut second_rx) = probes.remove(0);
        let first_member = source.member(&first_key).expect("first member");
        let second_member = source.member(&second_key).expect("second member");
        let slot = Arc::new(AckSlot::new(0, false));
        let mut hold = EagerHold::default();

        let _ = push_eager_envelope(
            &source,
            &mut hold,
            &first_key,
            EagerPendingEnvelope {
                member: Arc::clone(&first_member),
                envelope: pending_change(&slot, 100, 100, false),
            },
            settings,
        )
        .await;
        let first_deadline = hold.next_deadline.expect("the first member holds");

        let _ = push_eager_envelope(
            &source,
            &mut hold,
            &second_key,
            EagerPendingEnvelope {
                member: Arc::clone(&second_member),
                envelope: pending_change_rows(&slot, 120, 120, 2),
            },
            settings,
        )
        .await;

        assert_eq!(
            hold.pending.len(),
            1,
            "only the published member's hold should be sealed"
        );
        assert!(hold.pending.contains_key(&first_key));
        assert_eq!(
            hold.next_deadline,
            Some(first_deadline),
            "the untouched member's age deadline must survive"
        );
        assert!(
            futures::FutureExt::now_or_never(first_rx.next()).is_none(),
            "the other member's envelope should still be held"
        );
        assert_eq!(
            second_rx
                .next()
                .await
                .expect("bulk envelope")
                .expect("valid envelope")
                .source_commit_ts_ms(),
            Some(120)
        );
    }

    /// The straight-through path drains the hold whichever condition selected it.
    /// A zero `max_envelope_age` means no hold is ever started, so this guards the
    /// shape of the drain rather than a state the pump reaches today: the two
    /// conditions share one branch, and a future dynamic `max_envelope_age` would
    /// make holding reachable after a hold already exists.
    #[tokio::test]
    async fn eager_disabled_hold_still_publishes_held_data_first() {
        let enabled = test_limits(8, 1);
        let (source, mut probes) = test_source_with_member_limits(1, enabled);
        let (member_key, _metrics, mut rx) = probes.remove(0);
        let member = source.member(&member_key).expect("member");
        let slot = Arc::new(AckSlot::new(0, false));
        let mut hold = EagerHold::default();
        let mut disabled = enabled;
        disabled.max_envelope_age = std::time::Duration::ZERO;

        // Start the hold while holding is on, then publish with it off.
        let _ = push_eager_envelope(
            &source,
            &mut hold,
            &member_key,
            EagerPendingEnvelope {
                member: Arc::clone(&member),
                envelope: pending_change(&slot, 100, 100, false),
            },
            eager_settings(enabled),
        )
        .await;
        let _ = push_eager_envelope(
            &source,
            &mut hold,
            &member_key,
            EagerPendingEnvelope {
                member: Arc::clone(&member),
                envelope: pending_change(&slot, 120, 120, false),
            },
            eager_settings(disabled),
        )
        .await;

        assert!(hold.pending.is_empty() && hold.next_deadline.is_none());
        let first = rx
            .next()
            .await
            .expect("first envelope")
            .expect("valid first envelope");
        let second = rx
            .next()
            .await
            .expect("second envelope")
            .expect("valid second envelope");
        assert_eq!(
            (first.source_commit_ts_ms(), second.source_commit_ts_ms()),
            (Some(100), Some(120)),
            "disabling the hold must not let the new commit overtake held data"
        );
    }

    /// One hold per member, not one most-recently-used slot: a transaction
    /// touching several tables must leave every member's envelope still open to
    /// folding, or a slot carrying more than one table would never coalesce.
    #[tokio::test]
    async fn eager_hold_keeps_one_envelope_per_member() {
        let settings = eager_settings(test_limits(8, 8));
        let (source, mut probes) = test_source_with_members(2);
        let (first_key, _first_metrics, mut first_rx) = probes.remove(0);
        let (second_key, _second_metrics, _second_rx) = probes.remove(0);
        let first_member = source.member(&first_key).expect("first member");
        let second_member = source.member(&second_key).expect("second member");
        let first_slot = Arc::new(AckSlot::new(0, false));
        let second_slot = Arc::new(AckSlot::new(0, false));
        let mut hold = EagerHold::default();

        // Interleave the two members the way a multi-table commit does.
        for (key, member, slot, lsn, ts) in [
            (&first_key, &first_member, &first_slot, 10, 100),
            (&second_key, &second_member, &second_slot, 20, 200),
            (&first_key, &first_member, &first_slot, 30, 300),
        ] {
            let _ = push_eager_envelope(
                &source,
                &mut hold,
                key,
                EagerPendingEnvelope {
                    member: Arc::clone(member),
                    envelope: pending_change(slot, lsn, ts, false),
                },
                settings,
            )
            .await;
        }

        assert_eq!(
            hold.pending.len(),
            2,
            "each member should hold its own envelope"
        );
        assert_eq!(
            hold.pending
                .get(&first_key)
                .expect("first hold")
                .envelope
                .rows
                .num_rows_hint(),
            2,
            "the interleaved second commit for the first member should have folded"
        );
        assert!(
            futures::FutureExt::now_or_never(first_rx.next()).is_none(),
            "nothing should have been published yet"
        );
    }

    #[tokio::test]
    async fn mailbox_tail_coalescing_has_no_age_limit() {
        let (tx, mut rx) = member_mailbox_with_limits(1, test_limits(8, 8));
        let slot = Arc::new(AckSlot::new(0, false));
        let mut first = pending_change(&slot, 10, 100, false);
        first.first_received_at -= std::time::Duration::from_secs(1);
        assert!(tx.try_publish(first).is_delivered());

        let collector = ReplicationMetricsCollector::new();
        assert!(matches!(
            deliver_to_member(
                &collector,
                "ds",
                &tx,
                pending_change(&slot, 20, 200, false),
                crate::cdc::shutdown_epoch(),
            )
            .await,
            SendOutcome::Sent(_)
        ));
        assert_eq!(
            tx.shared.buffered_items.load(Ordering::Acquire),
            1,
            "backpressure should merge into the old incoming tail"
        );
        let envelope = rx
            .next()
            .await
            .expect("coalesced envelope")
            .expect("valid envelope");
        assert_eq!(envelope.num_rows_hint(), 2);
        assert_eq!(envelope.source_commit_ts_ms(), Some(200));
    }

    #[test]
    fn mailbox_backpressure_coalescing_still_enforces_row_limit() {
        let (tx, _rx) = member_mailbox_with_limits(1, test_limits(8, 1));
        let slot = Arc::new(AckSlot::new(0, false));
        assert!(
            tx.try_publish(pending_change(&slot, 10, 100, false))
                .is_delivered()
        );

        assert!(matches!(
            tx.try_publish(pending_change(&slot, 20, 200, false)),
            MailboxSendOutcome::Full(_)
        ));
        assert_eq!(tx.shared.buffered_items.load(Ordering::Acquire), 1);
    }

    /// The per-envelope row limit alone does not bound mailbox memory — tail
    /// merging only targets the newest item, so a stalled sink would otherwise
    /// fill every one of `max_items` envelopes to the row limit. The byte budget
    /// stops both merging and admitting, turning that growth back into
    /// back-pressure.
    #[test]
    fn mailbox_byte_budget_stops_merging_and_admitting() {
        let mut limits = test_limits(1024, 1024);
        limits.max_mailbox_bytes = PENDING_CHANGE_BYTES;
        let (tx, _rx) = member_mailbox_with_limits(8, limits);
        let slot = Arc::new(AckSlot::new(0, false));

        assert!(
            tx.try_publish(pending_change(&slot, 10, 100, false))
                .is_delivered()
        );
        assert!(
            matches!(
                tx.try_publish(pending_change(&slot, 20, 200, false)),
                MailboxSendOutcome::Full(_)
            ),
            "over the byte budget, neither a merge nor a new item is allowed \
             even with item slots to spare"
        );
        assert_eq!(tx.shared.buffered_items.load(Ordering::Acquire), 1);
        assert_eq!(
            tx.shared.buffered_bytes.load(Ordering::Acquire),
            PENDING_CHANGE_BYTES
        );
    }

    /// A waker that counts its wakes, so a test can observe exactly which
    /// operation released a future it polls by hand.
    #[derive(Default)]
    struct WakeCounter(AtomicUsize);

    impl WakeCounter {
        fn count(&self) -> usize {
            self.0.load(Ordering::Acquire)
        }
    }

    impl std::task::Wake for WakeCounter {
        fn wake(self: Arc<Self>) {
            self.0.fetch_add(1, Ordering::AcqRel);
        }

        fn wake_by_ref(self: &Arc<Self>) {
            self.0.fetch_add(1, Ordering::AcqRel);
        }
    }

    /// `close` must release a sender parked waiting for capacity, not just the
    /// receiver. `send_control` re-reads `sender_closed` only after a wake, so a
    /// close that woke only the receiver would leave the sender asleep until the
    /// sink drained — and a stalled sink never does. Unreachable today (one
    /// sender per mailbox, all sends from the pump task), which is exactly why it
    /// needs a test: a second sender would turn it into a hang.
    ///
    /// The send is polled by hand rather than spawned, so the test proves the
    /// sender is parked *before* `close` runs — a send that only started after
    /// the close would see `sender_closed` up front and never exercise the wake.
    #[test]
    fn close_releases_a_sender_parked_on_a_full_mailbox() {
        let (tx, _rx) = member_mailbox_with_limits(1, test_limits(8, 8));
        let slot = Arc::new(AckSlot::new(0, false));
        // Fill the single item slot so the next control send must park.
        assert!(
            tx.try_publish(pending_change(&slot, 10, 100, false))
                .is_delivered()
        );
        let heartbeat = crate::cdc::build_ready_signal_envelope(&tiny_schema()).expect("heartbeat");
        assert!(matches!(
            tx.try_send_control(Ok(heartbeat)),
            MailboxSendOutcome::Full(_)
        ));

        let wake_counter = Arc::new(WakeCounter::default());
        let waker = std::task::Waker::from(Arc::clone(&wake_counter));
        let mut cx = std::task::Context::from_waker(&waker);
        let second =
            crate::cdc::build_ready_signal_envelope(&tiny_schema()).expect("second heartbeat");
        let mut send = std::pin::pin!(tx.send_control(Ok(second)));
        assert!(
            std::future::Future::poll(send.as_mut(), &mut cx).is_pending(),
            "a control send into a full mailbox must park waiting for capacity"
        );
        assert_eq!(
            wake_counter.count(),
            0,
            "nothing has freed capacity or closed the mailbox yet, so the parked sender must stay asleep"
        );

        // The receiver never drains: only `close` can release the sender.
        tx.close();
        assert_eq!(
            wake_counter.count(),
            1,
            "close must wake the sender parked on capacity exactly once"
        );

        let std::task::Poll::Ready(returned) = std::future::Future::poll(send.as_mut(), &mut cx)
        else {
            panic!("a woken sender on a closed mailbox must return rather than park again");
        };
        let envelope = returned
            .expect("a closed mailbox should hand the item back, not swallow it")
            .expect("the handed-back item is the heartbeat that was sent, not an error");
        assert!(
            envelope.is_heartbeat() && envelope.is_dataset_ready(),
            "the handed-back item must be the ready-signal heartbeat that was parked"
        );
        assert_eq!(
            tx.shared.buffered_items.load(Ordering::Acquire),
            1,
            "only the original change may occupy the mailbox; the parked control item must not be enqueued"
        );
    }

    /// The row limit refusing a fold is a tuning signal: raising it would have
    /// coalesced more.
    #[test]
    fn row_limit_refusal_is_reported_as_coalesce_limited() {
        let (tx, _rx) = member_mailbox_with_limits(4, test_limits(8, 1));
        let slot = Arc::new(AckSlot::new(0, false));
        assert!(matches!(
            tx.try_publish(pending_change(&slot, 10, 100, false)),
            MailboxSendOutcome::Sent {
                coalesce_limited: false
            }
        ));
        assert!(
            matches!(
                tx.try_publish(pending_change(&slot, 20, 200, false)),
                MailboxSendOutcome::Sent {
                    coalesce_limited: true
                }
            ),
            "a fold refused by the row limit should be flagged for tuning"
        );
    }

    /// Same for the byte budget — with item slots to spare, so it is the budget
    /// and not capacity doing the refusing.
    #[test]
    fn byte_budget_refusal_is_reported_as_coalesce_limited() {
        let mut limits = test_limits(1024, 1024);
        limits.max_mailbox_bytes = PENDING_CHANGE_BYTES;
        let (tx, _rx) = member_mailbox_with_limits(8, limits);
        let slot = Arc::new(AckSlot::new(0, false));
        assert!(
            tx.try_publish(pending_change(&slot, 10, 100, false))
                .is_delivered()
        );
        assert!(matches!(
            tx.try_publish(pending_change(&slot, 20, 200, false)),
            MailboxSendOutcome::Full(_)
        ));
    }

    /// A fold refused because the envelopes are not foldable at all must NOT be
    /// reported as limit-bound — no configured bound would change it, and
    /// counting it would send operators tuning knobs that cannot help.
    #[test]
    fn incompatible_refusal_is_not_reported_as_coalesce_limited() {
        // Generous limits, so only compatibility can refuse the fold.
        let (tx, _rx) = member_mailbox_with_limits(4, test_limits(1024, 1024));
        let first_slot = Arc::new(AckSlot::new(0, false));
        let other_slot = Arc::new(AckSlot::new(0, false));
        assert!(
            tx.try_publish(pending_change(&first_slot, 10, 100, false))
                .is_delivered()
        );
        assert!(
            matches!(
                tx.try_publish(pending_change(&other_slot, 20, 200, false)),
                MailboxSendOutcome::Sent {
                    coalesce_limited: false
                }
            ),
            "a different ack slot is a correctness boundary, not a tuning signal"
        );
    }

    /// One source transaction can exceed any budget on its own. An empty mailbox
    /// must still take it, or the slot would wedge instead of back-pressuring.
    #[test]
    fn mailbox_admits_an_oversized_transaction_when_empty() {
        let mut limits = test_limits(1024, 1024);
        limits.max_mailbox_bytes = 1;
        let (tx, _rx) = member_mailbox_with_limits(8, limits);
        let slot = Arc::new(AckSlot::new(0, false));

        assert!(
            tx.try_publish(pending_change(&slot, 10, 100, false))
                .is_delivered(),
            "an empty mailbox always admits, however large the transaction"
        );
        assert!(matches!(
            tx.try_publish(pending_change(&slot, 20, 200, false)),
            MailboxSendOutcome::Full(_)
        ));
    }

    #[tokio::test]
    async fn mailbox_heartbeat_is_immediate_but_ordered_after_data() {
        let (tx, mut rx) = member_mailbox_with_limits(4, test_limits(8, 8));
        let slot = Arc::new(AckSlot::new(0, false));
        assert!(
            tx.try_publish(pending_change(&slot, 10, 100, false))
                .is_delivered()
        );
        let heartbeat = crate::cdc::build_ready_signal_envelope(&tiny_schema()).expect("heartbeat");
        assert!(
            tx.try_send_control(Ok(heartbeat)).is_delivered(),
            "heartbeat should enqueue without waiting for another source event"
        );

        let data = rx
            .next()
            .await
            .expect("data envelope")
            .expect("valid data envelope");
        let heartbeat = rx
            .next()
            .await
            .expect("heartbeat envelope")
            .expect("valid heartbeat envelope");
        assert!(!data.is_heartbeat());
        assert!(heartbeat.is_heartbeat());
    }

    #[test]
    fn mailbox_swap_does_not_release_capacity_before_yield() {
        let (tx, mut rx) = member_mailbox_with_limits(2, test_limits(8, 1));
        let slot = Arc::new(AckSlot::new(0, false));
        assert!(
            tx.try_publish(pending_change(&slot, 10, 100, false))
                .is_delivered()
        );
        assert!(
            tx.try_publish(pending_change(&slot, 20, 200, false))
                .is_delivered()
        );

        rx.refill();
        assert!(
            matches!(
                tx.try_publish(pending_change(&slot, 30, 300, false)),
                MailboxSendOutcome::Full(_)
            ),
            "moving items into the receiver-local vector must not free capacity"
        );

        let _ = rx.pop().expect("yield one item");
        assert!(
            tx.try_publish(pending_change(&slot, 30, 300, false))
                .is_delivered(),
            "yielding one item should release exactly one capacity slot"
        );
    }

    /// Item 4: a stalled (full) member mailbox lands the pump's blocked time in
    /// `member_send_wait_micros_total` — the value the caller subtracts from the
    /// reader-processing bucket — while a channel with spare capacity waits ~0.
    #[tokio::test]
    async fn deliver_to_member_backpressure_lands_in_send_wait() {
        let epoch = crate::cdc::shutdown_epoch();
        let schema = tiny_schema();
        let collector = ReplicationMetricsCollector::new();
        let (tx, mut rx) = member_mailbox(1);
        let slot = Arc::new(AckSlot::new(0, false));

        // Spare capacity → immediate send, negligible wait.
        let env0 = pending_change(&slot, 10, 100, false);
        match deliver_to_member(&collector, "ds", &tx, env0, epoch).await {
            SendOutcome::Sent(w) => assert!(w < 100_000, "fast path should be ~0µs, got {w}"),
            _ => panic!("expected Sent on the fast path"),
        }
        let _ = rx.next().await.expect("drain fast-path envelope");

        // Fill to capacity; free a slot only after a delay so the next send blocks.
        assert!(
            tx.send_control(Ok(
                crate::cdc::build_ready_signal_envelope(&schema).expect("env")
            ))
            .await
            .is_none(),
            "prefill to capacity"
        );
        let drainer = tokio::spawn(async move {
            tokio::time::sleep(std::time::Duration::from_millis(60)).await;
            let _ = rx.next().await; // free one slot
            rx // keep the receiver alive until the send completes
        });
        let env1 = pending_change(&slot, 20, 200, false);
        let SendOutcome::Sent(waited) = deliver_to_member(&collector, "ds", &tx, env1, epoch).await
        else {
            panic!("expected Sent once the slot frees")
        };
        assert!(
            waited >= 40_000,
            "expected ≥40ms blocked wait, got {waited}µs"
        );

        let m = crate::postgres_replication::ReplicationMetrics::new(Arc::clone(&collector));
        assert!(
            m.member_send_wait_micros_total() >= waited,
            "member_send_wait counter must include the blocked wait"
        );
        let _rx = drainer.await.expect("drainer task");
    }

    /// Item 4: a dropped receiver is reported so the caller detaches the member.
    #[tokio::test]
    async fn deliver_to_member_reports_receiver_gone() {
        let epoch = crate::cdc::shutdown_epoch();
        let collector = ReplicationMetricsCollector::new();
        let (tx, rx) = member_mailbox(1);
        drop(rx);
        let slot = Arc::new(AckSlot::new(0, false));
        let env = pending_change(&slot, 10, 100, false);
        assert!(matches!(
            deliver_to_member(&collector, "ds", &tx, env, epoch).await,
            SendOutcome::ReceiverGone(_)
        ));
    }

    #[test]
    fn ack_floor_is_min_across_members() {
        let ack = AckTable::default();
        ack.seed(100);
        ack.register(&key("a"), false);
        ack.register(&key("b"), false);

        ack.deliver(&key("a"), 200);
        ack.commit(&key("a"), 200);
        // b has neither delivered nor committed past 100 → floor stays at 100.
        assert_eq!(ack.flush_lsn(), 100);

        ack.deliver(&key("b"), 200);
        ack.commit(&key("b"), 200);
        assert_eq!(ack.flush_lsn(), 200);
    }

    #[test]
    fn ack_credit_idle_skips_members_with_inflight_envelopes() {
        let ack = AckTable::default();
        ack.seed(100);
        ack.register(&key("a"), false);
        ack.register(&key("b"), false);
        ack.promote_ready_members();

        // a has an in-flight envelope (delivered past committed).
        ack.deliver(&key("a"), 300);
        ack.credit_idle(500);

        // b (idle) was credited to 500; a holds the floor at its committed 100.
        assert_eq!(ack.flush_lsn(), 100);
        ack.commit(&key("a"), 300);
        assert_eq!(ack.flush_lsn(), 300);
        // Now a is idle again — a later credit advances everyone.
        ack.credit_idle(600);
        assert_eq!(ack.flush_lsn(), 600);
    }

    #[test]
    fn held_member_is_never_credited_until_promoted() {
        let ack = AckTable::default();
        ack.seed(100);
        ack.register(&key("a"), true);
        ack.register(&key("b"), false);
        ack.promote_ready_members();
        assert!(
            !ack.is_streaming(&key("a")),
            "a snapshotting → not promoted"
        );
        assert!(ack.is_streaming(&key("b")));

        // Commits flow for b, but a's join-LSN floor holds while it snapshots.
        ack.deliver(&key("b"), 300);
        ack.commit(&key("b"), 300);
        ack.credit_idle(300);
        assert_eq!(ack.flush_lsn(), 100);

        // Snapshot finished — but a stays held (and uncredited) until the
        // pump's next connect promotes it. Crediting in this window would ack
        // past changes decoded while a had no route (the data-loss race).
        ack.snapshot_finished(&key("a"));
        ack.credit_idle(400);
        assert_eq!(ack.flush_lsn(), 100);
        assert!(!ack.is_streaming(&key("a")));

        // The reconnect (started at the floor, covering a's gap) promotes a.
        ack.promote_ready_members();
        assert!(ack.is_streaming(&key("a")));
        ack.credit_idle(400);
        assert_eq!(ack.flush_lsn(), 400);
    }

    /// The slot is acknowledged only as far as every member's position is
    /// recorded: an idle member credited to the WAL head holds the slot at its
    /// recorded position until the applied-position writer records the credit,
    /// so whoever resumes the slot next resumes it from the recorded position
    /// rather than finding the slot acknowledged past it and rebuilding.
    #[test]
    fn acknowledgement_waits_for_the_recorded_position() {
        let ack = AckTable::default();
        ack.seed(100);
        ack.register(&key("a"), false);
        ack.register(&key("b"), false);
        ack.promote_ready_members();
        let a = ack.slot(&key("a")).expect("a registered");
        let b = ack.slot(&key("b")).expect("b registered");
        a.seat_recorded(100);
        b.seat_recorded(100);

        // a applies and records 300; b has nothing to apply and is credited to
        // the WAL head. Both have applied to 300, but b has recorded only 100.
        ack.deliver(&key("a"), 300);
        a.note_recorded(300);
        ack.commit(&key("a"), 300);
        ack.credit_idle(300);
        assert_eq!(ack.flush_lsn(), 300);
        assert_eq!(ack.acknowledged_lsn(), 100);

        // The writer records b's credit: now the slot may be acknowledged there.
        b.note_recorded(300);
        assert_eq!(ack.acknowledged_lsn(), 300);

        // A recorded position ahead of the applied one does not lead the slot.
        a.note_recorded(500);
        b.note_recorded(500);
        assert_eq!(ack.acknowledged_lsn(), 300);

        // A member with no recorded position yet holds the slot at its applied
        // floor, and the acknowledgement never moves back.
        ack.register(&key("c"), false);
        assert_eq!(ack.acknowledged_lsn(), 300);
    }

    #[test]
    fn detach_reports_snapshotting_state() {
        let ack = AckTable::default();
        ack.seed(100);
        ack.register(&key("a"), true);
        ack.register(&key("b"), false);
        assert!(ack.detach(&key("a")), "a detached mid-snapshot");
        assert!(!ack.detach(&key("b")), "b was not snapshotting");
        assert!(
            !ack.detach(&key("zz")),
            "unknown member is not snapshotting"
        );
    }

    #[test]
    fn detached_member_holds_the_floor() {
        let ack = AckTable::default();
        ack.seed(100);
        ack.register(&key("a"), false);
        ack.register(&key("b"), false);
        ack.promote_ready_members();
        ack.credit_idle(200);
        assert_eq!(ack.flush_lsn(), 200);

        ack.detach(&key("a"));
        // Detached member is never credited: floor pins at its last commit.
        ack.credit_idle(900);
        assert_eq!(ack.flush_lsn(), 200);

        // Rejoin keeps the held floor; once promoted by the reconnect and the
        // replayed tail commits, the floor moves again.
        ack.register(&key("a"), false);
        ack.promote_ready_members();
        ack.deliver(&key("a"), 900);
        ack.commit(&key("a"), 900);
        ack.credit_idle(900);
        assert_eq!(ack.flush_lsn(), 900);
    }

    /// Regression for #12609. On a resuming slot the first member to join is
    /// credited to the WAL head by the next keepalive, and the floor only ever
    /// rises — so a member joining after that would be seated above changes to
    /// its own table that nobody consumed, and they would be acked away. A hold
    /// for the published-but-unattached table keeps the floor at the resume LSN
    /// until its member arrives to take it over.
    #[test]
    fn reserved_hold_pins_the_floor_until_its_member_joins() {
        let ack = AckTable::default();
        // Resume: the slot's confirmed_flush_lsn from before the restart.
        ack.seed(100);
        assert!(ack.reserve(&key("a"), 100), "a is published, no member yet");
        assert!(ack.reserve(&key("b"), 100), "b is published, no member yet");

        // b's dataset joins first, streams, and goes idle at the WAL head.
        ack.register(&key("b"), false);
        assert!(!ack.reserve(&key("b"), 100), "a member is never disturbed");
        ack.promote_ready_members();
        ack.deliver(&key("b"), 500);
        ack.commit(&key("b"), 500);
        ack.credit_idle(500);
        assert_eq!(
            ack.flush_lsn(),
            100,
            "a's hold pins the slot at the resume LSN while b races ahead"
        );

        // a's dataset joins second and inherits the hold, not b's position.
        ack.register(&key("a"), false);
        assert_eq!(
            ack.committed(&key("a")),
            100,
            "the second joiner must resume from the slot's resume LSN"
        );
        assert_eq!(ack.delivered(&key("a")), 100, "nothing delivered to a yet");

        // The reconnect starts at 100, replays a's gap, and only once a has
        // applied it does the slot acknowledge past it.
        ack.promote_ready_members();
        ack.deliver(&key("a"), 500);
        assert_eq!(
            ack.flush_lsn(),
            100,
            "in-flight replay still holds the floor"
        );
        ack.commit(&key("a"), 500);
        assert_eq!(ack.flush_lsn(), 500);
    }

    /// The first member to attach a resuming slot holds a floor for every
    /// published table; each member's own hold is handed over when it
    /// registers, and only the ones nothing ever claims expire.
    #[test]
    fn reservations_cover_published_tables_until_their_members_join() {
        let (source, _) = test_source_with_members(0);
        source.install_reservations(&shared_setup(100, false, &["t0", "t1", "orphan"]));
        assert_eq!(
            source.ack.flush_lsn(),
            100,
            "the slot cannot ack past the resume LSN while tables are unattached"
        );

        // The decision belongs to the first member to attach: a later attach
        // does not re-open it (its table is already published and held, and a
        // table that appears afterwards was added by that attach itself, so it
        // snapshots).
        source.install_reservations(&shared_setup(900, false, &["late"]));
        assert!(
            source.ack.slot(&key("late")).is_none(),
            "reservations are installed once per source"
        );

        // t0's dataset joins and takes over its hold; the rest stay held.
        source.ack.register(&key("t0"), false);
        source.claim_reservation(&key("t0"));
        let mut expired = source.take_expired_reservations(std::time::Duration::ZERO);
        expired.sort();
        assert_eq!(
            expired,
            vec![key("orphan"), key("t1")],
            "only holds no member claimed expire"
        );
        assert!(
            source
                .take_expired_reservations(std::time::Duration::ZERO)
                .is_empty(),
            "an expired hold is handed out once, so one release is spawned per table"
        );
    }

    /// A slot this process created owes nobody WAL below their join point —
    /// every member of it snapshots — so nothing is held.
    #[test]
    fn a_freshly_created_slot_reserves_nothing() {
        let (source, _) = test_source_with_members(0);
        source.install_reservations(&shared_setup(100, true, &["t0"]));
        assert!(source.ack.slot(&key("t0")).is_none());
        assert_eq!(
            source.take_expired_reservations(std::time::Duration::ZERO),
            [] as [(String, String); 0]
        );
    }

    /// Two datasets share a slot. The server invalidates it, and the *second*
    /// dataset's join is what notices — its setup drops the invalidated slot and
    /// creates a replacement at the current WAL position.
    ///
    /// The first dataset is still attached, and its recorded position was measured
    /// against the slot that just went away. Nothing in the replacement reaches it:
    /// a row deleted at the source in between has no change event left to carry the
    /// deletion, so an acceleration allowed to resume keeps that row in every later
    /// query. The join owes it exactly what the pump's own recovery owes it — a
    /// rebuild from the source, and a hold until that rebuild is durable (#13229).
    #[tokio::test]
    async fn a_join_that_replaced_the_slot_rebuilds_the_members_already_attached() {
        let (source, mut probes) = test_source_with_members(2);
        for (member_key, _, _) in &probes {
            source.ack.register(member_key, false);
            source.ack.commit(member_key, 100);
        }
        source.ack.promote_ready_members();
        // A published table whose dataset has not joined, holding the floor at the
        // point the old slot resumed from.
        source.ack.reserve(&key("unjoined"), 100);

        let mut setup = shared_setup(500, true, &["t0", "t1", "unjoined"]);
        setup.slot.history = slot::SlotHistory::ReplacedInvalidated;
        apply_slot_setup(&source, &setup, &ReplicationMetricsCollector::new()).await;

        // The pump's next connect promotes whatever is ready. The members asked to
        // rebuild must not be among them: a promoted member is credited to the WAL
        // head by `credit_idle` and recorded there, for contents its rebuild has not
        // delivered.
        source.ack.promote_ready_members();
        for (member_key, _, rx) in &mut probes {
            // The request is enqueued before the join returns, so it is already
            // there — polled rather than awaited so a missing one fails here
            // instead of hanging on a wait that can never finish.
            let envelope = futures::FutureExt::now_or_never(rx.next())
                .expect("each attached member is asked to rebuild before the join returns")
                .expect("the member's mailbox is open")
                .expect("a valid rebuild request");
            assert!(
                envelope.history_unavailable(),
                "the member must be asked to replace its contents from the source, not to apply \
                 anything onto them"
            );
            assert!(
                !source.ack.is_streaming(member_key),
                "a member with a rebuild outstanding must stay held, so nothing credits it past \
                 contents the rebuild has not delivered"
            );
            assert_eq!(
                source.ack.committed(member_key),
                100,
                "an attached member's floor moves only through its rebuild's own committer"
            );
            assert!(
                futures::FutureExt::now_or_never(rx.next()).is_none(),
                "one rebuild per member: a second request would re-read the whole table"
            );
        }

        assert_eq!(
            source.ack.committed(&key("unjoined")),
            500,
            "the replacement has no changes below its own start for an unjoined table to be owed, \
             so a held floor left below it would pin the slot's acknowledgement there for good"
        );
        assert_eq!(
            source.ack.flush_lsn(),
            500,
            "the slot acks the replacement's start"
        );
        assert!(
            source.slot_created_fresh.load(Ordering::Acquire),
            "a dataset joining after this cannot resume from the replacement either"
        );
    }

    /// The counterpart: a slot that kept its history must leave the members already
    /// attached alone, and `created_fresh` cannot be the signal that tells the two
    /// apart — it is also true where nothing was discarded (a slot that exists but
    /// has never been acknowledged, and the fast-forward for a re-bootstrap).
    ///
    /// Rebuilding on it moves floors that are still owed their changes: it regressed
    /// `a_bootstrap_lost_before_it_was_durable_is_reloaded_not_resumed` and
    /// `a_dataset_re_added_after_its_reservation_lapsed_does_not_silently_skip_changes`
    /// (#12609) when it was tried. This differs from the test above by the discard
    /// signal alone.
    #[tokio::test]
    async fn a_join_on_a_slot_that_kept_its_history_leaves_attached_members_alone() {
        let (source, mut probes) = test_source_with_members(2);
        for (member_key, _, _) in &probes {
            source.ack.register(member_key, false);
            source.ack.commit(member_key, 100);
        }
        source.ack.promote_ready_members();
        source.ack.reserve(&key("unjoined"), 100);

        let setup = shared_setup(500, true, &["t0", "t1", "unjoined"]);
        assert!(
            setup.slot.created_fresh && setup.slot.history == slot::SlotHistory::Kept,
            "the outcome under test is a fresh-looking slot that discarded nothing"
        );
        apply_slot_setup(&source, &setup, &ReplicationMetricsCollector::new()).await;

        source.ack.promote_ready_members();
        for (member_key, _, rx) in &mut probes {
            assert!(
                futures::FutureExt::now_or_never(rx.next()).is_none(),
                "nothing was discarded, so no attached member is owed a rebuild"
            );
            assert!(
                source.ack.is_streaming(member_key),
                "an attached member must keep streaming when the slot kept its history"
            );
            assert_eq!(source.ack.committed(member_key), 100);
        }
        assert_eq!(
            source.ack.committed(&key("unjoined")),
            100,
            "the hold for an unjoined table still covers changes nobody has consumed"
        );
    }

    /// The same replacement by a different route: an operator drops the slot while
    /// the pump is between connections — the only time `PostgreSQL` lets them — and
    /// the next dataset to join finds no slot and creates one.
    ///
    /// Nothing about that outcome says "invalidated", but the members already
    /// streaming are in exactly the position they are after an invalidated slot is
    /// replaced: their recorded positions were measured against a slot that is gone,
    /// and the one created in its place starts at the current WAL position.
    #[tokio::test]
    async fn a_join_that_created_a_slot_under_members_already_attached_rebuilds_them() {
        let (source, mut probes) = test_source_with_members(2);
        for (member_key, _, _) in &probes {
            source.ack.register(member_key, false);
            source.ack.commit(member_key, 100);
        }
        source.ack.promote_ready_members();

        let mut setup = shared_setup(500, true, &["t0", "t1"]);
        setup.slot.history = slot::SlotHistory::CreatedFromAbsent;
        apply_slot_setup(&source, &setup, &ReplicationMetricsCollector::new()).await;

        source.ack.promote_ready_members();
        for (member_key, _, rx) in &mut probes {
            assert!(
                futures::FutureExt::now_or_never(rx.next()).is_some(),
                "a member streaming from the slot that was replaced must be rebuilt"
            );
            assert!(!source.ack.is_streaming(member_key));
        }
        assert_eq!(
            source.slot_generation.load(Ordering::Acquire),
            1,
            "the slot under this source was replaced, so observations of the old one are stale"
        );
    }

    /// The ordinary first start, which reaches the same outcome and must do none of
    /// it: creating a slot because none existed replaces nothing when nobody was
    /// streaming from one.
    #[tokio::test]
    async fn the_first_member_to_create_a_slot_replaces_nothing() {
        let (source, _) = test_source_with_members(0);

        let mut setup = shared_setup(500, true, &["t0"]);
        setup.slot.history = slot::SlotHistory::CreatedFromAbsent;
        apply_slot_setup(&source, &setup, &ReplicationMetricsCollector::new()).await;

        assert_eq!(
            source.slot_generation.load(Ordering::Acquire),
            0,
            "no slot was replaced, so nothing any actor observed has been retired"
        );
    }

    /// The pump latches a refusal against the slot it was streaming, then waits out
    /// its reconnect backoff — the one window in which a joining dataset can replace
    /// that slot, because `PostgreSQL` will not drop one an active walsender holds.
    ///
    /// By the time the pump acts, the slot its refusal describes is gone and every
    /// member has already been asked to rebuild. Replacing again would drop a
    /// healthy slot and leave each member holding two rebuild requests against one
    /// `rebuild_pending` flag, so the first to commit would release the hold the
    /// second still needs — crediting the member, and recording its position, for
    /// contents that rebuild has not delivered.
    #[tokio::test]
    async fn a_refusal_of_an_already_replaced_slot_does_not_replace_it_again() {
        let (source, mut probes) = test_source_with_members(1);
        let (member_key, _, rx) = &mut probes[0];
        source.ack.register(member_key, false);
        source.ack.commit(member_key, 100);
        source.ack.promote_ready_members();

        // What the pump holds: the slot generation as of the connection that was
        // refused.
        let refused_generation = source.slot_generation.load(Ordering::Acquire);

        // A join replaces the slot and adopts the replacement, which is what asks
        // this member to rebuild.
        install_replacement_slot(&source, 500).await;
        assert!(
            futures::FutureExt::now_or_never(rx.next()).is_some(),
            "the join's replacement is what asks the member to rebuild"
        );

        recover_unusable_slot(&source, refused_generation)
            .await
            .expect("a refusal of a slot that is already gone is not a failure");

        assert!(
            futures::FutureExt::now_or_never(rx.next()).is_none(),
            "the member must not be asked to rebuild a second time for one replacement"
        );
        assert_eq!(
            source.slot_generation.load(Ordering::Acquire),
            refused_generation + 1,
            "one replacement happened, so the generation moved exactly once"
        );
    }

    /// The only explanation an operator gets for a hold released on a table the
    /// publication cannot drop, so it must name the table, slot and publication,
    /// say why the drop was impossible and what a later dataset will do, and link
    /// the docs.
    #[test]
    fn implicitly_published_release_message_names_the_resources_and_the_consequence() {
        let message = implicitly_published_release_message("public.b", "spice_slot", "allpub", 300);
        for needle in [
            "table 'public.b'",
            "slot 'spice_slot'",
            "publication 'allpub'",
            "within 300s",
            "`FOR ALL TABLES`",
            "`FOR TABLES IN SCHEMA`",
            "reloaded from the source if the changes since it last ran are no longer retained",
            "https://spiceai.org/docs/components/data-connectors/postgres",
        ] {
            assert!(message.contains(needle), "missing {needle:?} in: {message}");
        }
        assert!(
            !message.contains('\n'),
            "log messages stay on one line: {message}"
        );
    }

    /// A published table no dataset ever subscribes to would pin WAL for the
    /// whole slot forever. Releasing its hold (done only once the table is out
    /// of the publication) lets the floor advance again.
    #[test]
    fn releasing_an_unclaimed_hold_unpins_the_floor() {
        let ack = AckTable::default();
        ack.seed(100);
        ack.reserve(&key("gone"), 100);
        ack.register(&key("a"), false);
        ack.promote_ready_members();
        ack.deliver(&key("a"), 400);
        ack.commit(&key("a"), 400);
        ack.credit_idle(400);
        assert_eq!(ack.flush_lsn(), 100, "the unclaimed hold pins the slot");

        ack.release(&key("gone"));
        assert_eq!(ack.flush_lsn(), 400);
    }

    #[test]
    fn replayed_older_commits_never_regress() {
        let ack = AckTable::default();
        ack.seed(100);
        ack.register(&key("a"), false);
        ack.promote_ready_members();
        ack.deliver(&key("a"), 500);
        ack.commit(&key("a"), 500);
        assert_eq!(ack.flush_lsn(), 500);

        // A replayed envelope (post-reconnect) carries an older LSN.
        ack.deliver(&key("a"), 300);
        ack.commit(&key("a"), 300);
        assert_eq!(ack.flush_lsn(), 500);
        // And the member still counts as idle for crediting.
        ack.credit_idle(700);
        assert_eq!(ack.flush_lsn(), 700);
    }

    #[tokio::test]
    async fn deferred_metadata_shared_committer_retains_real_position_and_notification() {
        let slot = Arc::new(AckSlot::new(10, false));
        let notify = Arc::new(Notify::new());
        let make = |flush_to, source_commit_ts_ms| SharedLsnCommitter {
            slot: Arc::clone(&slot),
            watermark_notify: Arc::clone(&notify),
            position: None,
            flush_to,
            dataset: "customer".into(),
            source_commit_ts_ms,
        };
        let mut committer = make(20, Some(2));
        assert!(committer.try_absorb(&make(40, Some(4))));
        assert!(committer.try_absorb(&make(30, None)));
        assert_eq!(committer.flush_to, 40);
        assert_eq!(committer.source_commit_ts_ms, Some(4));
        assert_eq!(
            slot.committed(),
            10,
            "coalescing cannot acknowledge the source"
        );
        assert_eq!(
            slot.pending(),
            0,
            "coalescing cannot persist a source position"
        );
        committer.commit().await.expect("durable commit");
        assert_eq!(slot.committed(), 40);
        assert_eq!(slot.pending(), 40);
        tokio::time::timeout(std::time::Duration::from_secs(1), notify.notified())
            .await
            .expect("the retained committer wakes the position writer");
        committer.commit().await.expect("retry is idempotent");
        assert_eq!(slot.committed(), 40);
    }

    #[test]
    fn deferred_metadata_shared_committer_rejects_other_identity_without_mutation() {
        let slot = Arc::new(AckSlot::new(10, false));
        let notify = Arc::new(Notify::new());
        let make = || SharedLsnCommitter {
            slot: Arc::clone(&slot),
            watermark_notify: Arc::clone(&notify),
            position: None,
            flush_to: 20,
            dataset: "customer".into(),
            source_commit_ts_ms: Some(2),
        };
        let mut committer = make();
        let mut other = make();
        other.flush_to = 50;
        other.slot = Arc::new(AckSlot::new(10, false));
        assert!(
            !committer.try_absorb(&other),
            "another member or generation"
        );
        other = make();
        other.watermark_notify = Arc::new(Notify::new());
        assert!(!committer.try_absorb(&other), "another position writer");
        other = make();
        other.dataset = "stock".into();
        assert!(!committer.try_absorb(&other), "another logical source");
        assert!(!committer.try_absorb(&crate::cdc::NoOpCommitter));
        assert_eq!(committer.flush_to, 20);
        assert_eq!(committer.source_commit_ts_ms, Some(2));
        assert_eq!(slot.committed(), 10);
        assert_eq!(slot.pending(), 0);
    }

    #[test]
    fn deferred_metadata_shared_committer_preserves_max_lsn_timestamp() {
        let slot = Arc::new(AckSlot::new(0, false));
        let notify = Arc::new(Notify::new());
        let mut first = SharedLsnCommitter {
            slot: Arc::clone(&slot),
            watermark_notify: Arc::clone(&notify),
            position: None,
            flush_to: u64::MAX - 1,
            dataset: "customer".into(),
            source_commit_ts_ms: Some(5),
        };
        let last = SharedLsnCommitter {
            slot,
            watermark_notify: notify,
            position: None,
            flush_to: u64::MAX,
            dataset: "customer".into(),
            source_commit_ts_ms: None,
        };
        assert!(first.try_absorb(&last));
        assert_eq!(first.flush_to, u64::MAX);
        assert_eq!(
            first.source_commit_ts_ms, None,
            "timestamp belongs to the retained LSN"
        );
    }

    #[tokio::test]
    async fn shared_committer_advances_member_floor() {
        let ack = Arc::new(AckTable::default());
        ack.seed(10);
        ack.register(&key("a"), false);
        let committer = SharedLsnCommitter {
            watermark_notify: Arc::new(Notify::new()),
            position: None,
            slot: ack.slot(&key("a")).expect("slot registered"),
            flush_to: 42,
            dataset: "test".to_string(),
            source_commit_ts_ms: None,
        };
        assert!(committer.supports_deferral());
        committer.commit().await.expect("commit");
        assert_eq!(ack.flush_lsn(), 42);
    }

    /// Producers publish positions from different tasks — envelope commits, the
    /// snapshot/rebuild boundary, and the idle sweep — and can do so out of order.
    /// Publishing takes the max rather than storing, so a straggler is a no-op
    /// instead of moving the position backwards; a plain store here would make the
    /// writer persist a stale position and rebuild the acceleration on the next
    /// start, without self-correcting until the member advanced past the lost value.
    #[test]
    fn a_position_published_out_of_order_never_moves_backwards() {
        let slot = AckSlot::new(0, false);
        assert_eq!(slot.pending(), 0, "registration publishes nothing");

        slot.note_pending(200);
        slot.note_pending(100);
        assert_eq!(
            slot.pending(),
            200,
            "a position published late but superseded must not lower what is observable"
        );

        slot.note_pending(300);
        assert_eq!(slot.pending(), 300);
    }

    #[test]
    fn source_key_distinguishes_connections_and_slots() {
        use std::collections::hash_map::DefaultHasher;
        use std::hash::{Hash, Hasher};
        let base = SourceKey {
            host: "h".into(),
            port: 5432,
            database: "db".into(),
            user: "u".into(),
            slot_name: "slot".into(),
        };
        let other_slot = SourceKey {
            slot_name: "slot2".into(),
            ..base.clone()
        };
        assert_ne!(base, other_slot);
        let mut h1 = DefaultHasher::new();
        base.hash(&mut h1);
        let mut h2 = DefaultHasher::new();
        base.clone().hash(&mut h2);
        assert_eq!(h1.finish(), h2.finish());
    }

    /// Seeded xorshift64* PRNG — zero-dependency and reproducible by seed, so a
    /// differential failure re-runs deterministically (§5.2). Not
    /// cryptographic; just needs a well-spread `u64` stream.
    struct Rng(u64);
    impl Rng {
        fn next(&mut self) -> u64 {
            let mut x = self.0;
            x ^= x >> 12;
            x ^= x << 25;
            x ^= x >> 27;
            self.0 = x;
            x.wrapping_mul(0x2545_f491_4f6c_dd1d)
        }
        fn below(&mut self, n: u64) -> u64 {
            self.next() % n
        }
    }

    /// Reference model: a direct, deliberately naive reimplementation of the
    /// *pre-`AckSlot`* semantics (mutex-`HashMap` + eager `recompute` on every
    /// commit/credit, `flush_lsn` = the eagerly-maintained floor). The
    /// differential test (below) asserts the new lock-free `AckTable` is
    /// byte-identical to this on every operation.
    #[derive(Default)]
    struct Model {
        entries: HashMap<MemberKey, ModelEntry>,
        shared_flush: u64,
    }
    #[derive(Clone, Copy)]
    struct ModelEntry {
        committed: u64,
        delivered: u64,
        live: bool,
        snapshotting: bool,
        streaming: bool,
    }
    impl Model {
        fn seed(&mut self, lsn: u64) {
            self.shared_flush = self.shared_flush.max(lsn);
        }
        fn register(&mut self, key: &MemberKey, snapshotting: bool) {
            let at = self.shared_flush;
            self.entries
                .entry(key.clone())
                .and_modify(|e| {
                    e.live = true;
                    e.delivered = e.committed;
                    e.snapshotting = snapshotting;
                    e.streaming = false;
                })
                .or_insert(ModelEntry {
                    committed: at,
                    delivered: at,
                    live: true,
                    snapshotting,
                    streaming: false,
                });
        }
        fn snapshot_finished(&mut self, key: &MemberKey) {
            if let Some(e) = self.entries.get_mut(key) {
                e.snapshotting = false;
            }
        }
        fn promote_ready_members(&mut self) {
            for e in self.entries.values_mut() {
                if e.live && !e.snapshotting {
                    e.streaming = true;
                }
            }
        }
        fn deliver(&mut self, key: &MemberKey, lsn: u64) {
            if let Some(e) = self.entries.get_mut(key) {
                e.delivered = e.delivered.max(lsn);
            }
        }
        fn commit(&mut self, key: &MemberKey, lsn: u64) {
            if let Some(e) = self.entries.get_mut(key) {
                e.committed = e.committed.max(lsn);
            }
            self.recompute();
        }
        fn credit_idle(&mut self, upto: u64) {
            for e in self.entries.values_mut() {
                if e.live && e.streaming && e.delivered == e.committed {
                    let lsn = e.committed.max(upto);
                    e.committed = lsn;
                    e.delivered = lsn;
                }
            }
            self.recompute();
        }
        fn detach(&mut self, key: &MemberKey) {
            if let Some(e) = self.entries.get_mut(key) {
                e.live = false;
                e.streaming = false;
            }
        }
        fn recompute(&mut self) {
            if let Some(floor) = self.entries.values().map(|e| e.committed).min() {
                self.shared_flush = self.shared_flush.max(floor);
            }
        }
        fn flush_lsn(&self) -> u64 {
            self.shared_flush
        }
    }

    /// §5.2 — the main correctness instrument. Drive the new [`AckTable`] and the
    /// reference [`Model`] with the same randomized operation sequences and
    /// assert identical `flush_lsn` and per-member `committed`/`delivered` after
    /// every op. Single-threaded — this pins the *semantics*; concurrency is
    /// [`credit_idle_interleaving_never_over_credits`]'s job.
    #[test]
    fn differential_matches_reference_model() {
        const MEMBERS: u64 = 4;
        let members: Vec<MemberKey> = (0..MEMBERS).map(|i| key(&format!("t{i}"))).collect();
        // Seeded so a failure is reproducible; a spread of seeds covers more
        // interleavings while keeping the run cheap.
        for seed in 1..=400_u64 {
            let mut rng = Rng(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1);
            let ack = AckTable::default();
            let mut model = Model::default();
            // Per-member monotonic LSN generators.
            let mut next_lsn = vec![100_u64; members.len()];
            let mut upto = 100_u64;

            ack.seed(100);
            model.seed(100);

            for _ in 0..800 {
                let m = usize::try_from(rng.below(MEMBERS)).expect("member index fits usize");
                let k = &members[m];
                match rng.below(7) {
                    0 => {
                        let snap = rng.below(2) == 0;
                        ack.register(k, snap);
                        model.register(k, snap);
                    }
                    1 => {
                        ack.promote_ready_members();
                        model.promote_ready_members();
                    }
                    2 => {
                        next_lsn[m] += rng.below(50) + 1;
                        ack.deliver(k, next_lsn[m]);
                        model.deliver(k, next_lsn[m]);
                    }
                    3 => {
                        // Commit at or below what has been delivered to this
                        // member (the real invariant: a commit never outruns
                        // delivery). Occasionally replay an older LSN.
                        let lsn = if rng.below(4) == 0 {
                            next_lsn[m].saturating_sub(rng.below(30))
                        } else {
                            next_lsn[m]
                        };
                        ack.commit(k, lsn);
                        model.commit(k, lsn);
                    }
                    4 => {
                        upto += rng.below(40) + 1;
                        ack.credit_idle(upto);
                        model.credit_idle(upto);
                    }
                    5 => {
                        ack.snapshot_finished(k);
                        model.snapshot_finished(k);
                    }
                    _ => {
                        ack.detach(k);
                        model.detach(k);
                    }
                }

                assert_eq!(
                    ack.flush_lsn(),
                    model.flush_lsn(),
                    "flush_lsn diverged (seed {seed})"
                );
                for (i, mk) in members.iter().enumerate() {
                    // Only compare registered members (both register in lockstep).
                    if model.entries.contains_key(mk) {
                        assert_eq!(
                            ack.committed(mk),
                            model.entries[mk].committed,
                            "committed[t{i}] diverged (seed {seed})"
                        );
                        assert_eq!(
                            ack.delivered(mk),
                            model.entries[mk].delivered,
                            "delivered[t{i}] diverged (seed {seed})"
                        );
                    }
                }
            }
        }
    }

    /// §5.3 — the `credit_idle` write-ordering invariant under real threads.
    /// One thread commits a member forward while another races `credit_idle`
    /// ahead of it; a third observer asserts the slot-level floor never runs
    /// past the member's own committed LSN, and everything converges to the
    /// final LSN once quiescent. Exercises the `committed`-before-`delivered`
    /// Release ordering against genuine cross-thread writes (run this in
    /// `--release` with a high count to shake out torn reads).
    #[test]
    fn credit_idle_interleaving_never_over_credits() {
        use std::sync::atomic::AtomicBool;

        const N: u64 = 20_000;
        let ack = Arc::new(AckTable::default());
        ack.seed(1);
        ack.register(&key("a"), false);
        ack.promote_ready_members();
        let slot = ack.slot(&key("a")).expect("slot");
        let done = Arc::new(AtomicBool::new(false));

        std::thread::scope(|s| {
            // Committer: deliver then commit, strictly increasing. Signals
            // `done` on completion so the crediter's busy loop terminates —
            // setting `done` after the scope would deadlock, since the scope
            // only joins once the crediter has already exited.
            {
                let slot = Arc::clone(&slot);
                let done = Arc::clone(&done);
                s.spawn(move || {
                    for lsn in 2..=N {
                        slot.deliver(lsn);
                        slot.commit(lsn);
                    }
                    done.store(true, Ordering::Release);
                });
            }
            // Idle-crediter: race `upto` ahead of the committer until it's done.
            {
                let ack = Arc::clone(&ack);
                let done = Arc::clone(&done);
                s.spawn(move || {
                    while !done.load(Ordering::Acquire) {
                        ack.credit_idle(N + 1000);
                    }
                });
            }
            // Observer: two continuously-checked invariants under contention —
            // (1) the slot-level floor never *exceeds* the member's own
            // committed LSN (acking past what a member durably applied is the
            // data-loss bug this whole design guards against), and (2) the floor
            // never regresses (contract #1). Read the floor *before* committed:
            // both are monotonic, so a later committed read can only be ≥ the
            // committed the floor was computed from — a floor that jumped past a
            // real in-flight commit is thus observable, not masked.
            {
                let ack = Arc::clone(&ack);
                let slot = Arc::clone(&slot);
                s.spawn(move || {
                    let mut last_floor = 0;
                    for _ in 0..200_000 {
                        let floor = ack.flush_lsn();
                        let committed = slot.committed();
                        assert!(
                            floor <= committed,
                            "floor {floor} ran past committed {committed}"
                        );
                        assert!(
                            floor >= last_floor,
                            "floor regressed {last_floor} -> {floor}"
                        );
                        last_floor = floor;
                    }
                });
            }
        });

        // Quiescence: `credit_idle` may legitimately have advanced an idle
        // member up to its `upto` (N+1000), so `committed` lands somewhere in
        // [N, N+1000]. What must hold is convergence: the floor equals the
        // member's committed (single member ⇒ the floor *is* its committed).
        let final_committed = slot.committed();
        assert!(
            (N..=N + 1000).contains(&final_committed),
            "committed {final_committed} outside any writer's range"
        );
        assert_eq!(
            ack.flush_lsn(),
            final_committed,
            "floor converged to the member's committed"
        );
    }

    // ---------------------------------------------------------------------
    // Echo-drop filter (`deliver_commit` with a write-back registry) — #13348.
    // ---------------------------------------------------------------------

    /// In-memory [`BlobCheckpointStore`] backing an [`XidRegistry`] under test.
    #[derive(Default)]
    struct EchoFakeStore {
        data: ParkingMutex<Option<String>>,
    }

    #[async_trait]
    impl runtime_checkpoint_api::BlobCheckpointStore for EchoFakeStore {
        async fn get(
            &self,
        ) -> std::result::Result<
            Option<runtime_checkpoint_api::BlobCheckpoint>,
            runtime_checkpoint_api::CheckpointError,
        > {
            Ok(self
                .data
                .lock()
                .clone()
                .map(|data| runtime_checkpoint_api::BlobCheckpoint {
                    data,
                    updated_at: None,
                }))
        }

        async fn upsert(
            &self,
            data: &str,
        ) -> std::result::Result<(), runtime_checkpoint_api::CheckpointError> {
            *self.data.lock() = Some(data.to_string());
            Ok(())
        }

        async fn delete(&self) -> std::result::Result<(), runtime_checkpoint_api::CheckpointError> {
            *self.data.lock() = None;
            Ok(())
        }
    }

    /// A registry holding `xid` as an outstanding write-back transaction. The low
    /// 32 bits are what the stream carries, so a `u32` promoted to `u64` matches.
    async fn registry_with_xid(xid: u32) -> Arc<XidRegistry> {
        let registry = XidRegistry::load(
            Arc::new(EchoFakeStore::default()),
            "localhost:5432/db/public.t0".to_string(),
            "t0".to_string(),
        )
        .await
        .expect("registry loads from an empty store");
        registry
            .register(u64::from(xid))
            .await
            .expect("register the write-back xid");
        registry
    }

    /// Hand-built pgoutput `Relation` message: one key `id` `int4` column, matching
    /// [`tiny_schema`]. Same wire layout the decoder's own fixtures use.
    fn relation_msg(relation_id: u32, table: &str) -> Bytes {
        let mut out = vec![b'R'];
        out.extend_from_slice(&relation_id.to_be_bytes());
        out.extend_from_slice(b"public\0");
        out.extend_from_slice(table.as_bytes());
        out.push(0);
        out.push(b'd');
        out.extend_from_slice(&1u16.to_be_bytes());
        out.push(0x01);
        out.extend_from_slice(b"id\0");
        out.extend_from_slice(&23u32.to_be_bytes());
        out.extend_from_slice(&(-1i32).to_be_bytes());
        Bytes::from(out)
    }

    /// Hand-built pgoutput `Insert` message with a single text `id` value.
    fn insert_msg(relation_id: u32, value: &str) -> Bytes {
        let mut out = vec![b'I'];
        out.extend_from_slice(&relation_id.to_be_bytes());
        out.push(b'N');
        out.extend_from_slice(&1u16.to_be_bytes());
        out.push(b't');
        out.extend_from_slice(
            &u32::try_from(value.len())
                .expect("value fits u32")
                .to_be_bytes(),
        );
        out.extend_from_slice(value.as_bytes());
        Bytes::from(out)
    }

    /// A two-member source for the echo-drop tests: `t0` (relation 100, carrying
    /// `t0_registry`) and `t1` (relation 101, never a write-back target). Both are
    /// promoted to streaming, their relations decoded into `decoder`, and their
    /// routes built. Returns the source, decoder, routes, and the two members'
    /// mailbox receivers in `[t0, t1]` order.
    fn echo_scenario(
        t0_registry: Option<Arc<XidRegistry>>,
    ) -> (
        Arc<SharedSource>,
        pgoutput::Decoder,
        RouteMap,
        Vec<MemberMailboxReceiver>,
    ) {
        let source = Arc::new(SharedSource::new(
            SourceKey::from_params(&test_params()),
            test_params(),
        ));
        let schema = tiny_schema();
        let mut receivers = Vec::new();
        for (table, registry) in [("t0", t0_registry), ("t1", None)] {
            let member_key = key(table);
            let (sender, mut receiver) = member_mailbox(8);
            // The echo-drop decision now lives on the receiver (see
            // `MemberMailboxReceiver::pop`), so the test's registry must be
            // attached here too, matching the real member-registration path.
            receiver.echo_filter = registry
                .clone()
                .map(|registry| EchoFilter::new(registry, table.to_string()));
            lock(&source.members).insert(
                member_key.clone(),
                Arc::new(MemberHandle {
                    applied_lsn_store: Arc::new(crate::postgres_replication::NoopAppliedLsnStore),
                    watermark_notify: Arc::new(Notify::new()),
                    dataset_name: table.to_string(),
                    schema: Arc::clone(&schema),
                    primary_keys: vec!["id".into()],
                    generated_columns: vec![],
                    column_type_oids: HashMap::new(),
                    policy: SchemaEvolutionPolicy::Block,
                    sender,
                    metrics: ReplicationMetricsCollector::new(),
                    ready_lag: crate::cdc::DEFAULT_READY_LAG,
                    write_back_registry: registry,
                }),
            );
            source.ack.register(&member_key, false);
            receivers.push(receiver);
        }
        source.ack.promote_ready_members();

        let mut decoder = pgoutput::Decoder::new();
        let mut routes = RouteMap::default();
        for (relation_id, table) in [(100u32, "t0"), (101u32, "t1")] {
            decoder
                .decode(relation_msg(relation_id, table))
                .expect("decode relation");
            let member_key = key(table);
            let member = source.member(&member_key).expect("member present");
            let slot = source.ack.slot(&member_key).expect("ack slot present");
            routes.insert(
                relation_id,
                Route {
                    key: member_key,
                    member,
                    slot,
                    working_schema: Arc::clone(&schema),
                },
            );
        }
        (source, decoder, routes, receivers)
    }

    /// Coalescing limits with the eager hold disabled, so `deliver_commit`
    /// publishes each envelope straight to its mailbox and a test can read it
    /// without driving the pump's age-based flush.
    fn immediate_eager_settings() -> EagerSettings {
        eager_settings(CoalescingLimits {
            max_envelope_age: std::time::Duration::ZERO,
            eager_max_rows: 1024,
            backpressure_max_rows: 1024,
            max_mailbox_bytes: usize::MAX,
        })
    }

    /// Run one commit through `deliver_commit` with a fresh (empty) eager hold.
    async fn deliver_one_commit(
        source: &Arc<SharedSource>,
        decoder: &pgoutput::Decoder,
        routes: &RouteMap,
        txn: TxnBuffer,
        end_lsn: u64,
        xid: Option<u32>,
    ) {
        let mut hold = EagerHold::default();
        deliver_commit(
            source,
            &mut hold,
            immediate_eager_settings(),
            decoder,
            routes,
            txn,
            CommitBoundary {
                end_lsn,
                commit_time_micros: 0,
            },
            xid,
        )
        .await;
    }

    fn txn_with(entries: &[(RelationId, &str)]) -> TxnBuffer {
        let mut txn = TxnBuffer::default();
        for &(relation_id, value) in entries {
            txn.entry(relation_id)
                .or_default()
                .push(insert_msg(relation_id, value));
        }
        txn
    }

    /// The rows of every envelope waiting in `receiver`, without blocking.
    /// Counted in rows rather than envelopes, since the mailbox folds
    /// consecutive commits into one envelope.
    fn drain_ready(receiver: &mut MemberMailboxReceiver) -> usize {
        let mut rows = 0;
        while let Some(item) = futures::FutureExt::now_or_never(receiver.next()) {
            rows += item
                .expect("mailbox still open")
                .expect("envelope is not an error")
                .num_rows_hint();
        }
        rows
    }

    /// Re-subscribe `table` (relation `relation_id`) the way a member that
    /// detached and rejoined does: a new handle and mailbox under the same key,
    /// on the same ack slot, registered again and routed to by the next
    /// connection. Returns the new mailbox's receiver.
    fn resubscribe(
        source: &Arc<SharedSource>,
        routes: &mut RouteMap,
        table: &str,
        relation_id: RelationId,
        registry: Option<Arc<XidRegistry>>,
    ) -> MemberMailboxReceiver {
        let (sender, mut receiver) = member_mailbox(8);
        receiver.echo_filter = registry
            .clone()
            .map(|registry| EchoFilter::new(registry, table.to_string()));
        lock(&source.members).insert(
            key(table),
            Arc::new(MemberHandle {
                applied_lsn_store: Arc::new(crate::postgres_replication::NoopAppliedLsnStore),
                watermark_notify: Arc::new(Notify::new()),
                dataset_name: table.to_string(),
                schema: tiny_schema(),
                primary_keys: vec!["id".into()],
                generated_columns: vec![],
                column_type_oids: HashMap::new(),
                policy: SchemaEvolutionPolicy::Block,
                sender,
                metrics: ReplicationMetricsCollector::new(),
                ready_lag: crate::cdc::DEFAULT_READY_LAG,
                write_back_registry: registry,
            }),
        );
        source.ack.register(&key(table), false);
        source.ack.promote_ready_members();
        routes.insert(
            relation_id,
            Route {
                key: key(table),
                member: source.member(&key(table)).expect("member present"),
                slot: source.ack.slot(&key(table)).expect("ack slot present"),
                working_schema: tiny_schema(),
            },
        );
        receiver
    }

    /// A reconnect replay must not send a member a commit it already holds.
    ///
    /// The member below has applied the insert of a key (LSN 100) and its later
    /// delete (LSN 300), but checkpointed neither, so the replay that follows a
    /// reconnect starts below both. If the replay sends the insert again, it is
    /// applied after the delete; and if the member's checkpoint then acknowledges
    /// the delete before the replay reaches it, the delete is not sent again, so
    /// the key stays inserted for good (regression test for #16625). Nothing it
    /// already holds may be sent again, whatever its checkpoint does meanwhile.
    #[tokio::test]
    async fn reconnect_replay_skips_commits_the_member_already_holds() {
        let (source, decoder, mut routes, mut receivers) = echo_scenario(None);
        let t0 = source.ack.slot(&key("t0")).expect("t0 ack slot");

        // First delivery: t0's insert, t1's change, t0's delete. t0 applies both
        // of its own and checkpoints neither.
        for (relation_id, end_lsn) in [(100, 100), (101, 200), (100, 300)] {
            deliver_one_commit(
                &source,
                &decoder,
                &routes,
                txn_with(&[(relation_id, "x")]),
                end_lsn,
                None,
            )
            .await;
        }
        assert_eq!(
            drain_ready(&mut receivers[0]),
            2,
            "t0 applied the rows of 100 and 300"
        );
        assert_eq!(drain_ready(&mut receivers[1]), 1, "t1 applied 200");
        assert_eq!(t0.committed(), 0, "t0 has checkpointed nothing");

        // The pump reconnects at the floor and the source sends the same commits
        // again. t0's checkpoint acknowledges the delete partway through.
        deliver_one_commit(
            &source,
            &decoder,
            &routes,
            txn_with(&[(100, "x")]),
            100,
            None,
        )
        .await;
        t0.commit(300);
        deliver_one_commit(
            &source,
            &decoder,
            &routes,
            txn_with(&[(101, "x")]),
            200,
            None,
        )
        .await;
        deliver_one_commit(
            &source,
            &decoder,
            &routes,
            txn_with(&[(100, "x")]),
            300,
            None,
        )
        .await;
        assert_eq!(
            drain_ready(&mut receivers[0]),
            0,
            "t0 must not receive its insert again after it applied the delete"
        );
        assert_eq!(
            drain_ready(&mut receivers[1]),
            0,
            "t1 must not receive its change again"
        );

        // A commit staged for t0 but never placed in its mailbox (an eager hold a
        // reconnect discards) is still sent when the replay reaches it.
        t0.deliver(400);
        deliver_one_commit(
            &source,
            &decoder,
            &routes,
            txn_with(&[(100, "x")]),
            400,
            None,
        )
        .await;
        assert_eq!(
            drain_ready(&mut receivers[0]),
            1,
            "a commit t0 never received is sent"
        );

        // After t0 rejoins with a new stream, everything above its checkpoint is
        // sent again: its old mailbox went with the old stream.
        let mut rejoined = resubscribe(&source, &mut routes, "t0", 100, None);
        deliver_one_commit(
            &source,
            &decoder,
            &routes,
            txn_with(&[(100, "x")]),
            400,
            None,
        )
        .await;
        assert_eq!(
            drain_ready(&mut rejoined),
            1,
            "a rejoined member is sent what it held before"
        );
    }

    /// What a member's previous stream was handed says nothing about what its
    /// replacement holds. A member that re-subscribes gets a new mailbox but
    /// keeps its ack slot, and the pump can still be publishing into the old
    /// mailbox (which its dropped receiver then discards) after the replacement
    /// registered. The replay must still send the replacement that commit.
    #[tokio::test]
    async fn replacement_member_is_sent_what_its_old_mailbox_received_late() {
        let (source, decoder, mut routes, mut receivers) = echo_scenario(None);
        let old_member = source.member(&key("t0")).expect("t0 member");
        let slot = source.ack.slot(&key("t0")).expect("t0 ack slot");

        // t0 re-subscribes: a new mailbox and handle under the same key, on the
        // same ack slot.
        let mut replacement = resubscribe(&source, &mut routes, "t0", 100, None);

        // A publish the pump began before the re-subscribe lands in the old
        // mailbox afterwards, and goes with it.
        assert!(
            old_member
                .sender
                .try_publish(pending_change(&slot, 150, 0, false))
                .is_delivered()
        );
        drop(receivers.remove(0));

        // The pump reconnects with the replacement's route and replays commit 150.
        deliver_one_commit(
            &source,
            &decoder,
            &routes,
            txn_with(&[(100, "x")]),
            150,
            None,
        )
        .await;
        assert_eq!(
            drain_ready(&mut replacement),
            1,
            "the replacement is sent the commit only the old mailbox received"
        );
    }

    /// A registered xid drops only the arbitrated member's changes; a second
    /// member's changes in the same transaction are delivered intact.
    #[tokio::test]
    async fn registered_xid_drops_arbitrated_relation_and_delivers_others() {
        let xid = 4242u32;
        let registry = registry_with_xid(xid).await;
        let (source, decoder, routes, mut receivers) = echo_scenario(Some(Arc::clone(&registry)));
        let end_lsn = 900u64;

        deliver_one_commit(
            &source,
            &decoder,
            &routes,
            txn_with(&[(100, "1"), (101, "2")]),
            end_lsn,
            Some(xid),
        )
        .await;

        // t1 (no registry) delivers its one change unchanged.
        let t1 = receivers[1]
            .next()
            .await
            .expect("t1 envelope")
            .expect("t1 envelope is not an error");
        assert_eq!(
            t1.num_rows_hint(),
            1,
            "the non-arbitrated change is delivered"
        );

        // t0 (arbitrated) delivers a zero-row ack instead of its dropped echo, and
        // that ack carries the commit LSN forward.
        let t0 = receivers[0]
            .next()
            .await
            .expect("t0 ack envelope")
            .expect("t0 ack envelope is not an error");
        assert_eq!(
            t0.num_rows_hint(),
            0,
            "the echo is dropped; only a zero-row ack is sent"
        );
        let t0_slot = source.ack.slot(&key("t0")).expect("t0 slot");
        assert_eq!(
            t0_slot.delivered(),
            end_lsn,
            "the ack staged the commit LSN"
        );
        t0.commit().await.expect("commit the zero-row ack");
        assert_eq!(
            t0_slot.committed(),
            end_lsn,
            "committing the ack advances the arbitrated member's floor"
        );
    }

    /// A registry-bearing member that receives a transaction it did *not* write
    /// back delivers every row unchanged. Regression test for #13350: an earlier
    /// `drop_echoed` drained the chunk buffers up front and only restored them
    /// when something was echoed, so a normal (non-echo) transaction on a
    /// write-back dataset lost all of its CDC rows.
    #[tokio::test]
    async fn unregistered_xid_delivers_all_rows_on_write_back_member() {
        // t0 carries a registry, but for a *different* transaction than the one
        // delivered, so the delivered transaction is not an echo.
        let registered_xid = 4242u32;
        let foreign_xid = 7777u32;
        let registry = registry_with_xid(registered_xid).await;
        let (source, decoder, routes, mut receivers) = echo_scenario(Some(Arc::clone(&registry)));

        deliver_one_commit(
            &source,
            &decoder,
            &routes,
            txn_with(&[(100, "1")]),
            900,
            Some(foreign_xid),
        )
        .await;

        let t0 = receivers[0]
            .next()
            .await
            .expect("t0 envelope")
            .expect("t0 envelope is not an error");
        // Built, not hinted. `num_rows_hint` is an estimate precomputed beside
        // the buffered chunks, so it keeps claiming a row after the chunks have
        // been dropped — the exact shape of the regression this test names. Only
        // the built batch proves the change survived the filter.
        assert_eq!(
            t0.change_batch()
                .expect("the surviving change builds")
                .record
                .num_rows(),
            1,
            "a transaction this member did not write back is delivered unchanged"
        );
        assert!(
            !registry.contains(foreign_xid),
            "the foreign transaction was never a registry member"
        );
    }

    /// The rows a write-back member's envelope builds to, as the `id` text values.
    fn built_ids(envelope: &ChangeEnvelope) -> Vec<i32> {
        use arrow::array::AsArray;
        let batch = envelope.change_batch().expect("the envelope builds");
        let data = batch
            .record
            .column_by_name("data")
            .expect("a change batch carries a data column")
            .as_struct()
            .clone();
        let ids = data
            .column_by_name("id")
            .expect("the data struct carries id")
            .as_primitive::<arrow::datatypes::Int32Type>()
            .clone();
        (0..ids.len()).map(|row| ids.value(row)).collect()
    }

    /// #16505: a write at the source reaches the stream *before* the echo of a
    /// write-back delivery to the same key. Postgres ends with the delivered row
    /// (its transaction committed last), but the accelerator applied the source's
    /// write over its own copy, so it no longer holds what the delivery wrote. The
    /// echo is then the only change that can bring it back in line with the
    /// source, and dropping it leaves the two holding different rows for good.
    #[tokio::test]
    async fn echo_after_a_source_write_to_the_same_key_is_applied() {
        let delivery_xid = 4242u32;
        let source_xid = 7777u32;
        let registry = registry_with_xid(delivery_xid).await;
        let (source, decoder, routes, mut receivers) = echo_scenario(Some(Arc::clone(&registry)));

        // The direct source write to id 5 commits first ...
        deliver_one_commit(
            &source,
            &decoder,
            &routes,
            txn_with(&[(100, "5")]),
            200,
            Some(source_xid),
        )
        .await;
        let foreign = receivers[0]
            .next()
            .await
            .expect("t0 envelope")
            .expect("not an error");
        assert_eq!(built_ids(&foreign), vec![5], "the source write is applied");
        foreign.commit().await.expect("commit the source write");

        // ... then the write-back delivery to the same key, carrying the row
        // Postgres now holds.
        deliver_one_commit(
            &source,
            &decoder,
            &routes,
            txn_with(&[(100, "5")]),
            300,
            Some(delivery_xid),
        )
        .await;
        let echo = receivers[0]
            .next()
            .await
            .expect("t0 envelope")
            .expect("not an error");
        assert_eq!(
            built_ids(&echo),
            vec![5],
            "the delivery's row for the key the source wrote in between must be applied, or the accelerator keeps the source's older write"
        );
    }

    /// The other order needs nothing: the echo of a delivery that reached the
    /// source before any other write to its keys is dropped, and the later
    /// source write is applied over it.
    #[tokio::test]
    async fn echo_before_a_source_write_is_dropped() {
        let delivery_xid = 4242u32;
        let source_xid = 7777u32;
        let registry = registry_with_xid(delivery_xid).await;
        let (source, decoder, routes, mut receivers) = echo_scenario(Some(Arc::clone(&registry)));

        deliver_one_commit(
            &source,
            &decoder,
            &routes,
            txn_with(&[(100, "5")]),
            200,
            Some(delivery_xid),
        )
        .await;
        let echo = receivers[0]
            .next()
            .await
            .expect("t0 envelope")
            .expect("not an error");
        assert_eq!(echo.num_rows_hint(), 0, "the echo is dropped");
        echo.commit().await.expect("commit the ack");

        deliver_one_commit(
            &source,
            &decoder,
            &routes,
            txn_with(&[(100, "5")]),
            300,
            Some(source_xid),
        )
        .await;
        let foreign = receivers[0]
            .next()
            .await
            .expect("t0 envelope")
            .expect("not an error");
        assert_eq!(built_ids(&foreign), vec![5], "the source write is applied");
    }

    /// A source write to a *different* key does not make the echo of an unrelated
    /// delivery necessary: only the keys the source wrote are re-applied.
    #[tokio::test]
    async fn echo_keeps_only_the_keys_the_source_wrote() {
        let delivery_xid = 4242u32;
        let source_xid = 7777u32;
        let registry = registry_with_xid(delivery_xid).await;
        let (source, decoder, routes, mut receivers) = echo_scenario(Some(Arc::clone(&registry)));

        deliver_one_commit(
            &source,
            &decoder,
            &routes,
            txn_with(&[(100, "6")]),
            200,
            Some(source_xid),
        )
        .await;
        let foreign = receivers[0]
            .next()
            .await
            .expect("t0 envelope")
            .expect("not an error");
        foreign.commit().await.expect("commit the source write");

        deliver_one_commit(
            &source,
            &decoder,
            &routes,
            txn_with(&[(100, "5"), (100, "6"), (100, "7")]),
            300,
            Some(delivery_xid),
        )
        .await;
        let echo = receivers[0]
            .next()
            .await
            .expect("t0 envelope")
            .expect("not an error");
        assert_eq!(
            built_ids(&echo),
            vec![6],
            "only the key the source wrote in between is re-applied from the echo"
        );
    }

    async fn empty_echo_registry() -> Arc<XidRegistry> {
        XidRegistry::load(
            Arc::new(EchoFakeStore::default()),
            "localhost:5432/db/public.t0".to_string(),
            "t0".to_string(),
        )
        .await
        .expect("registry loads from an empty store")
    }

    /// A delivery whose accelerator read was taken after the source write was
    /// durably applied read the source's row, so its echo carries nothing the
    /// accelerator lacks and is dropped.
    #[tokio::test]
    async fn echo_is_dropped_when_the_read_observed_the_source_write() {
        let delivery_xid = 4242u32;
        let registry = empty_echo_registry().await;
        let (source, decoder, routes, mut receivers) = echo_scenario(Some(Arc::clone(&registry)));

        deliver_one_commit(
            &source,
            &decoder,
            &routes,
            txn_with(&[(100, "5")]),
            200,
            Some(7777),
        )
        .await;
        let foreign = receivers[0]
            .next()
            .await
            .expect("t0 envelope")
            .expect("not an error");
        foreign.commit().await.expect("commit the source write");
        registry.prune_acked(250).await;

        let read = registry.begin_read();
        assert_eq!(read.fence(), 250, "the read observes the applied position");
        registry
            .register_delivery(u64::from(delivery_xid), Some(&read))
            .await
            .expect("register the delivery");
        drop(read);

        deliver_one_commit(
            &source,
            &decoder,
            &routes,
            txn_with(&[(100, "5")]),
            300,
            Some(delivery_xid),
        )
        .await;
        let echo = receivers[0]
            .next()
            .await
            .expect("t0 envelope")
            .expect("not an error");
        assert_eq!(echo.num_rows_hint(), 0, "the redundant echo is dropped");
    }

    /// An echo change that was kept is applied, so it is a change to its key that
    /// a later delivery's read may not have observed either.
    #[tokio::test]
    async fn a_kept_echo_change_is_a_change_for_later_deliveries() {
        let first = 4242u32;
        let second = 4343u32;
        let registry = empty_echo_registry().await;
        let (source, decoder, routes, mut receivers) = echo_scenario(Some(Arc::clone(&registry)));

        // The first delivery read before the source write to id 5 (fence 0).
        let first_read = registry.begin_read();
        deliver_one_commit(
            &source,
            &decoder,
            &routes,
            txn_with(&[(100, "5")]),
            200,
            Some(7777),
        )
        .await;
        receivers[0]
            .next()
            .await
            .expect("t0 envelope")
            .expect("not an error")
            .commit()
            .await
            .expect("commit the source write");
        registry
            .register_delivery(u64::from(first), Some(&first_read))
            .await
            .expect("register the first delivery");
        drop(first_read);
        deliver_one_commit(
            &source,
            &decoder,
            &routes,
            txn_with(&[(100, "5")]),
            300,
            Some(first),
        )
        .await;
        let first_echo = receivers[0]
            .next()
            .await
            .expect("t0 envelope")
            .expect("not an error");
        assert_eq!(built_ids(&first_echo), vec![5], "the first echo is applied");
        first_echo.commit().await.expect("commit the first echo");

        // The second read is fenced past the source write but before the
        // first echo was applied.
        registry.prune_acked(250).await;
        let second_read = registry.begin_read();
        registry
            .register_delivery(u64::from(second), Some(&second_read))
            .await
            .expect("register the second delivery");
        drop(second_read);
        deliver_one_commit(
            &source,
            &decoder,
            &routes,
            txn_with(&[(100, "5")]),
            400,
            Some(second),
        )
        .await;
        let second_echo = receivers[0]
            .next()
            .await
            .expect("t0 envelope")
            .expect("not an error");
        assert_eq!(
            built_ids(&second_echo),
            vec![5],
            "the second echo is applied: its read did not observe the applied first echo"
        );
    }

    /// A transaction that is *only* the arbitrated member's echo still advances its
    /// watermark via the zero-row ack — a filtered echo is real source progress.
    #[tokio::test]
    async fn filtered_empty_transaction_advances_watermark() {
        let xid = 77u32;
        let registry = registry_with_xid(xid).await;
        let (source, decoder, routes, mut receivers) = echo_scenario(Some(registry));
        let end_lsn = 500u64;

        deliver_one_commit(
            &source,
            &decoder,
            &routes,
            txn_with(&[(100, "1")]),
            end_lsn,
            Some(xid),
        )
        .await;

        let ack = receivers[0]
            .next()
            .await
            .expect("t0 ack envelope")
            .expect("not an error");
        assert_eq!(
            ack.num_rows_hint(),
            0,
            "a filtered-empty txn delivers no rows"
        );
        let t0_slot = source.ack.slot(&key("t0")).expect("t0 slot");
        assert_eq!(
            t0_slot.delivered(),
            end_lsn,
            "flush_to is the commit end LSN"
        );
        ack.commit().await.expect("commit the ack");
        assert_eq!(t0_slot.committed(), end_lsn, "the watermark advances");
    }

    /// With no registry on the member, `deliver_commit` behaves exactly as before:
    /// every relation's changes are delivered, and no zero-row ack is produced.
    #[tokio::test]
    async fn absent_registry_delivers_every_change() {
        let (source, decoder, routes, mut receivers) = echo_scenario(None);

        deliver_one_commit(
            &source,
            &decoder,
            &routes,
            txn_with(&[(100, "1"), (101, "2")]),
            700,
            // An xid is present, but no member registers one, so nothing matches.
            Some(4242),
        )
        .await;

        let t0 = receivers[0]
            .next()
            .await
            .expect("t0 envelope")
            .expect("not an error");
        let t1 = receivers[1]
            .next()
            .await
            .expect("t1 envelope")
            .expect("not an error");
        assert_eq!(
            t0.num_rows_hint(),
            1,
            "no registry means no filtering for t0"
        );
        assert_eq!(t1.num_rows_hint(), 1, "t1 delivers as usual");
    }

    /// The report is made on the first foreign transaction and never again, and
    /// it carries the three things an operator acts on: which dataset, what
    /// delivery may do to the other writer's row, and where to read more.
    /// Asserted on the string so a reword cannot quietly drop one.
    #[tokio::test]
    async fn an_external_write_is_reported_once_and_names_the_dataset() {
        // The registry's contents are irrelevant here — this asserts only the
        // once-only report and its wording.
        let mut filter = EchoFilter::new(registry_with_xid(1).await, "orders_wb".to_string());

        assert!(
            filter.external_write_report(false).is_none(),
            "an envelope with no foreign transaction reports nothing"
        );

        let report = filter
            .external_write_report(true)
            .expect("the first foreign transaction is reported");
        assert!(
            report.contains("'orders_wb'"),
            "names the dataset: {report}"
        );
        assert!(
            report.contains("overwrite"),
            "states what delivery may do to the other writer's row: {report}"
        );
        assert!(
            report.contains("https://spiceai.org/docs/"),
            "links the docs: {report}"
        );
        assert!(!report.contains('\n'), "stays on a single line: {report}");

        assert!(
            filter.external_write_report(true).is_none(),
            "every later foreign transaction says the same thing and is not repeated"
        );
    }

    /// A transaction Spice did not issue is reported: the write-back table has a
    /// second writer, the one condition the feature cannot make safe. (That such
    /// a transaction is also *delivered* is
    /// `unregistered_xid_delivers_all_rows_on_write_back_member`.)
    #[tokio::test]
    async fn a_foreign_transaction_is_reported() {
        let registry = registry_with_xid(11).await;
        let (source, decoder, routes, mut receivers) = echo_scenario(Some(registry));

        deliver_one_commit(
            &source,
            &decoder,
            &routes,
            txn_with(&[(100, "1")]),
            800,
            Some(22),
        )
        .await;

        receivers[0]
            .next()
            .await
            .expect("t0 envelope")
            .expect("not an error");
        assert!(
            receivers[0]
                .echo_filter
                .as_ref()
                .expect("t0 has an echo filter")
                .warned_external_write,
            "the external writer is reported"
        );
    }

    /// A dataset's own write-back echo must not be mistaken for someone else's
    /// write — that would warn about the very writes the feature is delivering.
    #[tokio::test]
    async fn a_datasets_own_echo_is_not_reported_as_external() {
        let xid = 33u32;
        let registry = registry_with_xid(xid).await;
        let (source, decoder, routes, mut receivers) = echo_scenario(Some(registry));

        deliver_one_commit(
            &source,
            &decoder,
            &routes,
            txn_with(&[(100, "1")]),
            810,
            Some(xid),
        )
        .await;

        let ack = receivers[0]
            .next()
            .await
            .expect("t0 ack envelope")
            .expect("not an error");
        assert_eq!(ack.num_rows_hint(), 0, "the echo is dropped");
        assert!(
            !receivers[0]
                .echo_filter
                .as_ref()
                .expect("t0 has an echo filter")
                .warned_external_write,
            "the dataset's own delivery is not an external write"
        );
    }

    /// An envelope built for a member that suppresses no echoes carries no xids,
    /// and the filter must then keep every chunk. Unreachable through the pump
    /// (it tags exactly the members that hold a registry), but it pins the safe
    /// direction: deliver the change rather than discard it.
    #[tokio::test]
    async fn an_untracked_envelope_keeps_every_chunk() {
        let registry = registry_with_xid(7).await;
        let mut rows = PgChangeRows::new(
            tiny_schema(),
            Arc::clone(&TINY_RELATION),
            vec![Bytes::from_static(b"I")],
            Some(0),
        );

        let scan = rows.drop_echoed(&registry, 0);

        assert!(
            scan.dropped.is_empty(),
            "nothing can match an untagged chunk"
        );
        assert!(
            !scan.saw_foreign_txn,
            "an untagged chunk is not evidence of a foreign transaction"
        );
        assert!(
            !ChangeRows::is_empty(&rows),
            "the chunk survives an untracked pass"
        );
    }

    /// The commit is observed (so the entry becomes prunable at its LSN) but the
    /// entry survives until the durable floor reaches that LSN — never removed at
    /// commit-observation.
    #[tokio::test]
    async fn commit_observed_entry_survives_until_prune_reaches_it() {
        let xid = 909u32;
        let registry = registry_with_xid(xid).await;
        let (source, decoder, routes, mut receivers) = echo_scenario(Some(Arc::clone(&registry)));
        let end_lsn = 640u64;

        deliver_one_commit(
            &source,
            &decoder,
            &routes,
            txn_with(&[(100, "1")]),
            end_lsn,
            Some(xid),
        )
        .await;

        // Popping the envelope is what triggers the echo-drop and its (spawned,
        // best-effort) `mark_commit_observed` — see `MemberMailboxReceiver::pop`.
        // Commit-observation no longer happens inline in `deliver_commit`.
        let ack = receivers[0]
            .next()
            .await
            .expect("t0 ack envelope")
            .expect("not an error");
        assert_eq!(ack.num_rows_hint(), 0, "the echo is dropped");

        assert!(
            registry.contains(xid),
            "the entry is not removed at commit-observation"
        );
        // A floor below the observed commit LSN leaves it in place...
        registry.prune_acked(end_lsn - 1).await;
        assert!(
            registry.contains(xid),
            "the entry survives while the durable floor is below its commit LSN"
        );
        // ...and reaching it prunes the entry (only possible because the commit was
        // observed at `end_lsn`; an unobserved entry would never prune). The
        // observation lands on a task `pop` spawned rather than awaited, so poll
        // for it rather than assuming one `prune_acked` call already sees it.
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(5);
        loop {
            registry.prune_acked(end_lsn).await;
            if !registry.contains(xid) {
                break;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "entry was never pruned: mark_commit_observed's spawned task never landed"
            );
            tokio::task::yield_now().await;
        }
    }

    /// Reconnect replay: the slot resends everything after `confirmed_flush` on
    /// any reconnect. A member that still holds the echo's zero-row ack is not
    /// sent the transaction again at all; one that rejoined (its old mailbox gone
    /// with its old stream) is, and without an intervening `prune_acked` it drops
    /// the echo again — the ordering regression the design guards.
    #[tokio::test]
    async fn reconnect_replay_without_prune_drops_echo_again() {
        let xid = 313u32;
        let registry = registry_with_xid(xid).await;
        let (source, decoder, mut routes, mut receivers) =
            echo_scenario(Some(Arc::clone(&registry)));
        let end_lsn = 800u64;

        // First delivery: echo dropped, zero-row ack produced. The ack is NOT
        // committed here, modelling a durability floor that has not yet passed it.
        deliver_one_commit(
            &source,
            &decoder,
            &routes,
            txn_with(&[(100, "1")]),
            end_lsn,
            Some(xid),
        )
        .await;

        // Claim the first pass's envelope before replaying. An unclaimed
        // `Changes` tail absorbs the next publish — `try_publish` folds a
        // compatible envelope into it rather than appending an item — so leaving
        // it unread would merge the replay into the first delivery and there
        // would be only one envelope to read, not two.
        let first = receivers[0]
            .next()
            .await
            .expect("first ack")
            .expect("not an error");

        // Reconnect replay of the very same transaction, no prune in between: t0
        // already holds its ack, so nothing is sent.
        deliver_one_commit(
            &source,
            &decoder,
            &routes,
            txn_with(&[(100, "1")]),
            end_lsn,
            Some(xid),
        )
        .await;
        assert!(
            futures::FutureExt::now_or_never(receivers[0].next()).is_none(),
            "a member that already holds the commit is not sent it again"
        );

        // After t0 rejoins with a new stream, the replay resends it, still with no
        // prune in between.
        let mut rejoined =
            resubscribe(&source, &mut routes, "t0", 100, Some(Arc::clone(&registry)));
        deliver_one_commit(
            &source,
            &decoder,
            &routes,
            txn_with(&[(100, "1")]),
            end_lsn,
            Some(xid),
        )
        .await;

        // Both passes produced a zero-row ack for t0, never a data envelope: the
        // echo was dropped on the replay just as on the first delivery.
        let second = rejoined
            .next()
            .await
            .expect("replayed ack")
            .expect("not an error");
        assert_eq!(
            first.num_rows_hint(),
            0,
            "the echo is dropped on first delivery"
        );
        assert_eq!(
            second.num_rows_hint(),
            0,
            "the echo is dropped again on reconnect replay, never re-applied"
        );
    }

    /// Restart replay must not re-deliver commits at or below the position a
    /// member durably recorded as applied. The echo registry prunes its entries
    /// against that same recorded position, so a replayed echo below it arrives
    /// unregistered — re-applying it as an ordinary change regresses the
    /// acceleration to the stale echo image, silently losing acknowledged
    /// writes (regression test for #13368). `seat_recorded` is exactly what
    /// `attach_member` runs for a member resuming without a rebuild.
    #[tokio::test]
    async fn resumed_member_suppresses_replay_below_recorded_position() {
        let (source, decoder, routes, mut receivers) = echo_scenario(None);
        let recorded = 900u64;
        let t0_slot = source.ack.slot(&key("t0")).expect("t0 slot");
        t0_slot.seat_recorded(recorded);

        // Replay of a commit at the recorded position: its registry entry was
        // pruned before the restart, so only the seated floor protects it.
        deliver_one_commit(
            &source,
            &decoder,
            &routes,
            txn_with(&[(100, "72"), (101, "72")]),
            recorded,
            Some(4242),
        )
        .await;

        // t1 never recorded a position — the replay is delivered to it as usual.
        let t1 = receivers[1]
            .next()
            .await
            .expect("t1 envelope")
            .expect("not an error");
        assert_eq!(t1.num_rows_hint(), 1, "an unseated member gets the replay");

        // t0 durably holds everything at or below `recorded`: nothing may be
        // delivered, not even a zero-row ack (its floor already covers the LSN).
        assert_eq!(
            t0_slot.delivered(),
            recorded,
            "no envelope was staged for the seated member"
        );

        // A genuinely new commit above the recorded position flows normally.
        deliver_one_commit(
            &source,
            &decoder,
            &routes,
            txn_with(&[(100, "79")]),
            recorded + 1,
            Some(4243),
        )
        .await;
        let t0 = receivers[0]
            .next()
            .await
            .expect("t0 envelope for the new commit")
            .expect("not an error");
        assert_eq!(
            t0.num_rows_hint(),
            1,
            "commits above the recorded position are delivered"
        );
    }

    /// Inject a position-store failure without timing or a live source dependency.
    struct FallibleLsnStore {
        stored: ParkingMutex<u64>,
        attempts: ParkingMutex<Vec<u64>>,
        fail: AtomicBool,
    }

    #[async_trait]
    impl AppliedLsnStore for FallibleLsnStore {
        async fn load(
            &self,
        ) -> std::result::Result<
            crate::postgres_replication::RecordedPosition,
            Box<dyn std::error::Error + Send + Sync>,
        > {
            Ok(crate::postgres_replication::RecordedPosition::At(
                AppliedLsn {
                    lsn: *self.stored.lock(),
                },
            ))
        }

        async fn save(
            &self,
            applied: AppliedLsn,
        ) -> std::result::Result<(), Box<dyn std::error::Error + Send + Sync>> {
            self.attempts.lock().push(applied.lsn);
            if self.fail.load(Ordering::Acquire) {
                return Err(std::io::Error::other("injected position save failure").into());
            }
            *self.stored.lock() = applied.lsn;
            Ok(())
        }

        async fn clear(&self) -> std::result::Result<(), Box<dyn std::error::Error + Send + Sync>> {
            *self.stored.lock() = 0;
            Ok(())
        }
    }

    fn idle_member_with_store(store: Arc<dyn AppliedLsnStore>) -> Arc<SharedSource> {
        let (source, _probes) = test_source_with_members(1);
        Arc::get_mut(lock(&source.members).get_mut(&key("t0")).expect("member"))
            .expect("sole member owner")
            .applied_lsn_store = store;
        source.ack.seed(100);
        source.ack.register(&key("t0"), false);
        source
            .ack
            .slot(&key("t0"))
            .expect("slot")
            .seat_recorded(100);
        source.ack.promote_ready_members();
        source
    }

    fn idle_member_with_fallible_store() -> (Arc<SharedSource>, Arc<FallibleLsnStore>) {
        let store = Arc::new(FallibleLsnStore {
            stored: ParkingMutex::new(100),
            attempts: ParkingMutex::new(Vec::new()),
            fail: AtomicBool::new(true),
        });
        let source = idle_member_with_store(Arc::clone(&store) as Arc<dyn AppliedLsnStore>);
        (source, store)
    }

    /// Exercise the pump credit and writer pass with a refused store write.
    /// The injected failure is an in-process state a Spicepod cannot force.
    #[tokio::test]
    async fn idle_ack_stays_at_recorded_position_when_save_fails() {
        let (source, store) = idle_member_with_fallible_store();
        for (upto, attempts) in [(200, vec![200]), (300, vec![200, 300])] {
            source.ack.credit_idle(upto);
            publish_idle_positions(&source);
            write_published_positions(&source).await;
            assert_eq!(*store.attempts.lock(), attempts);
            assert_eq!(*store.stored.lock(), 100);
            assert_eq!(source.ack.slot(&key("t0")).expect("slot").recorded(), 100);
            assert_eq!(
                source.ack.acknowledged_lsn(),
                100,
                "idle acknowledgement must wait for the position save"
            );
        }
    }

    #[tokio::test]
    async fn idle_ack_advances_after_position_save_succeeds() {
        let (source, store) = idle_member_with_fallible_store();
        source.ack.credit_idle(200);
        publish_idle_positions(&source);
        write_published_positions(&source).await;
        assert_eq!(*store.attempts.lock(), vec![200]);
        assert_eq!(*store.stored.lock(), 100);
        assert_eq!(
            source.ack.acknowledged_lsn(),
            100,
            "a refused save cannot advance the floor"
        );

        store.fail.store(false, Ordering::Release);
        write_published_positions(&source).await;
        assert_eq!(*store.attempts.lock(), vec![200, 200]);
        assert_eq!(*store.stored.lock(), 200);
        assert_eq!(source.ack.slot(&key("t0")).expect("slot").recorded(), 200);
        assert_eq!(
            source.ack.acknowledged_lsn(),
            200,
            "a successful retry releases the idle floor"
        );
    }

    /// An [`AppliedLsnStore`] whose first `save` parks until released, so a test can
    /// hold the background writer mid-write while another write runs.
    #[derive(Default)]
    struct GatedLsnStore {
        stored: ParkingMutex<Option<u64>>,
        gate_open: AtomicBool,
        entered: Notify,
        release: Notify,
    }

    #[async_trait]
    impl AppliedLsnStore for GatedLsnStore {
        async fn load(
            &self,
        ) -> std::result::Result<
            crate::postgres_replication::RecordedPosition,
            Box<dyn std::error::Error + Send + Sync>,
        > {
            Ok(crate::postgres_replication::RecordedPosition::Absent)
        }

        async fn save(
            &self,
            applied: AppliedLsn,
        ) -> std::result::Result<(), Box<dyn std::error::Error + Send + Sync>> {
            if !self.gate_open.swap(true, Ordering::AcqRel) {
                self.entered.notify_one();
                self.release.notified().await;
            }
            *self.stored.lock() = Some(applied.lsn);
            Ok(())
        }

        async fn clear(&self) -> std::result::Result<(), Box<dyn std::error::Error + Send + Sync>> {
            Ok(())
        }
    }

    #[tokio::test]
    async fn idle_ack_only_advances_to_the_position_saved_by_an_in_flight_writer() {
        let store = Arc::new(GatedLsnStore {
            stored: ParkingMutex::new(Some(100)),
            ..GatedLsnStore::default()
        });
        let source = idle_member_with_store(Arc::clone(&store) as Arc<dyn AppliedLsnStore>);
        let slot = source.ack.slot(&key("t0")).expect("slot");
        source.ack.credit_idle(200);
        publish_idle_positions(&source);
        let writer = tokio::spawn({
            let source = Arc::clone(&source);
            async move { write_published_positions(&source).await }
        });
        tokio::time::timeout(std::time::Duration::from_secs(5), store.entered.notified())
            .await
            .expect("writer entered the save");
        source.ack.credit_idle(300);
        publish_idle_positions(&source);
        assert_eq!(slot.pending(), 300);
        assert_eq!(
            source.ack.acknowledged_lsn(),
            100,
            "the in-flight save has not succeeded"
        );
        store.release.notify_one();
        writer.await.expect("writer completed");
        assert_eq!(*store.stored.lock(), Some(200));
        assert_eq!(slot.recorded(), 200);
        assert_eq!(
            source.ack.acknowledged_lsn(),
            200,
            "only the captured position was saved"
        );
        write_published_positions(&source).await;
        assert_eq!(*store.stored.lock(), Some(300));
        assert_eq!(slot.recorded(), 300);
        assert_eq!(source.ack.acknowledged_lsn(), 300);
    }

    #[tokio::test]
    async fn idle_ack_uses_a_saved_boundary_when_coverage_catches_up() {
        let (source, store) = idle_member_with_fallible_store();
        store.fail.store(false, Ordering::Release);
        let slot = source.ack.slot(&key("t0")).expect("slot");
        // A snapshot boundary can be saved before the pump credits its interval.
        slot.note_pending(200);
        write_published_positions(&source).await;
        assert_eq!(slot.recorded(), 200);
        assert_eq!(*store.stored.lock(), 200);
        assert_eq!(source.ack.acknowledged_lsn(), 100);
        source.ack.credit_idle(200);
        publish_idle_positions(&source);
        write_published_positions(&source).await;
        assert_eq!(
            *store.attempts.lock(),
            vec![200],
            "no duplicate save is needed"
        );
        assert_eq!(source.ack.acknowledged_lsn(), 200);
    }

    /// A busy member whose accelerator does not save the position with its data
    /// commits past the recorded position, and the applied-position writer saves
    /// it on its next pass: until that save lands, the slot stays at the recorded
    /// position, so a writer resuming the slot never finds it acknowledged past
    /// where it resumes.
    #[tokio::test]
    async fn busy_ack_waits_for_the_background_position_save() {
        let (source, store) = idle_member_with_fallible_store();
        store.fail.store(false, Ordering::Release);
        source.ack.deliver(&key("t0"), 300);
        SharedLsnCommitter {
            slot: source.ack.slot(&key("t0")).expect("slot"),
            flush_to: 300,
            dataset: "ds0".to_string(),
            source_commit_ts_ms: None,
            watermark_notify: Arc::new(Notify::new()),
            position: None,
        }
        .commit()
        .await
        .expect("commit");
        assert_eq!(source.ack.flush_lsn(), 300, "the member applied to 300");
        assert_eq!(*store.stored.lock(), 100);
        assert_eq!(
            source.ack.acknowledged_lsn(),
            100,
            "the slot waits for the position to be saved"
        );
        write_published_positions(&source).await;
        assert_eq!(*store.stored.lock(), 300);
        assert_eq!(source.ack.acknowledged_lsn(), 300);
    }

    /// The pump's final write at shutdown must not be overtaken by a writer pass
    /// that captured an older position before it (#14523): the runtime's shutdown
    /// drain ends when the pump returns, so a stale save landing after it moves the
    /// recorded position backwards and the next start rebuilds the acceleration.
    #[tokio::test]
    async fn final_position_write_is_not_overtaken_by_an_in_flight_writer_pass() {
        let (source, _probes) = test_source_with_members(0);
        let store = Arc::new(GatedLsnStore::default());
        let member_key = key("t0");
        let (sender, _rx) = member_mailbox(4);
        lock(&source.members).insert(
            member_key.clone(),
            Arc::new(MemberHandle {
                applied_lsn_store: Arc::clone(&store) as Arc<dyn AppliedLsnStore>,
                watermark_notify: Arc::new(Notify::new()),
                dataset_name: "ds0".into(),
                schema: tiny_schema(),
                primary_keys: vec![],
                generated_columns: vec![],
                column_type_oids: HashMap::new(),
                policy: SchemaEvolutionPolicy::Block,
                sender,
                metrics: ReplicationMetricsCollector::new(),
                ready_lag: crate::cdc::DEFAULT_READY_LAG,
                write_back_registry: None,
            }),
        );
        source.ack.register(&member_key, false);
        let slot = source
            .ack
            .slot(&member_key)
            .expect("member slot registered");

        // The background writer captures 100 and parks inside the store.
        slot.note_pending(100);
        let writer = tokio::spawn({
            let source = Arc::clone(&source);
            async move { write_published_positions(&source).await }
        });
        store.entered.notified().await;

        // The pump publishes 200 and runs its final write while the writer is parked.
        slot.note_pending(200);
        let final_write = tokio::spawn({
            let source = Arc::clone(&source);
            async move { write_published_positions(&source).await }
        });
        for _ in 0..16 {
            tokio::task::yield_now().await;
        }
        store.release.notify_one();
        writer.await.expect("writer pass completes");
        final_write.await.expect("final write completes");

        assert_eq!(
            *store.stored.lock(),
            Some(200),
            "the recorded position must be the newest published one, not an older value an in-flight writer pass landed afterwards"
        );
    }
}
