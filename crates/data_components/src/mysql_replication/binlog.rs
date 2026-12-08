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

//! Shared binlog-dump primitives used by the multiplexed pump in
//! [`super::shared`], which is the sole `MySQL` CDC streaming engine.
//!
//! `MySQL`'s `COM_BINLOG_DUMP`/`COM_BINLOG_DUMP_GTID` is server-wide with no
//! server-side table filter, so every `refresh_mode: changes` dataset on a
//! connection is coalesced onto one dump ([`super::shared`]); this module holds
//! the pieces that pump needs and owns no stream loop of its own:
//!
//!   - [`open_binlog_stream`] to start a dump at a file+offset resume or, when
//!     the source is `gtid_mode = ON`, GTID auto-positioning from an executed
//!     set (failover-safe),
//!   - [`buffer_rows_event`] to decode a rows event into a [`TransactionBuffer`],
//!   - [`readiness_heartbeat`] / [`record_watermark`] / [`transaction_commit_ts_ms`] for
//!     lag-based readiness and freshness metrics,
//!   - [`adopt_current_layout`] + [`compute_pk_source_indexes`] for compatible
//!     mid-stream `ALTER` adoption, and [`layout_event_mismatch`] to check an
//!     adopted layout against the row images it will actually decode,
//!   - [`classify_query`] / [`classify_statement`] for the transaction and DDL
//!     boundaries in the event stream.
//!
//! # Ack model
//!
//! `MySQL` keeps no server-side cursor, so the ack is Spice's own persisted
//! [`BinlogPosition`] (plus an executed [`super::GtidSet`] when GTID-positioning),
//! held per member and folded into the shared dump's resume by [`super::shared`].
//! A crash replays at most `checkpoint_interval` of already-applied changes,
//! which the accelerator's PK upsert absorbs idempotently (at-least-once).

use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime};

use arrow::datatypes::{DataType, FieldRef, Schema, SchemaRef};
use arrow_tools::schema_evolution::is_widening_cast;
use bitvec::slice::BitSlice;
use datafusion_table_providers::sql::arrow_sql_gen::mysql::map_column_to_data_type;
use mysql_async::binlog::events::{OptionalMetaExtractor, RowsEventData, TableMapEvent};
use mysql_async::binlog::row::BinlogRow;
use mysql_async::binlog::value::BinlogValue;
use mysql_async::consts::ColumnType;
use mysql_async::{BinlogStream, BinlogStreamRequest, Conn, Value};
use mysql_common::io::ParseBuf;

use super::ColumnTypeChanges;
use super::changes::MemberLayout;
use super::config::{BinlogPosition, ReplicationParams};
use super::gtid::GtidSet;
use super::metrics::MetricsCollector;
use super::rows::{TableMapSignedness, TransactionBuffer, normalize_binlog_value};
use super::setup::TableLayout;
use super::{
    Error, Result, RetypeNotFollowedSnafu, RetypeRefusal, RetypeRefusalReason,
    source_retype_keeps_every_value,
};
use crate::cdc::{ChangeEnvelope, StreamError, build_heartbeat_envelope};

/// Binlog events start at offset 4 (after the magic header); positions below
/// that (fake rotates and heartbeats report 0) are not resumable.
pub(super) const MIN_VALID_EVENT_POS: u64 = 4;

/// Floor, in seconds, for how long the source will hold unread dump data before
/// aborting the connection. Applied to the dump session because the server
/// default is 60s.
///
/// The dump is one-way once started, so the server never waits for us to say
/// anything — `net_write_timeout` fires purely on data we have not read. Every
/// `refresh_mode: changes` dataset on a connection shares one dump, and the
/// pump must-delivers each envelope into a bounded per-dataset channel, so a
/// single dataset whose apply loop stalls (an in-memory-tier spill, for
/// instance) stops the socket being drained for all of them. At the default the
/// source then aborts the dump and every member resumes from its last acked
/// position while already far behind, which deepens lag and invites the next
/// abort.
///
/// 180s clears the worst apply cycle observed on CH-benCHmark SF1000 (~100s)
/// with ~1.8x margin. This is empirical headroom, not a bound: the apply tail
/// is not provably bounded (`cdc_max_coalesced_envelopes`/`_bytes` bound the
/// burst, not how long a spill takes), so a genuinely wedged apply still
/// reaches the timeout — it stays visible as the member send stall warning and
/// its `replication_member_send_stalled_seconds_total` counter.
///
/// A floor rather than an assignment: an operator who already raised
/// `net_write_timeout` past this — the manual workaround for exactly this
/// symptom — must not have it lowered by connecting a newer runtime, so the
/// floor is applied only to a session that inherits something lower.
const DUMP_NET_WRITE_TIMEOUT_SECS: u32 = 180;

/// What the operator loses whenever the dump session keeps a `net_write_timeout`
/// below the floor — carried by the statement that raises it, and by the read
/// that decides whether to raise it.
const NET_WRITE_TIMEOUT_NOT_RAISED: &str = "the source can still abort the shared binlog connection when one dataset's apply loop stalls, delaying changes for every changes-mode dataset on it. Grant the replication user permission to set session variables, or raise the source's `net_write_timeout`. See: https://spiceai.org/docs/components/data-connectors/mysql";

/// What to tell an operator when the floor was not applied to a dump session.
///
/// `reason` says which way it went — the source answered `NULL`, or the read
/// itself failed — because the remedy differs and the consequence does not.
///
/// A function rather than two inline `format!`s so both messages are assertable:
/// this warning is the only account anyone gets of a floor that was skipped, and
/// the two branches drifted apart the moment they were written separately.
fn net_write_timeout_left_alone_warning(connection: &str, reason: &str) -> String {
    format!(
        "Could not raise `net_write_timeout` on the MySQL binlog dump session for '{connection}' ({reason}), so it was left as the source set it: {NET_WRITE_TIMEOUT_NOT_RAISED}"
    )
}

/// Heartbeat interval requested from the source for an idle dump: half the
/// checkpoint interval, at least 500ms.
fn dump_heartbeat_period(checkpoint_interval: Duration) -> Duration {
    (checkpoint_interval / 2).max(Duration::from_millis(500))
}

/// How long a dump may receive nothing, not even a heartbeat, before it is
/// reopened.
///
/// A dump client never writes, so if the source closes the connection during a
/// network partition, or a proxy stops relaying it, the client may never see an
/// error.
fn dump_silence_limit(checkpoint_interval: Duration) -> Duration {
    dump_heartbeat_period(checkpoint_interval)
        .saturating_mul(3)
        .max(Duration::from_secs(10))
}

/// MySQL caps a binlog event at 1 GiB (`max_allowed_packet`,
/// `replica_max_allowed_packet`), which arrives within this limit on a link
/// faster than about 4.3 MiB/s.
const MAX_SILENCE_LIMIT: Duration = Duration::from_secs(240);

/// Decides when a silent dump is reopened.
///
/// An event is read only once it arrives whole, so a large one on a slow link
/// looks like silence. The limit doubles after each reopen that delivered no
/// commit, and returns to its base on the next commit.
pub(super) struct DumpSilence {
    base: Duration,
    limit: Duration,
    since: Option<Instant>,
    committed: bool,
}

impl DumpSilence {
    pub(super) fn new(checkpoint_interval: Duration) -> Self {
        let base = dump_silence_limit(checkpoint_interval);
        Self {
            base,
            limit: base,
            since: None,
            committed: false,
        }
    }

    pub(super) fn on_open(&mut self) {
        self.since = None;
        self.committed = false;
    }

    pub(super) fn on_event(&mut self) {
        self.since = None;
    }

    pub(super) fn on_commit(&mut self) {
        self.committed = true;
        self.limit = self.base;
    }

    /// Records an idle wait that began at `waited_from`. Returns how long the
    /// dump has been silent once that reaches the limit, doubling the limit
    /// first if the dump delivered no commit.
    pub(super) fn expired(&mut self, waited_from: Instant) -> Option<Duration> {
        let silent_for = self.since.get_or_insert(waited_from).elapsed();
        if silent_for < self.limit {
            return None;
        }
        if !self.committed {
            self.limit = self.limit.saturating_mul(2).min(MAX_SILENCE_LIMIT);
        }
        Some(silent_for)
    }
}

/// Bounds opening the dump, so a reconnect during a partition cannot hang.
const DUMP_OPEN_TIMEOUT: Duration = Duration::from_secs(30);

/// One statement issued on the dump connection before `COM_BINLOG_DUMP`.
struct PreDumpStatement {
    sql: String,
    /// What the user loses if the server rejects this statement, when that is
    /// worth saying. The heartbeat spellings are deliberately tried in pairs
    /// and one of them is unknown on any given server version, so those carry
    /// nothing and a rejection stays at debug.
    rejection_warning: Option<&'static str>,
}

/// The session setup a dump connection needs, in the order it is issued.
///
/// `inherited_net_write_timeout` is what this connection already carries, as read
/// by [`inherited_net_write_timeout`], or `None` when the server did not answer
/// with a value.
///
/// Split out from [`open_binlog_stream`] so the statements — in particular
/// which of them address a *user* variable versus a *system* one, and which
/// values they assign — are assertable without a `MySQL` server.
fn pre_dump_session_statements(
    checkpoint_interval: Duration,
    inherited_net_write_timeout: Option<u32>,
) -> Vec<PreDumpStatement> {
    // The session variable is in nanoseconds; MySQL 8.4 renamed the
    // replica-facing vocabulary, so set both spellings (unknown user variables
    // are inert).
    let heartbeat_nanos = dump_heartbeat_period(checkpoint_interval)
        .as_nanos()
        .min(u128::from(u64::MAX));
    // Two separate statements: if a server rejects one spelling, the other
    // must still take effect (a combined statement fails atomically).
    let mut statements: Vec<PreDumpStatement> =
        ["master_heartbeat_period", "source_heartbeat_period"]
            .into_iter()
            .map(|var| PreDumpStatement {
                sql: format!("SET @{var} = {heartbeat_nanos}"),
                rejection_warning: None,
            })
            .collect();
    // [`open_binlog_stream`] warns when the inherited value could not be read.
    if let Some(sql) =
        net_write_timeout_floor_statement(inherited_net_write_timeout, DUMP_NET_WRITE_TIMEOUT_SECS)
    {
        statements.push(PreDumpStatement {
            sql,
            rejection_warning: Some(NET_WRITE_TIMEOUT_NOT_RAISED),
        });
    }
    statements
}

/// The statement that raises a session's `net_write_timeout` to `floor`, or
/// `None` when nothing may be assigned to it.
///
/// `net_write_timeout` is a system variable, so it needs the `SESSION` form —
/// the `SET @net_write_timeout` spelling the heartbeats use would define an
/// unrelated user variable and leave the server default in place. Its value has
/// to be an integer literal: `MySQL` 8.x answers a function expression there
/// with `ER_WRONG_TYPE_FOR_VAR` (1232) and keeps the inherited value, so the
/// floor is resolved against the value read from the connection rather than by
/// a server-side `GREATEST`.
///
/// Nothing is issued for a session already at or above the floor — there is
/// nothing to raise — and nothing is issued when the inherited value could not
/// be read, since assigning the floor blind is what would clamp an operator's
/// higher setting down.
pub(super) fn net_write_timeout_floor_statement(
    inherited_net_write_timeout: Option<u32>,
    floor: u32,
) -> Option<String> {
    inherited_net_write_timeout
        .is_some_and(|inherited| inherited < floor)
        .then(|| format!("SET SESSION net_write_timeout = {floor}"))
}

/// The `net_write_timeout`, in seconds, this connection has inherited.
///
/// Read on the connection because the floor cannot be resolved server-side: see
/// [`net_write_timeout_floor_statement`] for why the assignment has to be a
/// literal.
///
/// `Ok(None)` is a server that answered with SQL `NULL`, which is a different
/// thing from a read that failed and leads to the same floor being skipped for a
/// different reason — so the error is returned rather than flattened into the
/// `None`, and the caller says which one happened. Typed as `Option<u32>`
/// internally so a `NULL` answer decodes instead of panicking in `FromRow`.
pub(super) async fn inherited_net_write_timeout(
    conn: &mut Conn,
) -> std::result::Result<Option<u32>, mysql_async::Error> {
    Ok(
        mysql_async::prelude::Queryable::query_first::<Option<u32>, _>(
            conn,
            "SELECT @@SESSION.net_write_timeout",
        )
        .await?
        .flatten(),
    )
}

/// `connection` is the shared source's `host:port` label, not a dataset: one dump
/// serves every `refresh_mode: changes` dataset on the source, so anything this
/// function reports is about the connection they share.
pub(super) async fn open_binlog_stream(
    params: &ReplicationParams,
    resume: &BinlogPosition,
    connection: &str,
    use_gtid: bool,
    gtid: &GtidSet,
) -> std::result::Result<BinlogStream, mysql_async::Error> {
    let open = open_dump(params, resume, connection, use_gtid, gtid);
    tokio::time::timeout(DUMP_OPEN_TIMEOUT, open)
        .await
        .unwrap_or_else(|_| {
            // An I/O error, so the open is retried as transient.
            Err(mysql_async::Error::Io(mysql_async::IoError::Io(
                std::io::Error::new(
                    std::io::ErrorKind::TimedOut,
                    format!("no answer within {}s", DUMP_OPEN_TIMEOUT.as_secs()),
                ),
            )))
        })
}

async fn open_dump(
    params: &ReplicationParams,
    resume: &BinlogPosition,
    connection: &str,
    use_gtid: bool,
    gtid: &GtidSet,
) -> std::result::Result<BinlogStream, mysql_async::Error> {
    let mut conn = Conn::new(params.opts.clone()).await?;

    let inherited_timeout = match inherited_net_write_timeout(&mut conn).await {
        Ok(Some(inherited)) => Some(inherited),
        Ok(None) => {
            tracing::warn!(
                connection = %connection,
                "{}",
                net_write_timeout_left_alone_warning(connection, "the source answered NULL")
            );
            None
        }
        Err(e) => {
            tracing::warn!(
                connection = %connection,
                error = %e,
                "{}",
                net_write_timeout_left_alone_warning(connection, &format!("the read failed: {e}"))
            );
            None
        }
    };

    for PreDumpStatement {
        sql,
        rejection_warning,
    } in pre_dump_session_statements(params.checkpoint_interval, inherited_timeout)
    {
        if let Err(e) = mysql_async::prelude::Queryable::query_drop(&mut conn, sql.as_str()).await {
            match rejection_warning {
                Some(consequence) => {
                    tracing::warn!(connection = %connection, statement = %sql, error = %e, "Failed to configure the MySQL binlog dump session for '{connection}': {consequence}");
                }
                None => {
                    tracing::debug!(connection = %connection, statement = %sql, error = %e, "failed to set a binlog dump session variable");
                }
            }
        }
    }

    if use_gtid {
        // GTID auto-positioning: the server computes the start point from the
        // executed set (everything NOT in it is sent), so no filename/offset is
        // needed. This is what survives a failover — the set is
        // server-independent. An executed set that can't be represented on the
        // wire fails loudly rather than silently under-reporting.
        let gtid_set = gtid
            .to_sids()
            .map_err(|e| mysql_async::Error::Other(e.into()))?;
        conn.get_binlog_stream(
            BinlogStreamRequest::new(params.server_id)
                .with_gtid()
                .with_gtid_set(gtid_set),
        )
        .await
    } else {
        let pos_u32 = u32::try_from(resume.pos).unwrap_or(u32::MAX);
        conn.get_binlog_stream(
            BinlogStreamRequest::new(params.server_id)
                .with_filename(resume.file.as_bytes())
                .with_pos(u64::from(pos_u32)),
        )
        .await
    }
}

/// Decode a rows event for the subscribed table into the transaction buffer.
pub fn buffer_rows_event(
    rows_data: &RowsEventData<'_>,
    tme: &TableMapEvent<'_>,
    layout: &TableLayout,
    pk_source_indexes: &[usize],
    buffer: &mut TransactionBuffer,
    metrics: &MetricsCollector,
) -> Result<()> {
    #[derive(Clone, Copy)]
    enum RowOp {
        Insert,
        Update,
        Delete,
    }
    let op = match rows_data {
        RowsEventData::WriteRowsEvent(_) | RowsEventData::WriteRowsEventV1(_) => RowOp::Insert,
        RowsEventData::UpdateRowsEvent(_) | RowsEventData::UpdateRowsEventV1(_) => RowOp::Update,
        RowsEventData::DeleteRowsEvent(_) | RowsEventData::DeleteRowsEventV1(_) => RowOp::Delete,
        RowsEventData::PartialUpdateRowsEvent(_) => {
            return Err(Error::Decode {
                message: "partial-JSON row images are not supported. Set \
                          `binlog_row_value_options = ''` on the source server."
                    .to_string(),
            });
        }
    };

    // A table map whose optional metadata does not parse is treated as marking
    // signedness, so no value is reinterpreted on a guess.
    let signedness = OptionalMetaExtractor::new(tme.iter_optional_meta())
        .map_or(TableMapSignedness::Present, |extractor| {
            table_map_signedness(&extractor)
        });
    // `RowsEventData::rows` unifies the V1/V2 event variants.
    for row in rows_data.rows(tme) {
        let (before, after) = row.map_err(row_io_error)?;
        match op {
            RowOp::Insert => {
                let after = required_image(after, "write", "after")?;
                buffer.push_insert(binlog_row_to_values(after, layout, signedness)?);
                metrics.inc_insert();
            }
            RowOp::Update => {
                let before = required_image(before, "update", "before")?;
                let after = required_image(after, "update", "after")?;
                buffer.push_update(
                    pk_source_indexes,
                    binlog_row_to_values(before, layout, signedness)?,
                    binlog_row_to_values(after, layout, signedness)?,
                );
                metrics.inc_update();
            }
            RowOp::Delete => {
                let before = required_image(before, "delete", "before")?;
                buffer.push_delete(binlog_row_to_values(before, layout, signedness)?);
                metrics.inc_delete();
            }
        }
    }
    Ok(())
}

/// Per-table row-image decoder prepared from a `TableMapEvent`.
///
/// It stores the column types, per-column metadata, and signedness needed to
/// parse row values without rebuilding that metadata for every row image.
/// Values still route through [`normalize_binlog_value`], so this path keeps
/// the same value normalization as [`buffer_rows_event`].
///
/// `pub` (not `pub(super)`) so `benches/mysql_binlog_replay.rs` can exercise
/// this exact decoder against the walk.
pub struct TableMapRowDecoder {
    /// Per source column: (binlog type, owned column metadata, unsigned).
    cols: Vec<(ColumnType, Vec<u8>, bool)>,
    signedness: TableMapSignedness,
}

impl TableMapRowDecoder {
    /// Build from the route's `TableMapEvent`. Fails when the optional
    /// metadata does not parse or a column type is absent; callers can fall
    /// back to the [`buffer_rows_event`] walk for the same table map.
    pub fn try_new(tme: &TableMapEvent<'_>) -> Result<Self> {
        let decode_err = |message: String| Error::Decode { message };
        let extractor = OptionalMetaExtractor::new(tme.iter_optional_meta())
            .map_err(|e| decode_err(format!("table-map optional metadata: {e}")))?;
        let mut signedness = extractor.iter_signedness();
        let table_signedness = table_map_signedness(&extractor);
        let n = usize::try_from(tme.columns_count())
            .map_err(|_| decode_err("column count exceeds usize".to_string()))?;
        let mut cols = Vec::with_capacity(n);
        for i in 0..n {
            let ty = tme
                .get_column_type(i)
                .map_err(|e| decode_err(format!("column #{i} type: {e}")))?
                .ok_or_else(|| decode_err(format!("column #{i} type missing")))?;
            let meta = tme.get_column_metadata(i).unwrap_or(&[]).to_vec();
            let unsigned = ty
                .is_numeric_type()
                .then(|| signedness.next())
                .flatten()
                .unwrap_or_default();
            cols.push((ty, meta, unsigned));
        }
        Ok(Self {
            cols,
            signedness: table_signedness,
        })
    }

    /// Decode one row image off `buf`. Spice requires `binlog_row_image = FULL`
    /// (enforced the same way the walk does: a missing column is a decode
    /// error), so `included` must cover every column.
    fn decode_image<'a>(
        &'a self,
        buf: &mut ParseBuf<'a>,
        included: &BitSlice<u8>,
        layout: &TableLayout,
    ) -> Result<Vec<Value>> {
        let num_included = included.count_ones();
        if num_included != self.cols.len() {
            return Err(Error::Decode {
                message: format!(
                    "row image carries {num_included} of {} columns. Spice requires \
                     `binlog_row_image = FULL` — a writer session overrode it.",
                    self.cols.len()
                ),
            });
        }
        let bitmap_bytes = num_included.div_ceil(8);
        let bitmap_buf: &[u8] = buf.parse(bitmap_bytes).map_err(|e| Error::Decode {
            message: format!("row null bitmap: {e}"),
        })?;
        let null_bitmap: &BitSlice<u8> = BitSlice::from_slice(bitmap_buf);
        let mut out = Vec::with_capacity(self.cols.len());
        for (idx, (ty, meta, unsigned)) in self.cols.iter().enumerate() {
            let column = layout.columns.get(idx).ok_or_else(|| Error::Decode {
                message: format!(
                    "row image has more columns than the validated layout ({})",
                    layout.columns.len()
                ),
            })?;
            let value: BinlogValue<'_> =
                if null_bitmap.get(idx).as_deref().copied().unwrap_or_default() {
                    BinlogValue::Value(Value::NULL)
                } else {
                    buf.parse((*ty, meta.as_slice(), *unsigned, false))
                        .map_err(|e| Error::Decode {
                            message: format!("column #{idx} (`{}`) value parse: {e}", column.name),
                        })?
                };
            out.push(normalize_binlog_value(column, value, self.signedness)?);
        }
        Ok(out)
    }
}

/// [`buffer_rows_event`] on the fast decode path: same op classification,
/// buffering, and metrics, with the per-row images parsed by the cached
/// [`TableMapRowDecoder`] instead of `mysql_common`'s per-image metadata rebuild.
pub fn buffer_rows_event_fast(
    rows_data: &RowsEventData<'_>,
    decoder: &TableMapRowDecoder,
    layout: &TableLayout,
    pk_source_indexes: &[usize],
    buffer: &mut TransactionBuffer,
    metrics: &MetricsCollector,
) -> Result<()> {
    enum FastOp {
        Insert,
        Update,
        Delete,
    }
    if layout.columns.len() != decoder.cols.len() {
        return Err(Error::Decode {
            message: format!(
                "row image has {} columns but the validated layout has {} — the source \
                 table was altered. Restart the dataset to re-validate the schema.",
                decoder.cols.len(),
                layout.columns.len()
            ),
        });
    }
    let op = match rows_data {
        RowsEventData::WriteRowsEvent(_) | RowsEventData::WriteRowsEventV1(_) => FastOp::Insert,
        RowsEventData::UpdateRowsEvent(_) | RowsEventData::UpdateRowsEventV1(_) => FastOp::Update,
        RowsEventData::DeleteRowsEvent(_) | RowsEventData::DeleteRowsEventV1(_) => FastOp::Delete,
        RowsEventData::PartialUpdateRowsEvent(_) => {
            return Err(Error::Decode {
                message: "partial-JSON row images are not supported. Set \
                          `binlog_row_value_options = ''` on the source server."
                    .to_string(),
            });
        }
    };
    let before_cols = rows_data.columns_before_image();
    let after_cols = rows_data.columns_after_image();
    let mut buf = ParseBuf(rows_data.rows_data());
    while !buf.0.is_empty() {
        let before = before_cols
            .map(|included| decoder.decode_image(&mut buf, included, layout))
            .transpose()?;
        let after = after_cols
            .map(|included| decoder.decode_image(&mut buf, included, layout))
            .transpose()?;
        match op {
            FastOp::Insert => {
                let after = after.ok_or_else(|| Error::Decode {
                    message: "write event is missing its after row image".to_string(),
                })?;
                buffer.push_insert(after);
                metrics.inc_insert();
            }
            FastOp::Update => {
                let before = before.ok_or_else(|| Error::Decode {
                    message: "update event is missing its before row image".to_string(),
                })?;
                let after = after.ok_or_else(|| Error::Decode {
                    message: "update event is missing its after row image".to_string(),
                })?;
                buffer.push_update(pk_source_indexes, before, after);
                metrics.inc_update();
            }
            FastOp::Delete => {
                let before = before.ok_or_else(|| Error::Decode {
                    message: "delete event is missing its before row image".to_string(),
                })?;
                buffer.push_delete(before);
                metrics.inc_delete();
            }
        }
    }
    Ok(())
}

#[expect(
    clippy::needless_pass_by_value,
    reason = "used as a function pointer in map_err; taking by reference would require a closure at every call site"
)]
fn row_io_error(e: std::io::Error) -> Error {
    Error::Decode {
        message: format!("row image parse: {e}"),
    }
}

fn required_image(image: Option<BinlogRow>, op: &str, side: &str) -> Result<BinlogRow> {
    image.ok_or_else(|| Error::Decode {
        message: format!("{op} event is missing its {side} row image"),
    })
}

/// Whether the table map's optional metadata marks numeric columns signed or
/// unsigned. A table without numeric columns has nothing to mark.
fn table_map_signedness(extractor: &OptionalMetaExtractor<'_>) -> TableMapSignedness {
    if extractor.iter_signedness().next().is_some() {
        TableMapSignedness::Present
    } else {
        TableMapSignedness::Absent
    }
}

/// Convert a full binlog row image into per-source-column [`Value`]s.
fn binlog_row_to_values(
    mut row: BinlogRow,
    layout: &TableLayout,
    signedness: TableMapSignedness,
) -> Result<Vec<Value>> {
    if row.len() != layout.columns.len() {
        return Err(Error::Decode {
            message: format!(
                "row image has {} columns but the validated layout has {} — the source \
                 table was altered. Restart the dataset to re-validate the schema.",
                row.len(),
                layout.columns.len()
            ),
        });
    }
    (0..row.len())
        .map(|idx| {
            let value = row.take(idx).ok_or_else(|| Error::Decode {
                message: format!(
                    "column #{idx} (`{}`) is absent from the row image. Spice requires \
                     `binlog_row_image = FULL` — a writer session overrode it.",
                    layout.columns[idx].name
                ),
            })?;
            normalize_binlog_value(&layout.columns[idx], value, signedness)
        })
        .collect()
}

/// Build an idle readiness heartbeat: a zero-row envelope stamped with a
/// source-attested clock (`source_now_ms`), flagged Ready when that clock is
/// within `ready_lag` of now. Emitted only when the stream has caught up to the
/// source head, so it never marks a still-behind dataset Ready.
pub(super) fn readiness_heartbeat(
    schema: &SchemaRef,
    source_now_ms: i64,
    ready_lag: Duration,
    dataset_name: &str,
) -> std::result::Result<ChangeEnvelope, StreamError> {
    let is_ready = crate::cdc::source_commit_within_ready_lag(Some(source_now_ms), ready_lag);
    // Log the idle heartbeat so lag-based readiness can be verified from the logs
    // (target spice_cdc::heartbeat). Covers both call sites of this helper.
    let lag_ms = crate::cdc::replication_lag_ms(Some(source_now_ms));
    tracing::debug!(
        target: "spice_cdc::heartbeat",
        connector = "mysql",
        dataset = %dataset_name,
        source_commit_ts_ms = source_now_ms,
        is_dataset_ready = is_ready,
        lag_ms = ?lag_ms,
        "CDC idle heartbeat emitted"
    );
    build_heartbeat_envelope(schema, Some(source_now_ms), is_ready).map_err(|e| {
        StreamError::External(format!(
            "heartbeat envelope build failed for {dataset_name}: {e}"
        ))
    })
}

pub(super) fn record_watermark(metrics: &MetricsCollector, commit_ts_ms: Option<i64>) {
    if let Some(ms) = commit_ts_ms
        .and_then(|ms| u64::try_from(ms).ok())
        .filter(|&ms| ms > 0)
    {
        metrics.record_commit_watermark(SystemTime::UNIX_EPOCH + Duration::from_millis(ms));
    }
}

/// The commit time of a transaction, in milliseconds since the epoch: its GTID event's
/// commit time when the server wrote one, else its event header's.
///
/// `MySQL` 8.0.1 and later write the commit time, in microseconds, into every
/// transaction's GTID event, anonymous or not. An event header carries whole seconds
/// only, so a commit time read from one is up to a second old; it is the fallback for a
/// server that writes no commit time, such as `MariaDB`.
pub(super) fn transaction_commit_ts_ms(
    immediate_commit_ts_ms: Option<i64>,
    event_timestamp: u32,
) -> Option<i64> {
    immediate_commit_ts_ms.or_else(|| commit_ts_ms(event_timestamp))
}

/// A GTID event's `immediate_commit_timestamp`, in microseconds since the epoch, as
/// milliseconds; `None` when the server wrote none, which it records as zero.
pub(super) fn immediate_commit_ts_ms(immediate_commit_timestamp_us: u64) -> Option<i64> {
    if immediate_commit_timestamp_us == 0 {
        return None;
    }
    i64::try_from(immediate_commit_timestamp_us / 1000).ok()
}

fn commit_ts_ms(event_timestamp: u32) -> Option<i64> {
    (event_timestamp > 0).then(|| i64::from(event_timestamp) * 1000)
}

/// Source row-image indexes of the declared primary keys, for PK-change
/// detection on UPDATE. `column_map` is dataset-field-indexed, so PK names
/// map through the dataset schema.
pub(super) fn compute_pk_source_indexes(
    schema: &SchemaRef,
    primary_keys: &[String],
    column_map: &[usize],
) -> Vec<usize> {
    primary_keys
        .iter()
        .filter_map(|pk| {
            schema
                .fields()
                .iter()
                .position(|f| f.name() == pk)
                .and_then(|field_idx| column_map.get(field_idx).copied())
        })
        .collect()
}

/// The re-validated positional mappings adopted after a source DDL.
#[derive(Clone)]
pub(super) struct AdoptedLayout {
    pub(super) layout: TableLayout,
    pub(super) column_map: Vec<usize>,
    pub(super) pk_source_indexes: Vec<usize>,
    /// The schema the member's change batches are built with from here on, when
    /// the member widens column types and a column's source type widened
    /// losslessly (see [`widen_to_source_types`]); `None` when every column keeps
    /// its type.
    pub(super) widened_schema: Option<SchemaRef>,
}

/// Re-fetch the source table's layout and reconcile it against the dataset
/// schema. Succeeds when every dataset column still exists on the source —
/// values keep decoding by name at their new positions. Source columns the
/// dataset doesn't declare (including ones a DDL just added) are not
/// replicated; newly-appeared ones are warned about, mirroring the Postgres
/// connector's block-mode behavior for compatible relation changes.
pub(super) async fn adopt_current_layout(
    params: &ReplicationParams,
    database: &str,
    table: &str,
    old: &MemberLayout,
    primary_keys: &[String],
    dataset_name: &str,
    column_type_changes: ColumnTypeChanges,
) -> Result<AdoptedLayout> {
    let schema = old.change_schemas.dataset();
    let old_layout = &old.layout;
    let mut conn = super::setup::connect(params).await?;
    let layout = super::setup::fetch_table_layout(&mut conn, database, table).await?;
    if let Err(e) = conn.disconnect().await {
        tracing::debug!(dataset = %dataset_name, error = %e, "layout refetch disconnect");
    }

    let column_map = layout.column_map(schema, database, table)?;
    if let Some(refusal) = lossy_retype(schema, old_layout, &layout, &column_map) {
        return RetypeNotFollowedSnafu { refusal }.fail();
    }
    let widened_schema = match column_type_changes {
        ColumnTypeChanges::Keep => None,
        ColumnTypeChanges::Widen => {
            widen_to_source_types(schema, &layout, &column_map, primary_keys)
        }
    };
    if let Some(refusal) = unfollowable_retype(
        widened_schema.as_ref().unwrap_or(schema),
        old_layout,
        &layout,
        &column_map,
    ) {
        return RetypeNotFollowedSnafu { refusal }.fail();
    }
    let pk_source_indexes = compute_pk_source_indexes(schema, primary_keys, &column_map);

    let old_names: std::collections::HashSet<&str> =
        old_layout.columns.iter().map(|c| c.name.as_str()).collect();
    let added: Vec<&str> = layout
        .columns
        .iter()
        .map(|c| c.name.as_str())
        .filter(|name| !old_names.contains(name))
        .collect();
    if added.is_empty() {
        tracing::info!(
            dataset = %dataset_name,
            columns = layout.columns.len(),
            "adopted the source table's new layout; all dataset columns still map"
        );
    } else {
        tracing::warn!(
            dataset = %dataset_name,
            columns = ?added,
            "source table {database}.{table} gained columns whose values are not \
             replicated. Add them to the dataset schema (and restart) to capture them"
        );
    }

    Ok(AdoptedLayout {
        layout,
        column_map,
        pk_source_indexes,
        widened_schema,
    })
}

/// The Arrow type the `MySQL` table provider infers for a numeric
/// `information_schema.COLUMNS.COLUMN_TYPE`, or `None` for any other type, so a
/// type adopted mid-stream is the type a restart would register.
fn numeric_arrow_type(column_type: &str) -> Option<DataType> {
    let lower = column_type.trim().to_ascii_lowercase();
    let wire_type = match type_base_name(&lower).as_str() {
        "tinyint" => ColumnType::MYSQL_TYPE_TINY,
        "smallint" => ColumnType::MYSQL_TYPE_SHORT,
        "mediumint" => ColumnType::MYSQL_TYPE_INT24,
        "int" | "integer" => ColumnType::MYSQL_TYPE_LONG,
        "bigint" => ColumnType::MYSQL_TYPE_LONGLONG,
        "float" => ColumnType::MYSQL_TYPE_FLOAT,
        "double" => ColumnType::MYSQL_TYPE_DOUBLE,
        "decimal" | "numeric" => ColumnType::MYSQL_TYPE_NEWDECIMAL,
        _ => return None,
    };
    let (precision, scale) = if wire_type == ColumnType::MYSQL_TYPE_NEWDECIMAL {
        let (precision, scale) = decimal_precision_and_scale(&lower)?;
        (Some(precision), Some(scale))
    } else {
        (None, None)
    };
    map_column_to_data_type(
        wire_type,
        false,
        false,
        lower.contains("unsigned"),
        false,
        precision,
        scale,
    )
}

/// `(precision, scale)` of a `decimal(p[,s])` column type. `MySQL` always
/// reports both in `COLUMN_TYPE`; a bare `decimal` is `decimal(10,0)`.
pub(super) fn decimal_precision_and_scale(column_type: &str) -> Option<(u8, i8)> {
    let Some(open) = column_type.find('(') else {
        return Some((10, 0));
    };
    let close = column_type[open..].find(')')? + open;
    let mut parts = column_type[open + 1..close].split(',').map(str::trim);
    let precision = parts.next()?.parse().ok()?;
    let scale = parts.next().map_or(Some(0), |s| s.parse().ok())?;
    Some((precision, scale))
}

/// The lowercase type name a `COLUMN_TYPE` starts with (`int` for
/// `int(11) unsigned`).
pub(super) fn type_base_name(column_type: &str) -> String {
    column_type
        .chars()
        .take_while(char::is_ascii_alphabetic)
        .collect::<String>()
        .to_ascii_lowercase()
}

/// Why a replicated column's new source type cannot be followed, or `None`
/// when every replicated column's new type holds each value of its old one.
///
/// An `ALTER` that changes a column to a type that does not hold every value of
/// its old one (`BIGINT` to `DOUBLE`, `DOUBLE` to `INT`) rewrites the stored
/// values in place, with no row event: `9007199254740993` becomes
/// `9007199254740992`. The acceleration still holds the old values, and no
/// later change can repair a row it does not touch; on a key column, a change
/// matched by a rewritten key misses the row the acceleration holds.
///
/// The old and new types are both the source's, and are compared by the values
/// each holds ([`source_retype_keeps_every_value`]), never by the Arrow types
/// they map to: a dataset whose `columns` declare their own types is judged by
/// what the `ALTER` did to the source, and `DECIMAL(18,0)` to `BIGINT` loses
/// nothing though no Arrow widening turns a decimal into an integer.
fn lossy_retype(
    schema: &SchemaRef,
    old_layout: &TableLayout,
    layout: &TableLayout,
    column_map: &[usize],
) -> Option<RetypeRefusal> {
    schema
        .fields()
        .iter()
        .zip(column_map)
        .find_map(|(field, &source_index)| {
            let column = layout.columns.get(source_index)?;
            let old_column = old_layout.columns.iter().find(|c| c.name == column.name)?;
            (source_retype_keeps_every_value(&old_column.column_type, &column.column_type)
                == Some(false))
            .then(|| {
                RetypeRefusal::new(
                    field.name(),
                    &old_column.column_type,
                    &column.column_type,
                    RetypeRefusalReason::SourceRewroteValues,
                )
            })
        })
}

/// Why a replicated column's new source type, though it loses no stored value,
/// cannot be followed by the member's change batches, or `None` when every
/// retyped column can be. `schema` is the one the batches are built with after
/// adoption: the dataset schema, or its widening under `sync_all_columns`.
///
/// - An integer column that becomes a `DECIMAL` with a scale keeps its integer
///   type, since no accelerator widens an integer to a decimal, so the first
///   fractional value the source sends would fail to decode. A scale of `0`
///   holds only integers, which decode exactly into the integer type. The
///   column's built type counts as well as its old source type: one followed
///   from `INT` to `DECIMAL(10,0)` is still built as an integer, so a scale its
///   `DECIMAL` gains later is refused too.
/// - A column still built as `Float32` (under `block`, or a primary key under
///   `sync_all_columns`) whose source is no longer `FLOAT` would have its new
///   values rounded to `f32` with nothing to say so.
/// - A column still built as an unsigned integer whose source becomes a
///   `DECIMAL` receives each value as decimal text, which the unsigned decode
///   reads as the raw bytes of a `BIT` value: `42` would be stored as `13362`.
fn unfollowable_retype(
    schema: &SchemaRef,
    old_layout: &TableLayout,
    layout: &TableLayout,
    column_map: &[usize],
) -> Option<RetypeRefusal> {
    schema
        .fields()
        .iter()
        .zip(column_map)
        .find_map(|(field, &source_index)| {
            let column = layout.columns.get(source_index)?;
            let old_column = old_layout.columns.iter().find(|c| c.name == column.name)?;
            let from = numeric_arrow_type(&old_column.column_type)?;
            let to = numeric_arrow_type(&column.column_type)?;
            if from == to {
                return None;
            }
            let reason = if (from.is_integer() || field.data_type().is_integer())
                && matches!(
                    to,
                    DataType::Decimal128(_, scale) | DataType::Decimal256(_, scale) if scale > 0
                ) {
                RetypeRefusalReason::FractionIntoInteger
            } else if *field.data_type() == DataType::Float32 {
                RetypeRefusalReason::StaysFloat32
            } else if field.data_type().is_unsigned_integer()
                && matches!(to, DataType::Decimal128(..) | DataType::Decimal256(..))
            {
                RetypeRefusalReason::DecimalIntoUnsignedInteger
            } else {
                return None;
            };
            Some(RetypeRefusal::new(
                field.name(),
                &old_column.column_type,
                &column.column_type,
                reason,
            ))
        })
}

/// `schema` with each column whose source type is now a lossless widening of
/// its current type (`INT` to `DOUBLE`, `DECIMAL(10,2)` to `DECIMAL(12,2)`)
/// retyped to the source's type, so the values the source now sends decode
/// as what they are and reach `on_schema_change` as a schema change, rather
/// than failing to decode as the old type.
///
/// Primary-key columns keep their type: a key's typed encoding must not change
/// under the rows already stored by it. Any other change keeps the current type
/// too, and a value that type cannot hold fails to decode.
fn widen_to_source_types(
    schema: &SchemaRef,
    layout: &TableLayout,
    column_map: &[usize],
    primary_keys: &[String],
) -> Option<SchemaRef> {
    let mut changed = false;
    let fields: Vec<FieldRef> = schema
        .fields()
        .iter()
        .zip(column_map)
        .map(|(field, &source_index)| {
            let widened = layout
                .columns
                .get(source_index)
                .filter(|_| !primary_keys.iter().any(|pk| pk == field.name()))
                .and_then(|column| numeric_arrow_type(&column.column_type))
                .filter(|to| is_widening_cast(field.data_type(), to));
            match widened {
                Some(to) => {
                    changed = true;
                    Arc::new(field.as_ref().clone().with_data_type(to))
                }
                None => Arc::clone(field),
            }
        })
        .collect();
    changed.then(|| Arc::new(Schema::new_with_metadata(fields, schema.metadata().clone())))
}

/// A coarse binlog column-type class, used to compare a layout fetched from
/// `information_schema` against the column types a `TableMap` event carries.
///
/// Deliberately coarse: families whose wire type depends on the server version
/// or the column's charset/metadata are collapsed into one class (or left
/// unmapped entirely) so that a class *disagreement* is always a real
/// disagreement. See [`source_type_class`] for what is intentionally omitted —
/// this comparison gates every decode, so a false positive would break a
/// healthy stream, which is strictly worse than the rare scramble it detects.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum BinlogTypeClass {
    Int8,
    Int16,
    Int24,
    Int32,
    Int64,
    Float,
    Double,
    Decimal,
    Date,
    Year,
    Bit,
    Json,
    Geometry,
    /// `CHAR` / `VARCHAR` / `BINARY` / `VARBINARY` / `ENUM` / `SET`. One class
    /// because the wire type within this family depends on charset and on the
    /// `MYSQL_TYPE_STRING` metadata that encodes the real type.
    StringLike,
}

/// Classify an `information_schema.COLUMNS.COLUMN_TYPE` string, or `None` when
/// the binlog wire type is not pinned by the declared type alone.
///
/// Unmapped on purpose: `DATETIME` / `TIMESTAMP` / `TIME` (`*2` variants since
/// 5.6), `TEXT` / `BLOB` (all sent as `MYSQL_TYPE_BLOB`, distinguished only by
/// a length byte in the metadata), and `REAL` (`REAL_AS_FLOAT` `sql_mode`).
fn source_type_class(column_type: &str) -> Option<BinlogTypeClass> {
    match type_base_name(column_type).as_str() {
        "tinyint" => Some(BinlogTypeClass::Int8),
        "smallint" => Some(BinlogTypeClass::Int16),
        "mediumint" => Some(BinlogTypeClass::Int24),
        "int" | "integer" => Some(BinlogTypeClass::Int32),
        "bigint" => Some(BinlogTypeClass::Int64),
        "float" => Some(BinlogTypeClass::Float),
        "double" => Some(BinlogTypeClass::Double),
        "decimal" | "numeric" => Some(BinlogTypeClass::Decimal),
        "date" => Some(BinlogTypeClass::Date),
        "year" => Some(BinlogTypeClass::Year),
        "bit" => Some(BinlogTypeClass::Bit),
        "json" => Some(BinlogTypeClass::Json),
        "geometry" | "point" | "linestring" | "polygon" | "multipoint" | "multilinestring"
        | "multipolygon" | "geomcollection" | "geometrycollection" => {
            Some(BinlogTypeClass::Geometry)
        }
        "char" | "varchar" | "binary" | "varbinary" | "enum" | "set" => {
            Some(BinlogTypeClass::StringLike)
        }
        _ => None,
    }
}

/// Classify a `TableMap` column type, or `None` when it carries no usable
/// signal (see [`source_type_class`] for the omissions this mirrors).
fn event_type_class(column_type: ColumnType) -> Option<BinlogTypeClass> {
    match column_type {
        ColumnType::MYSQL_TYPE_TINY => Some(BinlogTypeClass::Int8),
        ColumnType::MYSQL_TYPE_SHORT => Some(BinlogTypeClass::Int16),
        ColumnType::MYSQL_TYPE_INT24 => Some(BinlogTypeClass::Int24),
        ColumnType::MYSQL_TYPE_LONG => Some(BinlogTypeClass::Int32),
        ColumnType::MYSQL_TYPE_LONGLONG => Some(BinlogTypeClass::Int64),
        ColumnType::MYSQL_TYPE_FLOAT => Some(BinlogTypeClass::Float),
        ColumnType::MYSQL_TYPE_DOUBLE => Some(BinlogTypeClass::Double),
        ColumnType::MYSQL_TYPE_NEWDECIMAL | ColumnType::MYSQL_TYPE_DECIMAL => {
            Some(BinlogTypeClass::Decimal)
        }
        ColumnType::MYSQL_TYPE_DATE | ColumnType::MYSQL_TYPE_NEWDATE => Some(BinlogTypeClass::Date),
        ColumnType::MYSQL_TYPE_YEAR => Some(BinlogTypeClass::Year),
        ColumnType::MYSQL_TYPE_BIT => Some(BinlogTypeClass::Bit),
        ColumnType::MYSQL_TYPE_JSON => Some(BinlogTypeClass::Json),
        ColumnType::MYSQL_TYPE_GEOMETRY => Some(BinlogTypeClass::Geometry),
        ColumnType::MYSQL_TYPE_VARCHAR
        | ColumnType::MYSQL_TYPE_VAR_STRING
        | ColumnType::MYSQL_TYPE_STRING
        | ColumnType::MYSQL_TYPE_ENUM
        | ColumnType::MYSQL_TYPE_SET => Some(BinlogTypeClass::StringLike),
        _ => None,
    }
}

/// A column position where the in-memory layout disagrees with the row images
/// the `TableMap` event describes.
#[derive(Debug, PartialEq, Eq)]
pub(super) struct LayoutEventMismatch {
    pub(super) ordinal: usize,
    pub(super) column: String,
    pub(super) source_type: String,
}

/// Check the layout that will decode this table's row images against the
/// column types the `TableMap` event itself carries.
///
/// [`adopt_current_layout`] re-reads `information_schema`, which reports the
/// table's shape *now* — not its shape at the event being decoded. Under
/// replication lag the source can apply a second, same-column-count `ALTER`
/// (a reorder or a rename swap) before Spice reaches the first one, so the
/// adopted layout maps ordinals that the row images in flight do not use, and
/// values land in the wrong columns with nothing to fail on. The `TableMap`
/// event is the one description of the row image that travels *with* it, so it
/// is the authority here.
///
/// Returns the first position whose class disagrees, or `None` when the layout
/// is consistent with the event (including when nothing could be compared
/// confidently).
pub(super) fn layout_event_mismatch(
    layout: &TableLayout,
    tme: &TableMapEvent<'_>,
) -> Option<LayoutEventMismatch> {
    // `get_column_type` resolves the real type behind `MYSQL_TYPE_STRING`. An
    // out-of-range index, or a type this server build encodes in a way the
    // client doesn't recognize, yields nothing to compare — not a mismatch.
    layout_mismatch_against(layout, |ordinal| {
        tme.get_column_type(ordinal).ok().flatten()
    })
}

/// [`layout_event_mismatch`] over any source of per-ordinal column types.
fn layout_mismatch_against(
    layout: &TableLayout,
    event_type: impl Fn(usize) -> Option<ColumnType>,
) -> Option<LayoutEventMismatch> {
    layout
        .columns
        .iter()
        .enumerate()
        .find_map(|(ordinal, column)| {
            let source_class = source_type_class(&column.column_type)?;
            let event_class = event_type(ordinal).and_then(event_type_class)?;
            (source_class != event_class).then(|| LayoutEventMismatch {
                ordinal,
                column: column.name.clone(),
                source_type: column.column_type.clone(),
            })
        })
}

pub(super) fn purged_position_error(resume: &BinlogPosition, dataset_name: &str) -> StreamError {
    StreamError::External(format!(
        "mysql binlog for {dataset_name}: the source no longer has binlog position {resume} \
         (binary logs were purged). Restart the dataset with \
         `mysql_replication_invalid_checkpoint_behavior: restart` to drop the saved position \
         and re-snapshot the table, or increase `binlog_expire_logs_seconds` on the source."
    ))
}

/// See `postgres_replication::client` for the WARN→DEBUG demotion rationale:
/// the first failure of an outage is loud, the rest keep log volume sublinear.
pub(super) fn log_transient_reconnect(attempt: u32, dataset: &str, error: &str, retry_in_ms: u128) {
    if attempt <= 1 {
        tracing::warn!(
            dataset = %dataset,
            attempt,
            retry_in_ms = %retry_in_ms,
            error = %error,
            "binlog connection lost; reconnecting"
        );
    } else {
        tracing::debug!(
            dataset = %dataset,
            attempt,
            retry_in_ms = %retry_in_ms,
            error = %error,
            "binlog connection still down; reconnecting"
        );
    }
}

pub(super) enum QueryKind {
    Begin,
    Commit,
    /// `XA START|END|PREPARE|COMMIT|ROLLBACK ...` — two-phase transactions
    /// use a different commit protocol this stream does not implement.
    Xa,
    Statement,
}

pub(super) fn classify_query(statement: &str) -> QueryKind {
    let trimmed = statement.trim();
    if trimmed.eq_ignore_ascii_case("BEGIN") {
        QueryKind::Begin
    } else if trimmed.eq_ignore_ascii_case("COMMIT") {
        QueryKind::Commit
    } else if trimmed
        .get(..3)
        .is_some_and(|prefix| prefix.eq_ignore_ascii_case("xa "))
    {
        QueryKind::Xa
    } else {
        QueryKind::Statement
    }
}

#[derive(Debug, PartialEq, Eq)]
pub(super) enum StatementKind {
    Truncate,
    SchemaChange(&'static str),
}

/// Detect statements that affect the subscribed table: TRUNCATE (applied as
/// a change) and schema-changing DDL (fatal — see the stream loop).
///
/// Deliberately a bounded hand-rolled tokenizer rather than sqlparser: the
/// classifier must be total over arbitrary server-wide statements, and a
/// full-parser failure on an exotic-but-relevant `ALTER` variant would
/// silently miss a schema change — worse than this prefix scan's confined
/// vocabulary.
///
/// `default_db` is the session database recorded in the query event, used
/// for unqualified table references. Identifier comparison is
/// case-insensitive (matching `MySQL`'s common `lower_case_table_names`
/// deployments; a false positive requires two tables differing only in case).
pub(super) fn classify_statement(
    statement: &str,
    default_db: &str,
    database: &str,
    table: &str,
) -> Option<StatementKind> {
    let tokens = tokenize_statement(statement);
    let mut idx = 0;
    let word = |i: usize| tokens.get(i).map(Token::normalized);

    let matches_target = |db: Option<&str>, name: &str| {
        let effective_db = db.unwrap_or(default_db);
        effective_db.eq_ignore_ascii_case(database) && name.eq_ignore_ascii_case(table)
    };

    match word(idx).as_deref() {
        Some("truncate") => {
            idx += 1;
            if word(idx).as_deref() == Some("table") {
                idx += 1;
            }
            let (db, name) = parse_table_ref(&tokens, &mut idx)?;
            matches_target(db.as_deref(), &name).then_some(StatementKind::Truncate)
        }
        Some("alter") => {
            idx += 1;
            if word(idx).as_deref() != Some("table") {
                return None;
            }
            idx += 1;
            let (db, name) = parse_table_ref(&tokens, &mut idx)?;
            matches_target(db.as_deref(), &name)
                .then_some(StatementKind::SchemaChange("ALTER TABLE"))
        }
        Some("drop") => {
            idx += 1;
            match word(idx).as_deref() {
                Some("table") => {
                    idx += 1;
                    if word(idx).as_deref() == Some("if")
                        && word(idx + 1).as_deref() == Some("exists")
                    {
                        idx += 2;
                    }
                    loop {
                        let (db, name) = parse_table_ref(&tokens, &mut idx)?;
                        if matches_target(db.as_deref(), &name) {
                            return Some(StatementKind::SchemaChange("DROP TABLE"));
                        }
                        if tokens.get(idx).map(Token::normalized).as_deref() == Some(",") {
                            idx += 1;
                        } else {
                            return None;
                        }
                    }
                }
                Some("database" | "schema") => {
                    idx += 1;
                    if word(idx).as_deref() == Some("if")
                        && word(idx + 1).as_deref() == Some("exists")
                    {
                        idx += 2;
                    }
                    let name = tokens.get(idx)?.identifier()?;
                    name.eq_ignore_ascii_case(database)
                        .then_some(StatementKind::SchemaChange("DROP DATABASE"))
                }
                _ => None,
            }
        }
        Some("rename") => {
            idx += 1;
            if word(idx).as_deref() != Some("table") {
                return None;
            }
            idx += 1;
            loop {
                let (db, name) = parse_table_ref(&tokens, &mut idx)?;
                if matches_target(db.as_deref(), &name) {
                    return Some(StatementKind::SchemaChange("RENAME TABLE"));
                }
                if tokens.get(idx).map(Token::normalized).as_deref() != Some("to") {
                    return None;
                }
                idx += 1;
                let (to_db, to_name) = parse_table_ref(&tokens, &mut idx)?;
                if matches_target(to_db.as_deref(), &to_name) {
                    return Some(StatementKind::SchemaChange("RENAME TABLE"));
                }
                if tokens.get(idx).map(Token::normalized).as_deref() == Some(",") {
                    idx += 1;
                } else {
                    return None;
                }
            }
        }
        _ => None,
    }
}

#[derive(Debug, PartialEq, Eq)]
enum Token {
    /// Bare word — keywords and unquoted identifiers.
    Word(String),
    /// Backtick-quoted identifier (already unescaped).
    Quoted(String),
    /// Single punctuation character (`.`, `,`, …).
    Punct(char),
}

impl Token {
    fn normalized(&self) -> String {
        match self {
            Token::Word(w) => w.to_ascii_lowercase(),
            Token::Quoted(q) => q.clone(),
            Token::Punct(c) => c.to_string(),
        }
    }

    fn identifier(&self) -> Option<String> {
        match self {
            Token::Word(w) => Some(w.clone()),
            Token::Quoted(q) => Some(q.clone()),
            Token::Punct(_) => None,
        }
    }
}

fn tokenize_statement(statement: &str) -> Vec<Token> {
    let mut tokens = Vec::new();
    let mut chars = statement.chars().peekable();
    while let Some(&c) = chars.peek() {
        if c.is_whitespace() {
            chars.next();
        } else if c == '/' {
            // Possible /* ... */ comment (MySQL prepends version comments).
            chars.next();
            if chars.peek() == Some(&'*') {
                chars.next();
                let mut prev = ' ';
                for c in chars.by_ref() {
                    if prev == '*' && c == '/' {
                        break;
                    }
                    prev = c;
                }
            } else {
                tokens.push(Token::Punct('/'));
            }
        } else if c == '`' {
            chars.next();
            let mut ident = String::new();
            while let Some(c) = chars.next() {
                if c == '`' {
                    if chars.peek() == Some(&'`') {
                        chars.next();
                        ident.push('`');
                    } else {
                        break;
                    }
                } else {
                    ident.push(c);
                }
            }
            tokens.push(Token::Quoted(ident));
        } else if c.is_alphanumeric() || c == '_' || c == '$' {
            let mut word = String::new();
            while let Some(&c) = chars.peek() {
                if c.is_alphanumeric() || c == '_' || c == '$' {
                    word.push(c);
                    chars.next();
                } else {
                    break;
                }
            }
            tokens.push(Token::Word(word));
        } else {
            tokens.push(Token::Punct(c));
            chars.next();
        }
    }
    tokens
}

/// Parse `ident` or `ident.ident` starting at `*idx`, advancing it past the
/// reference. Returns `(database, table)`.
fn parse_table_ref(tokens: &[Token], idx: &mut usize) -> Option<(Option<String>, String)> {
    let first = tokens.get(*idx)?.identifier()?;
    *idx += 1;
    if tokens.get(*idx) == Some(&Token::Punct('.')) {
        *idx += 1;
        let second = tokens.get(*idx)?.identifier()?;
        *idx += 1;
        Some((Some(first), second))
    } else {
        Some((None, first))
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::*;
    use crate::mysql_replication::rows::{ChangeOp, DecodedChange};
    use crate::mysql_replication::setup::SourceColumn;

    /// Decodes every rows event of a whole binlog file through both row-image decoders,
    /// requiring them to agree and each table map to have `signedness`.
    fn decode_binlog_file(
        binlog: &[u8],
        layout: &TableLayout,
        signedness: TableMapSignedness,
    ) -> Vec<DecodedChange> {
        use mysql_async::binlog::BinlogVersion;
        use mysql_async::binlog::events::{Event, EventData, FormatDescriptionEvent};

        const FILE_HEADER_LEN: usize = 4;
        const EVENT_SIZE_OFFSET: usize = 9;
        let metrics = MetricsCollector::new();
        let mut fde = FormatDescriptionEvent::new(BinlogVersion::Version4);
        let mut table_map: Option<TableMapEvent<'static>> = None;
        let mut changes = Vec::new();
        let mut pos = FILE_HEADER_LEN;
        while pos < binlog.len() {
            let size_bytes: [u8; 4] = binlog[pos + EVENT_SIZE_OFFSET..pos + EVENT_SIZE_OFFSET + 4]
                .try_into()
                .expect("event size");
            let size = usize::try_from(u32::from_le_bytes(size_bytes)).expect("event size");
            let event = Event::read(&fde, &binlog[pos..pos + size]).expect("binlog event");
            pos += size;
            match event.read_data().expect("event data") {
                Some(EventData::FormatDescriptionEvent(new)) => {
                    fde = new.into_owned().with_footer(event.footer());
                }
                Some(EventData::TableMapEvent(tme)) => table_map = Some(tme.into_owned()),
                Some(EventData::RowsEvent(rows)) => {
                    let tme = table_map.as_ref().expect("a table map precedes its rows");
                    let decoder = TableMapRowDecoder::try_new(tme).expect("decoder builds");
                    assert_eq!(decoder.signedness, signedness, "table map signedness");
                    let mut walk = TransactionBuffer::new();
                    buffer_rows_event(&rows, tme, layout, &[0], &mut walk, &metrics)
                        .expect("the walk decodes");
                    let mut fast = TransactionBuffer::new();
                    buffer_rows_event_fast(&rows, &decoder, layout, &[0], &mut fast, &metrics)
                        .expect("the prepared decoder decodes");
                    assert_eq!(fast.changes, walk.changes, "the decoders disagree");
                    changes.extend(walk.changes);
                }
                _ => {}
            }
        }
        changes
    }

    /// `MariaDB` writes no column signedness by default (`binlog_row_metadata = NO_LOG`). Its
    /// binlog of an insert, an update and a delete of UNSIGNED values above each signed
    /// maximum decodes as the one written with signedness (`MINIMAL`) does. Both files are
    /// from `MariaDB` 11.4.
    #[test]
    fn unsigned_values_decode_with_and_without_binlog_signedness() {
        let layout = TableLayout {
            columns: [
                ("id", "int(11)"),
                ("ti", "tinyint(3) unsigned"),
                ("si", "smallint(5) unsigned"),
                ("mi", "mediumint(8) unsigned"),
                ("n", "int(10) unsigned"),
                ("b", "bigint(20) unsigned"),
            ]
            .into_iter()
            .map(|(name, column_type)| SourceColumn {
                name: name.to_string(),
                column_type: column_type.to_string(),
                enum_variants: None,
                set_variants: None,
                is_primary_key: name == "id",
            })
            .collect(),
        };
        // A decoder may read a value as `Int` or `UInt`; the number is what must match.
        let numbers = |changes: Vec<DecodedChange>| {
            changes
                .into_iter()
                .map(|change| {
                    let row = change.row.iter().map(|value| match value {
                        Value::Int(v) => i128::from(*v),
                        Value::UInt(v) => i128::from(*v),
                        other => panic!("not an integer: {other:?}"),
                    });
                    (change.op, row.collect::<Vec<_>>())
                })
                .collect::<Vec<_>>()
        };
        let inserted = vec![
            1,
            250,
            65_000,
            16_000_000,
            4_000_000_000,
            18_000_000_000_000_000_000,
        ];
        let mut updated = inserted.clone();
        updated[4] = i128::from(u32::MAX);
        updated[5] = i128::from(u64::MAX);
        let expected = vec![
            (ChangeOp::Create, inserted),
            (ChangeOp::Update, updated.clone()),
            (ChangeOp::Delete, updated),
        ];
        for (name, binlog, signedness) in [
            (
                "NO_LOG",
                &include_bytes!("testdata/mariadb-11.4-NO_LOG.binlog")[..],
                TableMapSignedness::Absent,
            ),
            (
                "MINIMAL",
                &include_bytes!("testdata/mariadb-11.4-MINIMAL.binlog")[..],
                TableMapSignedness::Present,
            ),
        ] {
            let changes = decode_binlog_file(binlog, &layout, signedness);
            assert_eq!(numbers(changes), expected, "{name}");
        }
    }

    /// A transaction's commit time comes from its GTID event, to the millisecond, and
    /// from its event header's whole seconds only when the server wrote no commit time.
    #[test]
    fn a_commit_time_is_the_gtid_events_and_falls_back_to_the_header() {
        // 2026-10-15T15:20:26.123456Z, as a GTID event records it.
        let immediate_us = 1_792_077_626_123_456_u64;
        assert_eq!(
            immediate_commit_ts_ms(immediate_us),
            Some(1_792_077_626_123)
        );
        assert_eq!(
            transaction_commit_ts_ms(immediate_commit_ts_ms(immediate_us), 1_792_077_626),
            Some(1_792_077_626_123)
        );
        // No commit time in the GTID event: the header's whole second.
        assert_eq!(immediate_commit_ts_ms(0), None);
        assert_eq!(
            transaction_commit_ts_ms(immediate_commit_ts_ms(0), 1_792_077_626),
            Some(1_792_077_626_000)
        );
        // Neither: no commit time at all.
        assert_eq!(transaction_commit_ts_ms(None, 0), None);
    }

    /// `MySQL`'s documented default for `net_write_timeout`, which is what aborts
    /// a dump whose socket the pump stopped draining (#12527).
    const SERVER_DEFAULT_NET_WRITE_TIMEOUT_SECS: u32 = 60;

    fn statement_setting<'a>(
        statements: &'a [PreDumpStatement],
        variable: &str,
    ) -> Option<&'a str> {
        statements
            .iter()
            .find(|statement| statement.sql.contains(variable))
            .map(|statement| statement.sql.as_str())
    }

    /// The value a `SET` statement assigns: everything after its first `=`.
    ///
    /// `MySQL` answers an integer system variable assigned a non-integer value
    /// with `ER_WRONG_TYPE_FOR_VAR` (1232) and keeps the inherited setting, so
    /// what this returns has to parse as an integer.
    fn assigned_value(sql: &str) -> &str {
        sql.split_once('=')
            .map(|(_, value)| value.trim())
            .unwrap_or_default()
    }

    /// The warning the statement setting `variable` carries, if it carries one.
    fn statement_rejection_warning(
        statements: &[PreDumpStatement],
        variable: &str,
    ) -> Option<&'static str> {
        statements
            .iter()
            .find(|statement| statement.sql.contains(variable))
            .and_then(|statement| statement.rejection_warning)
    }

    #[test]
    fn the_dump_session_raises_a_lower_net_write_timeout_to_the_floor() {
        // Regression test for #12527: without this the source aborts the shared
        // dump 60s into one dataset's slow apply cycle, and every
        // `refresh_mode: changes` dataset on the connection re-streams from its
        // acked position while already behind.
        let statements = pre_dump_session_statements(
            Duration::from_secs(10),
            Some(SERVER_DEFAULT_NET_WRITE_TIMEOUT_SECS),
        );
        let sql = statement_setting(&statements, "net_write_timeout")
            .expect("a session below the floor must have net_write_timeout raised");
        assert_eq!(
            sql,
            format!("SET SESSION net_write_timeout = {DUMP_NET_WRITE_TIMEOUT_SECS}"),
            "net_write_timeout is a SYSTEM variable: the `SET @net_write_timeout` spelling the \
             heartbeats use would define an unrelated user variable and silently leave the \
             server default in place"
        );
        assert!(
            !sql.contains("SET @net_write_timeout"),
            "a user-variable spelling is inert for a system variable: {sql}"
        );
        const {
            assert!(
                DUMP_NET_WRITE_TIMEOUT_SECS > SERVER_DEFAULT_NET_WRITE_TIMEOUT_SECS,
                "raising the timeout to at most the server default would change nothing"
            );
        }
    }

    #[test]
    fn the_floor_is_assigned_as_an_integer_literal() {
        // Regression test for #13307. An integer system variable assigned a
        // function expression — `GREATEST(...)`, cast or not — is answered with
        // `ER_WRONG_TYPE_FOR_VAR` (1232): the assignment never takes effect, the
        // session keeps the server default, and the only trace is the rejection
        // warning. Every statement the dump session issues has to assign a value
        // the server will accept.
        let statements = pre_dump_session_statements(
            Duration::from_secs(10),
            Some(SERVER_DEFAULT_NET_WRITE_TIMEOUT_SECS),
        );
        let sql = statement_setting(&statements, "net_write_timeout")
            .expect("a session below the floor must have net_write_timeout raised");
        assert_eq!(
            assigned_value(sql).parse::<u32>().ok(),
            Some(DUMP_NET_WRITE_TIMEOUT_SECS),
            "the assigned value must be the floor as an integer literal, not an expression \
             the server will refuse: {sql}"
        );
    }

    #[test]
    fn the_dump_session_never_lowers_an_operators_higher_net_write_timeout() {
        // Raising `net_write_timeout` on the source is the manual workaround for
        // this symptom, so an operator who has already done it must not have it
        // lowered by connecting a runtime carrying this fix. The floor is
        // resolved against the value read from the connection, so a session at
        // or above it is left alone rather than assigned down to ours.
        for inherited in [
            DUMP_NET_WRITE_TIMEOUT_SECS,
            DUMP_NET_WRITE_TIMEOUT_SECS + 1,
            DUMP_NET_WRITE_TIMEOUT_SECS * 10,
        ] {
            let statements = pre_dump_session_statements(Duration::from_secs(10), Some(inherited));
            assert_eq!(
                statement_setting(&statements, "net_write_timeout"),
                None,
                "a session inheriting {inherited}s already clears the \
                 {DUMP_NET_WRITE_TIMEOUT_SECS}s floor, so nothing may be assigned to it"
            );
        }
    }

    #[test]
    fn an_unreadable_net_write_timeout_is_left_as_the_source_set_it() {
        // With no value read there is no way to tell a server default from an
        // operator's raised setting, and assigning the floor blind would clamp
        // the latter down. `open_binlog_stream` warns instead.
        let statements = pre_dump_session_statements(Duration::from_secs(10), None);
        assert_eq!(
            statement_setting(&statements, "net_write_timeout"),
            None,
            "an unread net_write_timeout must not be assigned a value"
        );
    }

    #[test]
    fn a_skipped_floor_says_which_connection_why_and_what_it_costs() {
        // This warning is the only account anyone gets of a floor that was not
        // applied, so both branches have to carry the same three things: the
        // connection it is about, why the value was left alone, and what that
        // costs. Asserted for both, because they are two call sites of one
        // message and drifted apart when they were two messages.
        for (reason, expected_reason) in [
            ("the source answered NULL", "the source answered NULL"),
            (
                "the read failed: Access denied",
                "the read failed: Access denied",
            ),
        ] {
            let warning = net_write_timeout_left_alone_warning("db.internal:3306", reason);
            assert!(
                warning.contains("'db.internal:3306'"),
                "the connection must be named, and quoted: {warning}"
            );
            assert!(warning.contains(expected_reason), "{warning}");
            assert!(
                warning.contains("`net_write_timeout`"),
                "the setting is a system identifier: {warning}"
            );
            assert!(
                warning.contains("https://spiceai.org/docs/"),
                "the warning must point at the fix: {warning}"
            );
            assert!(
                warning.contains("abort the shared binlog connection"),
                "the warning must say what is lost: {warning}"
            );
        }
    }

    #[test]
    fn a_rejected_net_write_timeout_is_worth_a_warning() {
        // The heartbeat spellings are tried in pairs and one is always unknown,
        // so those must stay quiet; a rejected net_write_timeout leaves the
        // reconnect cliff in place and is the one the user can act on.
        let statements = pre_dump_session_statements(
            Duration::from_secs(10),
            Some(SERVER_DEFAULT_NET_WRITE_TIMEOUT_SECS),
        );
        for statement in &statements {
            assert_eq!(
                statement.rejection_warning.is_some(),
                statement.sql.contains("net_write_timeout"),
                "unexpected error visibility for {}",
                statement.sql
            );
        }
        let warning = statement_rejection_warning(&statements, "net_write_timeout")
            .expect("a rejected net_write_timeout must say what it costs");
        assert!(
            warning.contains("https://spiceai.org/docs/"),
            "the warning must point at the fix: {warning}"
        );
    }

    #[test]
    fn both_heartbeat_spellings_are_set_as_user_variables_in_nanoseconds() {
        // Half the checkpoint interval, in nanoseconds, on both the pre-8.4 and
        // 8.4 spellings — independent of whatever net_write_timeout the
        // session inherited.
        let statements = pre_dump_session_statements(
            Duration::from_secs(10),
            Some(SERVER_DEFAULT_NET_WRITE_TIMEOUT_SECS),
        );
        for var in ["master_heartbeat_period", "source_heartbeat_period"] {
            assert_eq!(
                statement_setting(&statements, var),
                Some(format!("SET @{var} = 5000000000").as_str()),
                "{var} must stay a user variable, in nanoseconds"
            );
        }
    }

    #[test]
    fn a_silent_dump_waits_longer_after_each_reopen_without_a_commit() {
        let ago = |secs| {
            Instant::now()
                .checked_sub(Duration::from_secs(secs))
                .expect("the clock is past five minutes")
        };
        // A 10 s checkpoint interval gives a 15 s base limit.
        let mut silence = DumpSilence::new(Duration::from_secs(10));
        assert_eq!(silence.expired(ago(14)), None);
        silence.on_event();
        assert_eq!(silence.expired(ago(16)).map(|s| s.as_secs()), Some(16));
        let limits: Vec<u64> = (0..5)
            .map(|_| {
                silence.on_open();
                silence.on_event();
                silence.expired(ago(300));
                silence.limit.as_secs()
            })
            .collect();
        assert_eq!(limits, [60, 120, 240, 240, 240]);
        silence.on_commit();
        assert_eq!(silence.limit, Duration::from_secs(15));
        silence.on_event();
        assert_eq!(silence.expired(ago(16)).map(|s| s.as_secs()), Some(16));
        assert_eq!(
            silence.limit,
            Duration::from_secs(15),
            "a dump that committed keeps its limit"
        );
    }

    #[test]
    fn a_tiny_checkpoint_interval_floors_the_heartbeat_at_500ms() {
        // A sub-second interval would otherwise ask the source to heartbeat
        // continuously.
        let statements = pre_dump_session_statements(Duration::from_millis(100), None);
        assert_eq!(
            statement_setting(&statements, "master_heartbeat_period"),
            Some("SET @master_heartbeat_period = 500000000")
        );
    }

    /// A layout of `(name, COLUMN_TYPE)` columns in ordinal order.
    fn layout_of(columns: &[(&str, &str)]) -> TableLayout {
        TableLayout {
            columns: columns
                .iter()
                .map(|(name, column_type)| SourceColumn {
                    name: (*name).to_string(),
                    column_type: (*column_type).to_string(),
                    enum_variants: None,
                    set_variants: None,
                    is_primary_key: false,
                })
                .collect(),
        }
    }

    fn mismatch_against(
        columns: &[(&str, &str)],
        event: &[Option<ColumnType>],
    ) -> Option<LayoutEventMismatch> {
        layout_mismatch_against(&layout_of(columns), |ordinal| {
            event.get(ordinal).copied().flatten()
        })
    }

    #[test]
    fn numeric_column_types_map_like_the_table_provider() {
        for (column_type, expected) in [
            ("tinyint", Some(DataType::Int8)),
            ("tinyint(3) unsigned", Some(DataType::UInt8)),
            ("smallint", Some(DataType::Int16)),
            ("mediumint", Some(DataType::Int32)),
            ("int", Some(DataType::Int32)),
            ("INT UNSIGNED", Some(DataType::UInt32)),
            ("bigint", Some(DataType::Int64)),
            ("bigint unsigned", Some(DataType::UInt64)),
            ("float", Some(DataType::Float32)),
            ("double", Some(DataType::Float64)),
            ("decimal(12,2)", Some(DataType::Decimal128(12, 2))),
            ("decimal(65,30)", Some(DataType::Decimal256(65, 30))),
            ("decimal", Some(DataType::Decimal128(10, 0))),
            ("varchar(20)", None),
            ("datetime(6)", None),
        ] {
            assert_eq!(numeric_arrow_type(column_type), expected, "{column_type}");
        }
    }

    fn schema_of(fields: &[(&str, DataType)]) -> SchemaRef {
        Arc::new(Schema::new(
            fields
                .iter()
                .map(|(name, data_type)| {
                    arrow::datatypes::Field::new(*name, data_type.clone(), true)
                })
                .collect::<Vec<_>>(),
        ))
    }

    #[test]
    fn a_widened_source_type_retypes_the_column_and_nothing_else() {
        let schema = schema_of(&[
            ("id", DataType::Int64),
            ("k", DataType::Int32),
            ("price", DataType::Decimal128(10, 2)),
            ("ratio", DataType::Float64),
            ("name", DataType::Utf8),
        ]);
        // `id` widens too, but a key keeps its type; `ratio` narrows to INT,
        // which is not a widening; `name` is not numeric.
        let layout = layout_of(&[
            ("id", "double"),
            ("k", "double"),
            ("price", "decimal(12,2)"),
            ("ratio", "int"),
            ("name", "varchar(20)"),
        ]);
        let widened =
            widen_to_source_types(&schema, &layout, &[0, 1, 2, 3, 4], &["id".to_string()])
                .expect("k and price widen");
        let types: Vec<_> = widened
            .fields()
            .iter()
            .map(|f| f.data_type().clone())
            .collect();
        assert_eq!(
            types,
            vec![
                DataType::Int64,
                DataType::Float64,
                DataType::Decimal128(12, 2),
                DataType::Float64,
                DataType::Utf8,
            ]
        );
    }

    #[test]
    fn a_column_retyped_to_a_type_that_loses_values_is_refused() {
        let schema = schema_of(&[("id", DataType::Int64), ("k", DataType::Int64)]);
        let old = layout_of(&[("id", "bigint"), ("k", "bigint")]);
        let retyped = |id: &str, k: &str| {
            lossy_retype(&schema, &old, &layout_of(&[("id", id), ("k", k)]), &[0, 1])
        };
        let rewrote = RetypeRefusalReason::SourceRewroteValues;
        assert_eq!(
            retyped("bigint", "double"),
            Some(RetypeRefusal::new("k", "bigint", "double", rewrote))
        );
        assert_eq!(
            retyped("double", "bigint"),
            Some(RetypeRefusal::new("id", "bigint", "double", rewrote))
        );
        // `DECIMAL(18,0)` holds 18 integer digits; a `BIGINT` can have 19.
        assert_eq!(
            retyped("bigint", "decimal(18,0)"),
            Some(RetypeRefusal::new("k", "bigint", "decimal(18,0)", rewrote))
        );
        // Types that hold every old value, and non-numeric types, are followed.
        assert_eq!(retyped("bigint", "decimal(19,0)"), None);
        assert_eq!(retyped("bigint", "bigint"), None);
        assert_eq!(retyped("bigint", "varchar(40)"), None);
    }

    /// Regression test for a lossless `ALTER` the stream refused: every
    /// `DECIMAL(18,0)` value is a `BIGINT`, though no Arrow widening turns a
    /// decimal into an integer.
    #[test]
    fn a_zero_scale_decimal_retyped_to_an_integer_that_holds_it_is_followed() {
        let schema = schema_of(&[("id", DataType::Int64), ("k", DataType::Decimal128(18, 0))]);
        let old = layout_of(&[("id", "bigint"), ("k", "decimal(18,0)")]);
        let retyped = |k: &str| {
            let layout = layout_of(&[("id", "bigint"), ("k", k)]);
            (
                lossy_retype(&schema, &old, &layout, &[0, 1]),
                unfollowable_retype(&schema, &old, &layout, &[0, 1]),
            )
        };
        assert_eq!(retyped("bigint"), (None, None));
        assert_eq!(
            retyped("bigint unsigned"),
            (
                Some(RetypeRefusal::new(
                    "k",
                    "decimal(18,0)",
                    "bigint unsigned",
                    RetypeRefusalReason::SourceRewroteValues
                )),
                None
            )
        );
    }

    #[test]
    fn a_retype_the_change_batches_cannot_follow_is_refused() {
        let old = layout_of(&[("id", "bigint"), ("k", "int"), ("f", "float")]);
        let layout = |k: &str, f: &str| layout_of(&[("id", "bigint"), ("k", k), ("f", f)]);
        let refused = |schema: &SchemaRef, k: &str, f: &str| {
            unfollowable_retype(schema, &old, &layout(k, f), &[0, 1, 2])
        };
        let registered = schema_of(&[
            ("id", DataType::Int64),
            ("k", DataType::Int32),
            ("f", DataType::Float32),
        ]);
        assert_eq!(
            refused(&registered, "decimal(12,2)", "float"),
            Some(RetypeRefusal::new(
                "k",
                "int",
                "decimal(12,2)",
                RetypeRefusalReason::FractionIntoInteger
            ))
        );
        // `block` keeps the registered `Float32`.
        assert_eq!(
            refused(&registered, "int", "double"),
            Some(RetypeRefusal::new(
                "f",
                "float",
                "double",
                RetypeRefusalReason::StaysFloat32
            ))
        );
        // `sync_all_columns` widens a non-key `FLOAT` to `Float64`, which follows,
        // but keeps a primary key's type.
        let widened = |primary_keys: &[String]| {
            widen_to_source_types(
                &registered,
                &layout("int", "double"),
                &[0, 1, 2],
                primary_keys,
            )
            .unwrap_or_else(|| Arc::clone(&registered))
        };
        assert_eq!(
            refused(&widened(&["id".to_string()]), "int", "double"),
            None
        );
        assert!(refused(&widened(&["f".to_string()]), "int", "double").is_some());
        // Retypes the batches decode exactly are followed.
        assert_eq!(refused(&registered, "decimal(10,0)", "float"), None);
        assert_eq!(refused(&registered, "bigint", "float"), None);
        assert_eq!(refused(&registered, "int", "float"), None);
        // A column followed from `INT` to `DECIMAL(10,0)` is still built as
        // `Int32`, so a scale its `DECIMAL` gains later is refused as well.
        assert_eq!(
            unfollowable_retype(
                &registered,
                &layout("decimal(10,0)", "float"),
                &layout("decimal(12,2)", "float"),
                &[0, 1, 2]
            ),
            Some(RetypeRefusal::new(
                "k",
                "decimal(10,0)",
                "decimal(12,2)",
                RetypeRefusalReason::FractionIntoInteger
            ))
        );

        // An unsigned integer column reads decimal text as `BIT` bytes, so a
        // `DECIMAL` source is refused at any scale; a signed one parses it.
        let unsigned_old = layout_of(&[("id", "bigint"), ("k", "int unsigned")]);
        let unsigned = schema_of(&[("id", DataType::Int64), ("k", DataType::UInt32)]);
        let unsigned_retype = |k: &str| {
            unfollowable_retype(
                &unsigned,
                &unsigned_old,
                &layout_of(&[("id", "bigint"), ("k", k)]),
                &[0, 1],
            )
        };
        assert_eq!(
            unsigned_retype("decimal(10,0)"),
            Some(RetypeRefusal::new(
                "k",
                "int unsigned",
                "decimal(10,0)",
                RetypeRefusalReason::DecimalIntoUnsignedInteger
            ))
        );
        assert_eq!(unsigned_retype("bigint"), None);
    }

    #[test]
    fn a_column_typed_by_the_dataset_is_judged_by_its_source_types() {
        // The dataset declares `k` as text; an `INT` to `BIGINT` change on the
        // source loses nothing, whatever the dataset's own type.
        let schema = schema_of(&[("id", DataType::Int64), ("k", DataType::Utf8)]);
        assert_eq!(
            lossy_retype(
                &schema,
                &layout_of(&[("id", "bigint"), ("k", "int")]),
                &layout_of(&[("id", "bigint"), ("k", "bigint")]),
                &[0, 1]
            ),
            None
        );
    }

    #[test]
    fn an_unchanged_layout_keeps_the_same_schema() {
        let schema = schema_of(&[("id", DataType::Int64), ("k", DataType::Int32)]);
        let layout = layout_of(&[("id", "bigint"), ("k", "int")]);
        assert_eq!(
            widen_to_source_types(&schema, &layout, &[0, 1], &["id".to_string()]),
            None
        );
    }

    #[test]
    fn layout_agreeing_with_the_event_is_not_a_mismatch() {
        assert_eq!(
            mismatch_against(
                &[("id", "int(11)"), ("name", "varchar(255)")],
                &[
                    Some(ColumnType::MYSQL_TYPE_LONG),
                    Some(ColumnType::MYSQL_TYPE_VARCHAR),
                ],
            ),
            None
        );
    }

    /// The #11764 scramble: two same-column-count ALTERs land while replication
    /// is behind, so the layout read for the first one is really the layout
    /// after the second — here `(id int, name varchar)` reordered to
    /// `(name varchar, id int)`. The row images in flight still use the old
    /// order, so this must be caught rather than decoded.
    #[test]
    fn a_reorder_read_ahead_of_the_event_is_a_mismatch() {
        let mismatch = mismatch_against(
            &[("name", "varchar(255)"), ("id", "int(11)")],
            &[
                Some(ColumnType::MYSQL_TYPE_LONG),
                Some(ColumnType::MYSQL_TYPE_VARCHAR),
            ],
        )
        .expect("a reordered layout must not decode against the old row image");
        assert_eq!(mismatch.ordinal, 0);
        assert_eq!(mismatch.column, "name");
        assert_eq!(mismatch.source_type, "varchar(255)");
    }

    /// The first disagreeing position is reported, not a later one.
    #[test]
    fn the_reported_mismatch_is_the_first_disagreeing_column() {
        let mismatch = mismatch_against(
            &[("a", "int"), ("b", "bigint"), ("c", "int")],
            &[
                Some(ColumnType::MYSQL_TYPE_LONG),
                Some(ColumnType::MYSQL_TYPE_LONG),
                Some(ColumnType::MYSQL_TYPE_LONG),
            ],
        )
        .expect("bigint at position 1 disagrees with a 4-byte int");
        assert_eq!(mismatch.ordinal, 1);
        assert_eq!(mismatch.column, "b");
    }

    /// Widths within the integer family are distinct classes — a swap between
    /// two integer columns of different widths still scrambles values — while
    /// each declared width still matches its own wire type, so a healthy
    /// stream is never failed.
    #[test]
    fn integer_widths_are_distinguished() {
        for (declared, event) in [
            ("tinyint(4)", ColumnType::MYSQL_TYPE_SHORT),
            ("smallint(6)", ColumnType::MYSQL_TYPE_INT24),
            ("mediumint(9)", ColumnType::MYSQL_TYPE_LONG),
            ("bigint(20)", ColumnType::MYSQL_TYPE_LONG),
        ] {
            assert_eq!(
                mismatch_against(&[("n", declared)], &[Some(event)]),
                Some(LayoutEventMismatch {
                    ordinal: 0,
                    column: "n".to_string(),
                    source_type: declared.to_string(),
                }),
                "{declared} must not be accepted against {event:?}"
            );
        }

        for (declared, event) in [
            ("tinyint(4)", ColumnType::MYSQL_TYPE_TINY),
            ("smallint(6)", ColumnType::MYSQL_TYPE_SHORT),
            ("mediumint(9)", ColumnType::MYSQL_TYPE_INT24),
            ("int(11)", ColumnType::MYSQL_TYPE_LONG),
            ("bigint(20)", ColumnType::MYSQL_TYPE_LONGLONG),
        ] {
            assert_eq!(
                mismatch_against(&[("n", declared)], &[Some(event)]),
                None,
                "{declared} must be accepted against its own wire type {event:?}"
            );
        }
    }

    /// A column the event says nothing usable about is skipped, not flagged —
    /// the check only ever fails on a disagreement it is sure of.
    #[test]
    fn an_unreadable_event_type_is_skipped() {
        assert_eq!(
            mismatch_against(&[("id", "int(11)")], &[None]),
            None,
            "no event type to compare against is not a mismatch"
        );
        assert_eq!(
            mismatch_against(&[("id", "int(11)")], &[]),
            None,
            "an out-of-range ordinal is not a mismatch"
        );
    }

    /// Types whose wire encoding depends on the server version or the column's
    /// charset are deliberately unmapped, so they can never produce a false
    /// positive on a healthy stream. Guards the conservatism of the mapping.
    #[test]
    fn version_dependent_types_are_not_compared() {
        for declared in [
            "datetime(6)",
            "timestamp",
            "time(3)",
            "text",
            "longblob",
            "tinytext",
            "real",
        ] {
            assert_eq!(
                source_type_class(declared),
                None,
                "{declared} must stay unmapped: its wire type is not pinned by the declared type"
            );
            // ...and therefore never reports a mismatch, whatever the event says.
            assert_eq!(
                mismatch_against(&[("c", declared)], &[Some(ColumnType::MYSQL_TYPE_LONG)]),
                None
            );
        }
    }

    /// `CHAR`/`VARCHAR`/`BINARY`/`ENUM`/`SET` share one class: which wire type
    /// the server picks within the family depends on charset and metadata, so
    /// distinguishing them would fail healthy streams.
    #[test]
    fn the_string_family_is_one_class() {
        for declared in [
            "char(8)",
            "varchar(64)",
            "binary(16)",
            "varbinary(16)",
            "enum('a','b')",
            "set('a','b')",
        ] {
            for event in [
                ColumnType::MYSQL_TYPE_STRING,
                ColumnType::MYSQL_TYPE_VARCHAR,
                ColumnType::MYSQL_TYPE_VAR_STRING,
                ColumnType::MYSQL_TYPE_ENUM,
                ColumnType::MYSQL_TYPE_SET,
            ] {
                assert_eq!(
                    mismatch_against(&[("c", declared)], &[Some(event)]),
                    None,
                    "{declared} vs {event:?} must not be reported"
                );
            }
        }
        // But a string column against a numeric event still is a mismatch.
        assert!(
            mismatch_against(
                &[("c", "varchar(64)")],
                &[Some(ColumnType::MYSQL_TYPE_LONG)]
            )
            .is_some()
        );
    }

    #[test]
    fn source_types_are_parsed_from_their_base_name() {
        assert_eq!(
            source_type_class("int(10) unsigned zerofill"),
            Some(BinlogTypeClass::Int32)
        );
        assert_eq!(
            source_type_class("DECIMAL(10,2)"),
            Some(BinlogTypeClass::Decimal)
        );
        assert_eq!(
            source_type_class("numeric(5,0)"),
            Some(BinlogTypeClass::Decimal)
        );
        assert_eq!(
            source_type_class("bigint unsigned"),
            Some(BinlogTypeClass::Int64)
        );
        assert_eq!(source_type_class(""), None);
    }

    #[test]
    fn pk_source_indexes_follow_a_remapped_layout() {
        use arrow::datatypes::{DataType, Field, Schema};
        // Dataset (name, id); PK is `id`.
        let schema: SchemaRef = Arc::new(Schema::new(vec![
            Field::new("name", DataType::Utf8, true),
            Field::new("id", DataType::Int32, false),
        ]));
        let pks = vec!["id".to_string()];

        // Original source layout: (id, name) → id at source index 0.
        assert_eq!(compute_pk_source_indexes(&schema, &pks, &[1, 0]), vec![0]);
        // Post-ALTER layout with a column inserted first: (note, id, name)
        // → id shifted to source index 1. Adoption must re-route the PK.
        assert_eq!(compute_pk_source_indexes(&schema, &pks, &[2, 1]), vec![1]);
    }

    #[test]
    fn classifies_begin_and_commit() {
        assert!(matches!(classify_query(" BEGIN "), QueryKind::Begin));
        assert!(matches!(classify_query("commit"), QueryKind::Commit));
        assert!(matches!(
            classify_query("TRUNCATE TABLE t"),
            QueryKind::Statement
        ));
    }

    #[test]
    fn truncate_statement_matches_with_and_without_qualifier() {
        for stmt in [
            "TRUNCATE TABLE orders",
            "truncate orders",
            "TRUNCATE TABLE `orders`",
            "TRUNCATE TABLE mydb.orders",
            "TRUNCATE `mydb`.`orders`",
            "/* comment */ TRUNCATE TABLE ORDERS",
        ] {
            assert_eq!(
                classify_statement(stmt, "mydb", "mydb", "orders"),
                Some(StatementKind::Truncate),
                "statement: {stmt}"
            );
        }
    }

    #[test]
    fn truncate_of_other_table_or_db_is_ignored() {
        assert_eq!(
            classify_statement("TRUNCATE TABLE customers", "mydb", "mydb", "orders"),
            None
        );
        assert_eq!(
            classify_statement("TRUNCATE otherdb.orders", "mydb", "mydb", "orders"),
            None
        );
        // Unqualified reference resolved against a different session db.
        assert_eq!(
            classify_statement("TRUNCATE orders", "otherdb", "mydb", "orders"),
            None
        );
    }

    #[test]
    fn ddl_statements_are_flagged_as_schema_changes() {
        assert_eq!(
            classify_statement(
                "ALTER TABLE orders ADD COLUMN note TEXT",
                "mydb",
                "mydb",
                "orders"
            ),
            Some(StatementKind::SchemaChange("ALTER TABLE"))
        );
        assert_eq!(
            classify_statement("DROP TABLE IF EXISTS a, mydb.orders", "x", "mydb", "orders"),
            Some(StatementKind::SchemaChange("DROP TABLE"))
        );
        assert_eq!(
            classify_statement(
                "RENAME TABLE orders TO orders_old, orders_new TO orders2",
                "mydb",
                "mydb",
                "orders"
            ),
            Some(StatementKind::SchemaChange("RENAME TABLE"))
        );
        assert_eq!(
            classify_statement("DROP DATABASE mydb", "", "mydb", "orders"),
            Some(StatementKind::SchemaChange("DROP DATABASE"))
        );
    }

    #[test]
    fn unrelated_ddl_and_dml_are_ignored() {
        for stmt in [
            "ALTER TABLE customers ADD COLUMN x INT",
            "DROP TABLE customers",
            "RENAME TABLE a TO b",
            "DROP DATABASE otherdb",
            "CREATE TABLE orders_new (id INT)",
            "INSERT INTO orders VALUES (1)",
            "OPTIMIZE TABLE orders",
        ] {
            assert_eq!(
                classify_statement(stmt, "mydb", "mydb", "orders"),
                None,
                "statement: {stmt}"
            );
        }
    }

    #[test]
    fn tokenizer_handles_backticks_and_comments() {
        let tokens = tokenize_statement("/*!80000 hint*/ TRUNCATE `my``db`.`t`");
        assert_eq!(
            tokens,
            vec![
                Token::Word("TRUNCATE".to_string()),
                Token::Quoted("my`db".to_string()),
                Token::Punct('.'),
                Token::Quoted("t".to_string()),
            ]
        );
    }
}
