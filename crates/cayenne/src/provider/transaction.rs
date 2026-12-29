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

//! Per-request transaction, threaded from the HTTP executor
//! to the write path via the [`RequestContext`] extensions.
//!
//! A transaction (`BEGIN; SELECT assert(<gate>); UPDATE …;
//! COMMIT;`) must run **every** statement through the query builder (so authz,
//! masking, logging, and tracing apply uniformly) while still being atomic. The
//! executor cannot intercept the write plan without bypassing those checks, so
//! instead it installs this object on the request context and the write path
//! reads it back:
//!
//! 1. The executor captures the target table's optimistic-concurrency token
//!    ([`TransactionWriteToken`]) **before** the gate read and installs a
//!    [`Self::armed`] txn. Staging runs lock-free; the token is re-checked at
//!    commit (see the staged-upsert module).
//! 2. [`super::sink::CayenneDataSink`] (and the UPDATE insert leg) detects the
//!    active txn for its table, takes the token, and **stages** the write via
//!    [`super::table::CayenneTableProvider::begin_staged_upsert_occ`] instead of
//!    publishing, registering the [`CayenneStagedUpsert`] handle.
//! 3. At `COMMIT` the executor takes the staged handle and publishes it
//!    atomically (aborting with a retryable conflict if the token no longer
//!    holds); on a gate abort or any error it rolls it back.
//!
//! The object rides on the [`RequestContext`] typed extension (source 1 of
//! [`runtime_datafusion::extension::request_context::resolve_request_context`]),
//! so the write path reads the exact same context installed by the query
//! builder — never the task-local `RequestContext::current`, whose silent
//! internal-context fallback would make a missed installation publish
//! immediately (an undetectable atomicity break).

use std::any::Any;
use std::collections::{BTreeMap, HashSet};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use super::pk_index::PkDigestSet;
use super::staged_upsert::{CayenneStagedUpsert, PreparedTxnCommit, TransactionWriteToken};
use super::table::CayenneTableProvider;
use super::{Error, Result};

/// One participant table in a transaction (read and/or written): its per-table
/// begin token, provider, accumulated read footprint, and — once a write stages
/// — its staged handle. Written tables have `stage.is_some()`; read-only tables
/// are validated by version only.
pub struct TxnTable {
    /// Per-table begin sequence high-water (allocators are per-table, so the
    /// token is meaningless across tables).
    pub token: TransactionWriteToken,
    /// The table's provider (locks, catalog, per-key index) for validation and,
    /// for written tables, the fenced publish.
    pub provider: CayenneTableProvider,
    /// Digests of primary keys this transaction read from the table.
    pub footprint: HashSet<u128>,
    /// A read without a bounded PK predicate — forces per-table OCC fallback.
    pub footprint_incomplete: bool,
    /// The staged write handle, present iff the transaction wrote this table.
    pub stage: Option<CayenneStagedUpsert>,
}

struct TxnInner {
    /// One entry per participating table (read or written), keyed by `table_id`.
    /// A `BTreeMap` gives the canonical (sorted) commit order for the N-table
    /// lock/fence protocol.
    tables: Mutex<BTreeMap<String, TxnTable>>,
    /// Set when a statement read a Cayenne table that is NOT a registered
    /// participant — the transaction is fail-closed and aborts at commit.
    unregistered_read: AtomicBool,
}

/// A transaction handle. Cloning is a cheap `Arc` clone; the executor and the
/// write path share one inner object.
#[derive(Clone)]
pub struct CayenneTransaction(Arc<TxnInner>);

impl Default for CayenneTransaction {
    fn default() -> Self {
        Self::new()
    }
}

impl std::fmt::Debug for CayenneTransaction {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let participants = self
            .0
            .tables
            .lock()
            .map_or_default(|t| t.keys().cloned().collect::<Vec<_>>());
        f.debug_struct("CayenneTransaction")
            .field("participants", &participants)
            .finish_non_exhaustive()
    }
}

impl CayenneTransaction {
    /// Create an empty transaction; the executor registers each participant
    /// table (with its begin token) before running the body.
    #[must_use]
    pub fn new() -> Self {
        Self(Arc::new(TxnInner {
            tables: Mutex::new(BTreeMap::new()),
            unregistered_read: AtomicBool::new(false),
        }))
    }

    /// Register a participant table (read or written) with its begin token and
    /// provider. Captured up front by the executor, before the gate read.
    pub fn register(
        &self,
        table_id: String,
        token: TransactionWriteToken,
        provider: CayenneTableProvider,
    ) {
        if let Ok(mut tables) = self.0.tables.lock() {
            tables.entry(table_id).or_insert(TxnTable {
                token,
                provider,
                footprint: HashSet::new(),
                footprint_incomplete: false,
                stage: None,
            });
        }
    }

    /// Whether `table_id` is a registered participant of this transaction.
    #[must_use]
    pub fn is_participant(&self, table_id: &str) -> bool {
        self.0.tables.lock().is_ok_and(|t| t.contains_key(table_id))
    }

    /// Record primary-key digests a statement read from `table_id` (from the
    /// scan's pushed-down PK predicate) into that table's footprint.
    pub fn record_read_keys(&self, table_id: &str, digests: impl IntoIterator<Item = u128>) {
        if let Ok(mut tables) = self.0.tables.lock()
            && let Some(t) = tables.get_mut(table_id)
        {
            t.footprint.extend(digests);
        }
    }

    /// Mark `table_id`'s read footprint incomplete (an unbounded read) — commit
    /// falls back to the conservative per-table OCC check for that table.
    pub fn mark_footprint_incomplete(&self, table_id: &str) {
        if let Ok(mut tables) = self.0.tables.lock()
            && let Some(t) = tables.get_mut(table_id)
        {
            t.footprint_incomplete = true;
        }
    }

    /// Flag that a Cayenne table outside the participant set was read — the
    /// transaction is fail-closed and aborts at commit.
    pub fn mark_unregistered_read(&self) {
        self.0.unregistered_read.store(true, Ordering::Relaxed);
    }

    /// Whether a non-participant Cayenne table was read (fail-closed abort).
    #[must_use]
    pub fn has_unregistered_read(&self) -> bool {
        self.0.unregistered_read.load(Ordering::Relaxed)
    }

    /// Take the begin token for `table_id` so the write path can stage. Returns
    /// `None` if the table is not a participant or already staged (v1 allows one
    /// write per table); the write path treats `None` as fail-closed.
    #[must_use]
    pub fn take_token(&self, table_id: &str) -> Option<TransactionWriteToken> {
        let tables = self.0.tables.lock().ok()?;
        let t = tables.get(table_id)?;
        if t.stage.is_some() {
            return None;
        }
        Some(t.token.clone())
    }

    /// Register the staged write for `table_id`, after the write path staged it.
    pub fn set_staged(&self, table_id: &str, upsert: CayenneStagedUpsert) {
        if let Ok(mut tables) = self.0.tables.lock()
            && let Some(t) = tables.get_mut(table_id)
        {
            t.stage = Some(upsert);
        }
    }

    /// Take all participants (consuming the map) in canonical `table_id` order
    /// for the commit protocol.
    #[must_use]
    pub fn take_all(&self) -> Vec<TxnTable> {
        self.0
            .tables
            .lock()
            .map_or_default(|mut t| std::mem::take(&mut *t).into_values().collect())
    }

    /// Discard all transaction state (abort path when nothing was published).
    pub fn release(&self) {
        if let Ok(mut tables) = self.0.tables.lock() {
            tables.clear();
        }
    }

    /// Abort the transaction before commit: roll back every staged write
    /// (removing its staged snapshot directory) and discard all state. Used when
    /// a gate fails or a statement errors.
    pub async fn abort(&self) {
        rollback_staged(self.take_all()).await;
    }

    /// Commit the transaction atomically across every written table.
    ///
    /// Consumes the registered participants (sorted by `table_id`) and runs the
    /// N-table protocol:
    ///
    /// 1. Fail closed if any statement read a Cayenne table outside the
    ///    participant set (`unregistered_read`) — the snapshot is not fully
    ///    validated, so serializability cannot be guaranteed.
    /// 2. Take every participant's `write_lock` in canonical `table_id` order
    ///    (deadlock-free), then each written table's mem-tier checkpoint lock in
    ///    the same order (see [`CommitLocks`]), heal any interrupted write on the
    ///    written tables, then
    ///    per-key OCC re-check **every** participant — read-only tables by their
    ///    read footprint, written tables by footprint ∪ write-set. Any table
    ///    committed to, or reloaded, since the transaction began aborts with a
    ///    retryable [`Error::WriteConflict`].
    /// 3. `prepare_commit` each written table (reserve sequences + write
    ///    deletion-vector files) **before** opening the shared metastore
    ///    transaction — the sequence allocator autocommits, which would deadlock
    ///    against an open `BEGIN IMMEDIATE`.
    /// 4. Hold each written table's visibility + listing-fence locks (canonical
    ///    order), then fuse every table's durable publish into one
    ///    `MetastoreTransaction` on the shared catalog and commit it (bounded
    ///    retry on a busy backend). All tables become durable together or none do.
    /// 5. Flip each written table's in-memory visibility under its held fence.
    ///
    /// On any conflict or error before the shared transaction commits, every
    /// staged/prepared write is rolled back (staged snapshot directories removed)
    /// and nothing is published.
    ///
    /// # Errors
    ///
    /// [`Error::WriteConflict`] on a lost OCC race (retryable → HTTP 409); an
    /// [`Error::Internal`] fail-closed abort for an unregistered read or a
    /// cross-database participant set; or the underlying catalog / object-store
    /// error if preparing or committing the fused write fails.
    pub async fn commit(&self) -> Result<TransactionCommit> {
        // A task of its own, so a caller that goes away (a client disconnect)
        // cannot drop the commit between its durable catalog commit and the
        // publish that makes it visible on this instance.
        let txn = self.clone();
        tokio::spawn(async move { txn.commit_in_task().await })
            .await
            .map_err(|source| Error::TaskPanicked {
                table: "<transaction>".to_string(),
                source,
            })?
    }

    async fn commit_in_task(&self) -> Result<TransactionCommit> {
        if self.has_unregistered_read() {
            rollback_staged(self.take_all()).await;
            return Err(Error::Internal {
                table: "<transaction>".to_string(),
                message: "transaction read a Cayenne table outside its registered participant \
                          set; cannot guarantee serializable isolation"
                    .to_string(),
            });
        }

        // Canonical (sorted) participant order from the `BTreeMap`.
        let mut participants = self.take_all();
        if !participants.iter().any(|p| p.stage.is_some()) {
            // Read-only transaction: nothing to publish.
            return Ok(TransactionCommit::empty());
        }

        // 1. write_lock every participant in canonical order, then hold off the
        //    mem-tier checkpoint of every written one.
        let commit_locks = CommitLocks::acquire(&participants).await;

        // The commit is a write of each participant until it returns
        // (`super::hand_over`): refused, before anything changed, once a
        // provider opened over a participant's pins has taken it over. That
        // includes a table the transaction only read: later changes reach the
        // provider that took it over, and this one cannot tell of them.
        let mut permits = Vec::with_capacity(participants.len());
        for p in &participants {
            match p.provider.admit_write() {
                Ok(permit) => permits.push(permit),
                Err(e) => {
                    drop(commit_locks);
                    rollback_staged(participants).await;
                    return Err(e);
                }
            }
        }

        // 2. Heal interrupted writes on written tables, then OCC-validate all.
        let mut hard_err: Option<Error> = None;
        for p in &participants {
            if p.stage.is_some()
                && let Err(e) = p.provider.ensure_no_incomplete_write().await
            {
                hard_err = Some(e);
                break;
            }
        }
        let mut conflict: Option<String> = None;
        if hard_err.is_none() {
            let empty = PkDigestSet::with_capacity(0);
            for p in &participants {
                let current = p.provider.sequence_high_water().await;
                let write_set = p
                    .stage
                    .as_ref()
                    .map_or(&empty, CayenneStagedUpsert::validated_keys);
                if !p.token.staging_clean()
                    || p.provider.transaction_has_conflict(
                        p.token.stage_seq(),
                        p.token.began(),
                        &p.footprint,
                        !p.footprint_incomplete,
                        write_set,
                        current,
                    )
                {
                    conflict = Some(p.provider.table_name().to_string());
                    break;
                }
            }
        }
        if let Some(e) = hard_err {
            drop(commit_locks);
            rollback_staged(participants).await;
            return Err(e);
        }
        if let Some(table) = conflict {
            drop(commit_locks);
            rollback_staged(participants).await;
            return Err(Error::WriteConflict { table });
        }

        // 3. Prepare each written table (reserve sequences + write DV files)
        //    before opening the shared transaction.
        let staged: Vec<CayenneStagedUpsert> = participants
            .iter_mut()
            .filter_map(|p| p.stage.take())
            .collect();
        // The read-only participants are validated; only their held write_locks
        // matter now, so drop the `TxnTable`s and keep the guards.
        drop(participants);
        // A statement that staged no rows has nothing to publish: no snapshot,
        // and no deletions, which only incoming rows make.
        let mut staged_with_rows = Vec::with_capacity(staged.len());
        for stage in staged {
            if stage.publishes_nothing() {
                if let Err(e) = stage.rollback().await {
                    tracing::warn!("transaction: staged rollback cleanup failed: {e}");
                }
            } else {
                staged_with_rows.push(stage);
            }
        }
        if staged_with_rows.is_empty() {
            drop(commit_locks);
            return Ok(TransactionCommit::empty());
        }
        let mut staged_iter = staged_with_rows.into_iter();
        let mut prepared: Vec<PreparedTxnCommit> = Vec::new();
        while let Some(stage) = staged_iter.next() {
            match stage.prepare_commit().await {
                Ok(pc) => prepared.push(pc),
                Err(e) => {
                    rollback_prepared(prepared).await;
                    drop(commit_locks);
                    for remaining in staged_iter {
                        let _ = remaining.rollback().await;
                    }
                    return Err(e);
                }
            }
        }

        // 4. All written tables must share one metastore database. Each
        // provider reaches it through a catalog of its own
        // (`super::hand_over::FencedCatalog`), so they are compared by the one
        // they wrap.
        let shared_catalog = Arc::clone(prepared[0].provider().catalog());
        if prepared[1..].iter().any(|pc| {
            !super::hand_over::same_catalog(
                pc.provider().catalog().as_ref(),
                shared_catalog.as_ref(),
            )
        }) {
            rollback_prepared(prepared).await;
            drop(commit_locks);
            return Err(Error::Internal {
                table: "<transaction>".to_string(),
                message: "multi-table transaction spans more than one metastore database"
                    .to_string(),
            });
        }
        let catalog = shared_catalog.as_ref();

        // Hold visibility + listing-fence locks (canonical order) across the fused
        // durable commit and the in-memory publish.
        let mut visibility_guards = Vec::with_capacity(prepared.len());
        for pc in &prepared {
            visibility_guards.push(pc.provider().visibility_lock_arc().lock_owned().await);
        }
        let mut fence_guards = Vec::with_capacity(prepared.len());
        for pc in &prepared {
            fence_guards.push(pc.provider().lock_listing_fence_write_owned().await);
        }

        // Fuse every table's durable publish into one transaction; commit or none.
        match commit_fused(catalog, &mut prepared).await {
            Ok(()) => {}
            Err(FusedFailure::Uncommitted(e)) => {
                drop(fence_guards);
                drop(visibility_guards);
                // Under the commit locks, so that no later write can commit
                // beside a staging WAL that never did.
                rollback_prepared(prepared).await;
                drop(commit_locks);
                return Err(e);
            }
            // The catalog may reference the staged files: keep them.
            Err(FusedFailure::Unknown(e)) => return Err(e),
        }
        #[cfg(test)]
        if let Some(pause) = prepared
            .iter()
            .find_map(|pc| test_seams::take_pause_after_commit(pc.table_id()))
        {
            pause().await;
        }

        // 5. Flip in-memory visibility under the held fences. The durable write
        //    already committed, so a finish failure is logged, not fatal (reopen
        //    reconstructs the same state from the catalog).
        let mut summary = TransactionCommit::empty();
        for pc in prepared {
            let table_id = pc.table_id().to_string();
            let rows = pc.row_count();
            if let Err(e) = pc.finish().await {
                tracing::warn!(
                    "transaction: in-memory publish for table '{table_id}' failed after durable \
                     commit (reopen will reconcile): {e}"
                );
            }
            summary.row_count += rows;
            summary.written_tables.push(table_id);
        }
        drop(fence_guards);
        drop(visibility_guards);
        drop(commit_locks);
        drop(permits);
        Ok(summary)
    }
}

/// The locks a transaction commit holds from before its conflict check until
/// its publication: every participant's `write_lock`, and the mem-tier
/// checkpoint lock of every written participant, both in canonical `table_id`
/// order. `write_lock` comes first, the order every holder of both takes.
///
/// A checkpoint reads the inline corpus and its tombstones, writes the visible
/// inline rows to a file, and then removes every inline row and tombstone. A
/// commit that wrote an inline tombstone inside that window would lose it, and
/// the row it hid would stay live in the file beside its replacement (#16903).
/// With the checkpoint lock held, a checkpoint either completed before the
/// conflict check, which then sees the rows it moved, or starts after the
/// publication and reads its tombstone.
struct CommitLocks {
    // Declared first so it is released before `write`.
    _checkpoint: Vec<tokio::sync::OwnedMutexGuard<()>>,
    _write: Vec<tokio::sync::OwnedMutexGuard<()>>,
}

impl CommitLocks {
    async fn acquire(participants: &[TxnTable]) -> Self {
        let mut write = Vec::with_capacity(participants.len());
        for p in participants {
            write.push(p.provider.write_lock_arc().lock_owned().await);
        }
        let mut checkpoint = Vec::with_capacity(participants.len());
        for p in participants.iter().filter(|p| p.stage.is_some()) {
            checkpoint.push(
                p.provider
                    .lock_mem_tier_checkpoint_for_durable_write()
                    .await,
            );
        }
        Self {
            _checkpoint: checkpoint,
            _write: write,
        }
    }
}

/// A fused commit that failed: never committed, so its staged files may go, or
/// of unknown outcome, so they stay.
enum FusedFailure {
    Uncommitted(Error),
    Unknown(Error),
}

/// Fuse every prepared table's durable publish into one `MetastoreTransaction`.
/// Bounded retry on a busy backend; an `apply` failure is terminal (the whole
/// multi-table commit aborts). On success every table is durable together.
async fn commit_fused(
    catalog: &dyn crate::catalog::MetadataCatalog,
    prepared: &mut [PreparedTxnCommit],
) -> std::result::Result<(), FusedFailure> {
    use write_retry::{DEFAULT_CONCURRENT_WRITE_MAX_ATTEMPTS, retry_backoff_delay};

    for attempt in 1..=DEFAULT_CONCURRENT_WRITE_MAX_ATTEMPTS {
        let publications: Vec<_> = prepared
            .iter()
            .filter_map(PreparedTxnCommit::catalog_publication)
            .collect();
        // A transaction's COMMIT is acknowledged to the caller, so its metastore
        // change commits now rather than waiting in a buffering catalog.
        let committed = match catalog.commit_publications(&publications).await {
            Ok(()) => crate::catalog::commit_at_acknowledgement(catalog).await,
            Err(e) => Err(e),
        };
        match committed {
            Ok(()) => {
                // Durably committed — disarm each publish's abort cleanup so its
                // `Drop` does not delete the now-live deletion-vector files.
                for pc in prepared.iter_mut() {
                    pc.mark_committed();
                }
                return Ok(());
            }
            Err(e)
                if attempt < DEFAULT_CONCURRENT_WRITE_MAX_ATTEMPTS
                    && crate::is_retryable_write_conflict(&e) =>
            {
                tracing::debug!(
                    attempt,
                    "retrying fused multi-table transaction after commit conflict"
                );
                tokio::time::sleep(retry_backoff_delay(attempt)).await;
            }
            // Refused before anything was written: a compaction replaced the
            // snapshot the transaction's files were to join.
            Err(crate::catalog::CatalogError::SnapshotReplaced { table_id, .. }) => {
                let table = prepared
                    .iter()
                    .find(|pc| pc.table_id() == table_id)
                    .map_or(table_id, |pc| pc.provider().table_name().to_string());
                return Err(FusedFailure::Uncommitted(Error::WriteConflict { table }));
            }
            Err(e) => return resolve_failed_fused_commit(catalog, prepared, Error::from(e)).await,
        }
    }
    Err(FusedFailure::Uncommitted(Error::WriteConflict {
        table: "<transaction>".to_string(),
    }))
}

/// A COMMIT that reports a failure may still have committed. What makes each
/// table's staged rows live commits with the rest of the shared transaction,
/// so it is read back before anything is discarded: all present, the
/// transaction stands; none, it never happened; otherwise the staged files are
/// kept and each table refuses writes until it is reloaded.
async fn resolve_failed_fused_commit(
    catalog: &dyn crate::catalog::MetadataCatalog,
    prepared: &mut [PreparedTxnCommit],
    error: Error,
) -> std::result::Result<(), FusedFailure> {
    let mut committed = 0;
    let mut unreadable = None;
    for pc in prepared.iter() {
        match pc.landed(catalog).await {
            Ok(true) => committed += 1,
            Ok(false) => {}
            Err(read_error) => {
                unreadable = Some(read_error);
                break;
            }
        }
    }
    match unreadable {
        None if committed == prepared.len() => {
            tracing::warn!(
                "The metastore reported that a transaction failed to commit, but it did commit, so it is published. Cause: {error}"
            );
            for pc in prepared.iter_mut() {
                pc.mark_committed();
            }
            Ok(())
        }
        None if committed == 0 => Err(FusedFailure::Uncommitted(error)),
        _ => {
            let datasets: Vec<(String, bool)> = prepared
                .iter()
                .map(|pc| {
                    (
                        pc.provider().table_name().to_string(),
                        pc.data_in_object_native_location(),
                    )
                })
                .collect();
            for pc in prepared.iter_mut() {
                pc.retain_after_unknown_outcome();
            }
            let cause = unreadable.map_or_else(
                || {
                    format!(
                        "{error}; then {committed} of {} datasets read back as committed",
                        prepared.len()
                    )
                },
                |read_error| {
                    format!(
                        "{error}; then reading back whether it committed failed too: {read_error}"
                    )
                },
            );
            Err(FusedFailure::Unknown(Error::TransactionOutcomeUnknown {
                message: unknown_transaction_outcome_message(&datasets, &cause),
            }))
        }
    }
}

/// `'a'`, `'a' and 'b'`, or `'a', 'b' and 'c'`.
fn quoted_list(names: &[&str]) -> String {
    let quoted: Vec<String> = names.iter().map(|name| format!("'{name}'")).collect();
    match quoted.split_last() {
        None => String::new(),
        Some((last, [])) => last.clone(),
        Some((last, rest)) => format!("{} and {last}", rest.join(", ")),
    }
}

/// The error of a transaction across `datasets` (each name, and whether its
/// data is in the state location) whose outcome Spice could not learn, with
/// `cause`. The transaction committed on every dataset or on none. A dataset in
/// the state location refuses writes and queries until Spice reloads it, which
/// it does on its own once the location answers; one elsewhere refuses writes
/// until Spice restarts.
fn unknown_transaction_outcome_message(datasets: &[(String, bool)], cause: &str) -> String {
    const SEE: &str = "See: https://spiceai.org/docs/components/data-accelerators/cayenne";
    const CHECK: &str = "Check whether the transaction's changes are visible before retrying it.";
    let names = |in_location: bool| -> Vec<&str> {
        datasets
            .iter()
            .filter(|(_, located)| *located == in_location)
            .map(|(name, _)| name.as_str())
            .collect()
    };
    let (located, elsewhere) = (names(true), names(false));
    let all: Vec<&str> = datasets.iter().map(|(name, _)| name.as_str()).collect();
    if let [(name, in_location)] = datasets {
        let refused = if *in_location {
            "the dataset refuses writes and queries, and Spice reloads it on its own once the state location answers"
        } else {
            "the dataset refuses writes until Spice restarts, so restart Spice to reload it"
        };
        return format!(
            "Failed to confirm the transaction on dataset '{name}' (cayenne): Spice could not learn whether it committed. Until Spice learns that, {refused}. {CHECK} Cause: {cause}. {SEE}"
        );
    }
    let (every, none) = if all.len() == 2 {
        ("both datasets".to_string(), "neither")
    } else {
        (format!("all {} datasets", all.len()), "none")
    };
    let refused = match (located.is_empty(), elsewhere.is_empty()) {
        (false, true) => format!(
            "{every} refuse writes and queries, and Spice reloads them on its own once the state location answers"
        ),
        (true, false) => {
            format!("{every} refuse writes until Spice restarts, so restart Spice to reload them")
        }
        _ => {
            let (verb, it) = if located.len() == 1 {
                ("refuses", "it")
            } else {
                ("refuse", "them")
            };
            let (keeps, other_verb, other_it) = if elsewhere.len() == 1 {
                ("keeps its", "refuses", "it")
            } else {
                ("keep their", "refuse", "them")
            };
            format!(
                "{} {verb} writes and queries, and Spice reloads {it} on its own once the state location answers; {} {keeps} data outside the state location and {other_verb} writes until Spice restarts, so restart Spice to reload {other_it}",
                quoted_list(&located),
                quoted_list(&elsewhere),
            )
        }
    };
    format!(
        "Failed to confirm the transaction across datasets {} (cayenne): Spice could not learn whether it committed, so it committed on {every} or on {none}. Until Spice learns which, {refused}. {CHECK} Cause: {cause}. {SEE}",
        quoted_list(&all),
    )
}

/// Roll back staged-but-unprepared writes: remove each staged snapshot directory.
async fn rollback_staged(participants: Vec<TxnTable>) {
    for mut p in participants {
        if let Some(stage) = p.stage.take()
            && let Err(e) = stage.rollback().await
        {
            tracing::warn!("transaction: staged rollback cleanup failed: {e}");
        }
    }
}

/// Roll back prepared-but-uncommitted writes: remove each staged snapshot
/// directory (the shared transaction was never committed).
async fn rollback_prepared(prepared: Vec<PreparedTxnCommit>) {
    for pc in prepared {
        pc.rollback().await;
    }
}

/// Outcome of a committed multi-table transaction: the total rows published and
/// the `table_id`s written (for the executor's post-commit cache invalidation).
#[derive(Debug, Default)]
pub struct TransactionCommit {
    /// Total rows published across all written tables.
    pub row_count: u64,
    /// The `table_id`s whose staged writes were published.
    pub written_tables: Vec<String>,
}

impl TransactionCommit {
    fn empty() -> Self {
        Self::default()
    }
}

#[async_trait::async_trait]
impl runtime_request_context::Extension for CayenneTransaction {
    fn as_any(&self) -> &dyn Any {
        self
    }
}

#[cfg(test)]
pub(crate) mod test_seams {
    use std::collections::HashMap;
    use std::sync::LazyLock;

    use parking_lot::Mutex;

    pub(crate) type Pause = Box<dyn FnOnce() -> futures::future::BoxFuture<'static, ()> + Send>;

    static PAUSES: LazyLock<Mutex<HashMap<String, Pause>>> =
        LazyLock::new(|| Mutex::new(HashMap::new()));

    /// Run `pause` in the next transaction that writes `table_id`, after its
    /// catalog commit and before its publish, with its locks held.
    pub(crate) fn pause_after_commit(table_id: &str, pause: Pause) {
        PAUSES.lock().insert(table_id.to_string(), pause);
    }

    pub(super) fn take_pause_after_commit(table_id: &str) -> Option<Pause> {
        PAUSES.lock().remove(table_id)
    }
}

#[cfg(test)]
mod unknown_outcome_message_tests {
    use super::unknown_transaction_outcome_message;

    fn message(datasets: &[(&str, bool)]) -> String {
        let datasets: Vec<(String, bool)> = datasets
            .iter()
            .map(|(name, located)| ((*name).to_string(), *located))
            .collect();
        unknown_transaction_outcome_message(&datasets, "lost")
    }

    const SEE: &str = "Check whether the transaction's changes are visible before retrying it. Cause: lost. See: https://spiceai.org/docs/components/data-accelerators/cayenne";

    /// Datasets in the state location reload on their own, so the message asks
    /// for a restart only for a dataset elsewhere, and names each dataset.
    #[test]
    fn names_the_datasets_and_the_reload_each_gets() {
        assert_eq!(
            message(&[("accounts", true), ("ledger", true)]),
            format!(
                "Failed to confirm the transaction across datasets 'accounts' and 'ledger' (cayenne): Spice could not learn whether it committed, so it committed on both datasets or on neither. Until Spice learns which, both datasets refuse writes and queries, and Spice reloads them on its own once the state location answers. {SEE}"
            )
        );
        assert_eq!(
            message(&[("accounts", true), ("ledger", true), ("audit", false)]),
            format!(
                "Failed to confirm the transaction across datasets 'accounts', 'ledger' and 'audit' (cayenne): Spice could not learn whether it committed, so it committed on all 3 datasets or on none. Until Spice learns which, 'accounts' and 'ledger' refuse writes and queries, and Spice reloads them on its own once the state location answers; 'audit' keeps its data outside the state location and refuses writes until Spice restarts, so restart Spice to reload it. {SEE}"
            )
        );
        assert_eq!(
            message(&[("accounts", true)]),
            format!(
                "Failed to confirm the transaction on dataset 'accounts' (cayenne): Spice could not learn whether it committed. Until Spice learns that, the dataset refuses writes and queries, and Spice reloads it on its own once the state location answers. {SEE}"
            )
        );
        assert_eq!(
            message(&[("accounts", false)]),
            format!(
                "Failed to confirm the transaction on dataset 'accounts' (cayenne): Spice could not learn whether it committed. Until Spice learns that, the dataset refuses writes until Spice restarts, so restart Spice to reload it. {SEE}"
            )
        );
        assert_eq!(
            message(&[("accounts", false), ("ledger", false)]),
            format!(
                "Failed to confirm the transaction across datasets 'accounts' and 'ledger' (cayenne): Spice could not learn whether it committed, so it committed on both datasets or on neither. Until Spice learns which, both datasets refuse writes until Spice restarts, so restart Spice to reload them. {SEE}"
            )
        );
    }
}
