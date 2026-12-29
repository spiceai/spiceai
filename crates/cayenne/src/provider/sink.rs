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

//! A [`DataSink`] implementation that writes data to a Cayenne table.

use std::fmt;
use std::pin::Pin;
use std::sync::Arc;

use arrow_schema::SchemaRef;
use async_trait::async_trait;
use datafusion::datasource::sink::DataSink;
use datafusion::physical_plan::metrics::MetricsSet;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{DisplayAs, DisplayFormatType, SendableRecordBatchStream};
use datafusion_common::DataFusionError;
use datafusion_common::Result as DFResult;
use datafusion_execution::TaskContext;
use datafusion_expr::dml::InsertOp;
use datafusion_table_providers::util::retriable_error::{
    RetriableError, check_and_mark_retriable_error,
};
use futures::{StreamExt, TryStreamExt};

use runtime_datafusion::extension::request_context::resolve_request_context;

use super::context::CayenneContext;
use super::mutation_writer::AppendMutationWriter;
use super::table::CayenneTableProvider;
use super::transaction::CayenneTransaction;

/// A [`DataSink`] implementation that writes data to a Cayenne table.
///
/// Supports two write modes via [`InsertOp`]:
/// - **Append**: Adds data to the current (or a new) snapshot, with PK on-conflict
///   handling, retention filters, and optional sorting.
/// - **Overwrite**: Replaces all data by writing to a fresh snapshot and atomically
///   updating the catalog.
///
/// # File Sizing
///
/// File sizing is delegated to the downstream Vortex/DataFusion writer using
/// the configured target file size (`VortexConfig.target_vortex_file_size_mb`,
/// default 256 MB).
///
/// # Performance
///
/// - **Streaming**: Forwards the input stream directly to the writer
/// - **Writer-managed buffering**: Avoids duplicate chunking heuristics in this sink
/// - **Zero-copy**: Reuses `RecordBatch` Arc references, no data copying
///
/// # Concurrency
///
/// A per-table write lock (acquired in [`DataSink::write_all`]) serializes all write
/// operations. Multiple concurrent `insert_into()` calls on the same table will block,
/// ensuring only one write runs at a time.
pub struct CayenneDataSink {
    /// The Cayenne table provider to write to.
    table: CayenneTableProvider,

    /// The insert operation mode (Append, Overwrite).
    overwrite: InsertOp,

    /// Schema of the data being written.
    schema: SchemaRef,

    /// Shared context containing configuration (file size, concurrency, sort columns, etc.)
    /// and cached resources (upload semaphore, Vortex format).
    context: Arc<CayenneContext>,
}

/// The error for an append that carries row versions but can't keep each key's greatest
/// version: it is not a load into an empty table, so a stored copy of a key it writes
/// would be superseded whatever its version.
fn versioned_append_refused(table: &str) -> datafusion_common::DataFusionError {
    datafusion_common::DataFusionError::Execution(format!(
        "Cayenne table '{table}' holds rows, so this refresh's append cannot order a key's copies by version against them; the refresh was not applied and the next one resolves them before writing."
    ))
}

impl CayenneDataSink {
    /// Creates a new `CayenneDataSink`.
    ///
    /// # Arguments
    ///
    /// * `table` - The Cayenne table provider to write to
    /// * `overwrite` - The insert operation mode
    /// * `schema` - Schema of the data being written
    /// * `context` - Shared context with configuration and resources
    #[must_use]
    pub fn new(
        table: CayenneTableProvider,
        overwrite: InsertOp,
        schema: SchemaRef,
        context: Arc<CayenneContext>,
    ) -> Self {
        Self {
            table,
            overwrite,
            schema,
            context,
        }
    }
}

impl fmt::Debug for CayenneDataSink {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CayenneDataSink")
            .field("table", &self.table.table_name())
            .field("overwrite", &self.overwrite)
            .finish_non_exhaustive()
    }
}

impl DisplayAs for CayenneDataSink {
    fn fmt_as(&self, t: DisplayFormatType, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match t {
            DisplayFormatType::Default
            | DisplayFormatType::Verbose
            | DisplayFormatType::TreeRender => {
                write!(
                    f,
                    "CayenneDataSink(table={}, mode={:?})",
                    self.table.table_name(),
                    self.overwrite
                )
            }
        }
    }
}

#[async_trait]
impl DataSink for CayenneDataSink {
    fn metrics(&self) -> Option<MetricsSet> {
        None
    }

    fn schema(&self) -> &SchemaRef {
        &self.schema
    }

    async fn write_all(
        &self,
        data: SendableRecordBatchStream,
        context: &Arc<TaskContext>,
    ) -> DFResult<u64> {
        self.table
            .ensure_publication_outcome_known()
            .map_err(datafusion_common::DataFusionError::from)?;
        // The write runs until this drops (`super::hand_over`), its commit at
        // acknowledgement included. An append written in segments admits each
        // segment as the write it is instead, so a long-lived stream does not
        // hold off a provider opened over this one's pins.
        let permit = self
            .table
            .admit_write()
            .map_err(datafusion_common::DataFusionError::from)?;
        let mut committed = false;
        match permit
            .within(self.write_all_admitted(data, context, &mut committed))
            .await?
        {
            AdmittedWrite::Written(rows) => {
                if !committed {
                    // A write that returns has been acknowledged to its caller,
                    // so every metastore change it made must be committed first.
                    crate::catalog::commit_at_acknowledgement_for(
                        self.table.catalog().as_ref(),
                        self.table.table_id(),
                    )
                    .await
                    .map_err(|source| {
                        datafusion_common::DataFusionError::External(Box::new(source))
                    })?;
                }
                drop(permit);
                Ok(rows)
            }
            AdmittedWrite::Segmented { stream, interval } => {
                drop(permit);
                self.write_append_segmented(stream, context, interval)
                    .await
                    .map_err(Into::into)
            }
        }
    }
}

/// Run `write`, an append that owns its guards, to its end once its commit may
/// have started, even if the caller is dropped ([`super::finish_when_dropped`]).
/// An outer hold of the table's write lock (autocommit `UPDATE`) goes with it.
/// Inside a deferred commit scope the append runs as part of the caller: the
/// scope's owner commits and publishes it.
pub(super) async fn run_append<F>(write: F) -> F::Output
where
    F: Future + Send + 'static,
    F::Output: Send + 'static,
{
    if crate::catalog::commits_deferred() {
        return write.await;
    }
    match super::write_lock_held::held_guard() {
        Some(outer) => {
            super::finish_when_dropped::run(super::write_lock_held::scope(outer, write)).await
        }
        None => super::finish_when_dropped::run(write).await,
    }
}

/// Whether the insert running in `context` must be written as one write, all of
/// its rows committed or none ([`datafusion_dml::InsertAsOneWrite`]).
fn inserts_as_one_write(context: &TaskContext) -> bool {
    context
        .session_config()
        .get_extension::<datafusion_dml::InsertAsOneWrite>()
        .is_some()
}

/// Whether the insert running in `context` writes a refresh's rows, which arrive
/// at the pace of the refresh's source. The caller of any other insert written as
/// one holds all of its rows and states their size
/// ([`datafusion_dml::InsertSizeBytes`]).
pub(super) fn appends_a_refresh(context: &TaskContext) -> bool {
    inserts_as_one_write(context)
        && context
            .session_config()
            .get_extension::<datafusion_dml::InsertSizeBytes>()
            .is_none()
}

/// `data`, and for a refresh's rows only once the first batch has arrived or the
/// source has ended. A write holds the table's write lock until its input ends,
/// and a source can stay silent for any time before its first batch.
async fn wait_for_source(
    data: SendableRecordBatchStream,
    context: &TaskContext,
) -> SendableRecordBatchStream {
    if !appends_a_refresh(context) {
        return data;
    }
    let schema = data.schema();
    let mut data = data.peekable();
    let _ = Pin::new(&mut data).peek().await;
    Box::pin(RecordBatchStreamAdapter::new(schema, data))
}

/// What [`CayenneDataSink::write_all_admitted`] did with the input.
enum AdmittedWrite {
    /// Wrote it, as one write: the rows it wrote.
    Written(u64),
    /// Left it for [`CayenneDataSink::write_append_segmented`], which admits
    /// each segment as a write of its own.
    Segmented {
        stream: SendableRecordBatchStream,
        interval: std::time::Duration,
    },
}

impl CayenneDataSink {
    /// The body of [`DataSink::write_all`], run within its admission. Sets
    /// `committed` when the write committed its own changes
    /// ([`Self::write_all_append_grouped`]); otherwise the caller commits them
    /// at acknowledgement, still admitted.
    async fn write_all_admitted(
        &self,
        data: SendableRecordBatchStream,
        context: &Arc<TaskContext>,
        committed: &mut bool,
    ) -> DFResult<AdmittedWrite> {
        // Normalize incoming batches to the table schema (e.g. CDC nullability mismatches)
        // causing Vortex assertion failures. An error from the input stream is the source
        // failing mid-read, so it is marked retriable for the refresh to retry, as the
        // other accelerators' sinks do. A segmented append removes the mark once it has
        // published a segment.
        let target_schema = Arc::clone(&self.schema);
        let normalized = Box::pin(RecordBatchStreamAdapter::new(
            Arc::clone(&target_schema),
            data.map(move |batch_result| {
                batch_result
                    .map_err(check_and_mark_retriable_error)
                    .and_then(|batch| {
                        arrow_tools::record_batch::try_cast_to(batch, Arc::clone(&target_schema))
                            .map_err(Into::into)
                    })
            }),
        ));

        // Transaction: when one is active for this table on
        // the request context, the write must STAGE rather than publish, so the
        // executor can publish it atomically at COMMIT (or roll it back). This is
        // checked before the memory-mode and streaming-publish branches below,
        // both of which publish immediately.
        if let Some(txn) = self.active_transaction(context) {
            return self
                .write_all_transaction(&txn, normalized, context)
                .await
                .map(AdmittedWrite::Written)
                .map_err(Into::into);
        }

        // Memory mode (`mode: memory`): all data lives in the RAM mem-tier, so
        // collect the stream and route it there — an atomic replace on
        // overwrite/full refresh, otherwise an append. Nothing is ever encoded to
        // Vortex. The write lock serializes memory-mode writes so an overwrite never
        // interleaves with a concurrent append.
        if self.table.is_memory_resident_mode() {
            let overwrite = self.overwrite == InsertOp::Overwrite;
            if !overwrite && self.table.row_versions.is_some() {
                return Err(versioned_append_refused(self.table.table_name()));
            }
            let mut batches: Vec<arrow::record_batch::RecordBatch> = Vec::new();
            let mut incoming = arrow_tools::batch_bytes::RetainedBytes::new();
            // Acquire the write lock BEFORE draining so memory-mode writes are
            // serialized during buffering: two concurrent writes must not each buffer
            // a large payload while both pass `enforce_memory_limit` against the same
            // resident bytes, letting their combined footprint blow the RAM bound (and
            // OOM) before either appends. Reads use `ArcSwap` (lock-free), so this only
            // serializes writers.
            //
            // Taken before preparation, too: preparation snapshots the primary-key
            // index the validation below decides conflicts against, and memory-mode
            // writers are serialized on exactly this lock, so taking it first keeps
            // that snapshot current through validation and commit. The write's own
            // repeated keys are resolved before validation sees them (an APPEND's
            // validation then supersedes the resident rows its keys meet, as the
            // appended segment's own tombstones; an OVERWRITE replaces the tier).
            let write_guard = if super::write_lock_held::is_held() {
                None
            } else {
                Some(self.table.write_lock().lock().await)
            };
            let mut raw = normalized;
            while let Some(batch) = raw.next().await {
                let batch = batch?;
                incoming.add(&batch);
                let incoming_bytes = incoming.total();
                // Enforce the hard RAM bound while buffering so an oversized refresh
                // fails fast with a structured error instead of OOMing during
                // collection (memory mode never spills). Always count resident +
                // incoming: on overwrite the old tier stays live until the atomic
                // replace, so peak is not just the final tier size. Holding the
                // write lock makes this check reflect the only in-flight write.
                self.table
                    .enforce_memory_limit(incoming_bytes)
                    .map_err(datafusion_common::DataFusionError::from)?;
                batches.push(batch);
            }
            let batches = self
                .table
                .collapse_buffered_write(batches)
                .map_err(datafusion_common::DataFusionError::from)?;
            let (batches, post_validation) = if overwrite {
                (batches, None)
            } else {
                let raw: SendableRecordBatchStream = Box::pin(RecordBatchStreamAdapter::new(
                    Arc::clone(&self.schema),
                    futures::stream::iter(batches.into_iter().map(Ok)),
                ));
                let prepared = self
                    .table
                    .prepare_stream_for_insert(raw)
                    .await
                    .map_err(datafusion_common::DataFusionError::from)?;
                let state = prepared.post_validation();
                let validated = prepared.stream.try_collect::<Vec<_>>().await?;
                (validated, Some(state))
            };
            let incoming_bytes = arrow_tools::batch_bytes::RetainedBytes::of(&batches);
            let (deletions, validated_keys) = post_validation.map_or_default(|state| {
                let super::on_conflict::PostValidationState {
                    on_conflict_deletions,
                    validated_keys,
                } = super::mutation_writer::take_post_validation(&state);
                (on_conflict_deletions, Some(validated_keys))
            });

            let rows = self
                .table
                .write_batches_memory_mode(batches, incoming_bytes, overwrite, &deletions)
                .await
                .map_err(datafusion_common::DataFusionError::from)?;

            // Record this write's keys as resident so a LATER write to the same
            // table sees them as present and supersedes them in turn — the same
            // bookkeeping the in-memory CDC append does after its append.
            if let Some(keys) = validated_keys {
                let record_seq = self.table.sequence_high_water().await;
                self.table.record_mem_tier_pk_keys(&keys, record_seq);
            }
            drop(write_guard);
            // Memory mode arms retention here — see the method's own doc for why nowhere
            // else can (#14045).
            self.table.arm_retention_after_memory_resident_write();
            return Ok(AdmittedWrite::Written(rows));
        }

        if self.overwrite == InsertOp::Append
            && self.table.is_cdc_memory_mode()
            && super::write_recovery::RebuildableWrite::permits(&self.table, context)
        {
            // Keep composed-provider effects while using the shared mutation,
            // memory-budget, checkpoint and publication machinery.
            return self
                .table
                .write_cdc_append_stream(normalized, context)
                .await
                .map_err(datafusion_common::DataFusionError::from)?
                .finish()
                .await
                .map(AdmittedWrite::Written)
                .map_err(Into::into);
        }

        if self.overwrite == InsertOp::Overwrite {
            // Overwrite path: `CayenneTableProvider::begin_overwrite` acquires the
            // table write lock internally and the lock is held inside the
            // returned `PreparedOverwrite` until `finish`/`rollback`. Acquiring
            // it again here would deadlock.
            self.write_all_overwrite(normalized, context)
                .await
                .map(AdmittedWrite::Written)
                .map_err(Into::into)
        } else if let Some(write_guard) = self.lock_for_first_load().await {
            // A refresh appending into a table that holds no rows has nothing to
            // check its keys against, so it is written as one append without the
            // conflict check or the segments: segments would each check their
            // keys against the rows the previous ones published, and the check
            // holds every incoming key in memory. The keys the load repeats are
            // still resolved after the write, and it publishes as any append does.
            tracing::debug!(
                table = self.table.table_name(),
                "Writing the first load into an empty table as one append"
            );
            let rows = self
                .write_all_append(normalized, context, write_guard, true)
                .await?;
            // The append published the load without feeding the maintained
            // aggregates, which marks them stale; rebuild them from the rows it
            // wrote before the load returns, so the queries that follow it are
            // served from maintained state. The write lock is released, so CDC
            // changes after the load are held as deltas, not lost.
            self.table.rebuild_stale_maintained_aggregates().await;
            // A load too large for an exact keyset cached a filter of the keys it
            // wrote (`first_load_pk`), which this finds and keeps. Otherwise warm
            // the index the next refresh validates against now, rather than on
            // that refresh's path.
            let table = self.table.clone_for_write();
            tokio::spawn(async move {
                if let Err(error) = table.warm_pk_index().await {
                    tracing::debug!(
                        table = table.table_name(),
                        %error,
                        "Failed to build the primary-key index after a first load; the next append builds it"
                    );
                }
            });
            Ok(AdmittedWrite::Written(rows))
        } else if self.table.row_versions.is_some() {
            // Row versions order a key's copies only against the copies one write
            // holds, which is every copy only in a load into an empty table; any
            // other append would supersede a stored copy whatever its version.
            Err(versioned_append_refused(self.table.table_name()))
        } else if let Some(interval) = self.context.stream_publish_interval()
            && self.table.key_resolver()?.is_none()
            && !inserts_as_one_write(context)
            && !self.is_unkeyed_load_into_empty_table().await
        {
            // A keyed conflict-policy write is one statement: validation must
            // finish before any part is visible. An unkeyed load into an empty
            // table is written as one append too (see
            // `is_unkeyed_load_into_empty_table`), as are a refresh's rows and
            // rows their caller holds and acknowledges together
            // (`InsertAsOneWrite`). Other streams may publish in segments to
            // bound latency.
            // Append path with bounded publish latency: cut the input stream
            // into age/size-bounded segments and run a complete
            // prepare→stage→publish write per segment, so rows on a long-lived
            // insert stream (e.g. ADBC bulk ingest) become queryable within
            // ~`interval` of arrival instead of only when the stream ends.
            Ok(AdmittedWrite::Segmented {
                stream: normalized,
                interval,
            })
        } else if !crate::catalog::commits_deferred() && !super::write_lock_held::is_held() {
            let normalized = wait_for_source(normalized, context).await;
            *committed = true;
            let sink = Self::new(
                self.table.clone_for_write(),
                self.overwrite,
                Arc::clone(&self.schema),
                Arc::clone(&self.context),
            );
            let context = Arc::clone(context);
            super::finish_when_dropped::run(async move {
                sink.write_all_append_grouped(normalized, &context).await
            })
            .await
            .map(AdmittedWrite::Written)
        } else {
            // Append path: `write_all_append` uses the existing-staging helpers
            // that assume the caller already holds the write lock. When
            // autocommit UPDATE already holds it, `acquire_or_share` must not
            // take it again (the mutex is not reentrant).
            let normalized = wait_for_source(normalized, context).await;
            let write_guard =
                super::write_lock_held::acquire_or_share(&self.table.write_lock_arc()).await;
            self.write_all_append(normalized, context, write_guard, false)
                .await
                .map(AdmittedWrite::Written)
                .map_err(Into::into)
        }
    }
}

impl CayenneDataSink {
    /// The append path, committing in a group with other writes when it goes
    /// inline: the inline write buffers its catalog change under the write
    /// lock, and this waits for the commit that carries it only after the
    /// lock is released, so writes to one table share commits instead of each
    /// committing alone under the lock. Its rows become visible only once that
    /// commit lands. A write that does not go inline commits under the lock,
    /// as before.
    async fn write_all_append_grouped(
        &self,
        data: SendableRecordBatchStream,
        context: &Arc<TaskContext>,
    ) -> DFResult<u64> {
        // The commit and publish below run in a task of their own, which holds
        // this permit until it ends (`super::hand_over`). Taken within the
        // caller's write, before anything is buffered.
        let permit = self
            .table
            .admit_write()
            .map_err(datafusion_common::DataFusionError::from)?;
        let grouped = Arc::new(crate::catalog::GroupedInline::default());
        let rows = crate::catalog::with_grouped_inline(Arc::clone(&grouped), async {
            let write_guard =
                super::write_lock_held::acquire_or_share(&self.table.write_lock_arc()).await;
            AppendMutationWriter::new(&self.table, &self.context, context)
                .write(data, write_guard)
                .await
        })
        .await;
        let Some(after_commit) = grouped.take() else {
            // Nothing went inline: the write committed as it went, and only
            // its acknowledgement commit is left.
            let rows = rows?;
            crate::catalog::commit_at_acknowledgement_for(
                self.table.catalog().as_ref(),
                self.table.table_id(),
            )
            .await
            .map_err(|source| datafusion_common::DataFusionError::External(Box::new(source)))?;
            return Ok(rows);
        };
        self.table.seal_unpublished(after_commit.scope());
        // A write that failed part way commits what it already handed to the
        // catalog too, as it would have outside the group, so nothing applied
        // there is left unpublished. A caller dropped while the commit or the
        // publish is in flight drops only this handle: the task still publishes
        // what the commit makes durable, as the overwrite path's does.
        let catalog = Arc::clone(self.table.catalog());
        let table_id = self.table.table_id().to_string();
        let committed = tokio::spawn(async move {
            let _permit = permit;
            let committed = after_commit
                .commit_pending_for(catalog.as_ref(), &table_id)
                .await;
            if committed.is_ok() {
                after_commit.run().await;
            }
            committed
        })
        .await
        .map_err(|source| {
            datafusion_common::DataFusionError::from(super::Error::TaskPanicked {
                table: self.table.table_name().to_string(),
                source,
            })
        })?;
        let rows = rows.map_err(datafusion_common::DataFusionError::from)?;
        committed
            .map_err(|source| datafusion_common::DataFusionError::External(Box::new(source)))?;
        Ok(rows)
    }

    /// Resolve the transaction active on this write's request
    /// context, if any.
    ///
    /// Reads it from the [`runtime_request_context::RequestContext`] typed
    /// extension on the task context (source 1 of `resolve_request_context`) —
    /// the exact context the query builder installed — rather than the
    /// task-local `RequestContext::current`, whose silent internal-context
    /// fallback would make a missed installation publish immediately (an
    /// undetectable atomicity break). Returns the transaction regardless of its
    /// target table; [`Self::write_all_transaction`] enforces the table match
    /// (fail-closed).
    fn active_transaction(&self, context: &Arc<TaskContext>) -> Option<CayenneTransaction> {
        let txn = resolve_request_context(context, false)?.extension::<CayenneTransaction>()?;
        if !txn.is_participant(self.table.table_id()) {
            // A write to a Cayenne table outside the transaction's participant
            // set: mark the transaction fail-closed (its commit aborts) and
            // still route it through the staged path, which REJECTS the write.
            // Returning `None` here would fall through to an immediate publish —
            // an atomicity break if participant registration is ever missed.
            txn.mark_unregistered_read();
        }
        Some(txn)
    }

    /// Stage a write for an active transaction instead of publishing it: take
    /// this table's begin token, stage the rows to an invisible snapshot via
    /// [`CayenneTableProvider::begin_staged_upsert_occ`], and register the handle
    /// on the transaction. The executor publishes (or rolls back) all
    /// participating tables atomically at COMMIT.
    ///
    /// Fail-closed: any shape the staged-upsert substrate cannot publish
    /// atomically — an overwrite, a memory-mode table, or a second write to the
    /// same table in one transaction — is rejected rather than silently published.
    async fn write_all_transaction(
        &self,
        txn: &CayenneTransaction,
        data: SendableRecordBatchStream,
        context: &Arc<TaskContext>,
    ) -> super::Result<u64> {
        let table_id = self.table.table_id();
        if !txn.is_participant(table_id) {
            // Fail-closed: the executor never registered this table as a
            // participant (its begin token was never captured), so its write
            // cannot be committed atomically with the rest. Reject rather than
            // publish; the transaction then aborts (see `active_transaction`).
            return Err(super::Error::Unsupported {
                operation: "write to a table outside the transaction's participant set",
            });
        }
        if self.overwrite != InsertOp::Append {
            return Err(super::Error::Unsupported {
                operation: "transaction overwrite write",
            });
        }
        if self.table.is_memory_resident_mode() {
            return Err(super::Error::Unsupported {
                operation: "transaction write on a memory-mode table",
            });
        }
        // `None` means this table already staged a write — v1 allows one write
        // per table per transaction. Reject rather than publish.
        let Some(token) = txn.take_token(table_id) else {
            return Err(super::Error::Unsupported {
                operation: "more than one write to a table in one transaction",
            });
        };
        let target_partitions = context.session_config().target_partitions();
        // Off-lock staging: encode into an invisible snapshot without holding the
        // write lock. The executor publishes (or rolls back) at COMMIT, where the
        // per-key footprint + write-set are re-checked for a conflict.
        let staged = self
            .table
            .begin_staged_upsert_occ(token, data, target_partitions)
            .await?;
        let row_count = staged.row_count();
        txn.set_staged(table_id, staged);
        Ok(row_count)
    }

    /// Whether this append loads an unkeyed table that holds no rows, such as a
    /// refresh's first load after a cold start. Such a load is written as one
    /// append rather than in publish segments: an unkeyed table compacts its
    /// current files by rewriting the whole table under the write lock, so
    /// segments that each add files toward the compaction trigger would stall
    /// the load behind repeated rewrites of its own rows. Keyed tables keep
    /// segments, each validated against the rows already published.
    ///
    /// The check takes no lock: either path is correct for an unkeyed table, so
    /// a concurrent write only changes which one this append takes.
    async fn is_unkeyed_load_into_empty_table(&self) -> bool {
        let metadata = self.table.metadata();
        metadata.primary_key.is_empty()
            && metadata.on_conflict.is_none()
            && self.table.holds_no_rows().await
    }

    /// Append with bounded ingest-to-queryable latency: consume the input in
    /// segments, each capped by age (`interval`, measured from the segment's
    /// first buffered batch) and by in-memory size, and run the full existing
    /// append write (prepare → stage → publish) per segment under the table
    /// write lock.
    ///
    /// Each segment is exactly one pre-existing whole-stream write, admitted
    /// and committed at its acknowledgement as one, so durability and crash
    /// recovery per segment are unchanged. On a
    /// mid-stream error, segments already published stay published — the same
    /// visible state as if the client had sent them as separate requests;
    /// PK on-conflict handling keeps whole-payload retries convergent. Once a
    /// segment is published, an input error is not retriable: a refresh retries
    /// by reading its source again from the start, which would append the
    /// published rows a second time.
    ///
    /// The size cap bounds buffered memory per active stream (segments are
    /// buffered before writing): the configured target file size, clamped to
    /// [8 MiB, 256 MiB] (256 MiB when size-rolling is disabled).
    async fn write_append_segmented(
        &self,
        mut data: SendableRecordBatchStream,
        context: &Arc<TaskContext>,
        interval: std::time::Duration,
    ) -> super::Result<u64> {
        const MIN_SEGMENT_BYTES: usize = 8 * 1024 * 1024;
        const MAX_SEGMENT_BYTES: usize = 256 * 1024 * 1024;
        let target = self.context.target_file_size_bytes();
        let byte_cap = if target == 0 {
            MAX_SEGMENT_BYTES
        } else {
            target.clamp(MIN_SEGMENT_BYTES, MAX_SEGMENT_BYTES)
        };

        // Each segment commits on its own, so no single flip may publish the
        // write's index entries: a later segment that failed would leave entries
        // visible for rows that never committed. They publish after the write.
        let _one_commit_per_write = self.table.publication_slot().suspend();
        let mut total_rows: u64 = 0;
        let mut segments: u64 = 0;
        let mut stream_ended = false;
        while !stream_ended {
            let mut segment: Vec<arrow::record_batch::RecordBatch> = Vec::new();
            let mut segment_bytes = 0usize;
            let mut deadline: Option<tokio::time::Instant> = None;
            loop {
                if segment_bytes >= byte_cap {
                    break;
                }
                let next = if let Some(deadline) = deadline {
                    match tokio::time::timeout_at(deadline, data.next()).await {
                        Ok(item) => item,
                        Err(_elapsed) => break,
                    }
                } else {
                    // Empty segment: wait for the first batch without a
                    // deadline so an idle stream never publishes empties and
                    // the age budget starts at first buffered data.
                    data.next().await
                };
                match next {
                    Some(Ok(batch)) => {
                        segment_bytes += batch.get_array_memory_size();
                        segment.push(batch);
                        if deadline.is_none() {
                            deadline = Some(tokio::time::Instant::now() + interval);
                        }
                    }
                    Some(Err(e)) => {
                        let e = if segments == 0 {
                            e
                        } else {
                            without_retriable_mark(e)
                        };
                        return Err(e.into());
                    }
                    None => {
                        stream_ended = true;
                        break;
                    }
                }
            }
            if segment.is_empty() {
                continue;
            }
            // The segment is one write, held in memory: resolve the keys its
            // batches repeat before validation sees them. A key repeated across
            // segments is a later write's upsert, which the next segment's
            // validation resolves against the published one.
            let segment = self.table.collapse_buffered_write(segment)?;
            segments += 1;
            let segment_stream: SendableRecordBatchStream =
                Box::pin(RecordBatchStreamAdapter::new(
                    Arc::clone(&self.schema),
                    futures::stream::iter(segment.into_iter().map(Ok)),
                ));
            let segment_start = std::time::Instant::now();
            // Autocommit UPDATE holds `write_lock` across rematerialize +
            // delete + insert. A second acquire deadlocks after the delete
            // has already committed. `acquire_or_share` reuses that hold.
            let write_guard =
                super::write_lock_held::acquire_or_share(&self.table.write_lock_arc()).await;
            // Each segment is a write of its own (`super::hand_over`), and
            // commits at its own acknowledgement while still admitted.
            let permit = self.table.admit_write()?;
            let lock_wait_ms = segment_start.elapsed().as_millis();
            let segment_rows = permit
                .within(async {
                    let rows = self
                        .write_all_append(segment_stream, context, write_guard, false)
                        .await?;
                    crate::catalog::commit_at_acknowledgement_for(
                        self.table.catalog().as_ref(),
                        self.table.table_id(),
                    )
                    .await
                    .map_err(|source| super::Error::Catalog { source })?;
                    Ok::<u64, super::Error>(rows)
                })
                .await?;
            drop(permit);
            total_rows += segment_rows;
            tracing::debug!(
                table = self.table.table_name(),
                segment = segments,
                rows = segment_rows,
                bytes = segment_bytes,
                lock_wait_ms,
                duration_ms = segment_start.elapsed().as_millis(),
                "Streaming append segment published"
            );
        }
        if segments > 1 {
            tracing::debug!(
                table = self.table.table_name(),
                segments,
                rows = total_rows,
                "Streaming append published in segments"
            );
        }
        Ok(total_rows)
    }

    /// The write lock, held, when this append is a refresh's load into a table
    /// that holds no rows, so it can skip the conflict check that finds nothing
    /// to conflict with.
    ///
    /// The table must resolve repeated keys after the write and have no retention
    /// filter (`CayenneTableProvider::takes_first_load`); a keyed table also never
    /// takes a staged append, so no staged publish can land beneath the load.
    /// Emptiness is observed under the lock this returns, which the load holds
    /// until it publishes. This is the only append that takes row versions, which
    /// a refresh hands one only after `CayenneTableProvider::takes_versioned_append`
    /// says it would be taken.
    async fn lock_for_first_load(&self) -> Option<tokio::sync::OwnedMutexGuard<()>> {
        if !self.table.takes_first_load() {
            return None;
        }
        // Autocommit UPDATE already holds `write_lock` across rematerialize +
        // delete + insert. A second acquire deadlocks. First-load is an empty-
        // table optimization; an UPDATE insert is not that path.
        if super::write_lock_held::is_held() {
            return None;
        }
        let write_guard = self.table.write_lock_arc().lock_owned().await;
        self.table.holds_no_rows().await.then_some(write_guard)
    }

    /// Append data from a record batch stream into the Cayenne table.
    ///
    /// Writes data to the current snapshot (via [`CayenneTableProvider::chunk_and_write_parallel`])
    /// or stages a new snapshot when deletion isolation is needed.
    ///
    /// # Write Pipeline
    ///
    /// 1. Checks for pending PK-based deletions
    /// 2. Validates primary key on-conflict constraints via `prepare_stream_for_insert`
    /// 3. Writes data to a new snapshot (if PK-based deletions pending or on-conflict
    ///    deletions exist) or the current snapshot
    /// 4. Applies on-conflict deletion vectors
    /// 5. Applies retention filters
    /// 6. Sorts and rewrites data if configured
    /// 7. Refreshes the listing table
    ///
    /// With `into_empty_table`, the caller observed, under `write_guard`, that
    /// the table holds no rows ([`AppendMutationWriter::into_empty_table`]).
    ///
    /// # Errors
    ///
    /// Returns an error if the data cannot be inserted.
    async fn write_all_append(
        &self,
        data: SendableRecordBatchStream,
        context: &Arc<TaskContext>,
        write_guard: tokio::sync::OwnedMutexGuard<()>,
        into_empty_table: bool,
    ) -> super::Result<u64> {
        let (table, table_context) = (self.table.clone_for_write(), Arc::clone(&self.context));
        let (task_context, permit) = (Arc::clone(context), self.table.admit_write()?);
        run_append(async move {
            let writer = AppendMutationWriter::new(&table, &table_context, &task_context);
            let writer = if into_empty_table {
                writer.into_empty_table()
            } else {
                writer
            };
            permit.within(writer.write(data, write_guard)).await
        })
        .await
    }

    /// Handles overwrite-mode writes by staging the new snapshot via
    /// [`CayenneTableProvider::begin_overwrite`] and then committing it
    /// through a dedicated single-partition transaction.
    ///
    /// 1. [`begin_overwrite`] writes the input stream to a fresh
    ///    `<table_id>/<new_snapshot>/` directory and acquires the table write
    ///    lock. `target_partitions` is sourced from the session config so the
    ///    underlying parallel-writer fan-out matches the rest of the query.
    /// 2. [`PreparedOverwrite::apply_owned_txn`] flips the catalog pointer
    ///    via the trait-based `commit_compaction` (own transaction, with
    ///    retry-on-conflict), preserving exact pre-issue-#10125 retry
    ///    semantics for non-coordinated writes.
    /// 3. [`PreparedOverwrite::finish`] updates the in-memory snapshot id,
    ///    listing table, deletion caches, inlined-data caches, and triggers
    ///    old-snapshot GC.
    ///
    /// Cross-partition coordinators (issue #10125 step 4b) take the same
    /// `PreparedOverwrite` handle and call
    /// [`PreparedOverwrite::apply_in_txn`] inside one shared transaction
    /// so every participating partition's pointer flip is atomic.
    async fn write_all_overwrite(
        &self,
        data: SendableRecordBatchStream,
        context: &Arc<TaskContext>,
    ) -> super::Result<u64> {
        let target_partitions = context.session_config().target_partitions();
        let mut prepared = self.table.begin_overwrite(data, target_partitions).await?;
        // The whole input is written, so every index entry it produced is staged.
        match super::publication::prepare(self.table.publication_slot()).await {
            Ok(publication) => prepared.publish_with(publication),
            Err(error) => {
                // Nothing committed names the snapshot this write staged. Its removal
                // is best effort, and the write's own error is the one to report.
                drop(prepared.rollback().await);
                return Err(error);
            }
        }
        // The durable commit and the publish run on one task that owns the
        // prepared overwrite. A caller dropped while `COMMIT` is in flight drops
        // only this handle: the metastore may still commit, and the task still
        // publishes the snapshot the catalog then points at, instead of leaving the
        // in-memory state, the in-memory CDC tier included, on the replaced one.
        let table = self.table.table_name().to_string();
        tokio::spawn(async move {
            prepared
                .apply_owned_txn()
                .await
                .map_err(super::Error::from)?;
            prepared.finish().await
        })
        .await
        .map_err(|source| super::Error::TaskPanicked { table, source })?
    }
}

/// `error` without the retriable mark [`check_and_mark_retriable_error`] adds.
fn without_retriable_mark(error: DataFusionError) -> DataFusionError {
    match error {
        DataFusionError::External(inner) => match inner.downcast::<RetriableError>() {
            Ok(marked) => match *marked {
                RetriableError::DataRetrievalError { source } => source,
                RetriableError::DataWriteError { source } => DataFusionError::External(source),
            },
            Err(inner) => DataFusionError::External(inner),
        },
        other => other,
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow::array::Int64Array;
    use arrow::record_batch::RecordBatch;
    use arrow_schema::{DataType, Field, Schema};
    use datafusion::datasource::TableProvider;
    use datafusion::datasource::sink::DataSink;
    use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
    use datafusion::prelude::SessionContext;
    use datafusion_common::DataFusionError;
    use datafusion_expr::dml::InsertOp;
    use datafusion_table_providers::util::column_reference::ColumnReference;
    use datafusion_table_providers::util::on_conflict::OnConflict;
    use datafusion_table_providers::util::retriable_error::is_retriable_error;
    use futures::StreamExt;
    use tokio::sync::Notify;

    use super::CayenneDataSink;
    use crate::CayenneCatalog;
    use crate::MetadataCatalog;
    use crate::metadata::{CreateTableOptions, VortexConfig};
    use crate::provider::context::CayenneContext;
    use crate::provider::table::{CayenneTableProvider, CayenneTableProviderBuilder};
    use crate::provider::write_budget::{
        GLOBAL_ENCODE_BUDGET_TEST_LOCK, clear_global_encode_budget, encode_budget_snapshot,
        set_global_encode_concurrency,
    };

    async fn visible_rows(ctx: &SessionContext, provider: &CayenneTableProvider) -> usize {
        let df = ctx
            .read_table(Arc::new(provider.clone_for_write()))
            .expect("read_table");
        df.count().await.expect("count")
    }

    fn keyed_batch(schema: &Arc<Schema>, rows: &[(i64, i64)]) -> RecordBatch {
        RecordBatch::try_new(
            Arc::clone(schema),
            vec![
                Arc::new(Int64Array::from(
                    rows.iter().map(|row| row.0).collect::<Vec<_>>(),
                )),
                Arc::new(Int64Array::from(
                    rows.iter().map(|row| row.1).collect::<Vec<_>>(),
                )),
            ],
        )
        .expect("keyed batch")
    }

    async fn keyed_rows(ctx: &SessionContext, provider: &CayenneTableProvider) -> Vec<(i64, i64)> {
        let batches = ctx
            .read_table(Arc::new(provider.clone_for_write()))
            .expect("read table")
            .collect()
            .await
            .expect("collect table");
        let mut rows = Vec::new();
        for batch in batches {
            let ids = batch
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("ids");
            let values = batch
                .column(1)
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("values");
            for row in 0..batch.num_rows() {
                rows.push((ids.value(row), values.value(row)));
            }
        }
        rows.sort_unstable();
        rows
    }

    async fn keyed_count_sql(ctx: &SessionContext, provider: &CayenneTableProvider) -> i64 {
        ctx.deregister_table("buffered_keys").ok();
        ctx.register_table("buffered_keys", Arc::new(provider.clone_for_write()))
            .expect("register table for count");
        let batches = ctx
            .sql("SELECT COUNT(*) FROM buffered_keys")
            .await
            .expect("count query")
            .collect()
            .await
            .expect("count result");
        let batch = batches.first().expect("one count batch");
        match datafusion_common::ScalarValue::try_from_array(batch.column(0).as_ref(), 0)
            .expect("count scalar")
        {
            datafusion_common::ScalarValue::Int64(Some(count)) => count,
            datafusion_common::ScalarValue::UInt64(Some(count)) => {
                i64::try_from(count).expect("count fits i64")
            }
            other => panic!("unexpected count scalar: {other:?}"),
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn buffered_sink_writes_resolve_keys_before_validation() {
        for memory_mode in [true, false] {
            for overwrite in [true, false] {
                // Whatever `on_conflict` the table stores, its writes keep each
                // key's last copy.
                for policy in [
                    OnConflict::DoNothingAll,
                    OnConflict::DoNothing(ColumnReference::new(vec!["id".to_string()])),
                    OnConflict::Upsert(ColumnReference::new(vec!["id".to_string()])),
                ] {
                    let ctx = SessionContext::new();
                    let temp = tempfile::tempdir().expect("temp dir");
                    let metadata_dir = temp.path().join("metadata");
                    std::fs::create_dir_all(&metadata_dir).expect("metadata dir");
                    let catalog = Arc::new(
                        CayenneCatalog::new(format!(
                            "sqlite://{}/cayenne.db",
                            metadata_dir.display()
                        ))
                        .expect("catalog"),
                    ) as Arc<dyn MetadataCatalog>;
                    catalog.init().await.expect("catalog init");
                    let schema = Arc::new(Schema::new(vec![
                        Field::new("id", DataType::Int64, false),
                        Field::new("value", DataType::Int64, false),
                    ]));
                    let config = VortexConfig {
                        memory_mode,
                        ..VortexConfig::default()
                    };
                    let context = CayenneContext::new(&config, ctx.runtime_env(), "buffered_keys");
                    let provider =
                        CayenneTableProviderBuilder::new(Arc::clone(&catalog), ctx.runtime_env())
                            .with_context(Arc::clone(&context))
                            .create(CreateTableOptions {
                                table_name: "buffered_keys".to_string(),
                                schema: Arc::clone(&schema),
                                primary_key: vec!["id".to_string()],
                                on_conflict: Some(policy.clone()),
                                base_path: temp.path().join("data").display().to_string(),
                                partition_column: None,
                                vortex_config: config,
                            })
                            .await
                            .expect("create table");
                    let op = if overwrite {
                        InsertOp::Overwrite
                    } else {
                        InsertOp::Append
                    };
                    append_rows(
                        &provider,
                        &context,
                        &schema,
                        &ctx,
                        vec![keyed_batch(&schema, &[(9, 90)])],
                    )
                    .await
                    .expect("seed row");
                    let sink = CayenneDataSink::new(
                        provider.clone_for_write(),
                        op,
                        Arc::clone(&schema),
                        Arc::clone(&context),
                    );
                    let batches = vec![
                        keyed_batch(&schema, &[(1, 10), (1, 30), (2, 20)]),
                        keyed_batch(&schema, &[(1, 40)]),
                    ];
                    let stream = Box::pin(RecordBatchStreamAdapter::new(
                        Arc::clone(&schema),
                        futures::stream::iter(batches.into_iter().map(Ok)),
                    ));
                    sink.write_all(stream, &ctx.task_ctx())
                        .await
                        .expect("accepted write");
                    let mut rows = vec![(1, 40), (2, 20)];
                    if !overwrite {
                        rows.push((9, 90));
                    }
                    assert_eq!(keyed_rows(&ctx, &provider).await, rows, "{policy:?}");
                    assert_eq!(
                        keyed_count_sql(&ctx, &provider).await,
                        i64::try_from(rows.len()).expect("row count fits i64")
                    );
                    if !memory_mode {
                        assert_eq!(
                            provider.cached_inlined_row_count(),
                            i64::try_from(rows.len()).expect("row count fits i64"),
                            "the file-mode write used the inline tier"
                        );
                    }
                    if !memory_mode {
                        let before_reopen = keyed_rows(&ctx, &provider).await;
                        let reopened = CayenneTableProviderBuilder::new(
                            Arc::clone(&catalog),
                            ctx.runtime_env(),
                        )
                        .with_context(Arc::clone(&context))
                        .open("buffered_keys")
                        .await
                        .expect("reopen durable table");
                        assert_eq!(keyed_rows(&ctx, &reopened).await, before_reopen);
                        assert_eq!(
                            keyed_count_sql(&ctx, &reopened).await,
                            i64::try_from(before_reopen.len()).expect("row count fits i64")
                        );
                    }
                }
            }
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn unkeyed_stream_publish_interval_publishes_before_stream_end() {
        assert_segment_visibility(false).await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn keyed_append_waits_for_stream_end() {
        assert_segment_visibility(true).await;
    }

    /// A refresh retries a retriable error by reading its source again from the start.
    /// That is safe until a segmented append publishes a segment; after it, a retry would
    /// append the published rows a second time, so the error must not be retriable.
    #[tokio::test(flavor = "multi_thread")]
    async fn segmented_append_input_error_is_retriable_only_before_a_segment_publishes() {
        let ctx = SessionContext::new();
        let temp_dir = tempfile::tempdir().expect("temp dir");
        let metadata_dir = format!("{}/metadata", temp_dir.path().to_str().expect("path"));
        let data_dir = format!("{}/data", temp_dir.path().to_str().expect("path"));
        std::fs::create_dir_all(&metadata_dir).expect("metadata dir");
        let connection_string = format!("sqlite://{metadata_dir}/cayenne.db");
        let catalog = Arc::new(CayenneCatalog::new(connection_string).expect("catalog"))
            as Arc<dyn MetadataCatalog>;
        catalog.init().await.expect("catalog init");

        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
        let vortex_config = VortexConfig {
            stream_publish_interval_ms: 100,
            ..VortexConfig::default()
        };
        let context = CayenneContext::new(&vortex_config, ctx.runtime_env(), "seg_err");
        let sink_context = Arc::clone(&context);
        let options = CreateTableOptions {
            table_name: "seg_err".to_string(),
            schema: Arc::clone(&schema),
            primary_key: vec![],
            on_conflict: None,
            base_path: data_dir,
            partition_column: None,
            vortex_config,
        };
        let provider = CayenneTableProviderBuilder::new(Arc::clone(&catalog), ctx.runtime_env())
            .with_context(context)
            .create(options)
            .await
            .expect("table created");
        // A stored row, so the appends below take the segmented path.
        append_rows(
            &provider,
            &sink_context,
            &schema,
            &ctx,
            vec![int64_batch(&schema, vec![100])],
        )
        .await
        .expect("seed");
        let sink = || {
            CayenneDataSink::new(
                provider.clone_for_write(),
                InsertOp::Append,
                Arc::clone(&schema),
                Arc::clone(&sink_context),
            )
        };
        let source_error = || DataFusionError::Execution("source connection closed".to_string());

        // The input fails before any segment is published: nothing is visible, so the
        // refresh may retry.
        let failing = futures::stream::iter(vec![Err(source_error())]);
        let stream = Box::pin(RecordBatchStreamAdapter::new(Arc::clone(&schema), failing));
        let error = sink()
            .write_all(stream, &ctx.task_ctx())
            .await
            .expect_err("the input failed");
        assert!(
            is_retriable_error(&error),
            "an error before any segment publishes is retriable: {error}"
        );
        assert_eq!(
            visible_rows(&ctx, &provider).await,
            1,
            "nothing was appended"
        );

        // The input fails after the first segment is published.
        let published = Arc::new(Notify::new());
        let published_for_stream = Arc::clone(&published);
        let stream_schema = Arc::clone(&schema);
        let batches = futures::stream::unfold(0_i64, move |i| {
            let published = Arc::clone(&published_for_stream);
            let schema = Arc::clone(&stream_schema);
            async move {
                match i {
                    0 => Some((Ok(int64_batch(&schema, vec![1, 2])), 1)),
                    1 => {
                        published.notified().await;
                        Some((Err(source_error()), 2))
                    }
                    _ => None,
                }
            }
        });
        let stream = Box::pin(RecordBatchStreamAdapter::new(Arc::clone(&schema), batches));
        let sink = sink();
        let task_ctx = ctx.task_ctx();
        let write = tokio::spawn(async move { sink.write_all(stream, &task_ctx).await });
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(15);
        while visible_rows(&ctx, &provider).await != 3 {
            assert!(
                std::time::Instant::now() < deadline,
                "the first segment was not published while the stream was open"
            );
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        }
        published.notify_one();
        let error = write.await.expect("join").expect_err("the input failed");
        assert!(
            !is_retriable_error(&error),
            "an error after a segment publishes is not retriable: {error}"
        );
        assert_eq!(
            error.to_string(),
            "Execution error: source connection closed",
            "the source error is reported unchanged"
        );
        assert_eq!(
            visible_rows(&ctx, &provider).await,
            3,
            "the published segment stays visible"
        );
    }

    /// An insert of rows its caller holds and acknowledges together is never
    /// published in parts: rows that waited past the publish interval are not
    /// visible while it runs, and an error at its end leaves none stored, so a
    /// caller that sends them again stores each once.
    #[tokio::test(flavor = "multi_thread")]
    async fn an_insert_as_one_write_publishes_no_part_when_it_fails() {
        const INTERVAL_MS: u64 = 100;
        let ctx = SessionContext::new();
        let temp_dir = tempfile::tempdir().expect("temp dir");
        let metadata_dir = format!("{}/metadata", temp_dir.path().to_str().expect("path"));
        let data_dir = format!("{}/data", temp_dir.path().to_str().expect("path"));
        std::fs::create_dir_all(&metadata_dir).expect("metadata dir");
        let connection_string = format!("sqlite://{metadata_dir}/cayenne.db");
        let catalog = Arc::new(CayenneCatalog::new(connection_string).expect("catalog"))
            as Arc<dyn MetadataCatalog>;
        catalog.init().await.expect("catalog init");
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
        let vortex_config = VortexConfig {
            stream_publish_interval_ms: INTERVAL_MS,
            ..VortexConfig::default()
        };
        // Two tables written the same way, but for the marker: the unmarked
        // one shows when a part of a write past its publish interval is
        // published, and the marked one must have published none by then.
        let mut tables = Vec::with_capacity(2);
        for name in ["one_write", "in_parts"] {
            let context = CayenneContext::new(&vortex_config, ctx.runtime_env(), name);
            let provider =
                CayenneTableProviderBuilder::new(Arc::clone(&catalog), ctx.runtime_env())
                    .with_context(Arc::clone(&context))
                    .create(CreateTableOptions {
                        table_name: name.to_string(),
                        schema: Arc::clone(&schema),
                        primary_key: vec![],
                        on_conflict: None,
                        base_path: format!("{data_dir}/{name}"),
                        partition_column: None,
                        vortex_config: vortex_config.clone(),
                    })
                    .await
                    .expect("table created");
            // A stored row, so an unmarked append takes the segmented path.
            append_rows(
                &provider,
                &context,
                &schema,
                &ctx,
                vec![int64_batch(&schema, vec![100])],
            )
            .await
            .expect("seed");
            tables.push((provider, context));
        }

        // Each input sends its rows, then waits until the test lets it fail.
        // The unmarked one sends its rows only once the marked sink has taken
        // its own, so the marked sink has held its rows at least as long when
        // the unmarked one publishes.
        let fail = Arc::new(tokio::sync::Semaphore::new(0));
        let marked_took_its_rows = Arc::new(tokio::sync::Semaphore::new(0));
        let mut writes = Vec::with_capacity(2);
        for ((provider, context), marked) in tables.iter().zip([true, false]) {
            let stream_schema = Arc::clone(&schema);
            let release = Arc::clone(&fail);
            let marked_took = Arc::clone(&marked_took_its_rows);
            let batches = futures::stream::unfold(0_i64, move |i| {
                let schema = Arc::clone(&stream_schema);
                let release = Arc::clone(&release);
                let marked_took = Arc::clone(&marked_took);
                async move {
                    match i {
                        0 => {
                            if !marked {
                                marked_took.acquire().await.expect("open").forget();
                            }
                            Some((Ok(int64_batch(&schema, vec![1, 2])), 1))
                        }
                        1 => {
                            // Asked for more: the sink has taken the rows.
                            if marked {
                                marked_took.add_permits(1);
                            }
                            release.acquire().await.expect("open").forget();
                            Some((
                                Err(DataFusionError::Execution("connection closed".to_string())),
                                2,
                            ))
                        }
                        _ => None,
                    }
                }
            });
            let stream = Box::pin(RecordBatchStreamAdapter::new(Arc::clone(&schema), batches));
            let sink = CayenneDataSink::new(
                provider.clone_for_write(),
                InsertOp::Append,
                Arc::clone(&schema),
                Arc::clone(context),
            );
            let mut config = ctx.copied_config();
            if marked {
                config = config.with_extension(Arc::new(datafusion_dml::InsertAsOneWrite));
            }
            let task_ctx = Arc::new(
                datafusion_execution::TaskContext::from(&ctx.state()).with_session_config(config),
            );
            writes.push(tokio::spawn(async move {
                sink.write_all(stream, &task_ctx).await
            }));
        }
        let (one_write, in_parts) = (&tables[0].0, &tables[1].0);
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
        while visible_rows(&ctx, in_parts).await < 3 {
            assert!(
                std::time::Instant::now() < deadline,
                "premise: the unmarked insert published its rows past its publish interval"
            );
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        assert_eq!(
            visible_rows(&ctx, one_write).await,
            1,
            "no part of the marked insert is visible while it runs, past its publish interval"
        );
        fail.add_permits(writes.len());
        for write in writes {
            write.await.expect("join").expect_err("the input failed");
        }
        assert_eq!(
            visible_rows(&ctx, one_write).await,
            1,
            "the failed insert stored none of its rows"
        );
        assert_eq!(
            visible_rows(&ctx, in_parts).await,
            3,
            "premise: the unmarked insert's published part stays"
        );
    }

    /// The `.vortex` files under `dir`, at any depth.
    fn data_files_under(dir: &std::path::Path) -> usize {
        let Ok(entries) = std::fs::read_dir(dir) else {
            return 0;
        };
        entries
            .flatten()
            .map(|entry| entry.path())
            .map(|path| {
                if path.is_dir() {
                    data_files_under(&path)
                } else {
                    usize::from(path.extension().is_some_and(|ext| ext == "vortex"))
                }
            })
            .sum()
    }

    /// A plain append whose rows pass the inline admission cap is written as
    /// data files, planned from the size its insert states
    /// ([`datafusion_dml::InsertSizeBytes`]): as many files, encoded side by
    /// side, as that size fills, up to the table's write concurrency. The same
    /// rows with no stated size are planned from the few the admission buffer
    /// held when its cap tripped, and go to one file on one encoder.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_plain_append_is_planned_from_the_size_its_insert_states() {
        const BATCHES: i64 = 8;
        const ROWS_EACH: i64 = 10_000;
        const WRITE_CONCURRENCY: usize = 2;
        // No encode budget is installed, so a write encodes on every shard it
        // plans, and the files it leaves count them.
        let _serialized = crate::provider::write_budget::GLOBAL_ENCODE_BUDGET_TEST_LOCK
            .lock()
            .await;
        let ctx = SessionContext::new();
        let temp_dir = tempfile::tempdir().expect("temp dir");
        let metadata_dir = format!("{}/metadata", temp_dir.path().to_str().expect("path"));
        let data_dir = format!("{}/data", temp_dir.path().to_str().expect("path"));
        std::fs::create_dir_all(&metadata_dir).expect("metadata dir");
        let connection_string = format!("sqlite://{metadata_dir}/cayenne.db");
        let catalog = Arc::new(CayenneCatalog::new(connection_string).expect("catalog"))
            as Arc<dyn MetadataCatalog>;
        catalog.init().await.expect("catalog init");
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
        let vortex_config = VortexConfig {
            write_concurrency: Some(WRITE_CONCURRENCY),
            // Two of the eight batches pass the cap, so each append below is
            // written as data files, with 20,000 of its 80,000 rows buffered.
            inline_max_rows: 15_000,
            // No compaction pass merges the files before they are counted.
            compaction_trigger_files: 1_000,
            compaction_background_interval_ms: 3_600_000,
            ..VortexConfig::default()
        };
        for (name, states_its_size, files) in
            [("stated", true, WRITE_CONCURRENCY), ("unstated", false, 1)]
        {
            let context = CayenneContext::new(&vortex_config, ctx.runtime_env(), name);
            let provider =
                CayenneTableProviderBuilder::new(Arc::clone(&catalog), ctx.runtime_env())
                    .with_context(Arc::clone(&context))
                    .create(CreateTableOptions {
                        table_name: name.to_string(),
                        schema: Arc::clone(&schema),
                        primary_key: vec![],
                        on_conflict: None,
                        base_path: format!("{data_dir}/{name}"),
                        partition_column: None,
                        vortex_config: vortex_config.clone(),
                    })
                    .await
                    .expect("table created");
            // A stored row, kept inline: the append below is not a first load.
            append_rows(
                &provider,
                &context,
                &schema,
                &ctx,
                vec![int64_batch(&schema, vec![-1])],
            )
            .await
            .expect("seed");
            let table_dir = std::path::PathBuf::from(format!("{data_dir}/{name}"));
            assert_eq!(
                data_files_under(&table_dir),
                0,
                "{name}: premise: the seed row is stored inline"
            );

            let mut config = ctx
                .copied_config()
                .with_extension(Arc::new(datafusion_dml::InsertAsOneWrite));
            if states_its_size {
                // Four target files: past the write concurrency whatever the
                // size of one encode shard, which is at most a target file.
                let bytes = 4 * context.target_file_size_bytes() as u64;
                config = config.with_extension(Arc::new(datafusion_dml::InsertSizeBytes(bytes)));
            }
            let task_ctx = Arc::new(
                datafusion_execution::TaskContext::from(&ctx.state()).with_session_config(config),
            );
            let batches: Vec<datafusion::error::Result<RecordBatch>> = (0..BATCHES)
                .map(|batch| {
                    Ok(int64_batch(
                        &schema,
                        (batch * ROWS_EACH..(batch + 1) * ROWS_EACH).collect(),
                    ))
                })
                .collect();
            let stream = Box::pin(RecordBatchStreamAdapter::new(
                Arc::clone(&schema),
                futures::stream::iter(batches),
            ));
            let sink = CayenneDataSink::new(
                provider.clone_for_write(),
                InsertOp::Append,
                Arc::clone(&schema),
                Arc::clone(&context),
            );
            let rows = sink.write_all(stream, &task_ctx).await.expect("append");
            assert_eq!(rows, 80_000, "{name}: the append reports every row");
            assert_eq!(
                data_files_under(&table_dir),
                files,
                "{name}: the data files the append wrote"
            );
            assert_eq!(
                visible_rows(&ctx, &provider).await,
                80_001,
                "{name}: the seed row and every appended row are stored once"
            );
        }
    }

    async fn assert_segment_visibility(keyed: bool) {
        let ctx = SessionContext::new();
        let temp_dir = tempfile::tempdir().expect("temp dir");
        let metadata_dir = format!("{}/metadata", temp_dir.path().to_str().expect("path"));
        let data_dir = format!("{}/data", temp_dir.path().to_str().expect("path"));
        std::fs::create_dir_all(&metadata_dir).expect("metadata dir");
        let connection_string = format!("sqlite://{metadata_dir}/cayenne.db");
        let catalog = Arc::new(CayenneCatalog::new(connection_string).expect("catalog"))
            as Arc<dyn MetadataCatalog>;
        catalog.init().await.expect("catalog init");

        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
        let vortex_config = VortexConfig {
            stream_publish_interval_ms: 100,
            ..VortexConfig::default()
        };
        let context = CayenneContext::new(&vortex_config, ctx.runtime_env(), "seg_pub");
        let sink_context = Arc::clone(&context);
        let options = CreateTableOptions {
            table_name: "seg_pub".to_string(),
            schema: Arc::clone(&schema),
            primary_key: if keyed {
                vec!["id".to_string()]
            } else {
                vec![]
            },
            on_conflict: keyed
                .then(|| OnConflict::Upsert(ColumnReference::new(vec!["id".to_string()]))),
            base_path: data_dir,
            partition_column: None,
            vortex_config,
        };
        let provider = CayenneTableProviderBuilder::new(Arc::clone(&catalog), ctx.runtime_env())
            .with_context(context)
            .create(options)
            .await
            .expect("table created");
        // Exercise append validation against a stored row.
        append_rows(
            &provider,
            &sink_context,
            &schema,
            &ctx,
            vec![int64_batch(&schema, vec![100])],
        )
        .await
        .expect("seed");

        let first_consumed = Arc::new(Notify::new());
        let consumed_for_stream = Arc::clone(&first_consumed);
        let release_second = Arc::new(Notify::new());
        let release_for_stream = Arc::clone(&release_second);
        let stream_schema = Arc::clone(&schema);
        let batches = futures::stream::unfold(0_i64, move |i| {
            let consumed = Arc::clone(&consumed_for_stream);
            let release = Arc::clone(&release_for_stream);
            let schema = Arc::clone(&stream_schema);
            async move {
                match i {
                    0 => {
                        let batch = RecordBatch::try_new(
                            Arc::clone(&schema),
                            vec![Arc::new(Int64Array::from(vec![1_i64, 2]))],
                        )
                        .expect("batch");
                        Some((Ok(batch), 1))
                    }
                    1 => {
                        consumed.notify_one();
                        release.notified().await;
                        let batch = RecordBatch::try_new(
                            Arc::clone(&schema),
                            vec![Arc::new(Int64Array::from(vec![3_i64]))],
                        )
                        .expect("batch");
                        Some((Ok(batch), 2))
                    }
                    _ => None,
                }
            }
        });
        let stream = Box::pin(RecordBatchStreamAdapter::new(Arc::clone(&schema), batches));

        let sink = CayenneDataSink::new(
            provider.clone_for_write(),
            InsertOp::Append,
            Arc::clone(&schema),
            sink_context,
        );
        let task_ctx = ctx.task_ctx();
        let write = tokio::spawn(async move { sink.write_all(stream, &task_ctx).await });

        tokio::time::timeout(
            std::time::Duration::from_secs(15),
            first_consumed.notified(),
        )
        .await
        .expect("the sink consumed the first input batch");
        if keyed {
            tokio::time::sleep(std::time::Duration::from_millis(300)).await;
            assert_eq!(
                visible_rows(&ctx, &provider).await,
                1,
                "only prior data is visible"
            );
            assert!(!write.is_finished(), "the statement is still reading input");
        } else {
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(15);
            loop {
                if visible_rows(&ctx, &provider).await == 3 {
                    break;
                }
                assert!(
                    std::time::Instant::now() < deadline,
                    "first segment was not published while the stream was open"
                );
                tokio::time::sleep(std::time::Duration::from_millis(50)).await;
            }
        }

        release_second.notify_one();
        let written = write.await.expect("join").expect("write_all");
        assert_eq!(written, 3, "all rows accounted across segments");
        assert_eq!(
            visible_rows(&ctx, &provider).await,
            4,
            "all rows visible after stream end"
        );
    }

    /// While the source of a refresh has sent nothing yet, the refresh holds
    /// nothing a write to the same table needs.
    #[tokio::test(flavor = "multi_thread")]
    async fn refresh_with_a_silent_source_does_not_block_its_table() {
        assert_eq!(writes_during_refresh(1, 0, "t").await, (1, true));
    }

    /// While the source of a refresh is sending, the refresh holds nothing a
    /// write to another table needs, also with an encode budget of one permit.
    #[tokio::test(flavor = "multi_thread")]
    async fn refresh_with_a_slow_source_does_not_block_other_tables() {
        assert_eq!(writes_during_refresh(1, 1, "u").await, (1, true));
    }

    /// A first load holds its permit until its source ends: the permits bound the
    /// memory of many first loads at once.
    #[tokio::test(flavor = "multi_thread")]
    async fn first_load_takes_encode_permits() {
        assert_eq!(writes_during_refresh(0, 1, "u").await, (0, false));
    }

    /// Appends to table `t`, which holds `stored` rows, as a refresh does, from a
    /// source that goes silent after `sent` rows. How many permits of an encode
    /// budget of one are free then, and whether a write to table `into` finishes
    /// meanwhile.
    async fn writes_during_refresh(stored: usize, sent: usize, into: &str) -> (u64, bool) {
        use datafusion_expr::{col, lit};

        let ctx = SessionContext::new();
        let temp_dir = tempfile::tempdir().expect("temp dir");
        let metadata_dir = format!("{}/metadata", temp_dir.path().to_str().expect("path"));
        std::fs::create_dir_all(&metadata_dir).expect("metadata dir");
        let connection_string = format!("sqlite://{metadata_dir}/cayenne.db");
        let catalog = Arc::new(CayenneCatalog::new(connection_string).expect("catalog"))
            as Arc<dyn MetadataCatalog>;
        catalog.init().await.expect("catalog init");

        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
        let mut tables = std::collections::HashMap::new();
        for name in ["t", "u"] {
            let vortex_config = VortexConfig {
                stream_publish_interval_ms: 100,
                // As on one core: a write that may use more encoders reads a small
                // input before it takes its permits.
                write_concurrency: Some(1),
                ..VortexConfig::default()
            };
            let context = CayenneContext::new(&vortex_config, ctx.runtime_env(), name);
            let options = CreateTableOptions {
                table_name: name.to_string(),
                schema: Arc::clone(&schema),
                primary_key: vec![],
                on_conflict: None,
                base_path: format!("{}/{name}", temp_dir.path().to_str().expect("path")),
                partition_column: None,
                vortex_config,
            };
            let provider =
                CayenneTableProviderBuilder::new(Arc::clone(&catalog), ctx.runtime_env())
                    .with_context(Arc::clone(&context))
                    // Matches no row. A table with a retention filter writes its
                    // files at once instead of keeping a small write in memory.
                    .with_retention_filters(vec![col("id").lt(lit(0_i64))])
                    .create(options)
                    .await
                    .expect("table created");
            tables.insert(name, (provider, context));
        }

        let (refreshed, refreshed_context) = &tables["t"];
        for _ in 0..stored {
            let row = vec![int64_batch(&schema, vec![0])];
            append_rows(refreshed, refreshed_context, &schema, &ctx, row)
                .await
                .expect("stored row");
        }
        // The table counts as empty until its file list has the stored row.
        refreshed.flush_pending_maintenance().await.expect("flush");

        let _serialized = GLOBAL_ENCODE_BUDGET_TEST_LOCK.lock().await;
        set_global_encode_concurrency(1);

        let silent = Arc::new(Notify::new());
        let resume = Arc::new(Notify::new());
        let (now_silent, resumed) = (Arc::clone(&silent), Arc::clone(&resume));
        let last = int64_batch(&schema, vec![1]);
        let source = futures::stream::iter(vec![last.clone(); sent].into_iter().map(Ok)).chain(
            futures::stream::once(async move {
                now_silent.notify_one();
                resumed.notified().await;
                Ok(last)
            }),
        );
        let sink = CayenneDataSink::new(
            refreshed.clone_for_write(),
            InsertOp::Append,
            Arc::clone(&schema),
            Arc::clone(refreshed_context),
        );
        let as_one = SessionContext::new_with_config_rt(
            ctx.copied_config()
                .with_extension(Arc::new(datafusion_dml::InsertAsOneWrite)),
            ctx.runtime_env(),
        )
        .task_ctx();
        let stream = Box::pin(RecordBatchStreamAdapter::new(Arc::clone(&schema), source));
        let refresh = tokio::spawn(async move { sink.write_all(stream, &as_one).await });

        let limit = std::time::Duration::from_secs(5);
        let went_silent = tokio::time::timeout(limit, silent.notified()).await;
        let free = encode_budget_snapshot().expect("a budget").available;
        let (provider, context) = &tables[into];
        let row = vec![int64_batch(&schema, vec![100])];
        let write = append_rows(provider, context, &schema, &ctx, row);
        tokio::pin!(write);
        let finished = tokio::time::timeout(limit, &mut write).await;
        resume.notify_one();
        // A late write can hold the lock the refresh needs next: poll both.
        let (in_time, (rows, result)) = match finished {
            Ok(result) => (true, (refresh.await, result)),
            Err(_) => (false, tokio::join!(refresh, write)),
        };
        let rows = rows.expect("join");
        clear_global_encode_budget();

        went_silent.expect("the refresh reads its source until that is silent");
        result.expect("write");
        assert_eq!(rows.expect("refresh"), sent as u64 + 1);
        let visible = visible_rows(&ctx, refreshed).await;
        assert_eq!(visible, stored + sent + 1 + usize::from(into == "t"));
        (free, in_time)
    }

    /// Regression test for slow cold starts of an unkeyed, sorted `append`
    /// acceleration. A load into an empty unkeyed table publishes once, when its
    /// input ends: if it published in segments, every few segments would trigger a
    /// compaction that rewrites the whole table under the write lock while the
    /// load waits.
    #[tokio::test(flavor = "multi_thread")]
    async fn unkeyed_load_into_empty_table_publishes_once() {
        // Each input batch exceeds the minimum segment size (8 MiB), so a
        // segmented write would cut one segment per batch.
        const BATCHES: i64 = 5;
        const ROWS_PER_BATCH: i64 = 600_000;
        const TAIL_ROWS: i64 = 10;

        let ctx = SessionContext::new();
        let temp_dir = tempfile::tempdir().expect("temp dir");
        let metadata_dir = format!("{}/metadata", temp_dir.path().to_str().expect("path"));
        let data_dir = format!("{}/data", temp_dir.path().to_str().expect("path"));
        std::fs::create_dir_all(&metadata_dir).expect("metadata dir");
        let connection_string = format!("sqlite://{metadata_dir}/cayenne.db");
        let catalog = Arc::new(CayenneCatalog::new(connection_string).expect("catalog"))
            as Arc<dyn MetadataCatalog>;
        catalog.init().await.expect("catalog init");

        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("k", DataType::Int64, false),
        ]));
        let vortex_config = VortexConfig {
            stream_publish_interval_ms: 60_000,
            target_vortex_file_size_mb: 8,
            compaction_trigger_files: 4,
            write_concurrency: Some(2),
            sort_columns: vec!["k".to_string()],
            ..VortexConfig::default()
        };
        let context = CayenneContext::new(&vortex_config, ctx.runtime_env(), "first_load");
        let sink_context = Arc::clone(&context);
        let options = CreateTableOptions {
            table_name: "first_load".to_string(),
            schema: Arc::clone(&schema),
            primary_key: vec![],
            on_conflict: None,
            base_path: data_dir,
            partition_column: None,
            vortex_config,
        };
        let provider = CayenneTableProviderBuilder::new(Arc::clone(&catalog), ctx.runtime_env())
            .with_context(context)
            .create(options)
            .await
            .expect("table created");
        let created_snapshot = provider.get_current_snapshot_id();

        let input_consumed = Arc::new(Notify::new());
        let consumed_for_stream = Arc::clone(&input_consumed);
        let release_tail = Arc::new(Notify::new());
        let release_for_stream = Arc::clone(&release_tail);
        let stream_schema = Arc::clone(&schema);
        let batches = futures::stream::unfold(0_i64, move |i| {
            let consumed = Arc::clone(&consumed_for_stream);
            let release = Arc::clone(&release_for_stream);
            let schema = Arc::clone(&stream_schema);
            async move {
                match i {
                    i if i < BATCHES => Some((
                        Ok(id_key_batch(&schema, i * ROWS_PER_BATCH, ROWS_PER_BATCH)),
                        i + 1,
                    )),
                    i if i == BATCHES => {
                        // Every bulk batch has been read; hold the input open.
                        consumed.notify_one();
                        release.notified().await;
                        Some((
                            Ok(id_key_batch(&schema, BATCHES * ROWS_PER_BATCH, TAIL_ROWS)),
                            i + 1,
                        ))
                    }
                    _ => None,
                }
            }
        });
        let stream = Box::pin(RecordBatchStreamAdapter::new(Arc::clone(&schema), batches));
        let sink = CayenneDataSink::new(
            provider.clone_for_write(),
            InsertOp::Append,
            Arc::clone(&schema),
            sink_context,
        );
        let task_ctx = ctx.task_ctx();
        let write = tokio::spawn(async move { sink.write_all(stream, &task_ctx).await });

        tokio::time::timeout(
            std::time::Duration::from_secs(60),
            input_consumed.notified(),
        )
        .await
        .expect("the sink read every bulk batch");
        assert_eq!(
            visible_rows(&ctx, &provider).await,
            0,
            "no part of the load is published while its input is open"
        );
        assert!(!write.is_finished(), "the load is still reading input");

        release_tail.notify_one();
        let total_rows = BATCHES * ROWS_PER_BATCH + TAIL_ROWS;
        let written = write.await.expect("join").expect("write_all");
        assert_eq!(written, u64::try_from(total_rows).expect("non-negative"));
        provider
            .drain_in_flight_maintenance()
            .await
            .expect("drain maintenance");
        assert_eq!(
            provider.get_current_snapshot_id(),
            created_snapshot,
            "the load's files were not rewritten by compaction"
        );

        ctx.register_table("first_load", Arc::new(provider.clone_for_write()))
            .expect("register");
        let got = ctx
            .sql("SELECT COUNT(*), COUNT(DISTINCT id), SUM(id), MIN(id), MAX(id) FROM first_load")
            .await
            .expect("plan")
            .collect()
            .await
            .expect("query");
        let row = &got[0];
        let value = |column: usize| {
            row.column(column)
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("int64 aggregate")
                .value(0)
        };
        assert_eq!(value(0), total_rows, "row count");
        assert_eq!(value(1), total_rows, "every row once");
        assert_eq!(value(2), total_rows * (total_rows - 1) / 2, "id sum");
        assert_eq!(value(3), 0, "min id");
        assert_eq!(value(4), total_rows - 1, "max id");
    }

    /// Rows `start..start + rows` with a scattered sort key, so the encoded files
    /// are not trivially small.
    fn id_key_batch(schema: &Arc<Schema>, start: i64, rows: i64) -> RecordBatch {
        let ids: Vec<i64> = (start..start + rows).collect();
        let keys: Vec<i64> = ids
            .iter()
            .map(|id| id.wrapping_mul(2_654_435_761).rem_euclid(1_000_003))
            .collect();
        RecordBatch::try_new(
            Arc::clone(schema),
            vec![
                Arc::new(Int64Array::from(ids)),
                Arc::new(Int64Array::from(keys)),
            ],
        )
        .expect("batch")
    }

    fn int64_batch(schema: &Arc<Schema>, values: Vec<i64>) -> RecordBatch {
        RecordBatch::try_new(Arc::clone(schema), vec![Arc::new(Int64Array::from(values))])
            .expect("batch")
    }

    async fn append_rows(
        provider: &CayenneTableProvider,
        context: &Arc<CayenneContext>,
        schema: &Arc<Schema>,
        ctx: &SessionContext,
        batches: Vec<RecordBatch>,
    ) -> datafusion::error::Result<u64> {
        let stream = Box::pin(RecordBatchStreamAdapter::new(
            Arc::clone(schema),
            futures::stream::iter(batches.into_iter().map(Ok)),
        ));
        let sink = CayenneDataSink::new(
            provider.clone_for_write(),
            InsertOp::Append,
            Arc::clone(schema),
            Arc::clone(context),
        );
        sink.write_all(stream, &ctx.task_ctx()).await
    }

    /// Each row's time, read from the second column, as a refresh supplies it from a
    /// dataset's `time_column`.
    #[derive(Debug)]
    struct SecondColumnVersions;

    impl util::session_state::RowVersions for SecondColumnVersions {
        fn versions(&self, batch: &RecordBatch) -> datafusion::error::Result<Int64Array> {
            batch
                .column(1)
                .as_any()
                .downcast_ref::<Int64Array>()
                .cloned()
                .ok_or_else(|| DataFusionError::Internal("versions are not Int64".to_string()))
        }
    }

    /// `takes_versioned_append` is the question a refresh asks before it hands an
    /// append its row versions, so it must answer what the sink then does: a `true`
    /// the sink refuses fails every refresh (#14876, #14883), and a `false` for an
    /// append the sink would take makes the refresh resolve the versions itself.
    #[tokio::test(flavor = "multi_thread")]
    async fn takes_versioned_append_answers_what_the_sink_does() {
        use datafusion_expr::{col, lit};

        /// The tables a refresh can append to with row versions.
        #[derive(Clone, Copy, Debug)]
        enum Shape {
            EmptyKeyed,
            HoldsRows,
            RetentionFilter,
            WithoutOnConflict,
            MemoryMode,
        }
        for shape in [
            Shape::EmptyKeyed,
            Shape::HoldsRows,
            Shape::RetentionFilter,
            Shape::WithoutOnConflict,
            Shape::MemoryMode,
        ] {
            let name = format!("{shape:?}");
            // Only a first load into a table that holds no rows can order a key's
            // copies by version.
            let takes = matches!(shape, Shape::EmptyKeyed);
            let ctx = SessionContext::new();
            let temp_dir = tempfile::tempdir().expect("temp dir");
            let metadata_dir = format!("{}/metadata", temp_dir.path().to_str().expect("path"));
            let data_dir = format!("{}/data", temp_dir.path().to_str().expect("path"));
            std::fs::create_dir_all(&metadata_dir).expect("metadata dir");
            let catalog = Arc::new(
                CayenneCatalog::new(format!("sqlite://{metadata_dir}/cayenne.db"))
                    .expect("catalog"),
            ) as Arc<dyn MetadataCatalog>;
            catalog.init().await.expect("catalog init");

            let schema = Arc::new(Schema::new(vec![
                Field::new("id", DataType::Int64, false),
                Field::new("version", DataType::Int64, false),
            ]));
            let vortex_config = VortexConfig {
                memory_mode: matches!(shape, Shape::MemoryMode),
                ..VortexConfig::default()
            };
            let context = CayenneContext::new(&vortex_config, ctx.runtime_env(), "versioned");
            let options = CreateTableOptions {
                table_name: "versioned".to_string(),
                schema: Arc::clone(&schema),
                primary_key: vec!["id".to_string()],
                // `cayenne_pk_conflict_detection: none` creates a keyed table without
                // `on_conflict`.
                on_conflict: (!matches!(shape, Shape::WithoutOnConflict))
                    .then(|| OnConflict::Upsert(ColumnReference::new(vec!["id".to_string()]))),
                base_path: data_dir,
                partition_column: None,
                vortex_config,
            };
            let mut builder =
                CayenneTableProviderBuilder::new(Arc::clone(&catalog), ctx.runtime_env())
                    .with_context(Arc::clone(&context));
            if matches!(shape, Shape::RetentionFilter) {
                builder = builder.with_retention_filters(vec![col("id").lt(lit(0_i64))]);
            }
            let provider = builder.create(options).await.expect("table created");
            let holds_rows = matches!(shape, Shape::HoldsRows);
            if holds_rows {
                append_rows(
                    &provider,
                    &context,
                    &schema,
                    &ctx,
                    vec![keyed_batch(&schema, &[(9, 1)])],
                )
                .await
                .expect("seed write");
            }

            assert_eq!(provider.takes_versioned_append().await, takes, "{name}");

            // Two copies of key 1 in one write, the newer first: ordering them by
            // arrival would keep the older.
            let mut table = provider.clone_for_write();
            table.row_versions = Some(Arc::new(SecondColumnVersions));
            let sink = CayenneDataSink::new(
                table,
                InsertOp::Append,
                Arc::clone(&schema),
                Arc::clone(&context),
            );
            let batch = keyed_batch(&schema, &[(1, 20), (1, 10)]);
            let stream = Box::pin(RecordBatchStreamAdapter::new(
                Arc::clone(&schema),
                futures::stream::iter([Ok(batch)]),
            ));
            let result = sink.write_all(stream, &ctx.task_ctx()).await;
            if takes {
                result.expect(&name);
                assert_eq!(keyed_rows(&ctx, &provider).await, [(1, 20)], "{name}");
            } else {
                let error = result.expect_err(&name);
                let DataFusionError::Execution(message) = &error else {
                    panic!("{name}: expected the sink's refusal, got {error}");
                };
                assert_eq!(
                    message,
                    "Cayenne table 'versioned' holds rows, so this refresh's append cannot order a key's copies by version against them; the refresh was not applied and the next one resolves them before writing.",
                    "{name}"
                );
                let unchanged = if holds_rows { vec![(9, 1)] } else { Vec::new() };
                assert_eq!(keyed_rows(&ctx, &provider).await, unchanged, "{name}");
            }
        }
    }

    /// Staged writes keep their write-time footer-cache entries: the Vortex
    /// sink caches each written footer under the path it wrote, and the
    /// post-move re-key (`rekey_moved_footer_cache_entries`) transfers the
    /// entry to the published location scans look up. This pins the
    /// invariant that after an append publishes, no footer-cache entry is
    /// keyed by a stale (staging / non-current) path.
    #[tokio::test(flavor = "multi_thread")]
    async fn staged_append_rekeys_write_time_footer_cache_entries() {
        use datafusion_expr::{col, lit};

        let ctx = SessionContext::new();
        let temp_dir = tempfile::tempdir().expect("temp dir");
        let metadata_dir = format!("{}/metadata", temp_dir.path().to_str().expect("path"));
        let data_dir = format!("{}/data", temp_dir.path().to_str().expect("path"));
        std::fs::create_dir_all(&metadata_dir).expect("metadata dir");
        let connection_string = format!("sqlite://{metadata_dir}/cayenne.db");
        let catalog = Arc::new(CayenneCatalog::new(connection_string).expect("catalog"))
            as Arc<dyn MetadataCatalog>;
        catalog.init().await.expect("catalog init");

        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
        let vortex_config = VortexConfig::default();
        let context = CayenneContext::new(&vortex_config, ctx.runtime_env(), "footer_rekey");
        let options = CreateTableOptions {
            table_name: "footer_rekey".to_string(),
            schema: Arc::clone(&schema),
            primary_key: vec!["id".to_string()],
            on_conflict: Some(OnConflict::Upsert(ColumnReference::new(vec![
                "id".to_string(),
            ]))),
            base_path: data_dir,
            partition_column: None,
            vortex_config,
        };
        let provider = CayenneTableProviderBuilder::new(Arc::clone(&catalog), ctx.runtime_env())
            .with_context(Arc::clone(&context))
            // Bar the inline path so the append writes real Vortex files.
            .with_retention_filters(vec![col("id").lt(lit(0_i64))])
            .create(options)
            .await
            .expect("table created");

        let written = append_rows(
            &provider,
            &context,
            &schema,
            &ctx,
            vec![int64_batch(&schema, vec![1, 2, 3])],
        )
        .await
        .expect("write");
        assert_eq!(written, 3);

        let cache = ctx.runtime_env().cache_manager.get_file_metadata_cache();
        let entries = cache.list_entries();
        assert!(
            !entries.is_empty(),
            "the staged write must leave footer-cache entries"
        );
        // The published snapshot may reference files at the path they were
        // written (no relocation) or move them (staging publish flows); in
        // both cases the invariant is the same: every cached footer is keyed
        // by a path that still exists, so no entry is orphaned and scans that
        // list these locations can hit.
        for path in entries.keys() {
            let on_disk = std::path::Path::new("/").join(path.as_ref());
            assert!(
                on_disk.exists(),
                "footer-cache entry '{path}' points at a path that no longer exists"
            );
        }

        // Directly exercise the re-key mechanism relocation flows use: the
        // entry moves to the destination key with its footer intact, and the
        // stale source key is dropped.
        let (src_key, src_entry) = {
            let entries = cache.list_entries();
            let path = entries.keys().next().expect("an entry").clone();
            let entry = cache.get(&path).expect("entry");
            (path, entry)
        };
        let dst_key = object_store::path::Path::from(format!("{src_key}.moved"));
        let dst_meta =
            vortex_datafusion::synthetic_object_meta(dst_key.clone(), src_entry.meta.size);
        provider.rekey_moved_footer_cache_entries(vec![(src_key.clone(), Some(dst_meta))]);
        assert!(
            cache.get(&src_key).is_none(),
            "source key must be removed by the re-key"
        );
        let moved = cache
            .get(&dst_key)
            .expect("entry must exist under the destination key");
        assert!(
            Arc::ptr_eq(&moved.file_metadata, &src_entry.file_metadata),
            "the re-key must carry the same cached footer, not a copy"
        );
    }

    /// An append that carries no rows must complete as a successful no-op —
    /// including on the upsert + retention-filter shape, where the inline
    /// memtable path is barred and the write goes to a new Vortex snapshot.
    #[tokio::test(flavor = "multi_thread")]
    async fn zero_row_upsert_append_with_retention_filters_is_a_successful_noop() {
        use datafusion_expr::{col, lit};

        let ctx = SessionContext::new();
        let temp_dir = tempfile::tempdir().expect("temp dir");
        let metadata_dir = format!("{}/metadata", temp_dir.path().to_str().expect("path"));
        let data_dir = format!("{}/data", temp_dir.path().to_str().expect("path"));
        std::fs::create_dir_all(&metadata_dir).expect("metadata dir");
        let connection_string = format!("sqlite://{metadata_dir}/cayenne.db");
        let catalog = Arc::new(CayenneCatalog::new(connection_string).expect("catalog"))
            as Arc<dyn MetadataCatalog>;
        catalog.init().await.expect("catalog init");

        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
        let vortex_config = VortexConfig {
            // Publish on stream end (the refresh-write shape). The segmented
            // streaming-publish path never publishes an empty segment, so it
            // would short-circuit a zero-row stream before it reaches the
            // append writer this test exercises.
            stream_publish_interval_ms: 0,
            ..VortexConfig::default()
        };
        let context = CayenneContext::new(&vortex_config, ctx.runtime_env(), "zero_row_append");
        let options = CreateTableOptions {
            table_name: "zero_row_append".to_string(),
            schema: Arc::clone(&schema),
            primary_key: vec!["id".to_string()],
            on_conflict: Some(OnConflict::Upsert(ColumnReference::new(vec![
                "id".to_string(),
            ]))),
            base_path: data_dir,
            partition_column: None,
            vortex_config,
        };
        let provider = CayenneTableProviderBuilder::new(Arc::clone(&catalog), ctx.runtime_env())
            .with_context(Arc::clone(&context))
            // A retention delete filter (matching nothing) bars the inline
            // path, routing appends through the new-snapshot write — the
            // same shape as a dataset configured with `retention_sql`.
            .with_retention_filters(vec![col("id").lt(lit(0_i64))])
            .create(options)
            .await
            .expect("table created");

        // Seed the table so the zero-row append below runs against a
        // populated accelerator, mirroring a post-initial-load refresh.
        let seeded = append_rows(
            &provider,
            &context,
            &schema,
            &ctx,
            vec![int64_batch(&schema, vec![1, 2, 3])],
        )
        .await
        .expect("seed write");
        assert_eq!(seeded, 3);
        assert_eq!(visible_rows(&ctx, &provider).await, 3);

        // An empty stream is a no-op append: it must succeed, report zero
        // rows, and leave the visible data untouched.
        let appended = append_rows(&provider, &context, &schema, &ctx, vec![])
            .await
            .expect("zero-row append must succeed");
        assert_eq!(appended, 0);
        assert_eq!(
            visible_rows(&ctx, &provider).await,
            3,
            "zero-row append must not change visible data"
        );

        // Retention-style DELETE of every row (the `retention_sql` shape),
        // leaving pending key-deletion tombstones. Subsequent appends isolate
        // from those tombstones by writing to a new snapshot.
        let delete_plan = provider
            .delete_from(&ctx.state(), vec![col("id").gt_eq(lit(0_i64))])
            .await
            .expect("delete plan");
        datafusion::physical_plan::collect(delete_plan, ctx.task_ctx())
            .await
            .expect("retention delete");
        assert_eq!(visible_rows(&ctx, &provider).await, 0);

        // A zero-row append over pending deletions must also be a successful
        // no-op: it has no rows to isolate, produces no data files, and must
        // not publish (or fsync) a snapshot directory that was never
        // materialized. This is the steady state of a scheduled
        // `refresh_mode: append` dataset whose retention has evicted
        // everything and whose source has no new rows.
        let appended = append_rows(&provider, &context, &schema, &ctx, vec![])
            .await
            .expect("zero-row append over pending deletions must succeed");
        assert_eq!(appended, 0);
        assert_eq!(visible_rows(&ctx, &provider).await, 0);

        // The table must remain fully writable afterwards.
        let appended = append_rows(
            &provider,
            &context,
            &schema,
            &ctx,
            vec![int64_batch(&schema, vec![4])],
        )
        .await
        .expect("subsequent write");
        assert_eq!(appended, 1);
        assert_eq!(visible_rows(&ctx, &provider).await, 1);
    }

    /// What a write's participant observed while the table published it.
    #[derive(Debug, Default)]
    struct Seen {
        rows_at_prepare: Option<usize>,
        fence_held_at_publish: Option<bool>,
        rows_at_publish: Option<usize>,
    }

    /// A participant that records what the table shows at each step of its publication.
    #[derive(Debug)]
    struct Watching {
        table: CayenneTableProvider,
        memory_mode: bool,
        cannot_prepare: bool,
        seen: Arc<parking_lot::Mutex<Seen>>,
    }

    #[async_trait::async_trait]
    impl data_publication_api::PublicationParticipant for Watching {
        fn name(&self) -> &'static str {
            "watching"
        }

        async fn prepare(
            &self,
        ) -> Result<
            Option<Box<dyn data_publication_api::PreparedPublication>>,
            data_publication_api::BoxError,
        > {
            if self.cannot_prepare {
                return Err("the index cannot flush".into());
            }
            let rows = visible_rows(&SessionContext::new(), &self.table).await;
            self.seen.lock().rows_at_prepare = Some(rows);
            Ok(Some(Box::new(WatchingPublish {
                table: self.table.clone_for_write(),
                memory_mode: self.memory_mode,
                seen: Arc::clone(&self.seen),
            })))
        }
    }

    struct WatchingPublish {
        table: CayenneTableProvider,
        memory_mode: bool,
        seen: Arc<parking_lot::Mutex<Seen>>,
    }

    #[async_trait::async_trait]
    impl data_publication_api::PreparedPublication for WatchingPublish {
        fn name(&self) -> &'static str {
            "watching"
        }

        async fn publish(self: Box<Self>) -> Result<(), data_publication_api::BoxError> {
            let fence_held = self.table.listing_fence_held_by_writer();
            // A file-mode scan waits for the fence the flip holds, so only a memory-mode
            // table, whose scans take no lock, can be read from inside its publication.
            let rows = if self.memory_mode {
                Some(visible_rows(&SessionContext::new(), &self.table).await)
            } else {
                None
            };
            let mut seen = self.seen.lock();
            seen.fence_held_at_publish = Some(fence_held);
            seen.rows_at_publish = rows;
            Ok(())
        }
    }

    /// A keyless table seeded with two rows.
    async fn seeded_publication_table(
        memory_mode: bool,
        temp: &tempfile::TempDir,
        ctx: &SessionContext,
    ) -> (CayenneTableProvider, Arc<CayenneContext>, Arc<Schema>) {
        let config = VortexConfig {
            memory_mode,
            ..VortexConfig::default()
        };
        seeded_publication_table_with(config, temp, ctx).await
    }

    async fn seeded_publication_table_with(
        config: VortexConfig,
        temp: &tempfile::TempDir,
        ctx: &SessionContext,
    ) -> (CayenneTableProvider, Arc<CayenneContext>, Arc<Schema>) {
        seeded_publication_table_keyed(config, None, temp, ctx).await
    }

    /// [`seeded_publication_table_with`], keyed on `id` when `on_conflict` says what a row
    /// for a key the table holds does.
    async fn seeded_publication_table_keyed(
        config: VortexConfig,
        on_conflict: Option<OnConflict>,
        temp: &tempfile::TempDir,
        ctx: &SessionContext,
    ) -> (CayenneTableProvider, Arc<CayenneContext>, Arc<Schema>) {
        let metadata_dir = temp.path().join("metadata");
        std::fs::create_dir_all(&metadata_dir).expect("metadata dir");
        let catalog = Arc::new(
            CayenneCatalog::new(format!("sqlite://{}/cayenne.db", metadata_dir.display()))
                .expect("catalog"),
        ) as Arc<dyn MetadataCatalog>;
        catalog.init().await.expect("catalog init");
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("value", DataType::Int64, false),
        ]));
        let context = CayenneContext::new(&config, ctx.runtime_env(), "published_with_rows");
        let provider = CayenneTableProviderBuilder::new(Arc::clone(&catalog), ctx.runtime_env())
            .with_context(Arc::clone(&context))
            .create(CreateTableOptions {
                table_name: "published_with_rows".to_string(),
                schema: Arc::clone(&schema),
                primary_key: on_conflict.iter().map(|_| "id".to_string()).collect(),
                on_conflict,
                base_path: temp.path().join("data").display().to_string(),
                partition_column: None,
                vortex_config: config,
            })
            .await
            .expect("create table");
        append_rows(
            &provider,
            &context,
            &schema,
            ctx,
            vec![keyed_batch(&schema, &[(1, 10), (2, 20)])],
        )
        .await
        .expect("seed rows");
        assert_eq!(visible_rows(ctx, &provider).await, 2, "seeded");
        (provider, context, schema)
    }

    /// The task context of a refresh's write, which is the write the runtime attaches
    /// participants for: one write, committed once its input ends
    /// ([`datafusion_dml::InsertAsOneWrite`]). An unmarked append to a table that holds rows
    /// is written in segments, which suspend the slot and publish after the write.
    fn refresh_write_context(ctx: &SessionContext) -> Arc<datafusion_execution::TaskContext> {
        let config = ctx
            .copied_config()
            .with_extension(Arc::new(datafusion_dml::InsertAsOneWrite));
        Arc::new(datafusion_execution::TaskContext::from(&ctx.state()).with_session_config(config))
    }

    /// The writes whose flip publishes what the write filled outside the table. A
    /// memory-mode append still publishes it after the write.
    const PUBLISHING_WRITES: [(bool, InsertOp); 3] = [
        (false, InsertOp::Overwrite),
        (false, InsertOp::Append),
        (true, InsertOp::Overwrite),
    ];

    /// A participant attached for a write is prepared while the table still shows the old
    /// rows. In file mode it is published before any reader can see the new ones, under the
    /// listing fence. In memory mode, whose scans take no fence, it is published straight
    /// after the tier swap, so it never shows before the rows do.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_write_publishes_its_participants_inside_the_flip_that_shows_its_rows() {
        for (memory_mode, op) in PUBLISHING_WRITES {
            let case = format!("memory_mode={memory_mode} op={op:?}");
            let temp = tempfile::tempdir().expect("temp dir");
            let ctx = SessionContext::new();
            let (provider, context, schema) =
                seeded_publication_table(memory_mode, &temp, &ctx).await;
            let seen = Arc::new(parking_lot::Mutex::new(Seen::default()));
            let _attached = provider
                .publication_slot()
                .attach(vec![Arc::new(Watching {
                    table: provider.clone_for_write(),
                    memory_mode,
                    cannot_prepare: false,
                    seen: Arc::clone(&seen),
                })
                    as Arc<dyn data_publication_api::PublicationParticipant>])
                .expect("an idle slot accepts the write's participants");

            let sink = CayenneDataSink::new(
                provider.clone_for_write(),
                op,
                Arc::clone(&schema),
                Arc::clone(&context),
            );
            let stream = Box::pin(RecordBatchStreamAdapter::new(
                Arc::clone(&schema),
                futures::stream::iter([Ok(keyed_batch(&schema, &[(3, 30), (4, 40), (5, 50)]))]),
            ));
            sink.write_all(stream, &refresh_write_context(&ctx))
                .await
                .expect("the write commits");

            let expected_rows = if op == InsertOp::Overwrite { 3 } else { 5 };
            assert_eq!(visible_rows(&ctx, &provider).await, expected_rows, "{case}");
            let seen = seen.lock();
            assert_eq!(
                seen.rows_at_prepare,
                Some(2),
                "{case}: prepared once, while the table still showed the old rows"
            );
            if memory_mode {
                assert_eq!(
                    seen.rows_at_publish,
                    Some(3),
                    "{case}: published once the tier swap shows the new rows"
                );
            } else {
                assert_eq!(
                    seen.fence_held_at_publish,
                    Some(true),
                    "{case}: published while the listing fence holds scans back"
                );
            }
        }
    }

    /// A participant that cannot prepare fails the write before it commits: the table keeps
    /// its old rows, so no reader ever sees rows the participant does not cover.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_participant_that_cannot_prepare_keeps_the_write_from_committing() {
        for (memory_mode, op) in PUBLISHING_WRITES {
            let case = format!("memory_mode={memory_mode} op={op:?}");
            let temp = tempfile::tempdir().expect("temp dir");
            let ctx = SessionContext::new();
            let (provider, context, schema) =
                seeded_publication_table(memory_mode, &temp, &ctx).await;
            let seen = Arc::new(parking_lot::Mutex::new(Seen::default()));
            let _attached = provider
                .publication_slot()
                .attach(vec![Arc::new(Watching {
                    table: provider.clone_for_write(),
                    memory_mode,
                    cannot_prepare: true,
                    seen,
                })
                    as Arc<dyn data_publication_api::PublicationParticipant>])
                .expect("an idle slot accepts the write's participants");

            let sink = CayenneDataSink::new(
                provider.clone_for_write(),
                op,
                Arc::clone(&schema),
                Arc::clone(&context),
            );
            let stream = Box::pin(RecordBatchStreamAdapter::new(
                Arc::clone(&schema),
                futures::stream::iter([Ok(keyed_batch(&schema, &[(3, 30), (4, 40), (5, 50)]))]),
            ));
            let error = sink
                .write_all(stream, &refresh_write_context(&ctx))
                .await
                .expect_err("the participant fails the write");

            assert!(
                error.to_string().contains(
                    "Failed to finalize index 'watching' after writing: the index cannot flush."
                ),
                "{case}: {error}"
            );
            assert_eq!(
                keyed_rows(&ctx, &provider).await,
                [(1, 10), (2, 20)],
                "{case}: the write did not commit"
            );
        }
    }

    /// A participant whose publication says that it has started and never ends.
    #[derive(Debug)]
    struct NeverPublishes {
        entered: Arc<Notify>,
    }

    #[async_trait::async_trait]
    impl data_publication_api::PublicationParticipant for NeverPublishes {
        fn name(&self) -> &'static str {
            "never_publishes"
        }

        async fn prepare(
            &self,
        ) -> Result<
            Option<Box<dyn data_publication_api::PreparedPublication>>,
            data_publication_api::BoxError,
        > {
            Ok(Some(Box::new(NeverPublished {
                entered: Arc::clone(&self.entered),
            })))
        }
    }

    struct NeverPublished {
        entered: Arc<Notify>,
    }

    #[async_trait::async_trait]
    impl data_publication_api::PreparedPublication for NeverPublished {
        fn name(&self) -> &'static str {
            "never_publishes"
        }

        async fn publish(self: Box<Self>) -> Result<(), data_publication_api::BoxError> {
            self.entered.notify_one();
            std::future::pending().await
        }
    }

    /// The rows a keyed memory-mode table shows after an overwrite was cancelled once it
    /// had stored its rows, while a participant still published, and the next write then
    /// wrote a row for a key the overwrite removed (1) and one for a key it introduced (3).
    async fn rows_after_a_memory_overwrite_cancelled_while_it_publishes(
        on_conflict: OnConflict,
    ) -> Vec<(i64, i64)> {
        const WAIT: std::time::Duration = std::time::Duration::from_secs(30);
        let temp = tempfile::tempdir().expect("temp dir");
        let ctx = SessionContext::new();
        let config = VortexConfig {
            memory_mode: true,
            ..VortexConfig::default()
        };
        // Seeded by an append, which records the keys 1 and 2.
        let (provider, context, schema) =
            seeded_publication_table_keyed(config, Some(on_conflict), &temp, &ctx).await;
        let entered = Arc::new(Notify::new());
        let attached = provider
            .publication_slot()
            .attach(vec![Arc::new(NeverPublishes {
                entered: Arc::clone(&entered),
            })
                as Arc<dyn data_publication_api::PublicationParticipant>])
            .expect("an idle slot accepts the write's participants");

        let sink = CayenneDataSink::new(
            provider.clone_for_write(),
            InsertOp::Overwrite,
            Arc::clone(&schema),
            Arc::clone(&context),
        );
        let stream = Box::pin(RecordBatchStreamAdapter::new(
            Arc::clone(&schema),
            futures::stream::iter([Ok(keyed_batch(&schema, &[(3, 30)]))]),
        ));
        let write_context = refresh_write_context(&ctx);
        let overwrite = tokio::spawn(async move { sink.write_all(stream, &write_context).await });
        tokio::time::timeout(WAIT, entered.notified())
            .await
            .expect("the overwrite reaches its participant's publication");
        assert_eq!(
            keyed_rows(&ctx, &provider).await,
            [(3, 30)],
            "the replacement rows are stored before the participant publishes"
        );
        overwrite.abort();
        assert!(
            tokio::time::timeout(WAIT, overwrite)
                .await
                .expect("the cancelled overwrite stops")
                .is_err_and(|error| error.is_cancelled()),
            "the overwrite was cancelled while its participant published"
        );
        drop(attached);

        append_rows(
            &provider,
            &context,
            &schema,
            &ctx,
            vec![keyed_batch(&schema, &[(1, 11), (3, 31)])],
        )
        .await
        .expect("the next write");
        keyed_rows(&ctx, &provider).await
    }

    /// A memory-mode overwrite that is cancelled after it stored its rows, while a participant
    /// still publishes, keeps no record of the keys it replaced: the next write checks its
    /// keys against the rows the table shows. Key 1 left with the replaced rows, so its row
    /// is new. Key 3 came with the replacement, so its row replaces the one the table holds:
    /// a keyed table keeps the last row to arrive for a key. With the replaced keys kept,
    /// key 3 is read as new and stored twice.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_memory_overwrite_cancelled_while_it_publishes_keeps_no_keys_of_the_replaced_rows() {
        let rows = rows_after_a_memory_overwrite_cancelled_while_it_publishes(OnConflict::Upsert(
            ColumnReference::new(vec!["id".to_string()]),
        ))
        .await;
        assert_eq!(
            rows,
            [(1, 11), (3, 31)],
            "the next write's keys are checked against the rows the table shows"
        );
    }

    /// An overwrite written to data files that a participant rejects removes the snapshot
    /// it staged: the table's folder holds the files it held before the write.
    #[tokio::test(flavor = "multi_thread")]
    async fn an_overwrite_a_participant_rejects_removes_the_snapshot_it_staged() {
        fn files_under(dir: &std::path::Path) -> Vec<String> {
            let mut files = Vec::new();
            let mut pending = vec![dir.to_path_buf()];
            while let Some(dir) = pending.pop() {
                for entry in std::fs::read_dir(&dir).expect("read dir").flatten() {
                    let path = entry.path();
                    if path.is_dir() {
                        pending.push(path);
                    } else {
                        files.push(path.display().to_string());
                    }
                }
            }
            files.sort();
            files
        }

        let temp = tempfile::tempdir().expect("temp dir");
        let ctx = SessionContext::new();
        // No inline tier, so the overwrite stages a snapshot of data files.
        let config = VortexConfig {
            inline_max_rows: 0,
            ..VortexConfig::default()
        };
        let (provider, context, schema) = seeded_publication_table_with(config, &temp, &ctx).await;
        let data_dir = temp.path().join("data");
        let before = files_under(&data_dir);
        assert!(!before.is_empty(), "the seeded rows are in data files");

        let seen = Arc::new(parking_lot::Mutex::new(Seen::default()));
        let _attached = provider
            .publication_slot()
            .attach(vec![Arc::new(Watching {
                table: provider.clone_for_write(),
                memory_mode: false,
                cannot_prepare: true,
                seen,
            })
                as Arc<dyn data_publication_api::PublicationParticipant>])
            .expect("an idle slot accepts the write's participants");
        let sink = CayenneDataSink::new(
            provider.clone_for_write(),
            InsertOp::Overwrite,
            Arc::clone(&schema),
            Arc::clone(&context),
        );
        let stream = Box::pin(RecordBatchStreamAdapter::new(
            Arc::clone(&schema),
            futures::stream::iter([Ok(keyed_batch(&schema, &[(3, 30), (4, 40), (5, 50)]))]),
        ));
        let error = sink
            .write_all(stream, &refresh_write_context(&ctx))
            .await
            .expect_err("the participant fails the write");
        assert!(
            error.to_string().contains(
                "Failed to finalize index 'watching' after writing: the index cannot flush."
            ),
            "{error}"
        );

        assert_eq!(
            keyed_rows(&ctx, &provider).await,
            [(1, 10), (2, 20)],
            "the rejected write did not commit"
        );
        assert_eq!(
            files_under(&data_dir),
            before,
            "the rejected write left its files"
        );
    }

    /// An append written to data files that a participant rejects leaves nothing for
    /// recovery to roll forward: the next write shows its own rows and none of the
    /// rejected ones.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_staged_append_a_participant_rejects_is_not_recovered_by_the_next_write() {
        let temp = tempfile::tempdir().expect("temp dir");
        let ctx = SessionContext::new();
        // No inline tier, so every append is staged as data files.
        let config = VortexConfig {
            inline_max_rows: 0,
            ..VortexConfig::default()
        };
        let (provider, context, schema) = seeded_publication_table_with(config, &temp, &ctx).await;
        let seen = Arc::new(parking_lot::Mutex::new(Seen::default()));
        let attached = provider
            .publication_slot()
            .attach(vec![Arc::new(Watching {
                table: provider.clone_for_write(),
                memory_mode: false,
                cannot_prepare: true,
                seen,
            })
                as Arc<dyn data_publication_api::PublicationParticipant>])
            .expect("an idle slot accepts the write's participants");
        let sink = CayenneDataSink::new(
            provider.clone_for_write(),
            InsertOp::Append,
            Arc::clone(&schema),
            Arc::clone(&context),
        );
        let stream = Box::pin(RecordBatchStreamAdapter::new(
            Arc::clone(&schema),
            futures::stream::iter([Ok(keyed_batch(&schema, &[(3, 30), (4, 40), (5, 50)]))]),
        ));
        let error = sink
            .write_all(stream, &refresh_write_context(&ctx))
            .await
            .expect_err("the participant fails the write");
        assert!(
            error.to_string().contains(
                "Failed to finalize index 'watching' after writing: the index cannot flush."
            ),
            "{error}"
        );
        drop(attached);
        assert_eq!(
            keyed_rows(&ctx, &provider).await,
            [(1, 10), (2, 20)],
            "the rejected write did not commit"
        );

        append_rows(
            &provider,
            &context,
            &schema,
            &ctx,
            vec![keyed_batch(&schema, &[(6, 60)])],
        )
        .await
        .expect("the next append");
        assert_eq!(
            keyed_rows(&ctx, &provider).await,
            [(1, 10), (2, 20), (6, 60)],
            "the next write shows its rows and none of the rejected write"
        );
    }
}
