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

//! Randomized fuzz (property-style) convergence + isolation tests for Cayenne
//! mutations, compaction, overwrite, and restart. Each test drives a randomized
//! operation sequence and asserts the table converges to an in-memory model —
//! i.e. it fuzzes the mutation/compaction state machine for data-loss,
//! resurrection, and torn-read defects.
//!
//! Each convergence test is one parametrized harness ([`Workload`]) run with a
//! different config — controlling deletion mode, sequential vs concurrent,
//! per-operation weights (so e.g. "no deletions" or "fewer compactions" is just
//! a weight change), batch size, op count, and the upsert conflict-detection
//! path (exact PK index vs over-budget bloom existence filter via
//! `pk_keyset_cache_mb`). All share one in-memory model (`BTreeMap<key,value>`)
//! and one convergence check that reports `missing` (loss), `extra`
//! (resurrection), and `wrong_value` separately. Beyond the row-set compare,
//! each settled state is also cross-checked through aggregate/filter/point
//! queries (`COUNT(*)`, `SUM(value)`, `WHERE value >= …`, `WHERE id = …`) so
//! defects that the deduplicated id→value map misses (phantom/duplicate rows,
//! pushdown bugs) are caught. The concurrent configs also fuzz mid-stream
//! restarts (reopen-from-catalog under a lock) racing the background compactor.
//!
//! Coverage is env-scalable for CI without code changes (see `env_scale`):
//! `CAYENNE_PROPTEST_SCALE` multiplies the seed count of every config, and
//! `CAYENNE_PROPTEST_OPS_SCALE` multiplies the per-seed op count. Both accept
//! fractional values (e.g. `0.25` for a lighter per-PR pass) and default to 1
//! (the current fast local run). Scaling never drops a config below 1 seed/op,
//! so every config still runs on every PR — only its depth changes.
//!
//! All configs currently converge — the convergence/resurrection defects this
//! harness surfaced are fixed (see the PR description for the linked fixes). If
//! a future config exposes a new defect, `#[ignore]` it with a description of
//! the defect (not a label) until it is fixed.

#![allow(clippy::expect_used)]
#![allow(clippy::clone_on_ref_ptr)]

use crate::common;

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use arrow::array::{Int64Array, RecordBatch};
use arrow::datatypes::{DataType, Field, Schema};
use cayenne::metadata::{
    CdcDurability, CreateTableOptions, DeletionMode, PkConflictDetection, VortexConfig,
};
use cayenne::provider::partition_key::PartitionKeyField;
use cayenne::{CayenneTableProvider, MetadataCatalog, SlotAdvancer};
use common::{BackendType, TestFixture};
use datafusion::datasource::TableProvider;
use datafusion::datasource::memory::MemorySourceConfig;
use datafusion::execution::SendableRecordBatchStream;
use datafusion::execution::context::{SessionConfig, SessionContext};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::prelude::{Expr, col, lit};
use datafusion_expr::dml::InsertOp;
use datafusion_table_providers::util::{
    column_reference::ColumnReference, on_conflict::OnConflict,
};
use futures::StreamExt;

/// Slot advancer that arms `cdc_durability: memory` deferral in tests (the
/// runtime installs the real one on the first replayable committer). Without it
/// `is_cdc_memory_mode() && has_slot_advancer()` is false and mem-mode CDC writes
/// fall back to the durable path — so the mem-tier + checkpoint path under test
/// never runs.
struct NoopSlotAdvancer;
#[async_trait::async_trait]
impl SlotAdvancer for NoopSlotAdvancer {
    async fn on_checkpoint_durable(&self, _durable_epoch: u64) {}
}

/// Whether a workload drives writes through the durable path (`insert_batch` /
/// `delete_from`) or the in-memory CDC tier (`write_cdc_append_stream` /
/// `write_cdc_delete_keys_in_memory` + periodic `checkpoint_mem_tier`). Memory
/// requires key-based deletion (`is_cdc_memory_mode` excludes position deletes).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Durability {
    File,
    Memory,
}

type TestResult<T> = Result<T, Box<dyn std::error::Error>>;
type Model = BTreeMap<i64, i64>;

// ============================================================================
// Deterministic PRNG (SplitMix64)
// ============================================================================

struct Rng(u64);
impl Rng {
    fn new(seed: u64) -> Self {
        Rng(seed ^ 0x2545_F491_4F6C_DD1D)
    }
    fn next_u64(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }
    /// Uniform in `[0, n)`. Callers conceptually require `n > 0` (a key space,
    /// population, or weight total); a zero bound means a misconfigured workload,
    /// so fail fast instead of silently coercing to `below(1)` and always returning 0.
    fn below(&mut self, n: u64) -> u64 {
        debug_assert!(n > 0, "Rng::below requires a positive bound (got 0)");
        self.next_u64() % n.max(1)
    }
    /// [`Rng::below`] for the `i64` key/value space the model uses. Keeps the
    /// `u64`↔`i64` conversions in one checked place (the bound must be
    /// non-negative; the result is in `[0, n)` and so always fits `i64`).
    fn below_i64(&mut self, n: i64) -> i64 {
        let bound = u64::try_from(n).expect("Rng::below_i64 bound must be non-negative");
        i64::try_from(self.below(bound)).expect("value in [0, n) fits i64")
    }
}

// ============================================================================
// Workload configuration
// ============================================================================

#[derive(Clone, Copy, Debug)]
enum Mode {
    /// Explicit `deletion_mode: key` — the deletion index is authoritative.
    Key,
    /// Explicit `deletion_mode: position` (merge-on-read position deletes).
    Position,
    /// The default `deletion_mode: auto`, with the default target file size: these
    /// tables stay inside its position-delete bound, so the whole run is on
    /// position deletes, reclaimed by whole-table rewrites that race the writers
    /// (the reclaim trigger is two tombstones). `run_workload` checks it never left
    /// position deletes.
    Auto,
    /// `deletion_mode: auto` with a 1 MiB target file size, a 32 KiB bound that
    /// every run is meant to cross under live writers: position deletes and
    /// whole-table reclaims first, then key deletes and the reclaims of rows the
    /// bake cannot reach. Non-vacuity of that crossing is pinned by
    /// `prop_auto_crossing_observes_position_then_key_switch_impl`: the random
    /// walks alone would still pass if adaptive sizing regressed and stayed on
    /// position deletes.
    AutoCrossing,
}

#[derive(Clone, Copy, Debug)]
enum Concurrency {
    /// Single-threaded random walk; model-checked after every op and after a
    /// reopen-from-catalog at the end.
    Sequential,
    /// A foreground mutation stream concurrent with a background compaction loop;
    /// convergence checked once after quiesce + a final compaction.
    ConcurrentWithCompaction,
}

/// Relative weights for the random op generator. Set a weight to 0 to exclude
/// that op (e.g. `delete: 0` for "no deletions"). `compact` applies only to
/// [`Concurrency::Sequential`] (the concurrent path drives compaction from its
/// background loop, so a foreground `compact` is a no-op there). `restart`
/// applies to BOTH: sequential reopens inline; concurrent reopens under a lock
/// that quiesces the background compactor first.
#[derive(Clone, Copy)]
struct OpWeights {
    upsert: u32,
    delete: u32,
    delete_all: u32,
    /// Delete by a predicate over a non-PK column: the scan-and-match path,
    /// which `delete` (PK index) and `delete_all` (no matching) never reach.
    /// A `retention_sql` DELETE has this shape.
    delete_predicate: u32,
    overwrite: u32,
    compact: u32,
    restart: u32,
    /// Settle + compact the warm tier to the cold store + one GC pass (the
    /// production promotion-tick sequence, PRNG-scheduled). Requires
    /// `Workload::cold`; keep 0 in non-cold configs.
    move_to_cold_tier: u32,
    /// The full current-snapshot rewrite, whether or not a trigger is due.
    full_rewrite: u32,
}

#[derive(Clone, Copy)]
struct Workload {
    mode: Mode,
    /// Durable insert path vs in-memory CDC tier + checkpoint. `Memory` is only
    /// valid with [`Mode::Key`] (mem mode excludes position deletes).
    durability: Durability,
    concurrency: Concurrency,
    weights: OpWeights,
    /// Initial seeded rows (and the key-space upper bound for random keys).
    population: i64,
    /// Rows written per upsert/overwrite op (1 = single-row; larger = batches).
    batch_size: i64,
    /// Number of foreground ops.
    ops: usize,
    /// Seeds to run.
    seeds: u64,
    /// `pk_keyset_cache_mb` for the table: `None` = default exact PK index,
    /// `Some(0)` = force the over-budget bloom existence-filter conflict path.
    pk_keyset_cache_mb: Option<usize>,
    /// `true` = cold (datalake) tier enabled on a local `file://` store
    cold: bool,
    /// `true` = the table is keyed by `id % 8` ([`partition_key`]): each data file
    /// holds one key and records it. Object-native metastore only.
    partitioned: bool,
    /// `true` = every write inserts keys the table does not hold (one it held
    /// and deleted may come back), into a table with
    /// `pk_conflict_detection: none`, which appends without looking for
    /// conflicts.
    append_only: bool,
}

// ============================================================================
// Table + IO helpers
// ============================================================================

fn schema() -> Arc<Schema> {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("value", DataType::Int64, false),
    ]))
}

/// GC grace for cold fuzz configs (`cold_tier_gc_interval_ms` doubles as the
/// orphan grace) — short enough to age out within a walk.
const COLD_GC_GRACE_MS: u64 = 25;

fn config(
    mode: Mode,
    durability: Durability,
    pk_keyset_cache_mb: Option<usize>,
    cold_url: Option<String>,
) -> VortexConfig {
    let base = VortexConfig {
        target_vortex_file_size_mb: 1,
        compaction_trigger_files: 4,
        compaction_background_interval_ms: 0,
        inline_max_rows: 0,
        cdc_durability: match durability {
            Durability::File => CdcDurability::File,
            Durability::Memory => CdcDurability::Memory,
        },
        // `Some(0)` forces the over-budget bloom existence-filter path for upsert
        // conflict detection (instead of the exact PK keyset); `None` keeps the
        // default exact index. Lets one harness fuzz both existence paths.
        pk_keyset_cache_mb,
        ..VortexConfig::default()
    };
    let base = match cold_url {
        Some(cold_url) => VortexConfig {
            cold_tier_location: Some(cold_url),
            // Any durable warm file triggers promotion.
            cold_tier_warm_max_files: 1,
            // No wall-clock promoter task: a timer fires at times unrelated to
            // the op stream (destroying seed-deterministic replay), so the
            // harness re-adds promotion + GC as the explicit, PRNG-scheduled
            // `MoveToColdTier` op in the same serialization order production uses.
            cold_tier_background_interval_ms: 0,
            cold_tier_gc_interval_ms: COLD_GC_GRACE_MS,
            cluster_by: vec!["id".to_string()],
            cold_target_file_size_mb: 1,
            ..base
        },
        None => base,
    };
    match mode {
        Mode::Key => VortexConfig {
            deletion_mode: DeletionMode::Key,
            ..base
        },
        Mode::Position => VortexConfig {
            deletion_mode: DeletionMode::Position,
            ..base
        },
        Mode::Auto => VortexConfig {
            deletion_mode: DeletionMode::Auto,
            target_vortex_file_size_mb: VortexConfig::default().target_vortex_file_size_mb,
            bake_deletion_index_trigger: 2,
            ..base
        },
        Mode::AutoCrossing => VortexConfig {
            deletion_mode: DeletionMode::Auto,
            bake_deletion_index_trigger: 2,
            ..base
        },
    }
}

async fn create_table(
    fixture: &TestFixture,
    name: &str,
    mode: Mode,
    durability: Durability,
    pk_keyset_cache_mb: Option<usize>,
    cold: bool,
) -> TestResult<(Arc<CayenneTableProvider>, SessionContext)> {
    create_table_with_retention(
        fixture,
        name,
        mode,
        durability,
        pk_keyset_cache_mb,
        cold,
        Vec::new(),
        Vec::new(),
        false,
    )
    .await
}

/// The key of a [`Workload::partitioned`] table: `id % 8`.
fn partition_key() -> Vec<PartitionKeyField> {
    vec![PartitionKeyField {
        name: "slot".to_string(),
        expression: "id % 8".to_string(),
        expr: col("id") % lit(8_i64),
    }]
}

/// The table a workload walks: keyed by [`partition_key`] when it is partitioned.
async fn create_workload_table(
    fixture: &TestFixture,
    name: &str,
    w: &Workload,
) -> TestResult<(Arc<CayenneTableProvider>, SessionContext)> {
    create_table_with_retention(
        fixture,
        name,
        w.mode,
        w.durability,
        w.pk_keyset_cache_mb,
        w.cold,
        Vec::new(),
        if w.partitioned {
            partition_key()
        } else {
            Vec::new()
        },
        w.append_only,
    )
    .await
}

#[expect(
    clippy::too_many_arguments,
    reason = "each walk sets every option a table is created with"
)]
async fn create_table_with_retention(
    fixture: &TestFixture,
    name: &str,
    mode: Mode,
    durability: Durability,
    pk_keyset_cache_mb: Option<usize>,
    cold: bool,
    retention: Vec<Expr>,
    partition_key: Vec<PartitionKeyField>,
    append_only: bool,
) -> TestResult<(Arc<CayenneTableProvider>, SessionContext)> {
    // Local `file://` cold store per table (no object-store config needed —
    // the default local store resolves it).
    let cold_url = if cold {
        assert!(
            matches!(mode, Mode::Key),
            "cold fuzz configs require Mode::Key (promotion no-ops in position mode)"
        );
        let cold_dir = fixture.temp_dir.path().join(format!("cold_{name}"));
        tokio::fs::create_dir_all(&cold_dir).await?;
        Some(format!("file://{}", cold_dir.to_string_lossy()))
    } else {
        None
    };
    let keyed = !partition_key.is_empty();
    let mut vortex_config = config(mode, durability, pk_keyset_cache_mb, cold_url);
    if append_only {
        vortex_config.pk_conflict_detection = PkConflictDetection::None;
    }
    let opts = CreateTableOptions {
        table_name: name.to_string(),
        schema: schema(),
        primary_key: vec!["id".to_string()],
        on_conflict: (!append_only)
            .then(|| OnConflict::Upsert(ColumnReference::new(vec!["id".to_string()]))),
        base_path: fixture.data_store.base_path(name),
        partition_column: None,
        vortex_config,
    };
    let catalog: Arc<dyn MetadataCatalog> =
        Arc::clone(&fixture.catalog) as Arc<dyn MetadataCatalog>;
    let ctx = SessionContext::new();
    let table = Arc::new(
        fixture
            .data_store
            .create_with(catalog, ctx.runtime_env(), opts, |builder| {
                builder
                    .with_retention_filters(retention)
                    .with_partition_key(partition_key)
            })
            .await?,
    );
    assert_eq!(
        table.metadata().vortex_config.partition_spec.is_some(),
        keyed,
        "the table is keyed exactly when the walk asks for a key"
    );
    if durability == Durability::Memory {
        // Arm mem-mode deferral (the runtime does this on the first replayable
        // committer); without it mem-mode CDC writes take the durable path.
        assert!(
            table.is_cdc_memory_mode(),
            "Memory durability requires an is_cdc_memory_mode-eligible table (Key mode, \
             non-partitioned); got mode={mode:?}"
        );
        table.install_slot_advancer(Arc::new(NoopSlotAdvancer));
    }
    ctx.register_table(name, Arc::clone(&table) as Arc<dyn TableProvider>)?;
    Ok((table, ctx))
}

async fn reopen_table(
    fixture: &TestFixture,
    name: &str,
) -> TestResult<(Arc<CayenneTableProvider>, SessionContext)> {
    let catalog: Arc<dyn MetadataCatalog> =
        Arc::clone(&fixture.catalog) as Arc<dyn MetadataCatalog>;
    let ctx = SessionContext::new();
    // A keyed table opens only under the key its files record, as the runtime
    // opens it under the dataset's `partition_by`.
    let stored_key = fixture
        .catalog
        .get_table(name)
        .await?
        .vortex_config
        .partition_spec
        .is_some_and(|spec| !spec.is_empty());
    let provider = Arc::new(
        fixture
            .data_store
            .open_with(catalog, ctx.runtime_env(), name, |builder| {
                builder.with_partition_key(if stored_key {
                    partition_key()
                } else {
                    Vec::new()
                })
            })
            .await?,
    );
    ctx.register_table(name, Arc::clone(&provider) as Arc<dyn TableProvider>)?;
    Ok((provider, ctx))
}

fn rows_to_batch(rows: &[(i64, i64)]) -> RecordBatch {
    let ids: Vec<i64> = rows.iter().map(|(k, _)| *k).collect();
    let vals: Vec<i64> = rows.iter().map(|(_, v)| *v).collect();
    RecordBatch::try_new(
        schema(),
        vec![
            Arc::new(Int64Array::from(ids)),
            Arc::new(Int64Array::from(vals)),
        ],
    )
    .expect("valid batch")
}

/// Single-column `id` batch for the in-memory CDC delete path.
fn id_batch(keys: &[i64]) -> RecordBatch {
    let id_schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
    RecordBatch::try_new(id_schema, vec![Arc::new(Int64Array::from(keys.to_vec()))])
        .expect("valid id batch")
}

fn batch_to_stream(batch: RecordBatch) -> SendableRecordBatchStream {
    let schema = batch.schema();
    Box::pin(RecordBatchStreamAdapter::new(
        schema,
        futures::stream::iter([Ok(batch)]),
    ))
}

async fn upsert(
    table: &Arc<CayenneTableProvider>,
    rows: &[(i64, i64)],
    durability: Durability,
) -> TestResult<()> {
    match durability {
        Durability::File => {
            common::insert_batch(table.as_ref(), rows_to_batch(rows)).await?;
        }
        Durability::Memory => {
            let ctx = SessionContext::new();
            let write = table
                .write_cdc_append_stream(batch_to_stream(rows_to_batch(rows)), &ctx.task_ctx())
                .await?;
            // Memory-mode appends publish through the RAM tier synchronously; a
            // spill fallback (byte-cap breach) instead stages and needs finalize.
            if write.has_pending_finalize() {
                write.finish().await?;
            }
        }
    }
    Ok(())
}

/// Delete a single key. File uses the durable `DELETE`; memory uses the in-RAM
/// CDC delete path (`write_cdc_delete_keys_in_memory`).
/// Delete one key; returns the rows-affected count a file-durability DELETE
/// reports (`None` for the in-memory CDC path, which reports none).
async fn delete_key(
    table: &Arc<CayenneTableProvider>,
    key: i64,
    durability: Durability,
) -> TestResult<Option<u64>> {
    match durability {
        Durability::File => Ok(Some(delete_filter(table, col("id").eq(lit(key))).await?)),
        Durability::Memory => {
            table
                .write_cdc_delete_keys_in_memory(&id_batch(&[key]))
                .await?;
            Ok(None)
        }
    }
}

/// Run `DELETE ... WHERE filter`; returns the rows-affected count it reports.
async fn delete_filter(table: &Arc<CayenneTableProvider>, filter: Expr) -> TestResult<u64> {
    let ctx = SessionContext::new();
    let plan = table.delete_from(&ctx.state(), vec![filter]).await?;
    let batches = datafusion_physical_plan::collect(plan, ctx.task_ctx()).await?;
    batches
        .first()
        .and_then(|b| {
            b.column(0)
                .as_any()
                .downcast_ref::<arrow::array::UInt64Array>()
        })
        .and_then(|a| a.values().first())
        .copied()
        .ok_or_else(|| "DELETE returned no rows-affected count".into())
}

/// Delete every live key. File uses `DELETE WHERE true`; memory deletes the
/// supplied live keyset through the in-RAM CDC delete path.
async fn delete_all(
    table: &Arc<CayenneTableProvider>,
    live_keys: &[i64],
    durability: Durability,
) -> TestResult<()> {
    match durability {
        Durability::File => {
            delete_filter(table, lit(true)).await?;
        }
        Durability::Memory => {
            if !live_keys.is_empty() {
                table
                    .write_cdc_delete_keys_in_memory(&id_batch(live_keys))
                    .await?;
            }
        }
    }
    Ok(())
}

async fn overwrite(table: &Arc<CayenneTableProvider>, rows: &[(i64, i64)]) -> TestResult<()> {
    let ctx = SessionContext::new();
    let exec = MemorySourceConfig::try_new_exec(&[vec![rows_to_batch(rows)]], schema(), None)?;
    let plan = table
        .insert_into(&ctx.state(), exec, InsertOp::Overwrite)
        .await?;
    datafusion_physical_plan::collect(plan, ctx.task_ctx()).await?;
    Ok(())
}

/// Delete rows whose non-PK `value` is in `[lo, hi)`.
///
/// Weighted into the memory configs as well as the file ones, because a filtered
/// client DELETE materializes the mem-tier before it captures its scan sources:
/// a row that is still RAM-resident is matched and removed like a durable one.
/// Those walks are the randomized coverage for that path — take the checkpoint
/// away and every memory workload fails with rows the model deleted still served
/// (regression coverage for spiceai/spiceai#12008 under `cdc_durability: memory`;
/// `mode: memory`, which never checkpoints, is still uncovered).
async fn delete_predicate(table: &Arc<CayenneTableProvider>, lo: i64, hi: i64) -> TestResult<u64> {
    delete_filter(
        table,
        col("value").gt_eq(lit(lo)).and(col("value").lt(lit(hi))),
    )
    .await
}

/// The rows-affected count a DELETE op must report against `model` (the state
/// before it), or `None` for an op that is not a filtered DELETE.
fn expected_delete_count(model: &Model, op: &Op) -> Option<u64> {
    let rows = match op {
        Op::Delete { key } => usize::from(model.contains_key(key)),
        Op::DeletePredicate { lo, hi } => {
            model.values().filter(|v| **v >= *lo && **v < *hi).count()
        }
        _ => return None,
    };
    u64::try_from(rows).ok()
}

/// One "settle" pass. File compacts small files; memory additionally checkpoints
/// the RAM tier to durable Vortex files and bakes the seq-prefix (the exact
/// intersection — mem-tier checkpoint + bake — that surfaced the COUNT(*) drift).
async fn settle(table: &Arc<CayenneTableProvider>, durability: Durability) -> TestResult<()> {
    // Drain debounced post-write maintenance so the persisted stats (the maintained
    // `num_rows` delta) reflect every committed write before we read/compact.
    table.flush_pending_maintenance().await?;
    if durability == Durability::Memory {
        table.checkpoint_mem_tier().await?;
        let _ = table.bake_seq_prefix_protected_snapshots().await?;
    }
    table.maybe_compact_small_files().await?;
    Ok(())
}

/// One background maintenance pass without full current-snapshot compaction.
///
/// Cold-tier fuzz configs disable timer-driven small-file compaction
/// (`compaction_background_interval_ms = 0`) and drive cold promotion explicitly
/// through `MoveToColdTier`. Keep the concurrent cold background loop shaped like
/// production by running protected-snapshot maintenance, but not the test-only
/// full current-snapshot rewrite.
async fn settle_protected_maintenance_only(
    table: &Arc<CayenneTableProvider>,
    durability: Durability,
) -> TestResult<()> {
    table.flush_pending_maintenance().await?;
    if durability == Durability::Memory {
        table.checkpoint_mem_tier().await?;
        let _ = table.bake_seq_prefix_protected_snapshots().await?;
    }
    table.compact_protected_snapshots_subset(usize::MAX).await?;
    Ok(())
}

/// Makes every write so far durable in files: a memory-tier checkpoint, or the
/// post-write maintenance of a durable write. A cold promotion needs these files.
async fn checkpoint(table: &Arc<CayenneTableProvider>, durability: Durability) -> TestResult<()> {
    table.flush_pending_maintenance().await?;
    if durability == Durability::Memory {
        table.checkpoint_mem_tier().await?;
    }
    Ok(())
}

async fn read_rows(ctx: &SessionContext, name: &str) -> TestResult<Model> {
    let df = ctx
        .sql(&format!("SELECT id, value FROM {name} ORDER BY id"))
        .await?;
    let mut model = Model::new();
    for (id, value) in df.collect().await?.iter().flat_map(batch_rows) {
        if model.insert(id, value).is_some() {
            model.insert(id, i64::MIN); // duplicate sentinel
        }
    }
    Ok(model)
}

/// Every `(id, value)` row, sorted, duplicates kept: the whole content of a
/// table without a key, which [`read_rows`] would fold by key.
async fn read_row_multiset(ctx: &SessionContext, name: &str) -> TestResult<Vec<(i64, i64)>> {
    let df = ctx
        .sql(&format!("SELECT id, value FROM {name} ORDER BY id, value"))
        .await?;
    let mut rows = Vec::new();
    for b in &df.collect().await? {
        let ids = b
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("id");
        let vals = b
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("value");
        rows.extend((0..b.num_rows()).map(|i| (ids.value(i), vals.value(i))));
    }
    Ok(rows)
}

fn assert_converged(live: &Model, model: &Model, ctx_msg: &str) {
    let missing: Vec<(i64, i64)> = model
        .iter()
        .filter(|(k, _)| !live.contains_key(k))
        .map(|(&k, &v)| (k, v))
        .collect();
    let extra: Vec<(i64, i64)> = live
        .iter()
        .filter(|(k, _)| !model.contains_key(k))
        .map(|(&k, &v)| (k, v))
        .collect();
    let wrong: Vec<(i64, i64, i64)> = model
        .iter()
        .filter_map(|(&k, &v)| live.get(&k).filter(|&&lv| lv != v).map(|&lv| (k, v, lv)))
        .collect();
    assert!(
        missing.is_empty() && extra.is_empty() && wrong.is_empty(),
        "{ctx_msg}\nmissing(loss)={missing:?}\nextra(resurrect)={extra:?}\nwrong_value(k,expected,got)={wrong:?}"
    );
}

/// Run a query expected to return a single non-null `i64` scalar. Callers
/// `COALESCE` nullable aggregates (e.g. `COALESCE(SUM(...), 0)`) so the single
/// cell is never NULL; this helper does not itself map NULL to a value. Used by
/// the aggregate-query checks below.
async fn scalar_i64(ctx: &SessionContext, sql: &str) -> TestResult<i64> {
    // Callers are single-cell aggregates (COUNT(*) / COALESCE(SUM(...), 0)) that
    // must return EXACTLY ONE non-null i64 row. Neither zero rows nor extra rows
    // are legitimate here, so fail loudly rather than masking a query/engine bug
    // (e.g. silently reading the first of several rows).
    let batches = ctx.sql(sql).await?.collect().await?;
    let total_rows: usize = batches.iter().map(RecordBatch::num_rows).sum();
    if total_rows != 1 {
        return Err(
            format!("scalar query returned {total_rows} rows, expected exactly 1: {sql}").into(),
        );
    }
    let b = batches
        .iter()
        .find(|b| b.num_rows() > 0)
        .expect("exactly one row exists");
    let arr = b
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .expect("i64 scalar result");
    Ok(arr.value(0))
}

/// Cross-check the table against the model through AGGREGATE + FILTER + POINT
/// queries, not just the `SELECT id, value` row scan. These exercise different
/// execution paths (aggregation, filter pushdown, PK point-lookup pushdown over
/// the merge-on-read deletion filter), so they catch defects the row-set compare
/// can miss — e.g. a phantom/duplicate physical row that inflates `COUNT(*)` /
/// `SUM(value)` while the deduplicated id→value map still looks right.
async fn verify_aggregate_queries(
    ctx: &SessionContext,
    provider: &CayenneTableProvider,
    name: &str,
    model: &Model,
    key_space: i64,
    ctx_msg: &str,
) -> TestResult<()> {
    const THRESH: i64 = 500_000;

    // Total row count must equal the number of live keys (no phantom/dup rows).
    let count = scalar_i64(ctx, &format!("SELECT COUNT(*) FROM {name}")).await?;
    assert_eq!(
        count,
        i64::try_from(model.len()).expect("model len fits i64"),
        "{ctx_msg}: COUNT(*) mismatch"
    );

    // Maintained-count exactness invariant (the distributed-gate contract): the
    // count `local_executor_table_statistics` reports to the coordinator — and
    // that the coordinator folds `COUNT(*)` on ONLY when Exact — must never be
    // `Exact`-and-wrong. If it is `Exact(n)`, n must equal the live row count; a
    // drifted count must instead be served `Inexact` (so the fold declines). This
    // is what catches "drift served Exact" defects the plain `COUNT(*)` query
    // (which single-node answers from footer sums) can miss.
    if let Some(stats) = provider.optimizer_table_statistics()
        && let datafusion::common::stats::Precision::Exact(n) = stats.num_rows
    {
        assert_eq!(
            n,
            model.len(),
            "{ctx_msg}: maintained num_rows served Exact({n}) but {} rows are live — a drifted \
             count must be served Inexact so the distributed COUNT(*) fold declines",
            model.len(),
        );
    }

    // SUM over all values — sensitive to duplicates and wrong values that a
    // per-key compare might not surface if the dup carries the same key.
    let sum = scalar_i64(ctx, &format!("SELECT COALESCE(SUM(value), 0) FROM {name}")).await?;
    let expected_sum: i64 = model.values().copied().sum();
    assert_eq!(sum, expected_sum, "{ctx_msg}: SUM(value) mismatch");

    // Filtered count exercises a value predicate + pushdown.
    let filtered = scalar_i64(
        ctx,
        &format!("SELECT COUNT(*) FROM {name} WHERE value >= {THRESH}"),
    )
    .await?;
    let expected_filtered =
        i64::try_from(model.values().filter(|&&v| v >= THRESH).count()).expect("fits i64");
    assert_eq!(
        filtered, expected_filtered,
        "{ctx_msg}: COUNT(*) WHERE value >= {THRESH} mismatch"
    );

    // Point lookups across the key space (PK filter pushdown + deletion filter):
    // each key is present exactly once or absent, matching the model.
    let step = (key_space / 8).max(1);
    let mut k = 0;
    while k < key_space {
        let got = scalar_i64(ctx, &format!("SELECT COUNT(*) FROM {name} WHERE id = {k}")).await?;
        let expected = i64::from(model.contains_key(&k));
        assert_eq!(got, expected, "{ctx_msg}: COUNT(*) WHERE id = {k} mismatch");
        k += step;
    }
    Ok(())
}

// ============================================================================
// Op generation + model
// ============================================================================

#[derive(Clone, Debug)]
enum Op {
    Upsert {
        rows: Vec<(i64, i64)>,
    },
    Delete {
        key: i64,
    },
    DeleteAll,
    /// Delete every row whose non-PK `value` falls in `[lo, hi)`.
    DeletePredicate {
        lo: i64,
        hi: i64,
    },
    Overwrite {
        rows: Vec<(i64, i64)>,
    },
    Compact,
    Restart,
    MoveToColdTier,
    FullRewrite,
}

/// One live value to anchor a predicate window on; `None` when the table is
/// empty.
fn sample_live_value(model: &Model, rng: &mut Rng) -> Option<i64> {
    if model.is_empty() {
        return None;
    }
    let len = u64::try_from(model.len()).expect("model len fits u64");
    let idx = usize::try_from(rng.below(len)).expect("index below len fits usize");
    model.values().nth(idx).copied()
}

/// Value domain for the non-PK `value` column; `DeletePredicate` sizes its
/// window against it.
const VALUE_SPACE: i64 = 1_000_000;

fn random_rows(rng: &mut Rng, key_space: i64, batch_size: i64) -> Vec<(i64, i64)> {
    debug_assert!(
        batch_size > 0,
        "random_rows requires a positive batch_size (an op writes >= 1 row); a \
         zero batch means a misconfigured workload that writes nothing"
    );
    let mut rows: Vec<(i64, i64)> = Vec::new();
    // `.max(1)` keeps this division-/loop-safe in release builds; the
    // debug_assert above catches the misconfiguration in tests.
    for _ in 0..batch_size.max(1) {
        let k = rng.below_i64(key_space);
        let v = rng.below_i64(VALUE_SPACE);
        // last-writer-wins within the batch (a batch may not repeat a PK)
        if let Some(slot) = rows.iter_mut().find(|(ek, _): &&mut (i64, i64)| *ek == k) {
            slot.1 = v;
        } else {
            rows.push((k, v));
        }
    }
    rows
}

fn gen_op(
    rng: &mut Rng,
    w: &OpWeights,
    key_space: i64,
    batch_size: i64,
    live_value: Option<i64>,
) -> Op {
    let total = w.upsert
        + w.delete
        + w.delete_all
        + w.delete_predicate
        + w.overwrite
        + w.compact
        + w.restart
        + w.move_to_cold_tier
        + w.full_rewrite;
    debug_assert!(
        total > 0,
        "OpWeights must have a positive total weight (else the workload runs no real ops)"
    );
    let mut pick = u32::try_from(rng.below(u64::from(total)))
        .expect("rng.below(total) is < total, which fits u32");
    for (weight, kind) in [
        (w.upsert, 0u8),
        (w.delete, 1),
        (w.delete_all, 2),
        (w.delete_predicate, 7),
        (w.overwrite, 3),
        (w.compact, 4),
        (w.restart, 5),
        (w.move_to_cold_tier, 6),
        (w.full_rewrite, 8),
    ] {
        if pick < weight {
            return match kind {
                0 => Op::Upsert {
                    rows: random_rows(rng, key_space, batch_size),
                },
                1 => Op::Delete {
                    key: rng.below_i64(key_space),
                },
                2 => Op::DeleteAll,
                7 => {
                    // A window narrower than `VALUE_SPACE` matches nothing, and a
                    // blind one rarely intersects a table holding a few rows.
                    // Anchoring half on a live value reaches deletion-vector
                    // writing rather than only the scan-and-match plan.
                    let width = 1 + rng.below_i64(VALUE_SPACE / 2);
                    let lo = match live_value {
                        Some(v) if rng.below(2) == 0 => (v - rng.below_i64(width)).max(0),
                        _ => rng.below_i64(VALUE_SPACE),
                    };
                    Op::DeletePredicate { lo, hi: lo + width }
                }
                3 => Op::Overwrite {
                    rows: random_rows(rng, key_space, batch_size),
                },
                4 => Op::Compact,
                5 => Op::Restart,
                8 => Op::FullRewrite,
                _ => Op::MoveToColdTier,
            };
        }
        pick -= weight;
    }
    Op::Compact // unreachable when total > 0
}

fn apply_model(model: &mut Model, op: &Op) {
    match op {
        Op::Upsert { rows } => {
            for (k, v) in rows {
                model.insert(*k, *v);
            }
        }
        Op::Delete { key } => {
            model.remove(key);
        }
        Op::DeleteAll => model.clear(),
        Op::DeletePredicate { lo, hi } => model.retain(|_, v| !(*v >= *lo && *v < *hi)),
        Op::Overwrite { rows } => {
            model.clear();
            for (k, v) in rows {
                model.insert(*k, *v);
            }
        }
        Op::Compact | Op::Restart | Op::MoveToColdTier | Op::FullRewrite => {}
    }
}

// ============================================================================
// Harness
// ============================================================================

/// Returns whether the table was seen on key deletes after it opened on position
/// deletes (see [`Mode::Auto`]).
async fn run_sequential(
    fixture: &TestFixture,
    w: &Workload,
    seed: u64,
    history: &mut Vec<Op>,
) -> TestResult<bool> {
    let name = format!("seq_{:?}_{:?}_{seed}", w.mode, w.durability);
    let (mut table, mut ctx) = create_workload_table(fixture, &name, w).await?;
    if matches!(w.mode, Mode::AutoCrossing) {
        assert!(
            table.should_capture_positions(),
            "AutoCrossing non-vacuity: a fresh auto table must start on position deletes (seed={seed})"
        );
    }
    let opened_on_positions = table.should_capture_positions();
    let mut left_positions = false;
    let mut rng = Rng::new(seed);
    let mut model = Model::new();
    history.reserve(w.ops);
    for step in 0..w.ops {
        let live_value = sample_live_value(&model, &mut rng);
        let mut op = gen_op(&mut rng, &w.weights, w.population, w.batch_size, live_value);
        if w.append_only
            && let Op::Upsert { rows } = &mut op
        {
            let mut taken: BTreeSet<i64> = model.keys().copied().collect();
            for (key, _) in rows {
                while !taken.insert(*key) {
                    *key += 1;
                }
            }
        }
        history.push(op.clone());
        // The datalake walks also check every DELETE's rows-affected count
        // against the model: a key whose datalake copy is superseded or retained
        // behind tombstones must count once if live and never if not.
        let expected_deleted = if w.cold && w.durability == Durability::File {
            expected_delete_count(&model, &op)
        } else {
            None
        };
        let mut reported_deleted = None;
        match &op {
            Op::Upsert { rows } => upsert(&table, rows, w.durability).await?,
            Op::Delete { key } => {
                reported_deleted = delete_key(&table, *key, w.durability).await?;
            }
            Op::DeleteAll => {
                // Pre-op live keys (memory deletes them by key; file uses WHERE true).
                let live_keys: Vec<i64> = model.keys().copied().collect();
                delete_all(&table, &live_keys, w.durability).await?;
            }
            Op::DeletePredicate { lo, hi } => {
                reported_deleted = Some(delete_predicate(&table, *lo, *hi).await?);
            }
            Op::Overwrite { rows } => overwrite(&table, rows).await?,
            Op::Compact => {
                settle(&table, w.durability).await?;
            }
            Op::Restart => {
                // A clean restart, not a crash. For memory durability checkpoint the
                // RAM tier first so no un-acked mem rows are lost (the model expects
                // every applied op). Then DRAIN this instance's detached maintenance:
                // a real crash would kill it, and an in-process reopen must drain it
                // or the old instance's compaction can commit against the shared
                // catalog concurrently with the reopened provider (distinct
                // `compaction_lock`s), corrupting the protected-snapshot set. See
                // `drain_in_flight_maintenance`.
                if w.durability == Durability::Memory {
                    table.checkpoint_mem_tier().await?;
                }
                table.drain_in_flight_maintenance().await?;
                left_positions |= opened_on_positions && !table.should_capture_positions();
                let (t, c) = reopen_table(fixture, &name).await?;
                table = t;
                ctx = c;
                // Re-arm mem-mode deferral on the fresh provider instance.
                if w.durability == Durability::Memory {
                    table.install_slot_advancer(Arc::new(NoopSlotAdvancer));
                }
            }
            Op::MoveToColdTier => {
                // Durable warm files must exist for the trigger to fire.
                checkpoint(&table, w.durability).await?;
                // `Ok(false)` (warm tier below threshold) is fine.
                let _ = table.promote_warm_to_cold().await?;
                // Then the datalake merge and GC, serialized in the same task —
                // the production promotion-tick order (out-of-band GC is
                // unsupported). `Ok(false)` (no tier qualifies) is fine.
                let _ = table.compact_cold_tier().await?;
                table.run_cold_tier_gc_tick().await;
            }
            Op::FullRewrite => {
                table.flush_pending_maintenance().await?;
                // `Ok(false)` (no live local row) is fine.
                let _ = table.force_full_compaction().await?;
            }
        }
        let rows_before_op = model.len();
        apply_model(&mut model, &op);
        let retired_rows = model.len() < rows_before_op;
        let live = read_rows(&ctx, &name).await?;
        let step_msg = format!(
            "seq diverged after step {step} ({op:?}) mode={:?} durability={:?} seed={seed}\nhistory={history:?}",
            w.mode, w.durability,
        );
        assert_converged(&live, &model, &step_msg);
        if let Some(expected) = expected_deleted {
            assert_eq!(
                reported_deleted,
                Some(expected),
                "DELETE rows-affected count; {step_msg}"
            );
        }

        // Retiring rows is when a maintained count drifts and when deletion
        // vectors leave holes for a stale min/max to prune around. The
        // coordinator can fold `COUNT(*)` from an `Exact` count at any time, so
        // the contract has to hold here, not only after the final settle. A
        // rewrite and a datalake move record a count of their own.
        if retired_rows || matches!(op, Op::MoveToColdTier | Op::FullRewrite) {
            verify_aggregate_queries(&ctx, table.as_ref(), &name, &model, w.population, &step_msg)
                .await?;
        }
    }

    // Final settle (memory: checkpoint RAM + bake; both: compact) so the reopened
    // state is durable, then drain this instance's in-flight detached maintenance
    // before reopening from the catalog (see the loop's Op::Restart).
    settle(&table, w.durability).await?;
    table.drain_in_flight_maintenance().await?;
    left_positions |= opened_on_positions && !table.should_capture_positions();
    let (t, c) = reopen_table(fixture, &name).await?;
    let final_state = read_rows(&c, &name).await?;
    let msg = format!(
        "seq final compact+restart diverged mode={:?} durability={:?} seed={seed}\nhistory={history:?}",
        w.mode, w.durability,
    );
    assert_converged(&final_state, &model, &msg);
    verify_aggregate_queries(&c, t.as_ref(), &name, &model, w.population, &msg).await?;
    Ok(left_positions)
}

/// Returns whether the table was seen on key deletes after it opened on position
/// deletes (see [`Mode::Auto`]).
async fn run_concurrent(
    fixture: &TestFixture,
    w: &Workload,
    seed: u64,
    history: &mut Vec<Op>,
) -> TestResult<bool> {
    let name = format!("conc_{:?}_{:?}_{seed}", w.mode, w.durability);
    let (table0, ctx0) = create_workload_table(fixture, &name, w).await?;
    if matches!(w.mode, Mode::AutoCrossing) {
        assert!(
            table0.should_capture_positions(),
            "AutoCrossing non-vacuity: a fresh auto table must start on position deletes (seed={seed})"
        );
    }
    let opened_on_positions = table0.should_capture_positions();
    let mut left_positions = false;
    let mut rng = Rng::new(seed);

    for start in (0..w.population).step_by(20) {
        let rows: Vec<(i64, i64)> = (start..(start + 20).min(w.population))
            .map(|k| (k, k * 10))
            .collect();
        upsert(&table0, &rows, w.durability).await?;
    }
    let mut model: Model = (0..w.population).map(|k| (k, k * 10)).collect();

    // Restart-swappable table handle shared with the background maintenance loop.
    // Foreground ops AND maintenance take a READ lock (so they still run
    // concurrently — read locks are shared); a `Restart` op takes the WRITE
    // lock, which quiesces both, reopens the table from the catalog, and swaps
    // the handle. This exercises restart/recovery CONCURRENTLY with maintenance
    // (the loop holds its read lock across each pass, so a restart waits for an
    // in-flight pass rather than tearing it). The read context is tracked
    // separately and only used for the post-quiesce assertions (the mutation
    // helpers build their own contexts), so it just follows the latest reopened
    // provider.
    let handle = Arc::new(tokio::sync::RwLock::new(Arc::clone(&table0)));
    let mut ctx = ctx0;
    drop(table0);

    let stop = Arc::new(AtomicBool::new(false));
    let bg_handle = Arc::clone(&handle);
    let bg_stop = Arc::clone(&stop);
    let bg_durability = w.durability;
    let bg_protected_only = w.cold;
    let compactor = tokio::spawn(async move {
        while !bg_stop.load(Ordering::Relaxed) {
            {
                // Hold the read lock across the pass so a concurrent restart
                // (write lock) waits for it instead of swapping mid-maintenance.
                // Cold configs keep this production-shaped: protected-snapshot
                // maintenance only, because timer-driven small-file compaction is
                // disabled for these tables.
                let t = bg_handle.read().await;
                if let Err(e) = if bg_protected_only {
                    settle_protected_maintenance_only(&t, bg_durability).await
                } else {
                    settle(&t, bg_durability).await
                } {
                    panic!("background maintenance pass failed: {e}");
                }
            }
            tokio::task::yield_now().await;
        }
    });

    // Foreground stream. `compact` is driven by the background loop (a foreground
    // Compact op is a no-op here); `restart` reopens under the write lock.
    history.reserve(w.ops);
    for _ in 0..w.ops {
        let live_value = sample_live_value(&model, &mut rng);
        let op = gen_op(&mut rng, &w.weights, w.population, w.batch_size, live_value);
        history.push(op.clone());
        match &op {
            Op::Upsert { rows } => {
                let t = handle.read().await;
                upsert(&t, rows, w.durability).await?;
            }
            Op::Delete { key } => {
                let t = handle.read().await;
                delete_key(&t, *key, w.durability).await?;
            }
            Op::DeleteAll => {
                let live_keys: Vec<i64> = model.keys().copied().collect();
                let t = handle.read().await;
                delete_all(&t, &live_keys, w.durability).await?;
            }
            Op::DeletePredicate { lo, hi } => {
                let t = handle.read().await;
                delete_predicate(&t, *lo, *hi).await?;
            }
            Op::Overwrite { rows } => {
                let t = handle.read().await;
                overwrite(&t, rows).await?;
            }
            Op::Restart => {
                // Exclusive: waits for any in-flight compaction, then reopens
                // from the catalog and swaps in the fresh provider + context.
                // Drain the OLD instance's detached maintenance first so it cannot
                // commit against the shared catalog after the reopen (its
                // `compaction_lock` is distinct from the reopened provider's — the
                // background compactor's read lock does NOT gate it).
                let mut guard = handle.write().await;
                // Clean restart: for memory durability checkpoint the RAM tier
                // (persist un-acked mem rows), then drain this instance's detached
                // maintenance so it cannot commit against the shared catalog after
                // the reopen.
                if w.durability == Durability::Memory {
                    guard.checkpoint_mem_tier().await?;
                }
                guard.drain_in_flight_maintenance().await?;
                left_positions |= opened_on_positions && !guard.should_capture_positions();
                let (nt, nc) = reopen_table(fixture, &name).await?;
                if w.durability == Durability::Memory {
                    nt.install_slot_advancer(Arc::new(NoopSlotAdvancer));
                }
                *guard = nt;
                ctx = nc;
            }
            Op::MoveToColdTier => {
                // Foreground promotion under the shared read lock, racing the
                // background protected-snapshot maintenance loop. GC runs
                // serialized after promote (production order); see the
                // sequential arm.
                let t = handle.read().await;
                checkpoint(&t, w.durability).await?;
                let _ = t.promote_warm_to_cold().await?;
                let _ = t.compact_cold_tier().await?;
                t.run_cold_tier_gc_tick().await;
            }
            Op::FullRewrite => {
                let t = handle.read().await;
                let _ = t.force_full_compaction().await?;
            }
            Op::Compact => continue,
        }
        apply_model(&mut model, &op);
        tokio::time::sleep(std::time::Duration::from_millis(1)).await;
    }

    stop.store(true, Ordering::Relaxed);
    compactor.await.expect("background maintenance task joins");
    let table = Arc::clone(&*handle.read().await);
    if w.cold {
        settle_protected_maintenance_only(&table, w.durability).await?;
    } else {
        settle(&table, w.durability).await?;
    }
    // Quiesce before the final assertion so no detached compaction from this (or
    // an earlier, since-replaced) instance commits mid-read.
    table.drain_in_flight_maintenance().await?;
    left_positions |= opened_on_positions && !table.should_capture_positions();

    let live = read_rows(&ctx, &name).await?;
    let msg = format!(
        "concurrent convergence failed mode={:?} durability={:?} seed={seed}\nhistory={history:?}",
        w.mode, w.durability,
    );
    assert_converged(&live, &model, &msg);
    verify_aggregate_queries(&ctx, table.as_ref(), &name, &model, w.population, &msg).await?;
    Ok(left_positions)
}

async fn run_workload(fixture: TestFixture, w: Workload) -> TestResult<()> {
    // `auto` adapts only a table on a local directory: a table whose data files
    // are in an object store, a local-directory location included, stays on key
    // deletes (`resolve_pk_deletion_mode`), so the crossing from position deletes
    // exists only on the SQLite metastore's local files. The runtime never places
    // a dataset with a datalake tier in the object-native location, so a cold walk
    // runs on local data files too. Those tests run on SQLite only.
    assert!(
        matches!(fixture.backend_type, BackendType::Sqlite)
            || !(matches!(w.mode, Mode::AutoCrossing) || w.cold),
        "AutoCrossing and cold walks need local data files: register the test on SQLite"
    );
    let mut seeds_that_left_positions = 0usize;
    for seed in 0..w.seeds {
        let mut history = Vec::new();
        let outcome = match w.concurrency {
            Concurrency::Sequential => run_sequential(&fixture, &w, seed, &mut history).await,
            Concurrency::ConcurrentWithCompaction => {
                run_concurrent(&fixture, &w, seed, &mut history).await
            }
        };
        // A divergence panics with the seed and history; an error from an
        // operation or a read carries them here, so either replays from the seed.
        let left_positions = outcome.map_err(|error| {
            format!(
                "walk failed mode={:?} durability={:?} concurrency={:?} seed={seed} after {} op(s): {error}\nhistory={history:?}",
                w.mode,
                w.durability,
                w.concurrency,
                history.len(),
            )
        })?;
        seeds_that_left_positions += usize::from(left_positions);
    }
    match w.mode {
        Mode::Auto => assert_eq!(
            seeds_that_left_positions, 0,
            "Auto non-vacuity: a table inside its bound must stay on position deletes"
        ),
        Mode::Key | Mode::Position | Mode::AutoCrossing => {}
    }
    Ok(())
}

// ============================================================================
// Exhaustiveness knobs (env-scalable for CI)
// ============================================================================
//
// Defaults keep a local `cargo test` fast. CI can dial up coverage without code
// changes:
//   * `CAYENNE_PROPTEST_SCALE`     — multiplies the SEED count of every config
//     (each seed is an independent random walk / fresh interleaving, so this is
//     the highest-value, roughly-linear-cost knob for finding rare races).
//   * `CAYENNE_PROPTEST_OPS_SCALE` — multiplies the per-seed OP count (longer
//     sequences = deeper histories; costlier in the concurrent configs because
//     each op carries a small real-time sleep, so scale this more gently).
// Both default to 1 and accept any positive number, including fractions below 1
// (e.g. `0.25` for a lighter per-PR pass); a missing/non-positive/unparseable
// value is treated as 1. The scaled result is always rounded up to at least 1,
// so no config's seed/op count can be scaled away to 0 — every config still
// runs, just shallower.
fn env_scale(var: &str) -> f64 {
    std::env::var(var)
        .ok()
        .and_then(|v| v.parse::<f64>().ok())
        .filter(|&v| v > 0.0)
        .unwrap_or(1.0)
}
#[expect(
    clippy::cast_precision_loss,
    reason = "base seed counts are small (<1_000); exact in f64"
)]
#[expect(
    clippy::cast_sign_loss,
    clippy::cast_possible_truncation,
    reason = "env_scale() is always positive and the result is floored at 1.0 before casting"
)]
fn scaled_seeds(base: u64) -> u64 {
    ((base as f64) * env_scale("CAYENNE_PROPTEST_SCALE"))
        .round()
        .max(1.0) as u64
}
#[expect(
    clippy::cast_precision_loss,
    reason = "base op counts are small (<1_000); exact in f64"
)]
#[expect(
    clippy::cast_sign_loss,
    clippy::cast_possible_truncation,
    reason = "env_scale() is always positive and the result is floored at 1.0 before casting"
)]
fn scaled_ops(base: usize) -> usize {
    ((base as f64) * env_scale("CAYENNE_PROPTEST_OPS_SCALE"))
        .round()
        .max(1.0) as usize
}

// ============================================================================
// Named configs
// ============================================================================

const SEQUENTIAL_MIXED: OpWeights = OpWeights {
    upsert: 40,
    delete: 25,
    delete_all: 8,
    delete_predicate: 10,
    overwrite: 12,
    compact: 8,
    restart: 7,
    move_to_cold_tier: 0,
    full_rewrite: 0,
};
const CONCURRENT_MIXED: OpWeights = OpWeights {
    upsert: 40,
    delete: 60,
    delete_all: 0,
    delete_predicate: 10,
    overwrite: 0,
    // Compaction is driven by the background loop (foreground `compact` is a
    // no-op here); `restart` reopens the table from the catalog mid-stream, under
    // a lock, concurrently with that compaction — exercising restart/recovery
    // durability against racing compaction.
    compact: 0,
    restart: 4,
    move_to_cold_tier: 0,
    full_rewrite: 0,
};
const CONCURRENT_UPSERT_ONLY: OpWeights = OpWeights {
    upsert: 100,
    delete: 0,
    delete_all: 0,
    delete_predicate: 0,
    overwrite: 0,
    compact: 0,
    restart: 0,
    move_to_cold_tier: 0,
    full_rewrite: 0,
};

// Memory-CDC op mix. Excludes `delete_all`/`overwrite` (durable-rewrite ops with
// no mem-tier equivalent); `compact` (a "settle" here — checkpoint + bake +
// compact) is weighted UP because the mem-tier drift only surfaces once rows are
// checkpointed to durable files and the seq-prefix is baked.
const MEMORY_MIXED: OpWeights = OpWeights {
    upsert: 45,
    delete: 25,
    delete_all: 0,
    delete_predicate: 10,
    overwrite: 0,
    compact: 25,
    restart: 5,
    move_to_cold_tier: 0,
    full_rewrite: 0,
};

fn sequential(mode: Mode) -> Workload {
    Workload {
        mode,
        durability: Durability::File,
        concurrency: Concurrency::Sequential,
        weights: SEQUENTIAL_MIXED,
        population: 6,
        batch_size: 1,
        ops: scaled_ops(50),
        seeds: scaled_seeds(24),
        pk_keyset_cache_mb: None,
        cold: false,
        partitioned: false,
        append_only: false,
    }
}
// Sequential memory-CDC: drives the mem-tier append + checkpoint + seq-prefix bake
// path (Key mode only — mem mode excludes position deletes). This is the exact
// intersection the durable-path configs never exercised, where the COUNT(*)
// over-count lived.
fn sequential_memory() -> Workload {
    Workload {
        mode: Mode::Key,
        durability: Durability::Memory,
        concurrency: Concurrency::Sequential,
        weights: MEMORY_MIXED,
        population: 8,
        batch_size: 1,
        ops: scaled_ops(60),
        seeds: scaled_seeds(16),
        pk_keyset_cache_mb: None,
        cold: false,
        partitioned: false,
        append_only: false,
    }
}
fn concurrent_mixed(mode: Mode) -> Workload {
    Workload {
        mode,
        durability: Durability::File,
        concurrency: Concurrency::ConcurrentWithCompaction,
        weights: CONCURRENT_MIXED,
        population: 300,
        batch_size: 1,
        ops: scaled_ops(250),
        seeds: scaled_seeds(16),
        pk_keyset_cache_mb: None,
        cold: false,
        partitioned: false,
        append_only: false,
    }
}
// Concurrent memory-CDC: foreground mem-tier upserts/deletes racing a background
// checkpoint + bake loop — the concurrency profile behind the SF-1000 gate.
fn concurrent_memory() -> Workload {
    Workload {
        mode: Mode::Key,
        durability: Durability::Memory,
        concurrency: Concurrency::ConcurrentWithCompaction,
        weights: MEMORY_MIXED,
        population: 32,
        batch_size: 1,
        ops: scaled_ops(200),
        seeds: scaled_seeds(8),
        pk_keyset_cache_mb: None,
        cold: false,
        partitioned: false,
        append_only: false,
    }
}
// High-collision variant: a small key space with many ops drives repeated
// delete/re-upsert on the SAME keys while the background compactor folds, which
// is exactly the interleaving that surfaced the deletion-index lost-update race.
// `concurrent_mixed`'s large key space rarely revisits a key, so this dense
// config exercises the race far more per op. `pk_keyset_cache_mb` selects the
// upsert conflict-detection path: `None` = exact PK index, `Some(0)` = bloom
// existence filter (the over-budget path with its own re-insert-over-tombstone
// handling).
fn concurrent_mixed_dense(mode: Mode, pk_keyset_cache_mb: Option<usize>) -> Workload {
    Workload {
        mode,
        durability: Durability::File,
        concurrency: Concurrency::ConcurrentWithCompaction,
        weights: CONCURRENT_MIXED,
        population: 16,
        batch_size: 1,
        // Long per-seed sequences (depth) on a tiny key space matter more than
        // seed count here; keep the default seed count low so a local run stays
        // quick, and let CI raise it via `CAYENNE_PROPTEST_SCALE`.
        ops: scaled_ops(400),
        seeds: scaled_seeds(6),
        pk_keyset_cache_mb,
        cold: false,
        partitioned: false,
        append_only: false,
    }
}
fn concurrent_upsert_only(mode: Mode) -> Workload {
    Workload {
        mode,
        durability: Durability::File,
        concurrency: Concurrency::ConcurrentWithCompaction,
        weights: CONCURRENT_UPSERT_ONLY,
        population: 300,
        batch_size: 1,
        ops: scaled_ops(200),
        seeds: scaled_seeds(10),
        pk_keyset_cache_mb: None,
        cold: false,
        partitioned: false,
        append_only: false,
    }
}
// Sequential cold walk: mixed ops + promotion/GC, model-checked after every op.
// Covers: dirty rewrite, carry-forward, tombstone application across tiers,
// delete/re-upsert of cold-resident keys, reopen with a cold manifest.
// Population stays small: promotion is a whole-warm-tier rewrite, so lean on op
// depth over key-space size.
fn sequential_cold() -> Workload {
    Workload {
        mode: Mode::Key,
        durability: Durability::File,
        concurrency: Concurrency::Sequential,
        weights: OpWeights {
            upsert: 40,
            delete: 25,
            delete_all: 5,
            delete_predicate: 10,
            overwrite: 10,
            compact: 5,
            restart: 5,
            move_to_cold_tier: 10,
            full_rewrite: 10,
        },
        population: 8,
        batch_size: 1,
        ops: scaled_ops(60),
        seeds: scaled_seeds(16),
        pk_keyset_cache_mb: None,
        cold: true,
        partitioned: false,
        append_only: false,
    }
}
// Sequential cold upsert replay: upserts that keep re-inserting keys already in
// the datalake (often several generations deep), deletes of datalake-resident
// keys, and promotions and restarts in between, model-checked after every op.
// Each promotion leaves every earlier datalake file in place, so superseded
// copies accumulate across generations and only the tombstones hide them.
fn sequential_cold_upsert_replay() -> Workload {
    Workload {
        mode: Mode::Key,
        durability: Durability::File,
        concurrency: Concurrency::Sequential,
        weights: OpWeights {
            upsert: 55,
            delete: 10,
            delete_all: 0,
            delete_predicate: 5,
            overwrite: 0,
            compact: 5,
            restart: 5,
            move_to_cold_tier: 20,
            full_rewrite: 10,
        },
        population: 24,
        batch_size: 3,
        ops: scaled_ops(80),
        seeds: scaled_seeds(12),
        pk_keyset_cache_mb: None,
        cold: true,
        partitioned: false,
        append_only: false,
    }
}
// No write updates a key, into a table that looks for no conflict: the rows go
// into the current snapshot, so the rewrites that read it whole run on it.
fn sequential_cold_append_only() -> Workload {
    Workload {
        weights: OpWeights {
            upsert: 50,
            delete: 10,
            delete_all: 0,
            delete_predicate: 5,
            overwrite: 0,
            compact: 10,
            restart: 5,
            move_to_cold_tier: 10,
            full_rewrite: 10,
        },
        population: 80,
        batch_size: 3,
        append_only: true,
        ..sequential_cold_upsert_replay()
    }
}
// Concurrent cold: foreground mixed delete/upsert + promotions + restarts with
// a background maintenance loop.
fn concurrent_cold() -> Workload {
    Workload {
        mode: Mode::Key,
        durability: Durability::File,
        concurrency: Concurrency::ConcurrentWithCompaction,
        weights: OpWeights {
            upsert: 40,
            delete: 55,
            delete_all: 0,
            delete_predicate: 10,
            overwrite: 0,
            compact: 0,
            restart: 3,
            move_to_cold_tier: 8,
            full_rewrite: 4,
        },
        population: 32,
        batch_size: 1,
        ops: scaled_ops(200),
        seeds: scaled_seeds(6),
        pk_keyset_cache_mb: None,
        cold: true,
        partitioned: false,
        append_only: false,
    }
}

// --- Harness ---

/// The workloads below plan deeply enough that some need more stack than the
/// 2 MiB std gives a thread, so `test_with_backends!` runs every body on a
/// `common::TEST_STACK_SIZE` thread. Assert that headroom directly: it is a
/// property of the harness, not of any one workload, and without a test of its
/// own a harness change that dropped it would surface as an unrelated
/// workload's process aborting on whichever backend happens to plan deepest.
///
/// Touches 4 MiB — twice the std default, a quarter of what the harness
/// reserves — so it overflows without the harness and clears it with room to
/// spare.
async fn prop_harness_stack_headroom_impl(_f: TestFixture) -> TestResult<()> {
    /// 64 KiB per frame, kept out of the caller's frame by `inline(never)` and
    /// out of the optimizer's reach by `black_box`.
    #[inline(never)]
    fn descend(frames: u32) {
        // Consuming stack is the whole assertion, so the lint's advice to move
        // this to the heap would leave the test measuring nothing. The size is
        // deliberate, and it is bounded: 64 KiB × 64 frames against the 16 MiB
        // `common::TEST_STACK_SIZE` the harness reserves.
        #[expect(
            clippy::large_stack_arrays,
            reason = "the frame must live on the stack for this to test stack headroom"
        )]
        let mut frame = [0u8; 64 * 1024];
        std::hint::black_box(&mut frame);
        if frames > 0 {
            descend(frames - 1);
        }
    }

    descend(63);
    Ok(())
}
test_on_data_store!(prop_harness_stack_headroom_impl);

// --- AutoCrossing non-vacuity (mode transition, not only model convergence) ---
//
// SplitMix64 of the key — values that do not compress, so listed bytes track
// row count (same recipe as the unit tests in `auto_deletion_mode.rs`).
fn incompressible_value(id: i64) -> i64 {
    let mut z = u64::from_ne_bytes(id.to_ne_bytes()).wrapping_add(0x9E37_79B9_7F4A_7C15);
    z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    i64::from_ne_bytes((z ^ (z >> 31)).to_ne_bytes())
}

/// Observe position mode before growth and key mode afterward on an
/// `AutoCrossing` table. The random `AutoCrossing` walks would still pass if
/// adaptive sizing regressed and never left position deletes; this pins the
/// transition through `should_capture_positions` and listed bytes.
async fn prop_auto_crossing_observes_position_then_key_switch_impl(
    f: TestFixture,
) -> TestResult<()> {
    // `AutoCrossing`'s bound: its 1 MiB target file size / 32.
    const BOUND: u64 = 32 * 1024;
    let name = "auto_crossing_mode_switch";
    let (table, _ctx) =
        create_table(&f, name, Mode::AutoCrossing, Durability::File, None, false).await?;

    assert!(
        table.should_capture_positions(),
        "AutoCrossing non-vacuity: empty auto table must start on position deletes"
    );

    // Seed a few keys, then upsert them so the deletion index is past the
    // reclaim trigger (2) before the size-driven switch.
    let seed: Vec<(i64, i64)> = (0..16).map(|id| (id, 100)).collect();
    upsert(&table, &seed, Durability::File).await?;
    let upserted: Vec<(i64, i64)> = (0..8).map(|id| (id, 200)).collect();
    upsert(&table, &upserted, Durability::File).await?;
    table.flush_pending_maintenance().await?;

    // Grow past the bound.
    let grow: Vec<(i64, i64)> = (1_000..61_000)
        .map(|id| (id, incompressible_value(id)))
        .collect();
    for chunk in grow.chunks(8_000) {
        upsert(&table, chunk, Durability::File).await?;
    }
    table.flush_pending_maintenance().await?;

    let bytes = table.warm_listed_bytes().await?;
    assert!(
        bytes > BOUND,
        "AutoCrossing non-vacuity premise: grown table ({bytes} B) must exceed the {BOUND} B bound"
    );

    // Growth + flush may already have requested/run the switch; if not, the
    // reclaim pass under compaction_lock does it (same path as production). A pass
    // declines without running while another pass holds the compaction lock or a
    // staged append is in flight, so poll until one runs, within a deadline.
    if table.should_capture_positions() {
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
        let mut attempts = 0_u32;
        let mut ran = false;
        while table.should_capture_positions() && std::time::Instant::now() < deadline {
            attempts += 1;
            ran = table
                .compact_current_snapshot_small_files()
                .await
                .map_err(|e| -> Box<dyn std::error::Error> { e.into() })?;
            if ran {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
        assert!(
            ran || !table.should_capture_positions(),
            "AutoCrossing non-vacuity: reclaim pass must run after growth past the bound ({attempts} attempts)"
        );
    }
    assert!(
        !table.should_capture_positions(),
        "AutoCrossing non-vacuity: after growth past the bound the table must be on key deletes"
    );
    Ok(())
}
// SQLite only: only a table on a local directory starts on position deletes; see
// `run_workload`.
test_with_backends!(prop_auto_crossing_observes_position_then_key_switch_impl);

// --- Sequential convergence (GREEN) ---
async fn prop_sequential_key_impl(f: TestFixture) -> TestResult<()> {
    run_workload(f, sequential(Mode::Key)).await
}
async fn prop_sequential_position_impl(f: TestFixture) -> TestResult<()> {
    run_workload(f, sequential(Mode::Position)).await
}
async fn prop_sequential_auto_impl(f: TestFixture) -> TestResult<()> {
    run_workload(f, sequential(Mode::Auto)).await
}
async fn prop_sequential_auto_crossing_impl(f: TestFixture) -> TestResult<()> {
    run_workload(f, sequential(Mode::AutoCrossing)).await
}
test_on_data_store!(prop_sequential_key_impl);
test_on_data_store!(prop_sequential_position_impl);
test_on_data_store!(prop_sequential_auto_impl);
test_with_backends!(prop_sequential_auto_crossing_impl);

// --- Keyed tables (object-native metastore only) ---
//
// The same walks over a table keyed by `id % 8`: every write, merge and bake splits
// its rows into files of each key, and the walk still converges to the model.
fn keyed(w: Workload) -> Workload {
    Workload {
        partitioned: true,
        append_only: false,
        ..w
    }
}
#[test]
fn prop_sequential_key_keyed_object_native() -> Result<(), String> {
    common::run_with_backend_blocking(BackendType::ObjectNative, |f| {
        run_workload(f, keyed(sequential(Mode::Key)))
    })
}
#[test]
fn prop_sequential_position_keyed_object_native() -> Result<(), String> {
    common::run_with_backend_blocking(BackendType::ObjectNative, |f| {
        run_workload(f, keyed(sequential(Mode::Position)))
    })
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn prop_concurrent_key_keyed_object_native() -> TestResult<()> {
    common::run_with_backend(BackendType::ObjectNative, |f| {
        run_workload(f, keyed(concurrent_mixed(Mode::Key)))
    })
    .await
    .map_err(|e| -> Box<dyn std::error::Error> { e })
}

// --- Memory-CDC convergence + count-exactness (mem-tier checkpoint + bake) ---
//
// Drives writes through the in-RAM CDC tier (`write_cdc_append_stream` /
// `write_cdc_delete_keys_in_memory`) with periodic checkpoint + seq-prefix bake —
// the path the durable-path configs above never exercise. Besides row-set
// convergence, `verify_aggregate_queries` asserts the maintained count is never
// served `Exact`-and-wrong, guarding the distributed COUNT(*) gate against the
// mem-tier drift.
async fn prop_sequential_memory_impl(f: TestFixture) -> TestResult<()> {
    run_workload(f, sequential_memory()).await
}
test_on_data_store!(prop_sequential_memory_impl);

/// [`assert_converged`] plus a physical row count, which catches a duplicate
/// row that `read_rows` would fold into the key/value map.
async fn assert_converged_no_duplicates(
    ctx: &SessionContext,
    name: &str,
    model: &Model,
    message: &str,
) -> TestResult<()> {
    assert_converged(&read_rows(ctx, name).await?, model, message);
    let count = scalar_i64(ctx, &format!("SELECT COUNT(*) FROM {name}")).await?;
    assert_eq!(
        count,
        i64::try_from(model.len()).expect("model size fits i64"),
        "{message}: duplicate physical rows"
    );
    Ok(())
}

// A memory-durable table can receive a durable write when CDC cannot use the
// mem tier. Walk both write paths against one model after every write.
async fn prop_mixed_memory_and_durable_upserts_impl(f: TestFixture) -> TestResult<()> {
    let name = "mixed_memory_and_durable_upserts";
    let (table, ctx) = create_table(&f, name, Mode::Key, Durability::Memory, None, false).await?;
    let mut model = Model::new();
    let initial: Vec<(i64, i64)> = (0..8).map(|id| (id, 0)).collect();
    upsert(&table, &initial, Durability::Memory).await?;
    model.extend(initial);

    let mut rng = Rng::new(14413);
    for step in 0..24 {
        let rows = random_rows(&mut rng, 8, 4);
        let durability = if step % 2 == 0 {
            Durability::File
        } else {
            Durability::Memory
        };
        upsert(&table, &rows, durability).await?;
        model.extend(rows);
        let message = format!("mixed upsert step {step} ({durability:?})");
        assert_converged_no_duplicates(&ctx, name, &model, &message).await?;
    }
    Ok(())
}
test_on_data_store!(prop_mixed_memory_and_durable_upserts_impl);

// A durable upsert of keys first written through the mem tier must hide the
// old rows whether a checkpoint moves them into a file before the upsert or
// after it.
async fn durable_upsert_of_mem_tier_keys(
    f: TestFixture,
    name: &str,
    checkpoint_first: bool,
) -> TestResult<()> {
    let (table, ctx) = create_table(&f, name, Mode::Key, Durability::Memory, None, false).await?;
    let old: Vec<(i64, i64)> = (1..=100).map(|id| (id, 1)).collect();
    upsert(&table, &old, Durability::Memory).await?;
    if checkpoint_first {
        assert_eq!(
            table.checkpoint_mem_tier().await?,
            100,
            "{name}: the checkpoint must move every key to files"
        );
    }
    let new: Vec<(i64, i64)> = (1..=100).map(|id| (id, 2)).collect();
    upsert(&table, &new, Durability::File).await?;
    let model: Model = new.into_iter().collect();
    assert_converged_no_duplicates(&ctx, name, &model, name).await?;
    if !checkpoint_first {
        table.checkpoint_mem_tier().await?;
        assert_converged_no_duplicates(&ctx, name, &model, &format!("{name} after checkpoint"))
            .await?;
    }
    Ok(())
}
async fn durable_upsert_after_mem_tier_checkpoint_impl(f: TestFixture) -> TestResult<()> {
    durable_upsert_of_mem_tier_keys(f, "durable_upsert_after_mem_tier_checkpoint", true).await
}
async fn mem_tier_checkpoint_after_durable_upsert_impl(f: TestFixture) -> TestResult<()> {
    durable_upsert_of_mem_tier_keys(f, "mem_tier_checkpoint_after_durable_upsert", false).await
}
test_on_data_store!(durable_upsert_after_mem_tier_checkpoint_impl);
test_on_data_store!(mem_tier_checkpoint_after_durable_upsert_impl);

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn prop_concurrent_memory() -> TestResult<()> {
    common::run_with_backend(BackendType::for_data_store(), |f| {
        run_workload(f, concurrent_memory())
    })
    .await
    .map_err(|e| -> Box<dyn std::error::Error> { e })
}

// --- Cold (datalake) tier convergence: promotion + GC as PRNG-scheduled ops ---
//
// `MoveToColdTier` settles the warm tier, promotes it to a local `file://` cold
// store, and runs one GC pass — the production promotion-tick sequence. The op
// is a model no-op, so every existing check does the work: `assert_converged`
// catches loss/resurrection across tiers, `verify_aggregate_queries` catches
// cross-tier double-counts (phantom rows visible in both warm and cold), and
// `Restart` reopens from the catalog — validating the persisted cold manifest
// on every walk.
async fn prop_sequential_cold_impl(f: TestFixture) -> TestResult<()> {
    run_workload(f, sequential_cold()).await
}
test_with_backends!(prop_sequential_cold_impl);

async fn prop_sequential_cold_upsert_replay_impl(f: TestFixture) -> TestResult<()> {
    run_workload(f, sequential_cold_upsert_replay()).await
}
test_with_backends!(prop_sequential_cold_upsert_replay_impl);
async fn prop_sequential_cold_append_only_impl(f: TestFixture) -> TestResult<()> {
    run_workload(f, sequential_cold_append_only()).await
}
test_with_backends!(prop_sequential_cold_append_only_impl);

// Foreground promotions + restarts with a background compactor/bake loop.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn prop_concurrent_cold_sqlite() -> TestResult<()> {
    common::run_with_backend(BackendType::Sqlite, |f| run_workload(f, concurrent_cold()))
        .await
        .map_err(|e| -> Box<dyn std::error::Error> { e })
}

// --- Focused regression: re-upsert after overwrite+delete stays visible ---
//
// The minimal deterministic shape behind the sequential walks: INSERT OVERWRITE
// a key, DELETE it, then UPSERT it again — the re-upserted value must be visible
// (the delete tombstone must not outlive the later re-insert). The
// `prop_sequential_*` walks cover this shape probabilistically across seeds;
// pinning the exact three-op sequence makes a regression point straight at the
// cause instead of surfacing as a rare seed-dependent walk failure. Run in both
// deletion modes, which take different prune paths (key index vs position).
async fn reupsert_after_overwrite_delete_is_visible_impl(f: TestFixture) -> TestResult<()> {
    for mode in [Mode::Key, Mode::Position, Mode::Auto, Mode::AutoCrossing] {
        let name = format!("reupsert_min_{mode:?}");
        let (table, ctx) = create_table(&f, &name, mode, Durability::File, None, false).await?;

        overwrite(&table, &[(1, 100)]).await?;
        delete_key(&table, 1, Durability::File).await?;
        upsert(&table, &[(1, 200)], Durability::File).await?;

        let live = read_rows(&ctx, &name).await?;
        assert_eq!(
            live.get(&1).copied(),
            Some(200),
            "re-upsert after overwrite+delete was lost (mode={mode:?}, expected 200, live={live:?})"
        );
    }
    Ok(())
}
test_on_data_store!(reupsert_after_overwrite_delete_is_visible_impl);

// --- Focused regression: a change-stream write staged before an overwrite ---
//
// A change-stream append stages, then publishes later; a keyed one publishes
// without the write lock. An overwrite that starts in between is ordered after
// the staged write: it waits for the publish, then replaces it. Published after
// the overwrite instead, the keyed write's deletes would still target the
// replaced snapshot, so a key both writes hold (50) would be served twice.
// Covers both deletion modes and a table without a key.
async fn staged_cdc_write_is_ordered_before_overwrite_impl(f: TestFixture) -> TestResult<()> {
    for (label, keyed, mode) in [
        ("key", true, Mode::Key),
        ("position", true, Mode::Position),
        ("unkeyed", false, Mode::Key),
    ] {
        let name = format!("staged_before_overwrite_{label}");
        let opts = CreateTableOptions {
            table_name: name.clone(),
            schema: schema(),
            primary_key: if keyed {
                vec!["id".to_string()]
            } else {
                vec![]
            },
            on_conflict: keyed
                .then(|| OnConflict::Upsert(ColumnReference::new(vec!["id".to_string()]))),
            base_path: f.data_store.base_path(&name),
            partition_column: None,
            vortex_config: config(mode, Durability::File, None, None),
        };
        let catalog: Arc<dyn MetadataCatalog> = Arc::clone(&f.catalog) as Arc<dyn MetadataCatalog>;
        let ctx = SessionContext::new();
        let table = Arc::new(
            f.data_store
                .create(catalog, ctx.runtime_env(), opts)
                .await?,
        );
        ctx.register_table(name.as_str(), Arc::clone(&table) as Arc<dyn TableProvider>)?;

        upsert(&table, &[(1, 10), (2, 20)], Durability::File).await?;
        let staged = table
            .write_cdc_append_stream(
                batch_to_stream(rows_to_batch(&[(1, 11), (50, 500), (51, 510)])),
                &ctx.task_ctx(),
            )
            .await?;
        assert!(
            staged.has_pending_finalize(),
            "{label}: the change-stream write must stage before it publishes"
        );

        let replacement = [(50, 5000), (100, 1000), (101, 1010)];
        let mut overwrite_task = tokio::spawn({
            let table = Arc::clone(&table);
            async move {
                overwrite(&table, &replacement)
                    .await
                    .map_err(|e| e.to_string())
            }
        });
        // Time is what is under test: the overwrite must still be waiting for
        // the staged write after a window far longer than it takes to run.
        let early =
            tokio::time::timeout(std::time::Duration::from_millis(500), &mut overwrite_task).await;
        let overwrite_waited = early.is_err();
        let published = staged.finish().await?;
        match early {
            Ok(overwritten) => overwritten??,
            Err(_) => overwrite_task.await??,
        }

        let model: Model = replacement.into_iter().collect();
        let message = format!(
            "{label}: the overwrite replaces the staged write (published {published} rows, \
             overwrite waited for it: {overwrite_waited})"
        );
        assert_converged_no_duplicates(&ctx, &name, &model, &message).await?;
        assert_eq!(published, 3, "{message}");
        assert!(overwrite_waited, "{message}");

        let (table, ctx) = reopen_table(&f, &name).await?;
        assert_converged_no_duplicates(&ctx, &name, &model, &format!("{message}, reopened"))
            .await?;

        // The next change-stream write resolves its keys against the replacement.
        let next = [(50, 5001), (102, 1020)];
        upsert(&table, &next, Durability::Memory).await?;
        let mut model = model;
        if keyed {
            model.extend(next);
            assert_converged_no_duplicates(&ctx, &name, &model, &format!("{message}, next write"))
                .await?;
        } else {
            // A table without a key keeps both rows of key 50.
            let mut expected: Vec<(i64, i64)> = replacement.into_iter().chain(next).collect();
            expected.sort_unstable();
            assert_eq!(
                read_row_multiset(&ctx, &name).await?,
                expected,
                "{message}, next write appends"
            );
        }
    }
    Ok(())
}
test_on_data_store!(staged_cdc_write_is_ordered_before_overwrite_impl);

// A change-stream batch applied as one metastore record publishes each group
// only when the record commits, after its last group. An overwrite that starts
// between two groups waits for that record, so the later groups must still be
// able to stage and delete: otherwise the batch and the overwrite each wait for
// the other until the overwrite times out. Only the object-native metastore
// commits a batch as one record, so this runs on it on every lane.
async fn overwrite_lets_a_waiting_batch_finish_its_groups_impl(f: TestFixture) -> TestResult<()> {
    let name = "overwrite_waits_for_batch_record".to_string();
    let opts = CreateTableOptions {
        table_name: name.clone(),
        schema: schema(),
        primary_key: vec!["id".to_string()],
        on_conflict: Some(OnConflict::Upsert(ColumnReference::new(vec![
            "id".to_string(),
        ]))),
        base_path: f.data_store.base_path(&name),
        partition_column: None,
        vortex_config: config(Mode::Key, Durability::File, None, None),
    };
    let catalog: Arc<dyn MetadataCatalog> = Arc::clone(&f.catalog) as Arc<dyn MetadataCatalog>;
    let ctx = SessionContext::new();
    let table = Arc::new(
        f.data_store
            .create(catalog, ctx.runtime_env(), opts)
            .await?,
    );
    ctx.register_table(name.as_str(), Arc::clone(&table) as Arc<dyn TableProvider>)?;
    upsert(&table, &[(1, 10), (2, 20)], Durability::File).await?;

    let replacement = [(100, 1000), (101, 1010)];
    let started = std::time::Instant::now();
    let (overwritten, after_commit) = cayenne::catalog::with_same_record_commits(async {
        let first = table
            .write_cdc_append_stream(batch_to_stream(rows_to_batch(&[(3, 30)])), &ctx.task_ctx())
            .await?;
        first.finish().await?;
        let overwrite_task = tokio::spawn({
            let table = Arc::clone(&table);
            async move {
                overwrite(&table, &replacement)
                    .await
                    .map_err(|e| e.to_string())
            }
        });
        // The later groups must start only once the overwrite holds admission
        // while it waits for this batch's record.
        let waiting = tokio::time::timeout(std::time::Duration::from_secs(10), async {
            while !table.append_admission_held_exclusively() {
                tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            }
        })
        .await;
        assert!(
            waiting.is_ok(),
            "the overwrite starts waiting for the batch's record"
        );
        let second = table
            .write_cdc_append_stream(batch_to_stream(rows_to_batch(&[(4, 40)])), &ctx.task_ctx())
            .await?;
        second.finish().await?;
        let deleted = table.delete_from_cdc_fast(&[col("id").eq(lit(1))]).await?;
        assert_eq!(
            deleted,
            Some(1),
            "the batch's delete group runs as a key delete"
        );
        TestResult::Ok((overwrite_task, started.elapsed()))
    })
    .await;
    let (overwrite_task, second_group_after) = overwritten?;
    assert!(
        !overwrite_task.is_finished(),
        "the overwrite waits for the batch's record"
    );
    table.catalog().commit_pending_for(table.table_id()).await?;
    after_commit.run().await;
    let overwrite_result = overwrite_task.await?;
    let message = format!(
        "later groups ran after {second_group_after:?}, overwrite result {overwrite_result:?}"
    );
    assert!(
        second_group_after < std::time::Duration::from_secs(10),
        "{message}"
    );
    overwrite_result?;
    let model: Model = replacement.into_iter().collect();
    assert_converged_no_duplicates(&ctx, &name, &model, &message).await?;
    Ok(())
}
#[test]
fn overwrite_lets_a_waiting_batch_finish_its_groups() -> Result<(), String> {
    common::run_with_backend_blocking(
        BackendType::ObjectNative,
        overwrite_lets_a_waiting_batch_finish_its_groups_impl,
    )
}

// --- Focused regression: a re-upsert survives a bake, a merge and a reload ---
//
// A key is deleted and upserted again, so two key deletion vectors name it: the
// delete, and the upsert's supersede carrying the re-insert sequence. The
// seq-prefix bake folds both into its output and prunes them from the in-memory
// index, but they stay durable until the orphaned-vector sweep reclaims them. The
// protected-snapshot merge that follows runs with an empty index, and must still
// tag its output at or above those vectors: a protected snapshot applies every
// deletion above its tag to its rows, ignoring re-inserts, and both a reopen and
// a retention pass reload the vectors from the catalog. The concurrent walks
// reach this only by timing; here each maintenance pass runs at a fixed point.
#[derive(Clone, Copy, Debug)]
enum DeletionReload {
    /// Open the table again from the catalog.
    Reopen,
    /// A retention pass that deletes a row reloads the index in place.
    RetentionPass,
}

/// The retention filter of the [`DeletionReload::RetentionPass`] table: no row
/// the test writes matches it except [`RETENTION_ROW`].
fn negative_values() -> Expr {
    col("value").lt(lit(0_i64))
}
const RETENTION_ROW: (i64, i64) = (1_000, -1);

/// Upsert `row` and run the maintenance it triggers to completion. Not
/// `settle`: that also runs the test-only full current-snapshot rewrite, which
/// would fold the protected snapshots the merge-fence tests depend on.
async fn upsert_and_drain(table: &Arc<CayenneTableProvider>, row: (i64, i64)) -> TestResult<()> {
    upsert(table, &[row], Durability::File).await?;
    table.flush_pending_maintenance().await?;
    table.drain_in_flight_maintenance().await?;
    Ok(())
}

async fn reupsert_survives_bake_merge_and_reload(
    f: TestFixture,
    reload: DeletionReload,
) -> TestResult<()> {
    let name = format!("reupsert_bake_merge_{reload:?}");
    let retention = match reload {
        DeletionReload::Reopen => Vec::new(),
        DeletionReload::RetentionPass => vec![negative_values()],
    };
    let (table, ctx) = create_table_with_retention(
        &f,
        &name,
        Mode::Key,
        Durability::File,
        None,
        false,
        retention,
        Vec::new(),
        false,
    )
    .await?;
    let table_id = table.metadata().table_id.clone();

    upsert_and_drain(&table, (1, 100)).await?;
    delete_key(&table, 1, Durability::File).await?;
    upsert_and_drain(&table, (1, 200)).await?;
    for key in 2..6 {
        upsert_and_drain(&table, (key, key * 10)).await?;
    }
    assert!(
        table.bake_seq_prefix_protected_snapshots().await?,
        "the seq-prefix bake must commit"
    );
    assert_eq!(
        table.deletion_index_len(),
        0,
        "the bake must prune both deletion vectors naming key 1 from the in-memory index"
    );
    let key_1_vectors: Vec<i64> = f
        .catalog
        .get_table_delete_files(&table_id)
        .await?
        .iter()
        .map(|file| file.sequence_number)
        .collect();
    assert_eq!(
        key_1_vectors.len(),
        2,
        "both deletion vectors naming key 1 stay durable after the bake"
    );

    // Write until the size-tier merge folds every protected snapshot into one.
    let merge_trigger = VortexConfig::default().compaction_trigger_protected_snapshots;
    let protected = f.catalog.get_all_snapshot_sequences(&table_id).await?.len();
    let mut model: Model = std::iter::once((1, 200))
        .chain((2..6).map(|key| (key, key * 10)))
        .collect();
    for key in 6..6 + i64::try_from(merge_trigger - protected)? {
        upsert_and_drain(&table, (key, key * 10)).await?;
        model.insert(key, key * 10);
    }
    let thresholds = f.catalog.get_all_snapshot_sequences(&table_id).await?;
    assert_eq!(
        thresholds.len(),
        1,
        "the size-tier merge must fold every protected snapshot into one"
    );
    assert_eq!(
        table.deletion_index_len(),
        0,
        "the merge must run on an index the bake emptied"
    );
    let merged_threshold = *thresholds.values().next().expect("one protected snapshot");
    let newest_vector = *key_1_vectors.iter().max().expect("two vectors");
    assert!(
        merged_threshold >= newest_vector,
        "the merged snapshot is tagged {merged_threshold}, below the deletion vector at \
         {newest_vector} its rows already reflect"
    );
    assert_converged(&read_rows(&ctx, &name).await?, &model, "before the reload");

    match reload {
        DeletionReload::Reopen => {
            let (reopened, reopened_ctx) = reopen_table(&f, &name).await?;
            assert_converged(
                &read_rows(&reopened_ctx, &name).await?,
                &model,
                "after reopen",
            );
            reopened.drain_in_flight_maintenance().await?;
        }
        DeletionReload::RetentionPass => {
            upsert_and_drain(&table, RETENTION_ROW).await?;
            assert_eq!(
                f.catalog.get_table_delete_files(&table_id).await?.len(),
                3,
                "the retention pass must delete its row, which reloads the deletion index"
            );
            assert_converged(
                &read_rows(&ctx, &name).await?,
                &model,
                "after a retention pass",
            );
        }
    }
    Ok(())
}

async fn reupsert_survives_bake_merge_and_reopen_impl(f: TestFixture) -> TestResult<()> {
    reupsert_survives_bake_merge_and_reload(f, DeletionReload::Reopen).await
}
test_on_data_store!(reupsert_survives_bake_merge_and_reopen_impl);

async fn reupsert_survives_bake_merge_and_retention_pass_impl(f: TestFixture) -> TestResult<()> {
    reupsert_survives_bake_merge_and_reload(f, DeletionReload::RetentionPass).await
}
test_on_data_store!(reupsert_survives_bake_merge_and_retention_pass_impl);

// A prune at a cutoff above every recorded deletion (`i64::MAX`) must not lift
// the merge tag above deletions written after it: a protected snapshot applies
// only the deletions above its tag, so a delete of a merged row would never
// apply. The delete runs after the merge; one before it would drop the row from
// the merged output and pass either way.
async fn delete_after_max_cutoff_prune_and_merge_applies_impl(f: TestFixture) -> TestResult<()> {
    let name = "delete_after_max_cutoff_prune_and_merge";
    let (table, ctx) = create_table(&f, name, Mode::Key, Durability::File, None, false).await?;
    let table_id = table.metadata().table_id.clone();

    let mut model = Model::new();
    for key in 1..4 {
        upsert_and_drain(&table, (key, key * 10)).await?;
        model.insert(key, key * 10);
    }
    // A key no row holds: its tombstone hides nothing, so pruning it leaves
    // every row as the model has it.
    let absent_key = col("id").in_list(vec![lit(99_i64)], false);
    assert!(
        table.delete_from_cdc_fast(&[absent_key]).await?.is_some(),
        "the key-delete path must record the tombstone"
    );
    assert_eq!(
        table.deletion_index_len(),
        1,
        "premise: the prune must run on a nonempty deletion index"
    );
    table.prune_deletion_index_at_or_below(i64::MAX);
    assert_eq!(
        table.deletion_index_len(),
        0,
        "the prune must empty the index"
    );

    let merge_trigger = VortexConfig::default().compaction_trigger_protected_snapshots;
    let protected = f.catalog.get_all_snapshot_sequences(&table_id).await?.len();
    for key in 4..4 + i64::try_from(merge_trigger - protected)? {
        upsert_and_drain(&table, (key, key * 10)).await?;
        model.insert(key, key * 10);
    }
    let thresholds = f.catalog.get_all_snapshot_sequences(&table_id).await?;
    assert_eq!(
        thresholds.len(),
        1,
        "the size-tier merge must fold every protected snapshot into one"
    );

    delete_key(&table, 2, Durability::File).await?;
    model.remove(&2);
    assert_converged(
        &read_rows(&ctx, name).await?,
        &model,
        "after deleting a merged row",
    );

    let (reopened, reopened_ctx) = reopen_table(&f, name).await?;
    assert_converged(
        &read_rows(&reopened_ctx, name).await?,
        &model,
        "after reopen",
    );
    reopened.drain_in_flight_maintenance().await?;
    Ok(())
}
test_on_data_store!(delete_after_max_cutoff_prune_and_merge_applies_impl);

// --- Older readers across delete and reinsert of the same keys ---
//
// A scan reads the table as it was when it was planned. Readers are held while
// a history deletes keys, checkpoints, reinserts the same keys with new values,
// checkpoints again, runs the compaction passes and a full rewrite, and sweeps
// retired files within the retention. Each reader must then return exactly the
// rows of its snapshot, while a new query, and a reopened table, return the rows
// after the history.

/// The rows of a batch of `SELECT id, value`.
fn batch_rows(batch: &RecordBatch) -> Vec<(i64, i64)> {
    let column = |index: usize| {
        batch
            .column(index)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("an Int64 column")
    };
    let (ids, values) = (column(0), column(1));
    (0..batch.num_rows())
        .map(|row| (ids.value(row), values.value(row)))
        .collect()
}

/// Two readers of one snapshot: a planned query that has not started, and a
/// started one that has returned its first batch.
struct HeldReaders {
    /// The rows of the snapshot.
    expected: Vec<(i64, i64)>,
    ctx: SessionContext,
    plan: Arc<dyn datafusion_physical_plan::ExecutionPlan>,
    stream: SendableRecordBatchStream,
    first_batch: Vec<(i64, i64)>,
}

impl HeldReaders {
    async fn start(
        table: &Arc<CayenneTableProvider>,
        name: &str,
        model: &Model,
    ) -> TestResult<Self> {
        // One partition and small batches, so the started query still has
        // batches to read after its first one.
        let ctx = SessionContext::new_with_config(
            SessionConfig::new()
                .with_target_partitions(1)
                .with_batch_size(64),
        );
        ctx.register_table(name, Arc::clone(table) as Arc<dyn TableProvider>)?;
        let query = ctx.sql(&format!("SELECT id, value FROM {name}")).await?;
        let plan = query.clone().create_physical_plan().await?;
        let mut stream = query.execute_stream().await?;
        let first = stream
            .next()
            .await
            .ok_or("the started query returned no batch")??;
        Ok(Self {
            expected: model.iter().map(|(&k, &v)| (k, v)).collect(),
            ctx,
            plan,
            stream,
            first_batch: batch_rows(&first),
        })
    }

    /// Runs both readers to the end and checks each returned exactly the rows
    /// of its snapshot.
    async fn finish(mut self, label: &str) -> TestResult<()> {
        let expected = self.expected;
        assert!(
            !self.first_batch.is_empty() && self.first_batch.len() < expected.len(),
            "{label}: the started query must have rows left to read after its first batch \
             ({} of {})",
            self.first_batch.len(),
            expected.len()
        );
        let mut planned: Vec<(i64, i64)> =
            datafusion_physical_plan::collect(self.plan, self.ctx.task_ctx())
                .await?
                .iter()
                .flat_map(batch_rows)
                .collect();
        planned.sort_unstable();
        assert_eq!(planned, expected, "{label}: the planned query's rows");
        let mut started = self.first_batch;
        while let Some(batch) = self.stream.next().await {
            started.extend(batch_rows(&batch?));
        }
        started.sort_unstable();
        assert_eq!(started, expected, "{label}: the started query's rows");
        Ok(())
    }
}

/// `count` distinct keys of `model`, including every key of `always`.
fn pick_keys(rng: &mut Rng, model: &Model, count: usize, always: &[i64]) -> BTreeSet<i64> {
    let keys: Vec<i64> = model.keys().copied().collect();
    let mut picked: BTreeSet<i64> = always.iter().copied().collect();
    while picked.len() < count {
        let index = rng.below(u64::try_from(keys.len()).expect("key count fits u64"));
        picked.insert(keys[usize::try_from(index).expect("index fits usize")]);
    }
    picked
}

async fn delete_keys(
    table: &Arc<CayenneTableProvider>,
    keys: &BTreeSet<i64>,
    durability: Durability,
) -> TestResult<()> {
    match durability {
        Durability::File => {
            let deleted = delete_filter(
                table,
                col("id").in_list(keys.iter().map(|&k| lit(k)).collect(), false),
            )
            .await?;
            assert_eq!(
                deleted,
                u64::try_from(keys.len()).expect("key count fits u64"),
                "rows deleted"
            );
        }
        Durability::Memory => {
            let keys: Vec<i64> = keys.iter().copied().collect();
            table
                .write_cdc_delete_keys_in_memory(&id_batch(&keys))
                .await?;
        }
    }
    Ok(())
}

/// The passes a compaction trigger can run, then a retired-file sweep that keeps
/// each retired file for the retention. Each pass applies its own trigger, so
/// on files this small only the seq-prefix bake of a key-delete table commits.
async fn maintain(table: &Arc<CayenneTableProvider>) -> TestResult<()> {
    table.bake_seq_prefix_protected_snapshots().await?;
    table.maybe_compact_small_files().await?;
    table.compact_protected_snapshots_subset(usize::MAX).await?;
    table.sweep_retired_files_now().await;
    Ok(())
}

async fn older_readers_across_delete_and_reinsert(
    f: &TestFixture,
    mode: Mode,
    durability: Durability,
    seed: u64,
) -> TestResult<()> {
    const KEYS: i64 = 1_200;
    const LOADS: i64 = 3;
    let name = format!("older_readers_{mode:?}_{durability:?}_{seed}").to_lowercase();
    let label = format!("mode={mode:?} durability={durability:?} seed={seed}");
    let (table, ctx) = create_table(f, &name, mode, durability, None, false).await?;
    let mut rng = Rng::new(seed);
    let mut model = Model::new();

    // Three loads; on the memory tier the last stays in memory, so the first
    // readers hold rows from files and from the memory tier.
    for load in 0..LOADS {
        let rows: Vec<(i64, i64)> = (load * KEYS / LOADS..(load + 1) * KEYS / LOADS)
            .map(|id| (id, rng.below_i64(VALUE_SPACE)))
            .collect();
        upsert(&table, &rows, durability).await?;
        model.extend(rows);
        if load + 1 < LOADS {
            checkpoint(&table, durability).await?;
        }
    }
    let first_readers = HeldReaders::start(&table, &name, &model).await?;

    // Delete keys from a file and from the last load, checkpoint, reinsert them
    // with new values, checkpoint and maintain.
    let deleted = pick_keys(&mut rng, &model, 40, &[7, KEYS - 7]);
    delete_keys(&table, &deleted, durability).await?;
    for key in &deleted {
        model.remove(key);
    }
    checkpoint(&table, durability).await?;
    let reinserted: Vec<(i64, i64)> = deleted
        .iter()
        .map(|&k| (k, VALUE_SPACE + rng.below_i64(VALUE_SPACE)))
        .collect();
    upsert(&table, &reinserted, durability).await?;
    model.extend(reinserted.iter().copied());
    checkpoint(&table, durability).await?;
    maintain(&table).await?;
    assert_converged_no_duplicates(&ctx, &name, &model, &format!("{label}: after round 1")).await?;

    let second_readers = HeldReaders::start(&table, &name, &model).await?;

    // Delete reinserted keys and others again, checkpoint, reinsert some of them
    // and new keys, checkpoint and maintain.
    let mut deleted: BTreeSet<i64> = deleted.into_iter().step_by(2).collect();
    deleted.extend(pick_keys(&mut rng, &model, 20, &[7, KEYS - 7]));
    delete_keys(&table, &deleted, durability).await?;
    for key in &deleted {
        model.remove(key);
    }
    checkpoint(&table, durability).await?;
    let mut keys: BTreeSet<i64> = deleted
        .iter()
        .copied()
        .filter(|&k| k != KEYS - 7)
        .step_by(2)
        .collect();
    keys.extend([7, KEYS + 1, KEYS + 2]);
    let reinserted: Vec<(i64, i64)> = keys
        .into_iter()
        .map(|k| (k, 2 * VALUE_SPACE + rng.below_i64(VALUE_SPACE)))
        .collect();
    upsert(&table, &reinserted, durability).await?;
    model.extend(reinserted.iter().copied());
    checkpoint(&table, durability).await?;
    maintain(&table).await?;
    // The table's files are too small for the triggered passes to rewrite them,
    // so a full rewrite replaces every file both sets of readers hold.
    assert!(
        table.force_full_compaction().await?,
        "{label}: the full rewrite must commit while the readers are held"
    );
    table.sweep_retired_files_now().await;

    first_readers
        .finish(&format!("{label}: readers before round 1"))
        .await?;
    second_readers
        .finish(&format!("{label}: readers before round 2"))
        .await?;
    assert_converged_no_duplicates(&ctx, &name, &model, &format!("{label}: after round 2")).await?;

    table.elapse_data_file_retention();
    table.sweep_retired_files_now().await;
    assert_converged_no_duplicates(&ctx, &name, &model, &format!("{label}: after the sweep"))
        .await?;

    table.quiesce().await;
    let (_reopened, reopened_ctx) = reopen_table(f, &name).await?;
    assert_converged_no_duplicates(&reopened_ctx, &name, &model, &format!("{label}: reopened"))
        .await?;
    Ok(())
}

async fn older_readers(f: &TestFixture, mode: Mode, durability: Durability) -> TestResult<()> {
    for seed in [16_139, 2] {
        older_readers_across_delete_and_reinsert(f, mode, durability, seed).await?;
    }
    Ok(())
}
async fn older_readers_key_file_impl(f: TestFixture) -> TestResult<()> {
    older_readers(&f, Mode::Key, Durability::File).await
}
async fn older_readers_key_memory_impl(f: TestFixture) -> TestResult<()> {
    older_readers(&f, Mode::Key, Durability::Memory).await
}
async fn older_readers_auto_file_impl(f: TestFixture) -> TestResult<()> {
    older_readers(&f, Mode::Auto, Durability::File).await
}
test_on_data_store!(older_readers_key_file_impl);
test_on_data_store!(older_readers_key_memory_impl);
test_on_data_store!(older_readers_auto_file_impl);

// --- Concurrent pure-upsert convergence (GREEN control: loss needs deletes) ---
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn prop_concurrent_upsert_only_key() -> TestResult<()> {
    common::run_with_backend(BackendType::for_data_store(), |f| {
        run_workload(f, concurrent_upsert_only(Mode::Key))
    })
    .await
    .map_err(|e| -> Box<dyn std::error::Error> { e })
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn prop_concurrent_upsert_only_position() -> TestResult<()> {
    common::run_with_backend(BackendType::for_data_store(), |f| {
        run_workload(f, concurrent_upsert_only(Mode::Position))
    })
    .await
    .map_err(|e| -> Box<dyn std::error::Error> { e })
}

// --- Concurrent mixed delete/upsert convergence ---
//
// Heavy concurrent delete+upsert against a background compaction loop. This
// previously lost a re-upserted row (pure loss, ~1 in 3 runs): a background
// compaction's deletion-index prune (`load_full` + `store`) and a concurrent
// re-upsert's insert-record publish (`load_full` + `store`) could interleave so
// the prune's store clobbered the re-insert's store — the re-inserted key lost
// the insert-record that supersedes its pending tombstone, so the row stayed
// hidden and was dropped when the holding snapshot was later consolidated. Fixed
// by publishing every deletion-index update through `ArcSwap::rcu` (no lost
// updates), so these now converge.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn prop_concurrent_mixed_key() -> TestResult<()> {
    common::run_with_backend(BackendType::for_data_store(), |f| {
        run_workload(f, concurrent_mixed(Mode::Key))
    })
    .await
    .map_err(|e| -> Box<dyn std::error::Error> { e })
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn prop_concurrent_mixed_position() -> TestResult<()> {
    common::run_with_backend(BackendType::for_data_store(), |f| {
        run_workload(f, concurrent_mixed(Mode::Position))
    })
    .await
    .map_err(|e| -> Box<dyn std::error::Error> { e })
}

// Dense (small key space) variant of the above — many ops per key against the
// background compactor, maximizing same-key delete/re-upsert/compaction races.
// Run on BOTH conflict-detection paths: the exact PK index (default) and the
// over-budget bloom existence filter (`pk_keyset_cache_mb = Some(0)`), since the
// re-insert-over-tombstone handling differs between them.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn prop_concurrent_mixed_dense_key() -> TestResult<()> {
    common::run_with_backend(BackendType::for_data_store(), |f| {
        run_workload(f, concurrent_mixed_dense(Mode::Key, None))
    })
    .await
    .map_err(|e| -> Box<dyn std::error::Error> { e })
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn prop_concurrent_mixed_dense_position() -> TestResult<()> {
    common::run_with_backend(BackendType::for_data_store(), |f| {
        run_workload(f, concurrent_mixed_dense(Mode::Position, None))
    })
    .await
    .map_err(|e| -> Box<dyn std::error::Error> { e })
}
// Same dense stress, but forcing the bloom existence-filter conflict path.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn prop_concurrent_mixed_dense_bloom_key() -> TestResult<()> {
    common::run_with_backend(BackendType::for_data_store(), |f| {
        run_workload(f, concurrent_mixed_dense(Mode::Key, Some(0)))
    })
    .await
    .map_err(|e| -> Box<dyn std::error::Error> { e })
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn prop_concurrent_mixed_dense_bloom_position() -> TestResult<()> {
    common::run_with_backend(BackendType::for_data_store(), |f| {
        run_workload(f, concurrent_mixed_dense(Mode::Position, Some(0)))
    })
    .await
    .map_err(|e| -> Box<dyn std::error::Error> { e })
}

// The same concurrent stresses on the default `deletion_mode: auto`: whole-table
// reclaims that run alongside the writers, and (crossing) the switch to key
// deletes under them.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn prop_concurrent_upsert_only_auto() -> TestResult<()> {
    common::run_with_backend(BackendType::for_data_store(), |f| {
        run_workload(f, concurrent_upsert_only(Mode::Auto))
    })
    .await
    .map_err(|e| -> Box<dyn std::error::Error> { e })
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn prop_concurrent_mixed_auto() -> TestResult<()> {
    common::run_with_backend(BackendType::for_data_store(), |f| {
        run_workload(f, concurrent_mixed(Mode::Auto))
    })
    .await
    .map_err(|e| -> Box<dyn std::error::Error> { e })
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn prop_concurrent_mixed_auto_crossing_sqlite() -> TestResult<()> {
    common::run_with_backend(BackendType::Sqlite, |f| {
        run_workload(f, concurrent_mixed(Mode::AutoCrossing))
    })
    .await
    .map_err(|e| -> Box<dyn std::error::Error> { e })
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn prop_concurrent_mixed_dense_auto() -> TestResult<()> {
    common::run_with_backend(BackendType::for_data_store(), |f| {
        run_workload(f, concurrent_mixed_dense(Mode::Auto, None))
    })
    .await
    .map_err(|e| -> Box<dyn std::error::Error> { e })
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn prop_concurrent_mixed_dense_auto_crossing_sqlite() -> TestResult<()> {
    common::run_with_backend(BackendType::Sqlite, |f| {
        run_workload(f, concurrent_mixed_dense(Mode::AutoCrossing, None))
    })
    .await
    .map_err(|e| -> Box<dyn std::error::Error> { e })
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn prop_concurrent_mixed_dense_bloom_auto() -> TestResult<()> {
    common::run_with_backend(BackendType::for_data_store(), |f| {
        run_workload(f, concurrent_mixed_dense(Mode::Auto, Some(0)))
    })
    .await
    .map_err(|e| -> Box<dyn std::error::Error> { e })
}

// ============================================================================
// Snapshot-isolation under concurrent reads (overwrite torn-publish class)
// ============================================================================

async fn run_concurrent_reads_seed(fixture: &TestFixture, mode: Mode, seed: u64) -> TestResult<()> {
    let name = format!("iso_{mode:?}_{seed}");
    let (table, ctx) = create_table(fixture, &name, mode, Durability::File, None, false).await?;
    let mut rng = Rng::new(seed);

    let n: i64 = 200;
    let keyset: Vec<i64> = (0..n).collect();
    let seed_rows: Vec<(i64, i64)> = keyset.iter().map(|&k| (k, 0)).collect();
    overwrite(&table, &seed_rows).await?;

    let stop = Arc::new(AtomicBool::new(false));
    let comp_table = Arc::clone(&table);
    let comp_stop = Arc::clone(&stop);
    let compactor = tokio::spawn(async move {
        while !comp_stop.load(Ordering::Relaxed) {
            let _ = comp_table.maybe_compact_small_files().await;
            tokio::task::yield_now().await;
        }
    });

    let read_ctx = SessionContext::new();
    read_ctx.register_table(&name, Arc::clone(&table) as Arc<dyn TableProvider>)?;
    let read_stop = Arc::clone(&stop);
    let read_name = name.clone();
    let reader = tokio::spawn(async move {
        let mut violation: Option<String> = None;
        while !read_stop.load(Ordering::Relaxed) {
            match read_rows(&read_ctx, &read_name).await {
                Ok(live) => {
                    if i64::try_from(live.len()).expect("live len fits i64") != n
                        || (0..n).any(|k| !live.contains_key(&k))
                    {
                        violation =
                            Some(format!("torn read: saw {} rows (expected {n})", live.len()));
                        break;
                    }
                }
                Err(e) => {
                    violation = Some(format!("read error: {e}"));
                    break;
                }
            }
            tokio::task::yield_now().await;
        }
        violation
    });

    for _ in 0..150 {
        let rows: Vec<(i64, i64)> = keyset
            .iter()
            .map(|&k| (k, rng.below_i64(1_000_000)))
            .collect();
        overwrite(&table, &rows).await?;
        tokio::time::sleep(std::time::Duration::from_millis(1)).await;
    }

    stop.store(true, Ordering::Relaxed);
    compactor.await.expect("compaction task joins");
    let violation = reader.await.expect("reader task joins");
    assert!(
        violation.is_none(),
        "SNAPSHOT-ISOLATION FAILURE (mode={mode:?} seed={seed}): {}",
        violation.unwrap_or_default()
    );

    let live = read_rows(&ctx, &name).await?;
    assert_eq!(
        i64::try_from(live.len()).expect("live len fits i64"),
        n,
        "final row count must be N (mode={mode:?})"
    );
    Ok(())
}

async fn run_concurrent_reads_mode(fixture: &TestFixture, mode: Mode) -> TestResult<()> {
    for seed in 0..4u64 {
        run_concurrent_reads_seed(fixture, mode, seed).await?;
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn prop_concurrent_reads_observe_consistent_snapshot_key() -> TestResult<()> {
    common::run_with_backend(BackendType::for_data_store(), |f| async move {
        run_concurrent_reads_mode(&f, Mode::Key).await
    })
    .await
    .map_err(|e| -> Box<dyn std::error::Error> { e })
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn prop_concurrent_reads_observe_consistent_snapshot_position() -> TestResult<()> {
    common::run_with_backend(BackendType::for_data_store(), |f| async move {
        run_concurrent_reads_mode(&f, Mode::Position).await
    })
    .await
    .map_err(|e| -> Box<dyn std::error::Error> { e })
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn prop_concurrent_reads_observe_consistent_snapshot_auto() -> TestResult<()> {
    common::run_with_backend(BackendType::for_data_store(), |f| async move {
        run_concurrent_reads_mode(&f, Mode::Auto).await
    })
    .await
    .map_err(|e| -> Box<dyn std::error::Error> { e })
}

// --- Negative control: the walk notices a lost write ---

/// An in-memory store that answers one data-file (`.vortex`) write as done and
/// keeps nothing: the `nth` such write, counting from 0, single-part or multipart.
#[derive(Debug)]
struct DropsOneDataPut {
    inner: object_store::memory::InMemory,
    /// Data-file writes still to pass through before the dropped one.
    remaining: std::sync::atomic::AtomicI64,
    dropped: AtomicBool,
}

impl DropsOneDataPut {
    fn new(nth: i64) -> Self {
        Self {
            inner: object_store::memory::InMemory::new(),
            remaining: std::sync::atomic::AtomicI64::new(nth),
            dropped: AtomicBool::new(false),
        }
    }

    /// Whether this write to `location` is the one to drop.
    fn drop_this(&self, location: &object_store::path::Path) -> bool {
        location.as_ref().ends_with(".vortex")
            && self.remaining.fetch_sub(1, Ordering::SeqCst) == 0
            && !self.dropped.swap(true, Ordering::SeqCst)
    }
}

impl std::fmt::Display for DropsOneDataPut {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "DropsOneDataPut")
    }
}

/// A multipart upload whose parts and completion succeed and store nothing.
#[derive(Debug)]
struct DiscardedUpload;

#[async_trait::async_trait]
impl object_store::MultipartUpload for DiscardedUpload {
    fn put_part(&mut self, _data: object_store::PutPayload) -> object_store::UploadPart {
        Box::pin(async { Ok(()) })
    }

    async fn complete(&mut self) -> object_store::Result<object_store::PutResult> {
        Ok(object_store::PutResult {
            e_tag: None,
            version: None,
            extensions: object_store::Extensions::default(),
        })
    }

    async fn abort(&mut self) -> object_store::Result<()> {
        Ok(())
    }
}

#[async_trait::async_trait]
impl object_store::ObjectStore for DropsOneDataPut {
    async fn put_opts(
        &self,
        location: &object_store::path::Path,
        payload: object_store::PutPayload,
        opts: object_store::PutOptions,
    ) -> object_store::Result<object_store::PutResult> {
        if self.drop_this(location) {
            return Ok(object_store::PutResult {
                e_tag: None,
                version: None,
                extensions: object_store::Extensions::default(),
            });
        }
        self.inner.put_opts(location, payload, opts).await
    }

    async fn put_multipart_opts(
        &self,
        location: &object_store::path::Path,
        opts: object_store::PutMultipartOptions,
    ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
        if self.drop_this(location) {
            return Ok(Box::new(DiscardedUpload));
        }
        self.inner.put_multipart_opts(location, opts).await
    }

    async fn get_opts(
        &self,
        location: &object_store::path::Path,
        options: object_store::GetOptions,
    ) -> object_store::Result<object_store::GetResult> {
        self.inner.get_opts(location, options).await
    }

    async fn get_ranges(
        &self,
        location: &object_store::path::Path,
        ranges: &[std::ops::Range<u64>],
    ) -> object_store::Result<Vec<bytes::Bytes>> {
        self.inner.get_ranges(location, ranges).await
    }

    fn delete_stream(
        &self,
        locations: futures::stream::BoxStream<
            'static,
            object_store::Result<object_store::path::Path>,
        >,
    ) -> futures::stream::BoxStream<'static, object_store::Result<object_store::path::Path>> {
        self.inner.delete_stream(locations)
    }

    fn list(
        &self,
        prefix: Option<&object_store::path::Path>,
    ) -> futures::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>> {
        self.inner.list(prefix)
    }

    fn list_with_offset(
        &self,
        prefix: Option<&object_store::path::Path>,
        offset: &object_store::path::Path,
    ) -> futures::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>> {
        self.inner.list_with_offset(prefix, offset)
    }

    async fn list_with_delimiter(
        &self,
        prefix: Option<&object_store::path::Path>,
    ) -> object_store::Result<object_store::ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(
        &self,
        from: &object_store::path::Path,
        to: &object_store::path::Path,
        options: object_store::CopyOptions,
    ) -> object_store::Result<()> {
        self.inner.copy_opts(from, to, options).await
    }

    async fn rename_opts(
        &self,
        from: &object_store::path::Path,
        to: &object_store::path::Path,
        options: object_store::RenameOptions,
    ) -> object_store::Result<()> {
        self.inner.rename_opts(from, to, options).await
    }
}

/// The fuzz lane turns red when the store loses one acknowledged data-file write,
/// and its failure names the seed and the history to replay. A lane that stays
/// green here would also stay green over a store that drops writes.
#[test]
fn a_dropped_data_file_put_turns_the_fuzz_walk_red() {
    let outcome = std::thread::Builder::new()
        .stack_size(common::TEST_STACK_SIZE)
        .spawn(|| {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .thread_stack_size(common::TEST_STACK_SIZE)
                .enable_all()
                .build()
                .expect("build the test runtime");
            runtime.block_on(async {
                let store: Arc<dyn object_store::ObjectStore> = Arc::new(DropsOneDataPut::new(2));
                let fixture = TestFixture::with_data_store(BackendType::ObjectNative, Some(store))
                    .await
                    .expect("fixture");
                let walk = Workload {
                    seeds: 1,
                    ..sequential(Mode::Key)
                };
                // A divergence panics; a failed operation or read is an error.
                match futures::FutureExt::catch_unwind(std::panic::AssertUnwindSafe(run_workload(
                    fixture, walk,
                )))
                .await
                {
                    Ok(Ok(())) => None,
                    Ok(Err(error)) => Some(error.to_string()),
                    Err(panic) => Some(
                        panic
                            .downcast_ref::<String>()
                            .cloned()
                            .or_else(|| panic.downcast_ref::<&str>().map(ToString::to_string))
                            .unwrap_or_default(),
                    ),
                }
            })
        })
        .expect("spawn the test thread")
        .join()
        .expect("join the test thread");
    let failure = outcome.expect("the walk must fail when the store drops a data-file write");
    assert!(
        failure.contains("seed=0") && failure.contains("history=["),
        "the failure names the seed and the history: {failure}"
    );
}
