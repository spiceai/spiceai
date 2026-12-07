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

//! A seq-prefix bake re-encodes only the input files its deletion filter removes
//! a row from, and links the rest into its output. These tests run the same
//! history through a table that bakes that way and one that rewrites every file,
//! and hold both to a model of what the table must contain.

use super::*;
use arrow::array::StringArray;
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, Ordering};

/// Rows per checkpoint: about 4 MiB, four 1 MiB files routed on `ts`.
const ROWS_PER_CHECKPOINT: i64 = 20_000;

/// Keys of the previous checkpoint each checkpoint writes again, the newest
/// ones: a replay of recent points, as the metrics workload sends.
const REPLAYED_PER_CHECKPOINT: i64 = 500;

/// Keys of the previous checkpoint each checkpoint deletes outright, below the
/// replayed ones.
const DELETED_PER_CHECKPOINT: i64 = 100;

/// Live rows by key `(ts, h)`, with their version.
type Model = BTreeMap<(i64, i64), i64>;

/// The primary key a test table is keyed by.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Key {
    /// `(ts, h)`: a composite key, probed by its encoded bytes — the metrics
    /// workload's `(time_unix_nano, point_hash)`.
    Composite,
    /// `ts` alone: a single Int64 key, whose probe can skip a file outright when
    /// the file's key range misses every tombstoned key.
    Int64,
    /// `sk`, a string that sorts as `ts` does and is longer than the encoding
    /// prefix the deletion index keeps per key, probed by its encoded bytes.
    Utf8,
}

impl Key {
    fn columns(self) -> Vec<String> {
        match self {
            Self::Composite => vec!["ts".to_string(), "h".to_string()],
            Self::Int64 => vec!["ts".to_string()],
            Self::Utf8 => vec!["sk".to_string()],
        }
    }
}

fn schema(key: Key) -> SchemaRef {
    let mut fields = Vec::new();
    if key == Key::Utf8 {
        fields.push(Field::new("sk", DataType::Utf8, false));
    }
    fields.push(Field::new("ts", DataType::Int64, false));
    if key == Key::Composite {
        fields.push(Field::new("h", DataType::Int64, false));
    }
    fields.push(Field::new("v", DataType::Int64, false));
    fields.push(Field::new("pad", DataType::Utf8, false));
    Arc::new(Schema::new(fields))
}

/// The string key of `ts`: sorts as `ts` does, and runs past the 16 bytes of
/// its encoding the deletion index keeps.
fn string_key(ts: i64) -> String {
    format!("{ts:010}-string-key-padding")
}

fn hash_of(ts: i64) -> i64 {
    (ts.wrapping_mul(7_919)).rem_euclid(1_000)
}

/// Incompressible hex, so files stay large enough to split.
fn pad(ts: i64, v: i64) -> String {
    use std::fmt::Write as _;
    let mut x = (ts.unsigned_abs() << 8) ^ v.unsigned_abs() ^ 0x9E37_79B9_7F4A_7C15;
    let mut hex = String::with_capacity(4 * 32);
    for _ in 0..4 {
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        write!(hex, "{x:016x}{:016x}", x.rotate_left(29)).expect("write to a String");
    }
    hex
}

fn config() -> VortexConfig {
    VortexConfig {
        cdc_durability: crate::metadata::CdcDurability::Memory,
        deletion_mode: crate::metadata::DeletionMode::Key,
        compaction_background_interval_ms: 0,
        write_concurrency: Some(4),
        target_vortex_file_size_mb: 1,
        ..VortexConfig::default()
    }
}

fn on_conflict(key: Key) -> OnConflict {
    OnConflict::Upsert(
        datafusion_table_providers::util::column_reference::ColumnReference::new(key.columns()),
    )
}

struct Table {
    provider: CayenneTableProvider,
    catalog: Arc<dyn MetadataCatalog>,
    name: &'static str,
    key: Key,
    tmp: TempDir,
}

async fn table_keyed(name: &'static str, key: Key, rewrite_all: bool) -> Table {
    let ctx = SessionContext::new();
    let (provider, catalog, tmp) = create_cdc_table_with_schema(
        name,
        ctx.runtime_env(),
        schema(key),
        key.columns(),
        config(),
        on_conflict(key),
    )
    .await;
    provider.install_slot_advancer(Arc::new(NoopSlotAdvancer));
    {
        let mut knobs = provider.test_bake_files.lock();
        knobs.rewrite_all = rewrite_all;
        // These tables' files are a few hundred kilobytes, under the size a bake
        // links by default; link any file, so the tests exercise linking.
        knobs.link_min_file_bytes = Some(0);
    }
    Table {
        provider,
        catalog,
        name,
        key,
        tmp,
    }
}

async fn table(name: &'static str, rewrite_all: bool) -> Table {
    table_keyed(name, Key::Composite, rewrite_all).await
}

/// Open the table again over its catalog and files, as a restart does.
async fn reopen(
    catalog: &Arc<dyn MetadataCatalog>,
    tmp: &TempDir,
    name: &str,
    key: Key,
) -> CayenneTableProvider {
    let ctx = SessionContext::new();
    let base_path = format!("{}/data", tmp.path().to_str().expect("utf-8 temp dir"));
    let provider = CayenneTableProviderBuilder::new(Arc::clone(catalog), ctx.runtime_env())
        .create(CreateTableOptions {
            table_name: name.to_string(),
            schema: schema(key),
            primary_key: key.columns(),
            on_conflict: Some(on_conflict(key)),
            base_path,
            partition_column: None,
            vortex_config: config(),
        })
        .await
        .expect("table reopened");
    provider.install_slot_advancer(Arc::new(NoopSlotAdvancer));
    provider
}

fn key_columns(key: Key, keys: &[i64]) -> Vec<ArrayRef> {
    if key == Key::Utf8 {
        return vec![Arc::new(StringArray::from_iter_values(
            keys.iter().map(|ts| string_key(*ts)),
        ))];
    }
    let mut columns: Vec<ArrayRef> = vec![Arc::new(Int64Array::from(keys.to_vec()))];
    if key == Key::Composite {
        columns.push(Arc::new(Int64Array::from_iter_values(
            keys.iter().map(|ts| hash_of(*ts)),
        )));
    }
    columns
}

/// Upsert `(ts, v)` rows into `provider`.
async fn upsert(provider: &CayenneTableProvider, key: Key, rows: &[(i64, i64)]) {
    let keys: Vec<i64> = rows.iter().map(|(ts, _)| *ts).collect();
    let mut columns = key_columns(key, &keys);
    if key == Key::Utf8 {
        columns.push(Arc::new(Int64Array::from(keys.clone())));
    }
    columns.push(Arc::new(Int64Array::from_iter_values(
        rows.iter().map(|(_, v)| *v),
    )));
    columns.push(Arc::new(StringArray::from_iter_values(
        rows.iter().map(|(ts, v)| pad(*ts, *v)),
    )));
    let batch = RecordBatch::try_new(schema(key), columns).expect("batch");
    let ctx = SessionContext::new();
    provider
        .write_cdc_append_stream(single_batch_stream(batch), &ctx.task_ctx())
        .await
        .expect("CDC upsert")
        .finish()
        .await
        .expect("CDC upsert published");
}

/// Delete the rows keyed by `keys` from `provider`.
async fn delete(provider: &CayenneTableProvider, key: Key, keys: &[i64]) {
    let table_schema = schema(key);
    let fields: Vec<Field> = key
        .columns()
        .into_iter()
        .map(|name| {
            table_schema
                .field_with_name(&name)
                .expect("key column")
                .clone()
        })
        .collect();
    let batch = RecordBatch::try_new(Arc::new(Schema::new(fields)), key_columns(key, keys))
        .expect("key batch");
    assert!(
        provider
            .write_cdc_delete_keys_in_memory(&batch)
            .await
            .expect("CDC delete")
            .is_some(),
        "precondition: the delete went through the in-memory CDC path"
    );
}

/// Checkpoint `c`: its own fresh keys at version `c`, the newest
/// `REPLAYED_PER_CHECKPOINT` keys of checkpoint `c - 1` again at version `c`,
/// and, `with_deletes`, the `DELETED_PER_CHECKPOINT` keys of `c - 1` below
/// those deleted.
async fn write_checkpoints_keyed(
    tables: &[(&CayenneTableProvider, Key)],
    model: &mut Model,
    range: std::ops::Range<i64>,
    with_deletes: bool,
) {
    for c in range {
        let fresh = c * ROWS_PER_CHECKPOINT;
        let mut rows: Vec<(i64, i64)> = (fresh..fresh + ROWS_PER_CHECKPOINT)
            .map(|ts| (ts, c))
            .collect();
        if c > 0 {
            rows.extend((fresh - REPLAYED_PER_CHECKPOINT..fresh).map(|ts| (ts, c)));
        }
        let deleted: Vec<i64> = if with_deletes && c > 0 {
            let top = fresh - REPLAYED_PER_CHECKPOINT;
            (top - DELETED_PER_CHECKPOINT..top).collect()
        } else {
            Vec::new()
        };
        for (ts, v) in &rows {
            model.insert((*ts, hash_of(*ts)), *v);
        }
        for ts in &deleted {
            model.remove(&(*ts, hash_of(*ts)));
        }
        for (provider, key) in tables {
            upsert(provider, *key, &rows).await;
            if !deleted.is_empty() {
                delete(provider, *key, &deleted).await;
            }
            provider.checkpoint_mem_tier().await.expect("checkpoint");
        }
    }
}

async fn write_checkpoints(t: &Table, model: &mut Model, range: std::ops::Range<i64>) {
    write_checkpoints_keyed(&[(&t.provider, t.key)], model, range, false).await;
}

/// Every `(ts, h, v)` the table returns, in key order. A table keyed by
/// `(ts, h)` reports the `h` it stores, so a bake that changed a stored `h`
/// fails the comparison with the model. A table keyed by `ts` alone has no `h`
/// column and reports it as the function of `ts` it is everywhere else.
async fn rows_of(provider: &CayenneTableProvider, name: &str, key: Key) -> Vec<(i64, i64, i64)> {
    let ctx = SessionContext::new();
    ctx.register_table(name, Arc::new(provider.clone_for_write()))
        .expect("table registered");
    let sql = match key {
        Key::Composite => format!("SELECT ts, h, v FROM {name} ORDER BY ts, h, v"),
        Key::Int64 | Key::Utf8 => format!("SELECT ts, v FROM {name} ORDER BY ts, v"),
    };
    let batches = ctx
        .sql(&sql)
        .await
        .expect("query planned")
        .collect()
        .await
        .expect("query ran");
    let mut rows = Vec::new();
    for batch in &batches {
        let column = |i: usize| {
            batch
                .column(i)
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("Int64 column")
                .clone()
        };
        let ts = column(0);
        let (h, v) = match key {
            Key::Composite => (Some(column(1)), column(2)),
            Key::Int64 | Key::Utf8 => (None, column(1)),
        };
        for row in 0..batch.num_rows() {
            let ts_value = ts.value(row);
            let h_value = h
                .as_ref()
                .map_or_else(|| hash_of(ts_value), |h| h.value(row));
            rows.push((ts_value, h_value, v.value(row)));
        }
    }
    rows
}

fn model_rows(model: &Model) -> Vec<(i64, i64, i64)> {
    model.iter().map(|((ts, h), v)| (*ts, *h, *v)).collect()
}

/// Assert the table returns exactly the model's rows, naming the first
/// difference rather than dumping 100k rows.
fn assert_rows(actual: &[(i64, i64, i64)], model: &Model, what: &str) {
    let expected = model_rows(model);
    if let Some(index) = actual
        .iter()
        .zip(&expected)
        .position(|(actual, expected)| actual != expected)
    {
        panic!(
            "{what}: row {index} is {:?}, the model has {:?} ({} rows returned, {} expected)",
            actual[index],
            expected[index],
            actual.len(),
            expected.len()
        );
    }
    assert_eq!(
        actual.len(),
        expected.len(),
        "{what}: {} rows returned, the model has {}",
        actual.len(),
        expected.len()
    );
}

/// Bake `t` and require the bake to commit.
async fn bake(provider: &CayenneTableProvider, what: &str) {
    assert!(
        provider
            .bake_seq_prefix_protected_snapshots()
            .await
            .expect("bake"),
        "{what}: the bake commits"
    );
}

/// Physically delete the snapshot directories `provider` has retired: elapse
/// their grace, sweep, and wait until they are gone.
///
/// A scan first, so the provider's cached scan view moves to the live snapshots
/// and releases its pins on the retired ones, as the next query does.
async fn sweep_retired(provider: &CayenneTableProvider, name: &str, key: Key) {
    let _ = rows_of(provider, name, key).await;
    let retired: Vec<String> = provider
        .retired_snapshot_dirs
        .lock()
        .keys()
        .cloned()
        .collect();
    let past = std::time::Instant::now()
        .checked_sub(CayenneTableProvider::SNAPSHOT_CLEANUP_GRACE * 2)
        .expect("the clock has run longer than two graces");
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
    loop {
        // A pass that finds the file-deletion hold taken (an orphaned-DV sweep the
        // bake scheduled) deletes nothing, so sweep again on every poll.
        for at in provider.retired_snapshot_dirs.lock().values_mut() {
            *at = past;
        }
        for at in provider.snapshot_last_listed.lock().values_mut() {
            *at = past;
        }
        provider.sweep_retired_snapshot_dirs();
        let mut left: Vec<&String> = Vec::new();
        for id in &retired {
            if tokio::fs::try_exists(provider.snapshot_dir_path_for(id))
                .await
                .unwrap_or(true)
            {
                left.push(id);
            }
        }
        if left.is_empty() {
            return;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "retired snapshot dirs still on disk after 30 s: {left:?}"
        );
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
}

/// One history — recent keys replayed, keys deleted, two bakes, the bakes'
/// retired inputs swept from disk, a restart and a bake after it — gives the
/// same rows from a table that keeps the files a bake removes no row from as
/// from one that rewrites every file, and both match the model. The partial
/// table must actually keep files, and still rewrite the ones holding replayed
/// or deleted keys, or the comparison proves nothing. `keep_dead_fraction`
/// stands in for [`BAKE_KEEP_DEAD_FRACTION`]: at `0.0` the bake keeps only the
/// files it removes no row from, and rewrites the rest.
async fn partial_bake_matches_full_bake(
    key: Key,
    partial_name: &'static str,
    full_name: &'static str,
    keep_dead_fraction: f64,
) {
    let partial = table_keyed(partial_name, key, false).await;
    partial.provider.test_bake_files.lock().keep_dead_fraction = Some(keep_dead_fraction);
    let full = table_keyed(full_name, key, true).await;
    let mut model = Model::new();

    write_checkpoints_keyed(
        &[(&partial.provider, key), (&full.provider, key)],
        &mut model,
        0..6,
        true,
    )
    .await;
    assert!(
        partial.provider.pk_deletion_snapshot().delete_len() > 0,
        "precondition: the replays and deletes left tombstones"
    );

    for round in 1..=2 {
        bake(&partial.provider, &format!("round {round}: partial")).await;
        bake(&full.provider, &format!("round {round}: full")).await;
        let (rewritten, kept) = partial
            .provider
            .test_bake_files
            .lock()
            .last
            .expect("the partial table's bake split its inputs");
        if keep_dead_fraction > 0.0 {
            let masked = partial.provider.test_bake_files.lock().last_masked;
            assert!(
                kept > 0 && masked > 0,
                "round {round}: the bake keeps files that hold replayed or deleted keys and \
                 masks those rows (kept {kept}, rows masked {masked})"
            );
        } else {
            assert!(
                rewritten > 0 && kept > 0,
                "round {round}: the bake rewrites the files holding replayed or deleted keys \
                 and keeps the rest (rewritten {rewritten}, kept {kept})"
            );
        }
        assert!(
            partial.provider.test_bake_files.lock().last_unread > 0,
            "round {round}: the bake keeps files whose key range holds no tombstoned key \
             without reading them"
        );
        assert_eq!(
            full.provider.test_bake_files.lock().last,
            None,
            "round {round}: the full table's bake rewrote every file"
        );
        assert_eq!(
            partial.provider.pk_deletion_snapshot().delete_len(),
            full.provider.pk_deletion_snapshot().delete_len(),
            "round {round}: both bakes prune the same tombstones"
        );

        sweep_retired(&partial.provider, partial.name, key).await;
        assert_position_deletes_name_live_files(
            &partial.provider,
            &partial.catalog,
            &format!("round {round}"),
        )
        .await;
        assert_rows(
            &rows_of(&full.provider, full.name, key).await,
            &model,
            &format!("round {round}: full bake"),
        );
        assert_rows(
            &rows_of(&partial.provider, partial.name, key).await,
            &model,
            &format!("round {round}: partial bake, retired inputs swept"),
        );

        write_checkpoints_keyed(
            &[(&partial.provider, key), (&full.provider, key)],
            &mut model,
            (6 + 4 * (round - 1))..(6 + 4 * round),
            true,
        )
        .await;
    }

    assert_rows(
        &rows_of(&partial.provider, partial.name, key).await,
        &model,
        "after the last writes",
    );
    // Restart: the old provider goes away before the table is opened again.
    let Table {
        provider,
        catalog,
        name,
        tmp,
        ..
    } = partial;
    drop(provider);
    let reopened = reopen(&catalog, &tmp, name, key).await;
    reopened.test_bake_files.lock().keep_dead_fraction = Some(keep_dead_fraction);
    assert_rows(
        &rows_of(&reopened, name, key).await,
        &model,
        "after a restart",
    );

    // Bake again after the restart, over files earlier bakes kept and linked.
    write_checkpoints_keyed(&[(&reopened, key)], &mut model, 14..17, true).await;
    bake(&reopened, "after the restart").await;
    sweep_retired(&reopened, name, key).await;
    assert_position_deletes_name_live_files(&reopened, &catalog, "after the restart").await;
    assert_rows(
        &rows_of(&reopened, name, key).await,
        &model,
        "after a bake following the restart",
    );
}

/// Every position deletion vector, in the catalog and in memory, names a file a
/// live snapshot holds: a bake retires and reclaims the vectors of the files it
/// rewrote, and the files it keeps carry theirs under the same names.
async fn assert_position_deletes_name_live_files(
    provider: &CayenneTableProvider,
    catalog: &Arc<dyn MetadataCatalog>,
    what: &str,
) {
    let mut live = std::collections::HashSet::new();
    let mut ids = vec![provider.get_current_snapshot_id()];
    ids.extend(provider.protected_snapshots.load().keys().cloned());
    for id in &ids {
        live.extend(
            provider
                .list_snapshot_files_with_sizes(id)
                .await
                .expect("live snapshot listed")
                .into_iter()
                .map(|(name, _)| name),
        );
    }
    let rows = catalog
        .get_table_delete_files(&provider.table_metadata.table_id)
        .await
        .expect("delete files listed");
    for row in &rows {
        if let Some(path) = row.source_data_file_path.as_deref() {
            let name = crate::provider::deletion_strategy::position_file_key(path);
            assert!(
                live.contains(name),
                "{what}: the catalog holds a position deletion vector for '{name}', which no \
                 live snapshot holds"
            );
        }
    }
    for (name, _) in provider.pk_deletion_strategy.position_cache().load().iter() {
        assert!(
            live.contains(name),
            "{what}: memory holds a position deletion vector for '{name}', which no live \
             snapshot holds"
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_partial_bake_returns_the_rows_a_full_bake_does() {
    partial_bake_matches_full_bake(
        Key::Composite,
        "bake_partial_kept",
        "bake_partial_full",
        0.0,
    )
    .await;
}

/// As [`a_partial_bake_returns_the_rows_a_full_bake_does`] on a single Int64
/// key, whose probe skips the filter for a file whose key range misses every
/// tombstoned key.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_partial_bake_on_an_int64_key_returns_the_rows_a_full_bake_does() {
    partial_bake_matches_full_bake(
        Key::Int64,
        "bake_partial_int64_kept",
        "bake_partial_int64_full",
        0.0,
    )
    .await;
}

/// As [`a_partial_bake_on_an_int64_key_returns_the_rows_a_full_bake_does`] with
/// the bake keeping files that hold dead rows, which position deletes keyed by
/// file name then mask: in the bake's output, after its inputs are swept, after
/// a restart that loads vectors written while the file sat in other snapshots,
/// and in a bake after it. No vector outlives the file it masks.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_bake_keeping_dead_rows_returns_the_rows_a_full_bake_does() {
    partial_bake_matches_full_bake(
        Key::Int64,
        "bake_masked_int64_kept",
        "bake_masked_int64_full",
        0.5,
    )
    .await;
}

/// As [`a_partial_bake_returns_the_rows_a_full_bake_does`] on a string key,
/// attributed to files by the prefix of its encoding.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_partial_bake_on_a_string_key_returns_the_rows_a_full_bake_does() {
    partial_bake_matches_full_bake(
        Key::Utf8,
        "bake_partial_utf8_kept",
        "bake_partial_utf8_full",
        0.0,
    )
    .await;
}

/// As [`a_bake_keeping_dead_rows_returns_the_rows_a_full_bake_does`] on a
/// string key.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_bake_keeping_dead_rows_on_a_string_key_returns_the_rows_a_full_bake_does() {
    partial_bake_matches_full_bake(
        Key::Utf8,
        "bake_masked_utf8_kept",
        "bake_masked_utf8_full",
        0.5,
    )
    .await;
}

/// As [`a_bake_keeping_dead_rows_returns_the_rows_a_full_bake_does`] on a
/// composite key, attributed to files by its leading column.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_bake_keeping_dead_rows_on_a_composite_key_returns_the_rows_a_full_bake_does() {
    partial_bake_matches_full_bake(
        Key::Composite,
        "bake_masked_composite_kept",
        "bake_masked_composite_full",
        0.5,
    )
    .await;
}

/// The kept files' names are checked before any is linked: a name repeated
/// among them, or already written by the bake, is a collision.
#[test]
fn a_bake_refuses_to_link_two_files_of_one_name() {
    let written: HashSet<String> = ["w2_p000_00000.vortex".to_string()].into();
    assert_eq!(
        first_bake_link_collision(["a.vortex", "b.vortex"], &written),
        None
    );
    assert_eq!(
        first_bake_link_collision(["a.vortex", "b.vortex", "a.vortex"], &written),
        Some("a.vortex")
    );
    assert_eq!(
        first_bake_link_collision(["a.vortex", "w2_p000_00000.vortex"], &written),
        Some("w2_p000_00000.vortex")
    );
}

/// Splitting a bake's inputs scans subsets of their files, which must leave
/// every later capture of those snapshots reading all of their files.
///
/// The snapshot listing a capture reuses is keyed only by snapshot id and
/// generation, and a scan stores its listing there. A subset scan that stored
/// its listing would leave the next capture of the snapshot — a compaction that
/// would then retire it, after a bake that did not commit — reading only the
/// subset. The split runs through the bake's own session.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn splitting_a_bakes_inputs_leaves_their_listings_whole() {
    let t = table("bake_partial_listing", false).await;
    // Every file holding a dead row is rewritten, so the split has both kinds.
    t.provider.test_bake_files.lock().keep_dead_fraction = Some(0.0);
    let mut model = Model::new();
    write_checkpoints(&t, &mut model, 0..4).await;

    let mut selected: Vec<(String, i64)> = t
        .provider
        .protected_snapshots
        .load()
        .iter()
        .map(|(id, threshold)| (id.clone(), *threshold))
        .collect();
    selected.sort();
    let mut whole: Vec<(String, usize, u64)> = Vec::new();
    let ctx = t.provider.create_compaction_session_context();
    let state = ctx.state();
    for (id, _) in &selected {
        let files = t
            .provider
            .capture_snapshot_files_under_fence(id)
            .await
            .expect("capture")
            .files
            .len();
        let plan = t
            .provider
            .create_snapshot_scan_plan(&state, id, None, &[], None)
            .await
            .expect("scan plan");
        let rows = count_plan_rows(plan, state.task_ctx()).await.expect("scan");
        whole.push((id.clone(), files, rows));
    }

    let pk_indices = t.provider.pk_column_indices.clone();
    let partition = t
        .provider
        .bake_partition_input_files(
            &state,
            &selected,
            &pk_indices,
            &t.provider.pk_deletion_snapshot(),
        )
        .await
        .expect("the inputs split: older files hold no replayed key");
    assert!(
        partition.kept_files() > 0 && partition.rewritten_files() > 0,
        "precondition: the split both keeps and rewrites files"
    );

    // Newest first: the split checks the inputs in order, so a listing it stored
    // would be the last input's, and a capture of any other snapshot would
    // replace it before the last input is checked.
    for (id, files, rows) in whole.iter().rev() {
        let captured = t
            .provider
            .capture_snapshot_files_under_fence(id)
            .await
            .expect("capture after the split");
        assert_eq!(
            captured.files.len(),
            *files,
            "snapshot {id}: a capture after the split lists every file"
        );
        let plan = t
            .provider
            .create_snapshot_scan_plan(&state, id, None, &[], None)
            .await
            .expect("scan plan after the split");
        assert_eq!(
            count_plan_rows(plan, state.task_ctx()).await.expect("scan"),
            *rows,
            "snapshot {id}: a scan after the split reads every row"
        );
    }
}

/// The per-file check takes each input file's row count from its footer, as an
/// exact count equal to the rows a scan of the file reads, so it reads the
/// file's key columns once rather than twice.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_bake_input_files_row_count_comes_exact_from_its_footer() {
    let t = table("bake_partial_exact_rows", false).await;
    let mut model = Model::new();
    write_checkpoints(&t, &mut model, 0..2).await;

    let ctx = t.provider.create_compaction_session_context();
    let state = ctx.state();
    let projection = t.provider.pk_column_indices.clone();
    let protected: Vec<String> = t
        .provider
        .protected_snapshots
        .load()
        .keys()
        .cloned()
        .collect();
    let mut checked = 0;
    for id in &protected {
        let captured = t
            .provider
            .capture_snapshot_files_under_fence(id)
            .await
            .expect("capture");
        for file in captured.files.iter() {
            let footer = t
                .provider
                .bake_file_row_count(&state, id, file)
                .await
                .expect("footer row count");
            let scan = t
                .provider
                .scan_bake_files(
                    &state,
                    id,
                    Some(&projection),
                    &captured.narrowed_to(vec![file.clone()]),
                )
                .await
                .expect("key scan");
            let counted = count_plan_rows(scan, state.task_ctx())
                .await
                .expect("count");
            assert_eq!(
                footer,
                Some(counted),
                "snapshot {id}: the footer reports the file's exact row count"
            );
            checked += 1;
        }
    }
    assert!(
        checked > 0,
        "precondition: the table has input files to check"
    );
}

/// A bake rewrites a small input file even when it removes no row from it,
/// rather than link it: a bake's output is a large snapshot no merge revisits,
/// so a linked small file would stay a file of its own for good. With the
/// default size every input file of this table is small, so the bake rewrites
/// them all and links none.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_bake_rewrites_small_files_it_could_keep() {
    let t = table("bake_partial_small_files", false).await;
    t.provider.test_bake_files.lock().link_min_file_bytes = None;
    let mut model = Model::new();
    write_checkpoints(&t, &mut model, 0..6).await;
    let mut largest: u64 = 0;
    for id in t.provider.protected_snapshots.load().keys() {
        for file in t
            .provider
            .capture_snapshot_files_under_fence(id)
            .await
            .expect("capture")
            .files
            .iter()
        {
            largest = largest.max(file.object_meta.size);
        }
    }
    assert!(
        largest < BAKE_LINK_MIN_FILE_BYTES,
        "precondition: every input file ({largest} bytes at most) is under the link size"
    );
    bake(&t.provider, "default link size").await;
    assert_eq!(
        t.provider.test_bake_files.lock().last,
        None,
        "the bake rewrote every input file and linked none"
    );
    assert_rows(
        &rows_of(&t.provider, t.name, t.key).await,
        &model,
        "after a bake that rewrote every small file",
    );
}

/// A triggered bake that leaves the deletion index at or above the trigger —
/// its cutoff cannot reach the tombstones — raises the trigger past its
/// residual, so the next compaction tick does not bake again for nothing.
///
/// The deletes below land after the checkpoints the bake folds, so every
/// tombstone is newer than any cutoff it can reach. Without the backoff the
/// trigger stays at 10 and every tick bakes; on the rig, cold tables baked about
/// once a second, each pruning nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_futile_bake_backs_its_trigger_off() {
    use super::super::super::compaction::CompactionRunner as _;
    const TRIGGER: usize = 10;
    let ctx = SessionContext::new();
    let (provider, _catalog, _tmp) = create_cdc_table_with_schema(
        "bake_partial_futile",
        ctx.runtime_env(),
        schema(Key::Composite),
        Key::Composite.columns(),
        VortexConfig {
            bake_deletion_index_trigger: TRIGGER,
            ..config()
        },
        on_conflict(Key::Composite),
    )
    .await;
    provider.install_slot_advancer(Arc::new(NoopSlotAdvancer));
    provider.test_bake_files.lock().link_min_file_bytes = Some(0);
    for c in 0..9 {
        let fresh = c * ROWS_PER_CHECKPOINT;
        let rows: Vec<(i64, i64)> = (fresh..fresh + 2_000).map(|ts| (ts, c)).collect();
        upsert(&provider, Key::Composite, &rows).await;
        if c >= 6 {
            // Delete keys of checkpoint 0, after every checkpoint the bake folds.
            let keys: Vec<i64> = ((c - 6) * 100..(c - 5) * 100).collect();
            delete(&provider, Key::Composite, &keys).await;
        }
        provider.checkpoint_mem_tier().await.expect("checkpoint");
    }
    let tombstones = provider.pk_deletion_snapshot().delete_len();
    assert!(
        tombstones >= TRIGGER,
        "precondition: {tombstones} tombstones are over the trigger of {TRIGGER}"
    );
    assert_eq!(
        provider.context.effective_bake_deletion_index_trigger(),
        TRIGGER,
        "precondition: the trigger starts unscaled"
    );

    provider
        .run_compaction_trigger()
        .await
        .expect("compaction trigger");
    let residual = provider
        .context
        .ingest_stats_bake_residual()
        .expect("the trigger baked and recorded its residual");
    assert!(
        residual >= TRIGGER,
        "precondition: the bake could not prune the tombstones (residual {residual})"
    );
    assert!(
        provider.context.effective_bake_deletion_index_trigger()
            >= residual * crate::provider::tuning::BAKE_TRIGGER_RESIDUAL_HEADROOM,
        "after a futile bake the trigger backs off past its residual of {residual}, \
         but it is {}",
        provider.context.effective_bake_deletion_index_trigger()
    );
}

/// A triggered bake that prunes many tombstones keeps its trigger, even when
/// tombstones newer than its cutoff leave the index above the trigger.
///
/// On a table taking upserts fast, tombstones keep arriving during a bake. Here
/// the replays in the three kept-back checkpoints play that part: the bake
/// prunes the older replays' tombstones and leaves theirs. Judged by the
/// residual against the trigger, that productive bake read as futile, and
/// CH-benCHmark `stock`'s trigger climbed from 50k to 3.75M while its index
/// grew to 975k.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_productive_bake_that_leaves_the_index_over_its_trigger_keeps_it() {
    use super::super::super::compaction::CompactionRunner as _;
    const TRIGGER: usize = 10;
    let ctx = SessionContext::new();
    let (provider, _catalog, _tmp) = create_cdc_table_with_schema(
        "bake_partial_productive",
        ctx.runtime_env(),
        schema(Key::Composite),
        Key::Composite.columns(),
        VortexConfig {
            bake_deletion_index_trigger: TRIGGER,
            ..config()
        },
        on_conflict(Key::Composite),
    )
    .await;
    provider.install_slot_advancer(Arc::new(NoopSlotAdvancer));
    provider.test_bake_files.lock().link_min_file_bytes = Some(0);
    let mut model = Model::new();
    write_checkpoints_keyed(&[(&provider, Key::Composite)], &mut model, 0..9, false).await;
    let before = provider.pk_deletion_snapshot().delete_len();

    provider
        .run_compaction_trigger()
        .await
        .expect("compaction trigger");
    let residual = provider
        .context
        .ingest_stats_bake_residual()
        .expect("the trigger baked and recorded its residual");
    assert!(
        residual >= TRIGGER && residual * 2 < before,
        "precondition: the bake pruned most of the {before} tombstones yet left {residual}, \
         over the trigger of {TRIGGER}"
    );
    assert_eq!(
        provider.context.effective_bake_deletion_index_trigger(),
        TRIGGER,
        "a bake that pruned {} tombstones keeps its trigger",
        before - residual
    );
}

/// A table whose data is in the object-native location names each snapshot's
/// files in its manifest and carries no file by a link or a copy, so its bake
/// keeps no input file: it rewrites every one, and commits.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_bake_in_the_object_native_location_rewrites_every_file() {
    use crate::metadata::ObjectStoreConfig;
    use crate::metastore::object_native::{ObjectNativeCatalog, new_dataset_folder};
    use object_store::memory::InMemory;

    let name = "bake_partial_object_native";
    let bucket: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let catalog = ObjectNativeCatalog::open_or_create_at(
        Arc::clone(&bucket),
        ObjectStorePath::from("state/cayenne/v1/catalog"),
        "s3://bucket/state/cayenne/v1",
    )
    .await
    .expect("open the object-native catalog");
    catalog.init().await.expect("init the catalog");
    let data_url = format!(
        "s3://bucket/{}/{}/data",
        catalog.datasets_prefix(),
        new_dataset_folder(name)
    );
    let ctx = SessionContext::new();
    // Registered as a deployment registers its bucket, so a scan of the
    // table's files resolves the store.
    ctx.runtime_env().register_object_store(
        &url::Url::parse("s3://bucket").expect("bucket url"),
        Arc::clone(&bucket),
    );
    let provider = CayenneTableProviderBuilder::new(Arc::new(catalog), ctx.runtime_env())
        .with_object_store(ObjectStoreConfig {
            url: url::Url::parse(&data_url).expect("data url"),
            store: Arc::clone(&bucket),
        })
        .create(CreateTableOptions {
            table_name: name.to_string(),
            schema: schema(Key::Composite),
            primary_key: Key::Composite.columns(),
            on_conflict: Some(on_conflict(Key::Composite)),
            base_path: data_url.clone(),
            partition_column: None,
            vortex_config: config(),
        })
        .await
        .expect("create the table in the object-native location");
    assert!(
        provider.data_in_object_native_location(),
        "precondition: the table's data is in the object-native location"
    );
    provider.install_slot_advancer(Arc::new(NoopSlotAdvancer));
    // Any file may be kept by size, so only the location decides.
    provider.test_bake_files.lock().link_min_file_bytes = Some(0);

    // A first checkpoint of keys no later write touches holds no row the bake
    // deletes, so a split would keep its files; the checkpoints after it replay
    // and delete each other's keys, leaving tombstones to bake.
    let mut model = Model::new();
    let untouched: Vec<(i64, i64)> = (1_000_000..1_000_000 + ROWS_PER_CHECKPOINT)
        .map(|ts| (ts, -1))
        .collect();
    for (ts, v) in &untouched {
        model.insert((*ts, hash_of(*ts)), *v);
    }
    upsert(&provider, Key::Composite, &untouched).await;
    provider.checkpoint_mem_tier().await.expect("checkpoint");
    write_checkpoints_keyed(&[(&provider, Key::Composite)], &mut model, 0..6, true).await;
    assert!(
        provider.pk_deletion_snapshot().delete_len() > 0,
        "precondition: the replays and deletes left tombstones"
    );
    bake(&provider, "a table in the object-native location").await;
    assert_eq!(
        provider.test_bake_files.lock().last,
        None,
        "the bake rewrote every input file and kept none"
    );
    assert_rows(
        &rows_of(&provider, name, Key::Composite).await,
        &model,
        "after a bake in the object-native location",
    );
}

/// The keep verdict: a file is rewritten for too many dead rows, or for keys
/// out of order when it has rows to mask, and kept otherwise. A file with no new
/// rows to mask is kept whatever its key order, as the bake keeps it without the
/// keep path.
#[test]
fn a_bake_keeps_a_file_with_rows_to_mask_only_when_its_keys_are_in_order() {
    use super::super::{BAKE_KEEP_MAX_KEY_RUNS, BakeKeepVerdict, bake_keep_verdict};
    use roaring::RoaringBitmap;
    let masked: RoaringBitmap = (0..10_u32).collect();
    let many = BAKE_KEEP_MAX_KEY_RUNS + 1;
    for (rows, masks_new, runs, expected) in [
        (100, true, 1, BakeKeepVerdict::Keep),
        (100, true, BAKE_KEEP_MAX_KEY_RUNS, BakeKeepVerdict::Keep),
        (100, true, many, BakeKeepVerdict::RewriteOutOfOrder),
        (100, false, many, BakeKeepVerdict::Keep),
        (100, false, 0, BakeKeepVerdict::Keep),
        (20, true, 1, BakeKeepVerdict::RewriteDead),
        (20, true, many, BakeKeepVerdict::RewriteDead),
        (0, false, 0, BakeKeepVerdict::RewriteDead),
    ] {
        assert_eq!(
            bake_keep_verdict(rows, &masked, 0.2, masks_new, runs),
            expected,
            "{rows} rows, 10 masked, new rows to mask {masks_new}, {runs} key runs"
        );
    }
}

/// A table keyed by `ts` alone whose first bake keeps files that hold deleted
/// rows, masking them with position deletes once it prunes their tombstones,
/// then takes four more checkpoints for a second bake to fold that output into.
async fn table_with_masked_kept_files(name: &'static str) -> (Table, Model) {
    let t = table_keyed(name, Key::Int64, false).await;
    t.provider.test_bake_files.lock().keep_dead_fraction = Some(0.5);
    let mut model = Model::new();
    write_checkpoints_keyed(&[(&t.provider, t.key)], &mut model, 0..6, true).await;
    bake(&t.provider, "first bake").await;
    assert!(
        t.provider.test_bake_files.lock().last_masked > 0,
        "precondition: the first bake kept files and masked their deleted rows"
    );
    write_checkpoints_keyed(&[(&t.provider, t.key)], &mut model, 6..10, true).await;
    (t, model)
}

/// The position deletes in memory, by file name, sorted.
fn position_deletes(provider: &CayenneTableProvider) -> BTreeMap<String, Vec<u32>> {
    provider
        .pk_deletion_strategy
        .position_cache()
        .load()
        .iter()
        .map(|(name, vector)| (name.to_string(), vector.to_bitmap().iter().collect()))
        .collect()
}

/// A keyset rebuild reads the position deletes it captured with the snapshots
/// it reads. A bake that commits after that capture and rewrites a file an
/// earlier bake kept retires the file's vector from memory, while the rebuild
/// still reads the file in the snapshot the bake retired; read with the live
/// vectors, the rows the vector masked come back as live keys.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_keyset_rebuild_masks_rows_by_the_position_deletes_it_captured() {
    let (t, model) = table_with_masked_kept_files("bake_masked_keyset_race").await;
    t.provider.test_bake_files.lock().rewrite_all = true;
    let baked = Arc::new(AtomicBool::new(false));
    {
        let baking = t.provider.clone_for_write();
        let baked = Arc::clone(&baked);
        *t.provider.test_post_keyset_capture_hook.lock() = Some(Box::new(move || {
            Box::pin(async move {
                let did_bake = baking
                    .bake_seq_prefix_protected_snapshots()
                    .await
                    .expect("second bake runs");
                baked.store(did_bake, Ordering::SeqCst);
            })
        }));
    }
    let masked_before = position_deletes(&t.provider);
    let pk_indices = t.provider.pk_column_indices.clone();
    let converter = t
        .provider
        .build_pk_converter(&pk_indices)
        .expect("primary-key converter");
    let rebuilt = t
        .provider
        .load_existing_pk_index(&pk_indices, &converter, false, None, 1)
        .await
        .expect("keyset rebuild");
    assert!(
        baked.load(Ordering::SeqCst),
        "precondition: the second bake committed inside the rebuild"
    );
    let masked_after = position_deletes(&t.provider);
    assert!(
        masked_before
            .keys()
            .any(|name| !masked_after.contains_key(name)),
        "precondition: the second bake retired a kept file's position deletes"
    );
    let ShardedPkIndex::Exact(keysets) = rebuilt else {
        panic!("the rebuild fits an exact keyset");
    };
    assert_eq!(
        keysets.iter().map(CachedPkKeyset::len).sum::<usize>(),
        model.len(),
        "the rebuilt keyset holds every live key and no masked one"
    );
}

/// How a racing reload of the deletion caches from the catalog is started.
#[derive(Clone, Copy)]
enum Reload {
    /// After retention deleted rows.
    Refresh,
    /// After an ambiguous commit outcome, publishing what the catalog holds.
    Recovery,
}

/// A reload of the deletion caches that read the catalog before a bake
/// committed the position deletes of the files it keeps does not publish over
/// them.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_deletion_cache_reload_keeps_the_position_deletes_a_bake_commits_meanwhile() {
    reload_races_a_bake("bake_masked_reload_race", Reload::Refresh).await;
}

/// As [`a_deletion_cache_reload_keeps_the_position_deletes_a_bake_commits_meanwhile`]
/// for the reload that publishes a recovered commit.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_recovery_reload_keeps_the_position_deletes_a_bake_commits_meanwhile() {
    reload_races_a_bake("bake_masked_recovery_race", Reload::Recovery).await;
}

async fn reload_races_a_bake(name: &'static str, how: Reload) {
    let (t, _model) = table_with_masked_kept_files(name).await;
    let table_id = t.provider.table_metadata.table_id.clone();
    let (rows_read_tx, rows_read_rx) = tokio::sync::oneshot::channel::<()>();
    let (release_tx, release_rx) = tokio::sync::oneshot::channel::<()>();
    TEST_POST_DELETION_ROWS_READ_HOOKS.lock().insert(
        table_id,
        Box::new(move || {
            Box::pin(async move {
                let _ = rows_read_tx.send(());
                let _ = release_rx.await;
            })
        }),
    );
    let reloading = t.provider.clone_for_write();
    let reload = tokio::spawn(async move {
        match how {
            Reload::Refresh => reloading.refresh_deletion_cache().await.expect("reload"),
            Reload::Recovery => reloading
                .publish_recovered_protected_snapshots()
                .await
                .expect("recovery reload"),
        }
    });
    rows_read_rx
        .await
        .expect("the reload read the delete-file rows");
    let baking = t.provider.clone_for_write();
    let mut bake = tokio::spawn(async move {
        baking
            .bake_seq_prefix_protected_snapshots()
            .await
            .expect("second bake runs")
    });
    // The bake commits and publishes while the reload waits, unless it waits
    // for the reload.
    let finished_first = tokio::time::timeout(std::time::Duration::from_secs(5), &mut bake)
        .await
        .ok();
    let _ = release_tx.send(());
    reload.await.expect("reload task");
    let committed = match finished_first {
        Some(result) => result.expect("bake task"),
        None => bake.await.expect("bake task"),
    };
    assert!(committed, "precondition: the second bake committed");
    assert!(
        t.provider.test_bake_files.lock().last_masked > 0,
        "precondition: the second bake masked rows of files it kept"
    );
    let published = position_deletes(&t.provider);
    t.provider
        .refresh_deletion_cache()
        .await
        .expect("a reload with nothing racing it");
    for (name, positions) in position_deletes(&t.provider) {
        assert_eq!(
            published.get(&name),
            Some(&positions),
            "memory held the position deletes the catalog holds for '{name}'"
        );
    }
}
