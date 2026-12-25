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

//! A sorted table without a primary key keeps its rows inline until they fill a
//! slice, within memory all such tables share, and every row is served once
//! whatever ends or overtakes the flush of that slice.

use super::inline_backlog_drain::{
    InlinePool, Location, NAME, ROWS_PER_ENTRY, config, entry_batch, occupy, pool_of, schema,
};
use super::*;
use crate::catalog::DataWriteGate;
use crate::provider::compaction::CompactionRunner;
use crate::provider::inline_flush::InlineFlushStep;
use crate::provider::inline_tail::{InlineTail, InlineTails, gather_sorted};
use arrow::array::AsArray;
use arrow_tools::schema_evolution::{EvolutionContext, SchemaEvolution, classify};
use datafusion::execution::memory_pool::{GreedyMemoryPool, MemoryConsumer, MemoryPool};
use datafusion::execution::runtime_env::RuntimeEnv;
use datafusion_expr::{col, lit};
use std::time::Duration;

const SLICE: usize = 4 * 1024 * 1024;
/// A flush cap in rows, which one entry reaches.
const CAP: i64 = ROWS_PER_ENTRY;
const LIMIT: Duration = Duration::from_secs(60);

fn tail_config(cap: i64) -> VortexConfig {
    VortexConfig {
        sort_columns: vec!["id DESC".to_string()],
        inline_flush_max_rows: cap,
        ..config(i64::MAX)
    }
}

fn options(location: &Location, name: &str, vortex_config: VortexConfig) -> CreateTableOptions {
    CreateTableOptions {
        table_name: name.to_string(),
        schema: schema(),
        primary_key: vec![],
        on_conflict: None,
        base_path: location.base_path.clone(),
        partition_column: None,
        vortex_config,
    }
}

/// A runtime whose tables wait for [`SLICE`], with the pool that counts their
/// inline rows. The slice holds for the tables opened while the tails live.
fn slices(pool_bytes: usize) -> (Arc<InlinePool>, Arc<RuntimeEnv>, Arc<InlineTails>) {
    let (pool, runtime_env) = pool_of(pool_bytes);
    let tails = InlineTails::with_slice(&runtime_env.memory_pool, SLICE);
    (pool, runtime_env, tails)
}

fn inline_bytes(provider: &CayenneTableProvider) -> u64 {
    provider
        .inline_tail
        .as_ref()
        .expect("the table's rows wait for a slice")
        .inline_bytes()
}

async fn wait_until_idle(provider: &CayenneTableProvider) {
    tokio::time::timeout(LIMIT, async {
        while provider.inline_checkpoint_state.load(Ordering::Acquire) != COALESCED_TASK_IDLE {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("the automatic flushes end");
}

/// A table that has flushed entry 0, so what its rows hold decoded is known.
async fn measured_table(
    location: &Location,
    runtime_env: &Arc<RuntimeEnv>,
    name: &str,
) -> CayenneTableProvider {
    let provider = location
        .builder(Arc::clone(runtime_env))
        .create(options(location, name, tail_config(CAP)))
        .await
        .expect("table created");
    insert_batch(&provider, entry_batch(0)).await;
    wait_until_idle(&provider).await;
    assert_eq!(
        provider.cached_inlined_row_count(),
        0,
        "premise: the caps decide until a flush has measured the rows"
    );
    provider
}

/// Runs the background tick as if the table's rows had waited 300 seconds.
fn flush_as_if_waited_long(provider: &CayenneTableProvider) {
    let long_ago = Instant::now()
        .checked_sub(Duration::from_secs(300))
        .expect("the host has been up for five minutes");
    provider
        .inline_tail
        .as_ref()
        .expect("a tail")
        .set_waiting_since(long_ago);
    provider.on_background_tick();
}

/// Appends entries from `next` on until the table's inline rows hold `bytes`.
async fn append_until(provider: &CayenneTableProvider, next: &mut i64, bytes: usize) {
    while inline_bytes(provider) < bytes as u64 {
        insert_batch(provider, entry_batch(*next)).await;
        *next += 1;
    }
}

/// [`entry_batch`] with payloads of `payload_bytes`.
fn wide_batch(entry: i64, payload_bytes: usize) -> RecordBatch {
    let narrow = entry_batch(entry);
    let payload = "w".repeat(payload_bytes);
    let payloads = arrow::array::StringArray::from_iter_values(std::iter::repeat_n(
        payload.as_str(),
        narrow.num_rows(),
    ));
    RecordBatch::try_new(
        schema(),
        vec![Arc::clone(narrow.column(0)), Arc::new(payloads)],
    )
    .expect("wide batch")
}

async fn assert_every_row_once(provider: &CayenneTableProvider, ids: std::ops::Range<i64>) {
    assert_eq!(
        scan_sorted_ids(provider).await,
        ids.collect::<Vec<i64>>(),
        "every row once"
    );
}

async fn reopen(location: &Location) -> CayenneTableProvider {
    location
        .builder(SessionContext::new().runtime_env())
        .open(NAME)
        .await
        .expect("the table reopens")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rows_wait_inline_until_they_fill_a_slice() {
    let location = Location::object_native().await;
    let (_pool, runtime_env, _tails) = slices(1 << 30);
    let provider = measured_table(&location, &runtime_env, NAME).await;
    let mut next = 1;
    append_until(&provider, &mut next, SLICE * 3 / 4).await;
    wait_until_idle(&provider).await;
    let waiting = (next - 1) * ROWS_PER_ENTRY;
    assert_eq!(
        provider.cached_inlined_row_count(),
        waiting,
        "nothing is flushed at the caps"
    );
    let stats = location
        .catalog
        .get_inlined_data_stats(provider.table_id())
        .await
        .expect("inline stats");
    assert!(
        stats.record_count > CAP,
        "premise: past the caps: {}",
        stats.record_count
    );

    let before = next;
    while provider.cached_inlined_row_count() >= (before - 1) * ROWS_PER_ENTRY {
        assert!(
            next < 4 * before,
            "a slice of rows is flushed without waiting"
        );
        insert_batch(&provider, entry_batch(next)).await;
        next += 1;
        wait_until_idle(&provider).await;
    }
    assert_every_row_once(&provider, 0..next * ROWS_PER_ENTRY).await;
    let plan = provider
        .scan(&SessionContext::new().state(), None, &[], None)
        .await
        .expect("scan plan");
    assert!(
        plan.properties().output_ordering().is_some(),
        "the flushed files record their order"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rows_that_waited_long_are_flushed_at_the_caps_by_the_background_tick() {
    let location = Location::sqlite().await;
    let (_pool, runtime_env, _tails) = slices(1 << 30);
    let provider = measured_table(&location, &runtime_env, NAME).await;
    let mut next = 1;
    append_until(&provider, &mut next, SLICE / 2).await;
    wait_until_idle(&provider).await;
    provider.on_background_tick();
    wait_until_idle(&provider).await;
    assert_eq!(
        provider.cached_inlined_row_count(),
        (next - 1) * ROWS_PER_ENTRY,
        "fresh rows wait"
    );

    flush_as_if_waited_long(&provider);
    wait_until_idle(&provider).await;
    assert_eq!(provider.cached_inlined_row_count(), 0, "old rows do not");
    assert_every_row_once(&provider, 0..next * ROWS_PER_ENTRY).await;
}

/// Rows whose payload `payload` makes from eight hex digits that look random.
fn scrambled_batch(entry: i64, payload: impl Fn(&dyn Fn(u64) -> String) -> String) -> RecordBatch {
    let plain = entry_batch(entry);
    let ids = plain
        .column(0)
        .as_primitive::<arrow::datatypes::Int64Type>();
    let payloads = ids.values().iter().map(|id| {
        payload(&|part| {
            let scrambled = (id.cast_unsigned() * 16 + part).wrapping_mul(0x9E37_79B9_7F4A_7C15);
            format!("{:08x}", scrambled >> 32)
        })
    });
    RecordBatch::try_new(
        schema(),
        vec![
            Arc::clone(plain.column(0)),
            Arc::new(arrow::array::StringArray::from_iter_values(payloads)),
        ],
    )
    .expect("batch")
}

/// Appends `batch(0)`, `batch(1)` and so on to a table that flushes slices of `slice`
/// decoded bytes into files of `target` bytes, until it has flushed at its caps and
/// then `slices` slices. The sizes of the last slice's files, and what the table
/// learned for the next.
async fn files_of_last_slice(
    slice: usize,
    target: u64,
    slices: usize,
    batch: impl Fn(i64) -> RecordBatch,
) -> (Vec<u64>, u64) {
    let location = Location::object_native().await;
    let (_pool, runtime_env) = pool_of(1 << 30);
    let _tails = InlineTails::with_slice(&runtime_env.memory_pool, slice);
    let provider = location
        .builder(Arc::clone(&runtime_env))
        .create(options(
            &location,
            NAME,
            VortexConfig {
                target_vortex_file_size_mb: usize::try_from(target >> 20).expect("size"),
                ..tail_config(CAP)
            },
        ))
        .await
        .expect("table created");
    let mut next = 0;
    let mut files = HashSet::new();
    let mut written = Vec::new();
    for _ in 0..=slices {
        let mut inline = provider.cached_inlined_row_count();
        loop {
            insert_batch(&provider, batch(next)).await;
            next += 1;
            wait_until_idle(&provider).await;
            let now = provider.cached_inlined_row_count();
            if now <= inline {
                break;
            }
            inline = now;
        }
        let listed = location
            .catalog
            .get_snapshot_files(provider.table_id(), &provider.get_current_snapshot_id())
            .await
            .expect("files");
        written = listed
            .into_iter()
            .filter(|file| files.insert(file.file_path.clone()))
            .map(|file| file.file_size_bytes.cast_unsigned())
            .collect();
    }
    let first_file_bytes = provider
        .inline_tail
        .as_ref()
        .and_then(|tail| tail.first_file_bytes(target))
        .expect("a slice measured the rows");
    assert_every_row_once(&provider, 0..next * ROWS_PER_ENTRY).await;
    (written, first_file_bytes)
}

/// A slice goes through one writer, and its first file reaches the target size when
/// the rows compress past the writer's own bound on it, by what the table's slice
/// before it compressed to.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_first_file_of_a_slice_is_sized_by_the_slice_before_it() {
    const TARGET: u64 = 1024 * 1024;
    // Mostly the same text, so the rows compress about thirteen times.
    let (written, bound) = files_of_last_slice(18 << 20, TARGET, 2, |entry| {
        scrambled_batch(entry, |hex| format!("{}{:0>340}", hex(0), ""))
    })
    .await;
    assert!(
        bound > 10 * TARGET && bound < 16 * TARGET,
        "premise: the rows compress past the writer's own bound: {bound}"
    );
    let largest = written.iter().max().copied().unwrap_or(0);
    assert!(
        largest > TARGET * 9 / 10 && largest < TARGET * 5 / 4,
        "the first file is about the target size: {written:?}"
    );
}

/// A flush of a part under the write lock says nothing about how a slice compresses,
/// also after a slice that failed once its files were encoded.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_flush_under_the_lock_leaves_what_a_slice_measured() {
    let location = Location::object_native().await;
    let (_pool, runtime_env, _tails) = slices(1 << 30);
    let provider = measured_table(&location, &runtime_env, NAME).await;
    let tail = provider.inline_tail.as_ref().expect("a tail");
    tail.encoded(100 << 20);
    tail.wrote(10 << 20);
    assert_eq!(tail.first_file_bytes(1 << 20), Some(10 << 20));

    tail.encoded(50 << 20);
    insert_batch(&provider, entry_batch(1)).await;
    assert_eq!(provider.cached_inlined_row_count(), ROWS_PER_ENTRY);
    let guard = provider.write_lock().lock().await;
    provider.checkpoint_inlined_data().await.expect("flush");
    drop(guard);
    assert_eq!(provider.cached_inlined_row_count(), 0);
    assert_eq!(tail.first_file_bytes(1 << 20), Some(10 << 20));
}

/// The files of a JSON column hold its keys as columns of their own too, which count
/// towards the size of a file: a slice that fills two files is written as two.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_slice_of_json_rows_is_written_as_the_files_it_fills() {
    const TARGET: u64 = 2 * 1024 * 1024;
    let (written, _) = files_of_last_slice(16 << 20, TARGET, 2, |entry| {
        scrambled_batch(entry, |hex| {
            let keys: Vec<String> = (0..2)
                .map(|key| format!("\"k{key}\":\"{}{}\"", hex(key), "0".repeat(24)))
                .collect();
            format!("{{{}}}", keys.join(","))
        })
    })
    .await;
    let total: u64 = written.iter().sum();
    assert!(
        total > TARGET * 3 / 2 && total < TARGET * 19 / 10,
        "premise: the slice fills two files: {written:?}"
    );
    assert_eq!(written.len(), 2, "{written:?}");
}

#[test]
fn a_first_file_holds_what_filled_the_files_before_it_up_to_a_bound() {
    let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(1 << 30));
    let tail = InlineTail::new(
        InlineTails::with_slice(&pool, SLICE),
        Arc::default(),
        &InlinedDataStats::default(),
        DataWriteGate::open(),
        Arc::default(),
    );
    let wrote = |uncompressed, file_bytes| {
        tail.encoded(uncompressed);
        tail.wrote(file_bytes);
    };
    assert_eq!(tail.first_file_bytes(1_000), None, "nothing written yet");
    wrote(100_000, 50_000);
    assert_eq!(tail.first_file_bytes(1_000), Some(2_000));
    wrote(100_000, 1_000);
    assert_eq!(tail.first_file_bytes(1_000), Some(16_000), "bounded");
    wrote(200_000, 0);
    assert_eq!(
        tail.first_file_bytes(1_000),
        Some(16_000),
        "a flush of unknown size changes nothing"
    );
    tail.wrote(50_000);
    assert_eq!(
        tail.first_file_bytes(1_000),
        Some(16_000),
        "a flush that was no slice changes nothing"
    );
    wrote(272, 50_000);
    assert_eq!(
        tail.first_file_bytes(64 << 20),
        None,
        "a file of one row is mostly footer"
    );
}

/// The table that notices that the rows waiting in all tables of the pool fill a
/// slice flushes its own, though they fill less than one.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn tables_that_fill_a_slice_together_flush_before_one_fills_it() {
    let location = Location::sqlite().await;
    let (_pool, runtime_env, _tails) = slices(1 << 30);
    let first = measured_table(&location, &runtime_env, "tail_first").await;
    let second = measured_table(&location, &runtime_env, "tail_second").await;
    let mut next = [1, 1];
    append_until(&first, &mut next[0], SLICE * 7 / 10).await;
    wait_until_idle(&first).await;
    let waiting = first.cached_inlined_row_count();
    assert_eq!(
        waiting,
        (next[0] - 1) * ROWS_PER_ENTRY,
        "premise: the first table waits"
    );
    loop {
        insert_batch(&second, entry_batch(next[1])).await;
        next[1] += 1;
        let written = inline_bytes(&second);
        wait_until_idle(&second).await;
        if second.cached_inlined_row_count() < (next[1] - 1) * ROWS_PER_ENTRY {
            break;
        }
        assert!(
            written < (SLICE / 2) as u64,
            "the second table flushes once both fill a slice: {written}"
        );
    }
    assert_eq!(
        first.cached_inlined_row_count(),
        waiting,
        "the first table goes on waiting"
    );
    for (provider, next) in [first, second].into_iter().zip(next) {
        assert_every_row_once(&provider, 0..next * ROWS_PER_ENTRY).await;
    }
}

/// 10 rows of 100 KiB, `part` after `part`: the fifth fills [`SLICE`].
fn wide_part(part: i64) -> RecordBatch {
    let payloads = vec!["w".repeat(100 * 1024); 10];
    RecordBatch::try_new(
        schema(),
        vec![
            Arc::new(arrow::array::Int64Array::from_iter_values(
                part * 10..(part + 1) * 10,
            )),
            Arc::new(arrow::array::StringArray::from(payloads)),
        ],
    )
    .expect("wide part")
}

/// A table that has flushed nothing, with the default caps of a table of small writes:
/// under 256 rows it is known without a look at their size to be under every cap.
async fn unmeasured_table(
    location: &Location,
    runtime_env: &Arc<RuntimeEnv>,
    name: &str,
) -> CayenneTableProvider {
    let config = VortexConfig {
        sort_columns: vec!["id DESC".to_string()],
        inline_max_bytes: 1024 * 1024,
        inline_flush_max_bytes: 256 * 1024 * 1024,
        compaction_background_interval_ms: 3_600_000,
        ..VortexConfig::default()
    };
    location
        .builder(Arc::clone(runtime_env))
        .create(options(location, name, config))
        .await
        .expect("table created")
}

/// Rows so wide that they fill a slice far under every flush cap are flushed then,
/// though no flush has measured them yet.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn wide_rows_are_flushed_once_they_fill_a_slice_before_a_flush_has_measured_them() {
    let location = Location::sqlite().await;
    let (_pool, runtime_env, _tails) = slices(1 << 30);
    let provider = unmeasured_table(&location, &runtime_env, NAME).await;
    for part in 0..5 {
        assert_eq!(
            provider.cached_inlined_row_count(),
            part * 10,
            "the rows wait"
        );
        insert_batch(&provider, wide_part(part)).await;
        wait_until_idle(&provider).await;
    }
    let left = provider.cached_inlined_row_count();
    assert!(left <= 10, "a slice is flushed, {left} rows are left");
    assert_every_row_once(&provider, 0..50).await;
}

/// Fills a slice from four tables with none at a flush cap, after a flush of each when
/// `measured`. They do not keep it, or no table would take rows inline again: the one
/// with the most rows waiting is flushed, also when it is not written to.
async fn wide_rows_of_four_tables(measured: bool, parts_of_tables: [i64; 4]) {
    let location = Location::sqlite().await;
    let (_pool, runtime_env, _tails) = slices(1 << 30);
    let mut tables = Vec::new();
    for name in ["tail_a", "tail_b", "tail_c", "tail_d"] {
        tables.push(unmeasured_table(&location, &runtime_env, name).await);
    }
    let before = i64::from(measured);
    if measured {
        for table in &tables {
            insert_batch(table, wide_part(0)).await;
            let _held = table.write_lock_arc().lock_owned().await;
            table.checkpoint_inlined_data().await.expect("flush");
        }
    }
    for (table, parts) in tables.iter().zip(parts_of_tables) {
        for part in before..before + parts {
            insert_batch(table, wide_part(part)).await;
            wait_until_idle(table).await;
        }
    }
    for table in &tables {
        table.on_background_tick();
        wait_until_idle(table).await;
    }
    let waiting: u64 = tables.iter().map(inline_bytes).sum();
    let rows: i64 = tables
        .iter()
        .map(CayenneTableProvider::cached_inlined_row_count)
        .sum();
    assert!(
        waiting < SLICE as u64 && rows < 50,
        "{rows} rows of {waiting} bytes fill a slice and no flush is due"
    );
    for (table, parts) in tables.iter().zip(parts_of_tables) {
        assert_every_row_once(table, 0..(before + parts) * 10).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn tables_do_not_keep_a_slice_of_wide_rows_no_flush_has_measured() {
    wide_rows_of_four_tables(false, [3, 2, 2, 2]).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn tables_do_not_keep_a_slice_of_wide_rows_under_their_caps() {
    wide_rows_of_four_tables(true, [2, 1, 1, 1]).await;
}

/// Rows that waited for a larger slice when their tables closed do not keep a slice once
/// the tables open again, though nothing is written to them.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn tables_do_not_keep_a_slice_of_wide_rows_they_open_with() {
    let location = Location::sqlite().await;
    let names = ["tail_a", "tail_b"];
    {
        let (_pool, runtime_env) = pool_of(1 << 30);
        let _tails = InlineTails::with_slice(&runtime_env.memory_pool, 16 * SLICE);
        for name in names {
            let table = unmeasured_table(&location, &runtime_env, name).await;
            for part in 0..4 {
                insert_batch(&table, wide_part(part)).await;
            }
            wait_until_idle(&table).await;
            table.quiesce().await;
        }
    }
    let (_pool, runtime_env, _tails) = slices(1 << 30);
    let mut tables = Vec::new();
    for name in names {
        let builder = location.builder(Arc::clone(&runtime_env));
        tables.push(builder.open(name).await.expect("the table reopens"));
    }
    let waiting = || -> i64 {
        let rows = tables
            .iter()
            .map(CayenneTableProvider::cached_inlined_row_count);
        rows.sum()
    };
    assert_eq!(waiting(), 80, "premise: the rows are still inline");
    for table in &tables {
        table.on_background_tick();
        wait_until_idle(table).await;
    }
    let left = waiting();
    assert!(left <= 40, "a table is flushed, {left} rows are left");
    for table in &tables {
        assert_every_row_once(table, 0..40).await;
    }
}

/// The rows another instance adds do not count by the size of the few the table opened
/// with, which as a batch of one row take far more bytes each.
#[test]
fn rows_added_elsewhere_do_not_count_by_the_rows_the_table_opened_with() {
    let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(1 << 30));
    let rows = Arc::new(AtomicI64::new(1));
    let stats = InlinedDataStats {
        record_count: 1,
        ipc_bytes: 5_000,
        ..InlinedDataStats::default()
    };
    let tail = InlineTail::new(
        InlineTails::with_slice(&pool, SLICE),
        Arc::clone(&rows),
        &stats,
        DataWriteGate::closed(),
        Arc::default(),
    );
    assert_eq!(tail.inline_bytes(), 5_000);
    rows.store(1_000_000, Ordering::Relaxed);
    assert_eq!(tail.inline_bytes(), 5_000);
    tail.arrived(1_000, 400_000);
    assert_eq!(tail.inline_bytes(), 400_000_000, "by the rows that arrive");
}

/// The table that makes room is one this instance can flush, whatever another instance
/// or a closed provider still holds.
#[test]
fn a_table_this_instance_cannot_flush_does_not_lead_a_full_slice() {
    let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(1 << 30));
    let tails = InlineTails::with_slice(&pool, SLICE);
    let tail = |bytes, writes, closed| {
        let tail = InlineTail::new(
            Arc::clone(&tails),
            Arc::new(AtomicI64::new(1)),
            &InlinedDataStats::default(),
            writes,
            Arc::new(AtomicBool::new(closed)),
        );
        tail.arrived(1, bytes);
        tail
    };
    let of_another = tail(SLICE - 1, DataWriteGate::closed(), false);
    let closed = tail(SLICE - 1, DataWriteGate::open(), true);
    let largest = tail(SLICE / 2, DataWriteGate::open(), false);
    assert!(!largest.leads_a_full_slice(), "half a slice waits here");
    let small = tail(SLICE / 4, DataWriteGate::open(), false);
    let smaller = tail(SLICE / 4 - 1, DataWriteGate::open(), false);
    let last = tail(1, DataWriteGate::open(), false);
    assert!(largest.leads_a_full_slice());
    for other in [of_another, closed, small, smaller, last] {
        assert!(!other.leads_a_full_slice());
    }
}

/// An automatic flush that comes due while a drain ahead of the write lock encodes
/// waits for it instead of encoding the same rows.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_automatic_flush_waits_for_a_drain_of_the_same_rows() {
    let location = Location::sqlite().await;
    let (_pool, runtime_env, _tails) = slices(1 << 30);
    let provider = measured_table(&location, &runtime_env, NAME).await;
    let mut next = 1;
    append_until(&provider, &mut next, SLICE * 3 / 4).await;
    wait_until_idle(&provider).await;
    let mut hold = provider.hold_inline_flush_encode().await;
    let drain = tokio::spawn({
        let provider = provider.clone_for_write();
        async move { provider.drain_inline_tail_before_write_lock().await }
    });
    tokio::time::timeout(LIMIT, hold.wait_until_encoding())
        .await
        .expect("in time")
        .expect("the drain encodes");
    flush_as_if_waited_long(&provider);
    tokio::time::sleep(Duration::from_millis(200)).await;
    drop(hold);
    tokio::time::timeout(LIMIT, drain)
        .await
        .expect("the drain ends")
        .expect("drain task");
    wait_until_idle(&provider).await;
    assert_eq!(
        provider.inline_flush_restarts(),
        0,
        "no flush encoded rows another one flushed"
    );
    assert_every_row_once(&provider, 0..next * ROWS_PER_ENTRY).await;
}

/// While a flush is held and the rows inline fill two slices, appends are written as
/// data files, though the pool has room for more. After the flush they are inline again.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn appends_are_written_as_files_while_the_rows_inline_fill_two_slices() {
    let location = Location::sqlite().await;
    let (_pool, runtime_env, _tails) = slices(1 << 30);
    let provider = measured_table(&location, &runtime_env, NAME).await;
    let hold = provider.hold_inline_flush_encode().await;
    let mut next = 1;
    append_until(&provider, &mut next, 2 * SLICE).await;
    let full = provider.cached_inlined_row_count();
    assert_eq!(full, (next - 1) * ROWS_PER_ENTRY, "the rows are all inline");
    for _ in 0..3 {
        insert_batch(&provider, entry_batch(next)).await;
        next += 1;
    }
    assert_eq!(
        provider.cached_inlined_row_count(),
        full,
        "no row was added inline"
    );
    assert_every_row_once(&provider, 0..next * ROWS_PER_ENTRY).await;

    drop(hold);
    wait_until_idle(&provider).await;
    let left = provider.cached_inlined_row_count();
    assert!(left < full, "the flush took a slice: {left} of {full}");
    insert_batch(&provider, entry_batch(next)).await;
    next += 1;
    assert_eq!(
        provider.cached_inlined_row_count(),
        left + ROWS_PER_ENTRY,
        "an append is kept inline again"
    );
    assert_every_row_once(&provider, 0..next * ROWS_PER_ENTRY).await;
}

/// Two tables whose flushes are held hold most of a slice each, with an old scan
/// open and the pool full, when rows eight times wider arrive: inline rows hold the
/// admitted two slices and no more, and all of them are flushed once.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn tables_of_one_pool_share_the_memory_their_waiting_rows_hold() {
    const POOL: usize = 256 * 1024 * 1024;
    let location = Location::sqlite().await;
    let (pool, runtime_env, tails) = slices(POOL);
    let first = measured_table(&location, &runtime_env, "tail_first").await;
    let second = measured_table(&location, &runtime_env, "tail_second").await;
    let query = occupy(&pool, POOL, 0);
    let mut holds = Vec::new();
    let mut next = [1, 1];
    for (provider, next) in [&first, &second].into_iter().zip(&mut next) {
        provider.cached_inlined_view().await.expect("view");
        append_until(provider, next, SLICE * 3 / 4).await;
        let mut hold = provider.hold_inline_flush_encode().await;
        flush_as_if_waited_long(provider);
        tokio::time::timeout(LIMIT, hold.wait_until_encoding())
            .await
            .expect("in time")
            .expect("each table's flush encodes");
        holds.push(hold);
    }
    let ctx = SessionContext::new();
    let old_scan = first
        .scan(&ctx.state(), Some(&vec![0]), &[], None)
        .await
        .expect("the scan is planned");
    let old_rows = next[0] * ROWS_PER_ENTRY;

    let mut wide_bytes = 0;
    for (provider, next) in [&first, &second].into_iter().zip(&mut next) {
        for _ in 0..4 {
            let wide = wide_batch(*next, 8 * 256);
            // Decoded, stored, and copied while it is filtered.
            wide_bytes = 3 * wide.get_array_memory_size();
            tokio::time::timeout(LIMIT, insert_batch(provider, wide))
                .await
                .expect("an append does not wait for the held encodes");
            *next += 1;
        }
    }
    drop(holds);
    wait_until_idle(&first).await;
    wait_until_idle(&second).await;
    let peak = pool.inline.peak();
    assert!(
        peak > SLICE && peak <= 2 * SLICE + 2 * wide_bytes,
        "inline rows held the two slices the tables share, and one write each past them: {peak}"
    );
    let read = datafusion::physical_plan::collect(old_scan, ctx.task_ctx())
        .await
        .expect("the old scan runs")
        .iter()
        .map(RecordBatch::num_rows)
        .sum::<usize>();
    assert_eq!(
        read,
        usize::try_from(old_rows).expect("rows"),
        "the old scan"
    );
    drop(query);
    for (provider, next) in [first, second].into_iter().zip(next) {
        assert_every_row_once(&provider, 0..next * ROWS_PER_ENTRY).await;
        provider.quiesce().await;
    }
    tokio::time::timeout(LIMIT, async {
        while tails.held() + pool.inline.now() > 0 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("closed tables give back all their inline rows reserved");
}

/// With the pool full and the memory the tables share taken, a whole slice cannot
/// be sorted. Its flush takes parts instead, and appends go on.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_slice_the_pool_has_no_room_to_sort_is_flushed_in_parts() {
    const POOL: usize = 256 * 1024 * 1024;
    let location = Location::sqlite().await;
    let (pool, runtime_env, tails) = slices(POOL);
    let provider = measured_table(&location, &runtime_env, NAME).await;
    let mut next = 1;
    append_until(&provider, &mut next, SLICE * 3 / 4).await;
    wait_until_idle(&provider).await;
    let query = occupy(&pool, POOL, 0);
    let tail_pool = Arc::clone(&tails) as Arc<dyn MemoryPool>;
    let others = MemoryConsumer::new("other_tables").register(&tail_pool);
    others.grow(2 * SLICE);

    for _ in 0..24 {
        insert_batch(&provider, entry_batch(next)).await;
        next += 1;
    }
    wait_until_idle(&provider).await;
    let left = inline_bytes(&provider);
    assert!(left < SLICE as u64, "less than a slice is left: {left}");
    drop((query, others));
    assert_every_row_once(&provider, 0..next * ROWS_PER_ENTRY).await;
}

/// A flush that has no memory to sort the slice it captured gives that slice back
/// before it takes a part, so the part is not cut down to one write.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_flush_gives_back_a_slice_it_cannot_sort_before_it_takes_a_part() {
    const POOL: usize = 256 * 1024 * 1024;
    /// The rows of one write, few enough that a part holds many writes.
    const ROWS: i64 = ROWS_PER_ENTRY / 10;
    let location = Location::sqlite().await;
    let (pool, runtime_env, tails) = slices(POOL);
    let provider = measured_table(&location, &runtime_env, NAME).await;
    let mut end = ROWS_PER_ENTRY;
    while inline_bytes(&provider) < (SLICE * 3 / 4) as u64 {
        let entry = entry_batch(end / ROWS_PER_ENTRY);
        let first = usize::try_from(end % ROWS_PER_ENTRY).expect("row");
        insert_batch(
            &provider,
            entry.slice(first, usize::try_from(ROWS).expect("rows")),
        )
        .await;
        end += ROWS;
    }
    wait_until_idle(&provider).await;
    let waiting = provider.cached_inlined_row_count();
    provider.drop_inlined_cache_for_test();
    let query = occupy(&pool, POOL, 0);
    let tail_pool = Arc::clone(&tails) as Arc<dyn MemoryPool>;
    let others = MemoryConsumer::new("other_tables").register(&tail_pool);
    // Room for a part of the rows that wait, all of which the first capture takes.
    others.grow(2 * SLICE - tails.held() - SLICE / 2);

    flush_as_if_waited_long(&provider);
    wait_until_idle(&provider).await;

    let flushed = waiting - provider.cached_inlined_row_count();
    assert!(
        flushed > 5 * ROWS && flushed < waiting / 2,
        "a part of many writes: {flushed} of {waiting} rows"
    );
    drop((query, others));
    assert_every_row_once(&provider, 0..end).await;
}

/// Work that holds the write lock and needs the rows out of the inline tier.
#[derive(Clone, Copy, PartialEq)]
enum LockedWork {
    Delete,
    /// A delete the statistics show to match one inline entry.
    SmallDelete,
    Retention,
    SchemaChange,
}

/// `provider` reopened with retention filter `expired`. A table with such a filter
/// writes no row inline, so a retention pass meets only rows from before it had it.
async fn reopen_with_retention(
    location: &Location,
    runtime_env: Arc<RuntimeEnv>,
    provider: CayenneTableProvider,
    expired: Expr,
) -> CayenneTableProvider {
    provider.quiesce().await;
    drop(provider);
    let context = CayenneContext::new(&tail_config(CAP), Arc::clone(&runtime_env), NAME);
    location
        .builder(runtime_env)
        .with_context(context)
        .with_inline_backlog_drain()
        .with_retention_filters(vec![expired])
        .open(NAME)
        .await
        .expect("the table reopens with a retention filter")
}

/// Does `work` over more inline rows than a flush under the write lock takes, or
/// while an automatic flush encodes them. An append made while the file encodes
/// does not wait for it. The deletes take ids under 1,500, from the flushed entry
/// 0 and the inline entry 1.
async fn appends_go_on_during(work: LockedWork, automatic: bool) {
    let location = Location::object_native().await;
    let (_pool, runtime_env, _tails) = slices(1 << 30);
    let mut provider = measured_table(&location, &runtime_env, NAME).await;
    let mut next = 1;
    append_until(&provider, &mut next, SLICE * 3 / 4).await;
    wait_until_idle(&provider).await;
    if work == LockedWork::Retention {
        provider =
            reopen_with_retention(&location, Arc::clone(&runtime_env), provider, expired()).await;
    }
    let waiting = inline_bytes(&provider);
    assert!(
        waiting > provider.locked_inline_flush_bytes() as u64,
        "premise: more than one flush under the write lock takes: {waiting}"
    );
    appends_go_on_during_work_on(&location, provider, next, work, automatic).await;
}

fn expired() -> Expr {
    col("id").lt(lit(1_500_i64))
}

/// [`expired`], in a form no column statistics can judge.
fn unjudged_expired() -> Expr {
    (col("id") + lit(0_i64)).lt(lit(1_500_i64))
}

pub(super) async fn delete(provider: &CayenneTableProvider, filter: Expr) {
    let ctx = SessionContext::new();
    let plan = provider
        .delete_from(&ctx.state(), vec![filter])
        .await
        .expect("delete plan");
    datafusion::physical_plan::collect(plan, ctx.task_ctx())
        .await
        .expect("delete");
}

async fn appends_go_on_during_work_on(
    location: &Location,
    provider: CayenneTableProvider,
    mut next: i64,
    work: LockedWork,
    automatic: bool,
) {
    let mut hold = provider.hold_inline_flush_encode().await;
    if automatic {
        flush_as_if_waited_long(&provider);
        tokio::time::timeout(LIMIT, hold.wait_until_encoding())
            .await
            .expect("in time")
            .expect("the automatic flush encodes");
    }
    let working = tokio::spawn({
        let provider = provider.clone_for_write();
        async move {
            match work {
                LockedWork::Delete => delete(&provider, unjudged_expired()).await,
                LockedWork::SmallDelete => delete(&provider, expired()).await,
                LockedWork::Retention => {
                    provider
                        .apply_retention_filters()
                        .await
                        .expect("retention pass");
                }
                LockedWork::SchemaChange => {
                    let mut fields = schema().fields().to_vec();
                    fields.push(Arc::new(Field::new("added", DataType::Int64, true)));
                    let SchemaEvolution::Widening(plan) = classify(
                        &schema(),
                        &Schema::new(fields),
                        &EvolutionContext {
                            constraint_columns: &[],
                        },
                    ) else {
                        panic!("a new nullable column widens the schema")
                    };
                    provider
                        .evolve_schema_live(&plan)
                        .await
                        .expect("schema change");
                }
            }
        }
    });
    if automatic {
        tokio::time::sleep(Duration::from_millis(200)).await;
    } else {
        tokio::time::timeout(LIMIT, hold.wait_until_encoding())
            .await
            .expect("in time")
            .expect("the work's drain encodes");
    }
    tokio::time::timeout(
        Duration::from_secs(2),
        insert_batch(&provider, entry_batch(next)),
    )
    .await
    .expect("an append does not wait for the encode");
    next += 1;
    drop(hold);
    tokio::time::timeout(LIMIT, working)
        .await
        .expect("the work ends")
        .expect("work task");
    let first = if work == LockedWork::SchemaChange {
        0
    } else {
        1_500
    };
    let expected = first..next * ROWS_PER_ENTRY;
    wait_until_idle(&provider).await;
    assert_eq!(
        provider.inline_flush_restarts(),
        0,
        "no flush encoded rows the work took from it"
    );
    assert_every_row_once(&provider, expected.clone()).await;
    provider.quiesce().await;
    assert_every_row_once(&reopen(location).await, expected).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn appends_go_on_while_a_small_delete_waits_for_an_automatic_flush() {
    appends_go_on_during(LockedWork::SmallDelete, true).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn appends_go_on_while_a_user_delete_drains_a_slice() {
    appends_go_on_during(LockedWork::Delete, false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn appends_go_on_while_a_user_delete_waits_for_an_automatic_flush() {
    appends_go_on_during(LockedWork::Delete, true).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn appends_go_on_while_a_retention_pass_drains_a_slice() {
    appends_go_on_during(LockedWork::Retention, false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn appends_go_on_while_a_retention_pass_waits_for_an_automatic_flush() {
    appends_go_on_during(LockedWork::Retention, true).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn appends_go_on_while_a_schema_change_drains_a_slice() {
    appends_go_on_during(LockedWork::SchemaChange, false).await;
}

/// Rows wider than those the last flush measured are more than their count says.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn appends_go_on_while_a_user_delete_drains_rows_that_turned_wider() {
    let location = Location::sqlite().await;
    let (_pool, runtime_env, _tails) = slices(1 << 30);
    let provider = measured_table(&location, &runtime_env, NAME).await;
    insert_batch(&provider, wide_batch(1, 4 * 256)).await;
    wait_until_idle(&provider).await;
    let locked = provider.locked_inline_flush_bytes() as u64;
    assert!(
        provider.cached_inlined_row_count() == ROWS_PER_ENTRY && inline_bytes(&provider) < locked,
        "premise: few rows wait: {}",
        inline_bytes(&provider)
    );
    appends_go_on_during_work_on(&location, provider, 2, LockedWork::Delete, false).await;
}

async fn data_files(
    location: &Location,
    provider: &CayenneTableProvider,
) -> std::collections::BTreeSet<String> {
    location
        .catalog
        .get_snapshot_files(provider.table_id(), &provider.get_current_snapshot_id())
        .await
        .expect("files")
        .into_iter()
        .map(|file| file.file_path)
        .collect()
}

/// A delete by `filter`, true for the ids under `deleted`, while more rows wait
/// inline than a flush under the write lock takes. It writes no data file, and
/// decodes and rewrites only the `matched` inline entries it may match.
async fn a_delete_leaves_rows_inline(
    location: Location,
    builder: CayenneTableProviderBuilder,
    batch: fn(i64) -> RecordBatch,
    filter: Expr,
    deleted: i64,
    matched: u64,
) {
    let provider = builder
        .create(CreateTableOptions {
            schema: batch(0).schema(),
            ..options(&location, NAME, tail_config(CAP))
        })
        .await
        .expect("table created");
    let mut next = 0;
    while inline_bytes(&provider) < (SLICE * 3 / 4) as u64 {
        insert_batch(&provider, batch(next)).await;
        wait_until_idle(&provider).await;
        next += 1;
    }
    let waiting = (next - 1) * ROWS_PER_ENTRY;
    assert!(
        provider.cached_inlined_row_count() == waiting
            && inline_bytes(&provider) > provider.locked_inline_flush_bytes() as u64,
        "premise: more rows wait than one flush under the write lock takes"
    );
    provider.cached_inlined_view().await.expect("view");
    let decoded = provider.inline_entries_decoded();
    let files = data_files(&location, &provider).await;

    delete(&provider, filter).await;

    assert_eq!(
        provider.cached_inlined_row_count(),
        waiting - (deleted - ROWS_PER_ENTRY),
        "the rows it does not delete go on waiting"
    );
    assert_eq!(
        provider.inline_entries_decoded() - decoded,
        matched,
        "it decodes only the entries it may match"
    );
    let left = data_files(&location, &provider).await;
    assert!(left.is_subset(&files), "it writes no data file: {left:?}");
    let expected = deleted..next * ROWS_PER_ENTRY;
    assert_every_row_once(&provider, expected.clone()).await;
    provider.quiesce().await;
    assert_every_row_once(&reopen(&location).await, expected).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_delete_that_matches_no_waiting_row_leaves_them_all_inline() {
    for location in [Location::object_native().await, Location::sqlite().await] {
        let (_pool, runtime_env, _tails) = slices(1 << 30);
        let builder = location.builder(runtime_env);
        let filter = col("id").lt(lit(ROWS_PER_ENTRY));
        a_delete_leaves_rows_inline(location, builder, entry_batch, filter, ROWS_PER_ENTRY, 0)
            .await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_delete_that_matches_one_waiting_entry_reads_only_that_one() {
    for location in [Location::object_native().await, Location::sqlite().await] {
        let (_pool, runtime_env, _tails) = slices(1 << 30);
        let builder = location.builder(runtime_env);
        a_delete_leaves_rows_inline(location, builder, entry_batch, expired(), 1_500, 1).await;
    }
}

/// [`entry_batch`] with each id also as a time, in seconds since 1970.
fn timed_batch(entry: i64) -> RecordBatch {
    let plain = entry_batch(entry);
    let seconds = DataType::Timestamp(arrow::datatypes::TimeUnit::Second, None);
    let times = arrow::compute::cast(plain.column(0), &seconds).expect("times");
    let mut fields = schema().fields().to_vec();
    fields.push(Arc::new(Field::new("time", seconds, false)));
    let mut columns = plain.columns().to_vec();
    columns.push(times);
    RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).expect("timed batch")
}

/// Retention on local data takes out whole files. The retention period reaches back
/// to 1970, so it hides none of the rows that wait.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn whole_file_retention_that_matches_no_waiting_row_leaves_them_all_inline() {
    let location = Location::sqlite().await;
    let (_pool, runtime_env, _tails) = slices(1 << 30);
    let period = std::time::SystemTime::UNIX_EPOCH
        .elapsed()
        .expect("after 1970")
        .as_secs();
    let retention =
        crate::TimeRetentionFilterBuilder::try_new("time", period, &timed_batch(0).schema())
            .expect("retention builder");
    let builder = location
        .builder(runtime_env)
        .with_time_retention_filter_builder(retention);
    let cutoff = ScalarValue::TimestampSecond(Some(ROWS_PER_ENTRY), None);
    let filter = col("time").lt(lit(cutoff));
    a_delete_leaves_rows_inline(location, builder, timed_batch, filter, ROWS_PER_ENTRY, 0).await;
}

/// A table whose automatic flush of a slice is held at `step`, and the entries
/// written.
async fn flush_held_at(
    location: &Location,
    runtime_env: &Arc<RuntimeEnv>,
    step: InlineFlushStep,
) -> (
    CayenneTableProvider,
    crate::provider::inline_flush::InlineFlushHold,
    i64,
) {
    let provider = measured_table(location, runtime_env, NAME).await;
    let mut hold = provider.hold_inline_flush_at(step).await;
    let mut next = 1;
    append_until(&provider, &mut next, SLICE * 9 / 10).await;
    // An append waits for a flush held past its encode, so none is made while a
    // flush runs.
    tokio::time::timeout(LIMIT, async {
        loop {
            if provider.inline_checkpoint_state.load(Ordering::Acquire) == COALESCED_TASK_IDLE {
                insert_batch(&provider, entry_batch(next)).await;
                next += 1;
            } else if tokio::time::timeout(Duration::from_millis(50), hold.wait_until_reached())
                .await
                .is_ok()
            {
                break;
            }
        }
    })
    .await
    .expect("the slice's flush reaches the step");
    (provider, hold, next)
}

/// A stop while a slice is encoded, or before or after its commit: an encode is
/// dropped with its rows left inline, a commit is finished, and the stop ends.
async fn a_stop_during_a_flush(location: Location, step: InlineFlushStep) {
    let (_pool, runtime_env, _tails) = slices(1 << 30);
    let (provider, hold, next) = flush_held_at(&location, &runtime_env, step).await;
    let inline = (next - 1) * ROWS_PER_ENTRY;
    let quiesced = tokio::spawn({
        let provider = provider.clone_for_write();
        async move { provider.quiesce().await }
    });
    tokio::time::timeout(LIMIT, async {
        while !provider.is_maintenance_closed() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("the stop closes maintenance");
    drop(hold);
    tokio::time::timeout(LIMIT, quiesced)
        .await
        .expect("the stop ends")
        .expect("stop task");
    let left = provider.cached_inlined_row_count();
    if matches!(step, InlineFlushStep::Encode) {
        assert_eq!(left, inline, "the dropped encode leaves its rows inline");
    } else {
        assert!(left < inline, "a flush past its encode is finished: {left}");
    }
    assert_every_row_once(&provider, 0..next * ROWS_PER_ENTRY).await;
    assert_every_row_once(&reopen(&location).await, 0..next * ROWS_PER_ENTRY).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_stop_during_an_encode_leaves_the_rows_inline() {
    a_stop_during_a_flush(Location::object_native().await, InlineFlushStep::Encode).await;
    a_stop_during_a_flush(Location::sqlite().await, InlineFlushStep::Encode).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_stop_before_a_commit_finishes_the_flush() {
    a_stop_during_a_flush(Location::object_native().await, InlineFlushStep::Commit).await;
    a_stop_during_a_flush(Location::sqlite().await, InlineFlushStep::Commit).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_stop_before_a_publish_finishes_the_flush() {
    a_stop_during_a_flush(Location::object_native().await, InlineFlushStep::Publish).await;
    a_stop_during_a_flush(Location::sqlite().await, InlineFlushStep::Publish).await;
}

/// The process ends with a slice's files written and `step` not taken.
async fn a_kill_during_a_flush(location: Location, step: InlineFlushStep) {
    let (_pool, runtime_env, _tails) = slices(1 << 30);
    let provider = measured_table(&location, &runtime_env, NAME).await;
    let mut next = 1;
    append_until(&provider, &mut next, SLICE * 3 / 4).await;
    wait_until_idle(&provider).await;
    let mut hold = provider.hold_inline_flush_at(step).await;
    let flush = tokio::spawn({
        let provider = provider.clone_for_write();
        async move { super::inline_backlog_drain::flush_once(&provider).await }
    });
    tokio::time::timeout(LIMIT, hold.wait_until_reached())
        .await
        .expect("in time")
        .expect("the flush reaches the step");
    flush.abort();
    assert!(
        flush.await.is_err_and(|error| error.is_cancelled()),
        "the flush was killed"
    );
    let reopened = reopen(&location).await;
    let inline = if matches!(step, InlineFlushStep::Commit) {
        (next - 1) * ROWS_PER_ENTRY
    } else {
        0
    };
    assert_eq!(
        reopened.cached_inlined_row_count(),
        inline,
        "the commit decides which tier holds the rows"
    );
    assert_every_row_once(&reopened, 0..next * ROWS_PER_ENTRY).await;
    drop(hold);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_kill_after_the_upload_and_before_the_commit_keeps_every_row_once() {
    a_kill_during_a_flush(Location::object_native().await, InlineFlushStep::Commit).await;
    a_kill_during_a_flush(Location::sqlite().await, InlineFlushStep::Commit).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_kill_between_the_commit_and_the_publish_keeps_every_row_once() {
    a_kill_during_a_flush(Location::object_native().await, InlineFlushStep::Publish).await;
    a_kill_during_a_flush(Location::sqlite().await, InlineFlushStep::Publish).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_table_opens_with_less_than_a_slice_left_inline() {
    let location = Location::sqlite().await;
    let writer = location
        .builder(SessionContext::new().runtime_env())
        .create(options(&location, NAME, tail_config(i64::MAX)))
        .await
        .expect("table created");
    let entries = 24;
    for entry in 0..entries {
        insert_batch(&writer, entry_batch(entry)).await;
    }
    let (_pool, runtime_env, _tails) = slices(1 << 30);
    let context = CayenneContext::new(&tail_config(CAP), Arc::clone(&runtime_env), NAME);
    let reopened = location
        .builder(runtime_env)
        .with_context(context)
        .with_inline_backlog_drain()
        .open(NAME)
        .await
        .expect("the table opens over its inline rows");
    let left = inline_bytes(&reopened);
    let whole = reopened
        .inline_tail
        .as_ref()
        .and_then(|tail| {
            tail.decoded_bytes(&InlinedDataStats {
                record_count: entries * ROWS_PER_ENTRY,
                ..InlinedDataStats::default()
            })
        })
        .expect("the open measured the rows");
    assert!(whole > SLICE as u64, "premise: over a slice: {whole}");
    assert!(
        left < SLICE as u64 && left > SLICE as u64 / 2,
        "it serves once less than a slice is left, not once all is flushed: {left}"
    );
    assert_every_row_once(&reopened, 0..entries * ROWS_PER_ENTRY).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn only_a_sorted_table_without_a_key_or_caps_of_its_own_waits_for_a_slice() {
    let location = Location::sqlite().await;
    let unbounded = SessionContext::new().runtime_env();
    let waits = async |name: &str, runtime_env: &Arc<RuntimeEnv>, options: CreateTableOptions| {
        location
            .builder(Arc::clone(runtime_env))
            .create(CreateTableOptions {
                table_name: name.to_string(),
                ..options
            })
            .await
            .expect("table created")
            .inline_tail
            .is_some()
    };
    let sorted = || options(&location, NAME, tail_config(CAP));
    assert!(waits("sorted", &unbounded, sorted()).await);
    let (_pool, enough) = pool_of(5 << 30);
    assert!(waits("sorted_enough", &enough, sorted()).await);

    let (_pool, small) = pool_of((5 << 30) - 4);
    assert!(!waits("small_pool", &small, sorted()).await);
    assert!(
        !waits(
            "unsorted",
            &unbounded,
            options(&location, NAME, config(i64::MAX))
        )
        .await
    );
    // The operator's cap counts as theirs even where it equals the default.
    let mut with_cap = VortexConfig {
        sort_columns: vec!["id DESC".to_string()],
        ..VortexConfig::default()
    };
    with_cap.pinned_tuning_actuators.inline_flush = true;
    let without_tick = VortexConfig {
        compaction_background_interval_ms: 0,
        ..tail_config(CAP)
    };
    assert!(
        !waits(
            "no_tick",
            &unbounded,
            options(&location, NAME, without_tick)
        )
        .await
    );
    assert!(!waits("own_cap", &unbounded, options(&location, NAME, with_cap)).await);
    for (name, primary_key) in [
        ("integer_key", vec!["id".to_string()]),
        (
            "composite_key",
            vec!["id".to_string(), "payload".to_string()],
        ),
    ] {
        let keyed = CreateTableOptions {
            primary_key,
            ..sorted()
        };
        assert!(!waits(name, &unbounded, keyed).await);
    }
}

/// A sorted primary-key table flushes at its caps, under the write lock, as an
/// unsorted one does: rows it is sent again while the flush encodes are kept once.
async fn a_sorted_keyed_table_flushes_at_its_caps(primary_key: Vec<String>) {
    let location = Location::sqlite().await;
    let provider = location
        .builder(SessionContext::new().runtime_env())
        .create(CreateTableOptions {
            on_conflict: Some(OnConflict::Upsert(
                datafusion_table_providers::util::column_reference::ColumnReference::new(
                    primary_key.clone(),
                ),
            )),
            primary_key,
            ..options(&location, NAME, tail_config(CAP))
        })
        .await
        .expect("table created");
    let mut hold = provider.hold_inline_flush_encode().await;
    insert_batch(&provider, entry_batch(0)).await;
    tokio::time::timeout(LIMIT, hold.wait_until_encoding())
        .await
        .expect("in time")
        .expect("one entry over the cap is flushed");
    let again = tokio::spawn({
        let provider = provider.clone_for_write();
        async move {
            for entry in 0..3 {
                insert_batch(&provider, entry_batch(entry)).await;
            }
        }
    });
    drop(hold);
    tokio::time::timeout(LIMIT, again)
        .await
        .expect("the appends end")
        .expect("append task");
    wait_until_idle(&provider).await;
    assert_eq!(
        provider.cached_inlined_row_count(),
        0,
        "each entry over the cap is flushed"
    );
    assert_every_row_once(&provider, 0..3 * ROWS_PER_ENTRY).await;
    provider.quiesce().await;
    assert_every_row_once(&reopen(&location).await, 0..3 * ROWS_PER_ENTRY).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_sorted_table_with_an_integer_key_flushes_at_its_caps() {
    a_sorted_keyed_table_flushes_at_its_caps(vec!["id".to_string()]).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_sorted_table_with_a_composite_key_flushes_at_its_caps() {
    a_sorted_keyed_table_flushes_at_its_caps(vec!["id".to_string(), "payload".to_string()]).await;
}

/// `rows` sorted by `payload DESC, id` as [`gather_sorted`] does with `pool`.
async fn gathered(
    rows: Vec<RecordBatch>,
    pool: &Arc<dyn MemoryPool>,
) -> DataFusionResult<Vec<RecordBatch>> {
    let schema = rows[0].schema();
    let order = util::stream_utils::build_lex_ordering(
        &schema,
        &["payload DESC".to_string(), "id".to_string()],
    )
    .expect("order");
    let memory = MemoryConsumer::new("gather").register(pool);
    let stream = gather_sorted(&schema, rows, &order, memory)?;
    datafusion::physical_plan::common::collect(stream).await
}

fn ids(batches: &[RecordBatch]) -> Vec<i64> {
    batches
        .iter()
        .flat_map(|batch| {
            let ids = batch
                .column(0)
                .as_primitive::<arrow::datatypes::Int64Type>();
            ids.values().to_vec()
        })
        .collect()
}

#[tokio::test]
async fn rows_are_gathered_in_order_of_a_dictionary_column() {
    let key = DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8));
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("payload", key, true),
    ]));
    let batch = |ids: Vec<i64>, keys: Vec<Option<&str>>| {
        let keys: arrow::array::DictionaryArray<arrow::datatypes::Int32Type> =
            keys.into_iter().collect();
        RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(arrow::array::Int64Array::from(ids)),
                Arc::new(keys),
            ],
        )
        .expect("batch")
    };
    let rows = vec![
        batch(vec![5, 4, 3], vec![Some("b"), Some("a"), Some("c")]),
        batch(vec![2, 1, 0], vec![Some("b"), Some("c"), Some("a")]),
    ];
    let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(1 << 20));
    let sorted = gathered(rows, &pool).await.expect("sorted");
    assert_eq!(ids(&sorted), [1, 3, 2, 5, 0, 4]);
    assert_eq!(pool.reserved(), 0, "the sort gives back what it reserved");
}

/// Rows of 1 MiB, more of them than a string array can index, beside many small
/// ones: a batch of average rows would overflow.
#[tokio::test]
async fn rows_far_wider_than_most_are_gathered_in_batches_they_fit() {
    let wide = RecordBatch::try_new(
        schema(),
        vec![
            Arc::new(arrow::array::Int64Array::from(vec![0])),
            Arc::new(arrow::array::StringArray::from(vec!["w".repeat(1 << 20)])),
        ],
    )
    .expect("wide batch");
    let mut rows = vec![wide; 2_100];
    rows.extend((1..40).map(entry_batch));
    let expected = rows.iter().map(RecordBatch::num_rows).sum::<usize>();
    let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(1 << 30));
    let schema = rows[0].schema();
    let order =
        util::stream_utils::build_lex_ordering(&schema, &["id".to_string()]).expect("order");
    let memory = MemoryConsumer::new("gather").register(&pool);
    let mut stream = gather_sorted(&schema, rows, &order, memory).expect("sorted");
    let mut gathered = 0;
    while let Some(batch) = stream.next().await {
        gathered += batch.expect("batch").num_rows();
    }
    assert_eq!(gathered, expected);
}

/// The values of two batches are more than the keys of one dictionary can name.
#[tokio::test]
async fn rows_of_many_dictionary_values_are_gathered_in_batches_that_name_them() {
    let key = DataType::Dictionary(Box::new(DataType::Int8), Box::new(DataType::Utf8));
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("payload", key, false),
    ]));
    let rows = [0, 100].map(|first: i64| {
        let ids = first..first + 100;
        let values = ids.clone().map(|id| format!("{id:03}")).collect::<Vec<_>>();
        let values: arrow::array::DictionaryArray<arrow::datatypes::Int8Type> =
            values.iter().map(String::as_str).collect();
        RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(arrow::array::Int64Array::from_iter_values(ids)),
                Arc::new(values),
            ],
        )
        .expect("batch")
    });
    let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(1 << 20));
    let sorted = gathered(rows.to_vec(), &pool).await.expect("sorted");
    assert_eq!(ids(&sorted), (0..200).rev().collect::<Vec<_>>());
}

#[tokio::test]
async fn a_sort_the_pool_has_no_room_for_is_refused() {
    let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(1024));
    let error = gathered(vec![entry_batch(0)], &pool)
        .await
        .expect_err("the sort's rows do not fit");
    assert!(
        matches!(error.find_root(), DataFusionError::ResourcesExhausted(_)),
        "{error}"
    );
    assert_eq!(pool.reserved(), 0);
}
