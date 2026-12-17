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

//! Which NDV sketches a statistics record carries: the published bytes again
//! until an estimate moves by `NDV_PUBLISH_CHANGE_PERCENT`, with the merged
//! sketches kept for the next record, then the merged ones.

use super::*;
use crate::hll::NdvSketches;

/// Sketches of `values` in column `column`.
fn sketches(column: u32, values: std::ops::Range<i128>) -> NdvSketches {
    let mut s = NdvSketches::new();
    for v in values {
        s.entry(column).add_i128(v);
    }
    s
}

fn prepare_at(
    write: NdvSketches,
    carried: Option<CarriedNdv>,
    published: Option<&[u8]>,
    now: std::time::Instant,
) -> PreparedNdv {
    CayenneTableProvider::prepare_ndv(write, Vec::new(), carried, published, true, now, |e| {
        panic!("the published sketches read: {e}")
    })
}

fn prepare(
    write: NdvSketches,
    carried: Option<CarriedNdv>,
    published: Option<&[u8]>,
) -> PreparedNdv {
    prepare_at(write, carried, published, std::time::Instant::now())
}

/// Writes that move no estimate by 10% republish the stored bytes and carry
/// their sketches forward; the write that takes the merged estimate past 10%
/// publishes everything merged since, so none of the earlier writes is lost.
#[test]
fn small_moves_republish_and_carry_until_the_threshold() {
    let published = sketches(0, 0..10_000).serialize().expect("non-empty");

    // About 2% more distinct values: below the threshold.
    let first = prepare(sketches(0, 10_000..10_200), None, Some(&published));
    assert_eq!(first.record.as_deref(), Some(published.as_slice()));
    let carried = first.carried.expect("the write's sketches are carried");
    assert_eq!(carried.sketches, sketches(0, 0..10_200));
    assert_eq!(carried.base, published, "they extend the published bytes");

    // Values already seen: the carried sketches stay as they were.
    let repeat = prepare(sketches(0, 0..100), Some(carried.clone()), Some(&published));
    assert_eq!(repeat.record.as_deref(), Some(published.as_slice()));
    assert_eq!(repeat.carried, Some(carried.clone()));

    // About 20% past the published estimate, counting the carried write.
    let second = prepare(sketches(0, 10_200..12_000), Some(carried), Some(&published));
    assert!(second.carried.is_none());
    let record = second.record.expect("new sketches are published");
    assert_ne!(record, published);
    assert_eq!(
        NdvSketches::deserialize(&record).expect("reads"),
        sketches(0, 0..12_000),
        "the published sketches hold every write since the last publish"
    );
}

/// A table whose metastore does not track unsketched files never carries:
/// a stop would lose the sketches for good, so a move of any size publishes.
#[test]
fn a_table_that_cannot_carry_publishes_every_move() {
    let published = sketches(0, 0..10_000).serialize().expect("non-empty");
    let prepared = CayenneTableProvider::prepare_ndv(
        sketches(0, 10_000..10_200),
        vec!["f".to_string()],
        None,
        Some(&published),
        false,
        std::time::Instant::now(),
        |e| panic!("the published sketches read: {e}"),
    );
    assert!(prepared.carried.is_none(), "nothing is carried");
    assert_eq!(
        NdvSketches::deserialize(&prepared.record.expect("published")).expect("reads"),
        sketches(0, 0..10_200),
        "a 2% move publishes"
    );
    assert_eq!(prepared.sketched, ["f"]);
}

/// A write whose only new column sketch is empty (an all-NULL column) adds
/// nothing the published sketches lack: the record republishes them and names
/// the write's files, rather than carrying.
#[test]
fn an_empty_column_sketch_adds_nothing() {
    let published = sketches(0, 0..10_000).serialize().expect("non-empty");
    let mut write = sketches(0, 0..100);
    write.entry(1);
    let prepared = CayenneTableProvider::prepare_ndv(
        write,
        vec!["f".to_string()],
        None,
        Some(&published),
        true,
        std::time::Instant::now(),
        |e| panic!("the published sketches read: {e}"),
    );
    assert_eq!(prepared.record.as_deref(), Some(published.as_slice()));
    assert!(prepared.carried.is_none(), "nothing is carried");
    assert_eq!(prepared.sketched, ["f"], "the write's files are named");
}

/// Carried sketches publish with the first record prepared
/// `NDV_PUBLISH_MAX_AGE` after the first of their writes, however little they
/// moved, and not with one prepared just before it.
#[test]
fn carried_sketches_publish_once_old_enough() {
    let published = sketches(0, 0..10_000).serialize().expect("non-empty");
    let start = std::time::Instant::now();
    let carried = prepare_at(sketches(0, 10_000..10_100), None, Some(&published), start)
        .carried
        .expect("a 1% move is carried");
    assert_eq!(carried.since, start);

    let almost = (start + crate::hll::NDV_PUBLISH_MAX_AGE)
        .checked_sub(std::time::Duration::from_secs(1))
        .expect("an instant a second earlier");
    let young = prepare_at(
        sketches(0, 10_100..10_150),
        Some(carried),
        Some(&published),
        almost,
    );
    assert_eq!(young.record.as_deref(), Some(published.as_slice()));
    let young = young.carried.expect("still carried");
    assert_eq!(
        young.since, start,
        "the age counts from the first carried write"
    );

    let old = prepare_at(
        sketches(0, 10_150..10_160),
        Some(young),
        Some(&published),
        start + crate::hll::NDV_PUBLISH_MAX_AGE,
    );
    assert!(old.carried.is_none());
    assert_eq!(
        NdvSketches::deserialize(&old.record.expect("published")).expect("reads"),
        sketches(0, 0..10_160),
        "the aged record publishes every carried write"
    );
}

/// Sketches carried on top of bytes a record no longer holds describe a
/// record since replaced, so they are left out.
#[test]
fn sketches_carried_from_replaced_bytes_are_dropped() {
    let old = sketches(0, 0..10_000).serialize().expect("non-empty");
    let carried = prepare(sketches(0, 50_000..50_500), None, Some(&old))
        .carried
        .expect("a 5% move is carried");
    let replaced = sketches(0, 0..100).serialize().expect("non-empty");
    let prepared = prepare(sketches(0, 0..1), Some(carried), Some(&replaced));
    assert_eq!(prepared.record.as_deref(), Some(replaced.as_slice()));
    assert!(
        prepared.carried.is_none(),
        "nothing new over the replacing record: the stale carry is gone"
    );
}

/// The record that publishes sketches names the files whose rows they hold:
/// the carried writes' and this one's. A record that carries them names none,
/// and one whose write adds nothing to the published sketches names its own.
#[test]
fn a_publishing_record_names_the_files_its_sketches_hold() {
    let published = sketches(0, 0..10_000).serialize().expect("non-empty");
    let at = std::time::Instant::now();
    let prepare_files = |write, files: &[&str], carried| {
        CayenneTableProvider::prepare_ndv(
            write,
            files.iter().map(ToString::to_string).collect(),
            carried,
            Some(&published),
            true,
            at,
            |e| panic!("the published sketches read: {e}"),
        )
    };

    let first = prepare_files(sketches(0, 10_000..10_200), &["a"], None);
    assert!(first.sketched.is_empty(), "a carrying record names no file");
    let carried = first.carried.expect("carried");
    assert_eq!(carried.files, ["a"]);

    let repeat = prepare_files(sketches(0, 0..10), &["b"], Some(carried));
    let carried = repeat.carried.expect("still carried");
    assert_eq!(
        carried.files,
        ["b", "a"],
        "a file whose rows add nothing new rides along"
    );

    let second = prepare_files(sketches(0, 10_200..12_000), &["c"], Some(carried));
    assert!(second.carried.is_none());
    let mut named = second.sketched;
    named.sort();
    assert_eq!(named, ["a", "b", "c"]);

    let nothing_new = prepare_files(sketches(0, 0..10), &["d"], None);
    assert_eq!(nothing_new.record.as_deref(), Some(published.as_slice()));
    assert_eq!(
        nothing_new.sketched,
        ["d"],
        "the published sketches hold its rows"
    );
}

/// A column with no published sketch is published at once.
#[test]
fn a_new_column_publishes() {
    let published = sketches(0, 0..10_000).serialize().expect("non-empty");
    let mut write = sketches(0, 0..10);
    write.merge(&sketches(3, 0..10));
    let prepared = prepare(write, None, Some(&published));
    assert!(prepared.carried.is_none());
    let record = NdvSketches::deserialize(&prepared.record.expect("published")).expect("reads");
    assert!(record.estimate(3).is_some());
    assert!(record.estimate(0).is_some_and(|n| n > 9_000));
}

/// With nothing published, or published bytes this build cannot read, the
/// merged sketches are published and the unreadable bytes left out.
#[test]
fn nothing_readable_published_publishes() {
    let fresh = prepare(sketches(0, 0..5), None, None);
    assert!(fresh.carried.is_none());
    assert_eq!(
        fresh.record,
        sketches(0, 0..5).serialize(),
        "a first record publishes its write's sketches"
    );

    let mut unreadable_seen = None;
    let unreadable = CayenneTableProvider::prepare_ndv(
        sketches(0, 0..5),
        Vec::new(),
        None,
        Some(&[99, 12, 0, 0, 0, 0]),
        true,
        std::time::Instant::now(),
        |e| unreadable_seen = Some(e.to_string()),
    );
    assert!(
        unreadable_seen.is_some_and(|e| e.contains("version 99")),
        "the unreadable sketches are reported"
    );
    assert!(unreadable.carried.is_none());
    assert_eq!(unreadable.record, sketches(0, 0..5).serialize());
}

/// The NDV sketches of the table's statistics record.
async fn recorded_ndv(catalog: &Arc<dyn MetadataCatalog>, table_id: &str) -> Vec<u8> {
    catalog
        .get_table_statistics(table_id)
        .await
        .expect("statistics record reads")
        .and_then(|stats| stats.ndv_sketches)
        .expect("the record has NDV sketches")
}

/// Statistics of the rows with ids `start..start + rows`.
fn accumulator_of(schema: &SchemaRef, start: i64, rows: i64) -> ColumnStatsAccumulator {
    let accumulator = ColumnStatsAccumulator::new(schema).expect("supported schema");
    accumulator.update(&id_value_batch_for_range(Arc::clone(schema), start, rows));
    accumulator
}

/// A table in the object-native location whose record publishes sketches of
/// ids `0..10_000`, and a write of ids `10_000..10_600` (6%) left unpublished.
async fn table_with_carried_sketches(
    name: &str,
) -> (
    CayenneTableProvider,
    Arc<dyn MetadataCatalog>,
    SchemaRef,
    Vec<u8>,
) {
    let ctx = SessionContext::new();
    let (provider, catalog, _store) =
        create_object_native_upsert_table(name, &ctx, VortexConfig::default()).await;
    let table_id = provider.table_metadata.table_id.clone();
    let schema = provider.table_schema();
    insert_batch(
        &provider,
        id_value_batch_for_range(Arc::clone(&schema), 0, 10_000),
    )
    .await;
    provider
        .flush_pending_maintenance()
        .await
        .expect("persist the baseline statistics");
    let baseline = recorded_ndv(&catalog, &table_id).await;

    assert!(
        provider
            .persist_table_stats(
                &accumulator_of(&schema, 10_000, 600),
                RowCountUpdate::Unchanged
            )
            .await,
        "the first write's statistics persist"
    );
    assert_eq!(
        recorded_ndv(&catalog, &table_id).await,
        baseline,
        "precondition: a 6% move republishes the stored sketches"
    );
    (provider, catalog, schema, baseline)
}

/// A table whose metastore does not track unsketched files (the `SQLite`
/// metastore) publishes a 6% move rather than carrying it: nothing would
/// sketch the write's files again after a stop.
#[tokio::test]
async fn a_table_outside_the_object_native_location_publishes_every_move() {
    let ctx = SessionContext::new();
    let (provider, catalog, _tmp) = create_cdc_upsert_table_with_vortex_config(
        "ndv_no_carry_sqlite",
        ctx.runtime_env(),
        VortexConfig::default(),
    )
    .await;
    let table_id = provider.table_metadata.table_id.clone();
    let schema = provider.table_schema();
    insert_batch(
        &provider,
        id_value_batch_for_range(Arc::clone(&schema), 0, 10_000),
    )
    .await;
    provider
        .flush_pending_maintenance()
        .await
        .expect("persist the baseline statistics");
    let baseline = recorded_ndv(&catalog, &table_id).await;

    assert!(
        provider
            .persist_table_stats(
                &accumulator_of(&schema, 10_000, 600),
                RowCountUpdate::Unchanged
            )
            .await,
        "the write's statistics persist"
    );
    let mut expected = NdvSketches::deserialize(&baseline).expect("reads");
    expected.merge(&accumulator_of(&schema, 10_000, 600).to_ndv_sketches());
    assert_eq!(
        NdvSketches::deserialize(&recorded_ndv(&catalog, &table_id).await).expect("reads"),
        expected,
        "the 6% move is published"
    );
    assert!(
        provider.table_statistics.read().carried_ndv.is_none(),
        "nothing is carried"
    );
}

/// The sketches carried past a publish survive a reset of the cached record
/// that leaves the published sketches as they are: a staged append's publish
/// clears the cache. The next write's 6% alone stays below the threshold, and
/// with the carried 6% it reaches it, so the record publishes only if the
/// carried write was kept.
#[tokio::test]
async fn carried_sketches_survive_a_cache_reset() {
    let (provider, catalog, schema, baseline) =
        table_with_carried_sketches("ndv_carry_cache_reset").await;
    let table_id = provider.table_metadata.table_id.clone();

    // The reset a staged append's publish does.
    provider.invalidate_statistics_after_overlay_publish();

    assert!(
        provider
            .persist_table_stats(
                &accumulator_of(&schema, 10_600, 600),
                RowCountUpdate::Unchanged
            )
            .await,
        "the second write's statistics persist"
    );
    let record = recorded_ndv(&catalog, &table_id).await;
    assert_ne!(
        record, baseline,
        "the carried write and this one together move the estimate 12%, so they publish"
    );
    let published = NdvSketches::deserialize(&record).expect("reads");
    let mut expected = NdvSketches::deserialize(&baseline).expect("reads");
    expected.merge(&accumulator_of(&schema, 10_000, 1_200).to_ndv_sketches());
    assert_eq!(
        published, expected,
        "the published sketches hold the carried write as well as this one"
    );
}

/// A writer that receives no further write publishes the sketches it carries
/// from its background pass once they are `NDV_PUBLISH_MAX_AGE` old, as the
/// next write's record would: the table converges while idle. Younger, they
/// stay carried.
#[tokio::test]
async fn an_idle_writers_background_pass_publishes_its_aged_sketches() {
    let (provider, catalog, schema, baseline) =
        table_with_carried_sketches("ndv_carry_idle_publish").await;
    let table_id = provider.table_metadata.table_id.clone();
    let carried_at = std::time::Instant::now();

    provider.backfill_ndv_statistics(carried_at).await;
    assert_eq!(
        recorded_ndv(&catalog, &table_id).await,
        baseline,
        "sketches younger than the age stay carried"
    );

    provider
        .backfill_ndv_statistics(carried_at + crate::hll::NDV_PUBLISH_MAX_AGE)
        .await;
    let mut expected = NdvSketches::deserialize(&baseline).expect("reads");
    expected.merge(&accumulator_of(&schema, 10_000, 600).to_ndv_sketches());
    assert_eq!(
        NdvSketches::deserialize(&recorded_ndv(&catalog, &table_id).await).expect("reads"),
        expected,
        "the aged sketches are published without a write"
    );
    assert!(
        provider.table_statistics.read().carried_ndv.is_none(),
        "nothing is carried once they are published"
    );
}

/// Quiescing a table, as a graceful shutdown does, publishes the sketches it
/// carries, so a restart does not lose them.
#[tokio::test]
async fn quiesce_publishes_carried_sketches() {
    let (provider, catalog, schema, baseline) =
        table_with_carried_sketches("ndv_carry_quiesce").await;
    let table_id = provider.table_metadata.table_id.clone();

    provider.quiesce().await;

    let record = recorded_ndv(&catalog, &table_id).await;
    let mut expected = NdvSketches::deserialize(&baseline).expect("reads");
    expected.merge(&accumulator_of(&schema, 10_000, 600).to_ndv_sketches());
    assert_eq!(
        NdvSketches::deserialize(&record).expect("reads"),
        expected,
        "the record holds the carried write after the quiesce"
    );
}

/// The open-time sketch of unsketched files does not record rows an overwrite
/// replaced while it read them: the overwrite's record keeps only the
/// overwrite's rows in its bounds and distinct counts.
#[tokio::test]
async fn an_overwrite_during_the_unsketched_sketch_keeps_its_statistics() {
    let ctx = SessionContext::new();
    let (provider, catalog, _store) = create_object_native_upsert_table(
        "ndv_unsketched_overwrite_race",
        &ctx,
        VortexConfig {
            inline_max_rows: 0,
            ..VortexConfig::default()
        },
    )
    .await;
    let table_id = provider.table_metadata.table_id.clone();
    let schema = provider.table_schema();
    insert_batch(
        &provider,
        id_value_batch_for_range(Arc::clone(&schema), 0, 10_000),
    )
    .await;
    provider
        .flush_pending_maintenance()
        .await
        .expect("persist the baseline statistics");
    // A 6% move: carried, so its files stay unsketched.
    insert_batch(
        &provider,
        id_value_batch_for_range(Arc::clone(&schema), 10_000, 600),
    )
    .await;
    provider
        .flush_pending_maintenance()
        .await
        .expect("persist the second write's statistics");
    assert!(
        !catalog
            .unsketched_files(&table_id)
            .await
            .expect("read")
            .is_empty(),
        "precondition: the second write's files are unsketched"
    );

    let fired = Arc::new(std::sync::atomic::AtomicBool::new(false));
    {
        let in_hook = provider.clone_for_write();
        let fired = Arc::clone(&fired);
        *provider.test_pre_unsketched_persist_hook.lock() = Some(Box::new(move || {
            Box::pin(async move {
                let ctx = SessionContext::new();
                let schema = in_hook.table_schema();
                let source = MemorySourceConfig::try_new_exec(
                    &[vec![id_value_batch(Arc::clone(&schema), &[999_999], &[1])]],
                    schema,
                    None,
                )
                .expect("overwrite source");
                let plan = in_hook
                    .insert_into(&ctx.state(), source, InsertOp::Overwrite)
                    .await
                    .expect("overwrite plan");
                collect(plan, ctx.task_ctx()).await.expect("overwrite");
                fired.store(true, Ordering::SeqCst);
            })
        }));
    }
    provider
        .sketch_unsketched_files()
        .await
        .expect("the sketch runs");
    assert!(fired.load(Ordering::SeqCst), "the overwrite ran mid-sketch");

    let stats = provider
        .optimizer_table_statistics()
        .expect("the table serves statistics");
    let id = &stats.column_statistics[0];
    assert_eq!(
        (id.min_value.get_value(), id.max_value.get_value()),
        (
            Some(&ScalarValue::Int64(Some(999_999))),
            Some(&ScalarValue::Int64(Some(999_999)))
        ),
        "the bounds hold only the overwrite's row"
    );
    let ndv = NdvSketches::deserialize(&recorded_ndv(&catalog, &table_id).await).expect("reads");
    assert_eq!(
        ndv.estimate(0),
        Some(1),
        "the distinct count holds only the overwrite's row"
    );
}

/// A full rewrite whose statistics epoch started before the open-time sketch
/// began, and whose record lands while the sketch holds rows the rewrite
/// dropped, keeps its statistics: the sketch records nothing.
#[tokio::test]
async fn a_full_rewrite_started_before_the_unsketched_sketch_keeps_its_statistics() {
    const HIDDEN: i64 = -1_000_000;
    let ctx = SessionContext::new();
    let (provider, catalog, _store) = create_object_native_upsert_table(
        "ndv_unsketched_rewrite_race",
        &ctx,
        VortexConfig {
            inline_max_rows: 0,
            ..VortexConfig::default()
        },
    )
    .await;
    let table_id = provider.table_metadata.table_id.clone();
    let schema = provider.table_schema();
    insert_batch(
        &provider,
        id_value_batch_for_range(Arc::clone(&schema), 0, 10_000),
    )
    .await;
    provider
        .flush_pending_maintenance()
        .await
        .expect("persist the baseline statistics");
    // A small carried write whose value the upsert below hides: its file
    // stays unsketched and still holds `HIDDEN`.
    let ids: Vec<i64> = (10_000..10_010).collect();
    insert_batch(
        &provider,
        id_value_batch(Arc::clone(&schema), &ids, &vec![HIDDEN; ids.len()]),
    )
    .await;
    insert_batch(
        &provider,
        id_value_batch(Arc::clone(&schema), &ids, &vec![7; ids.len()]),
    )
    .await;
    provider
        .flush_pending_maintenance()
        .await
        .expect("persist the writes' statistics");
    assert!(
        !catalog
            .unsketched_files(&table_id)
            .await
            .expect("read")
            .is_empty(),
        "precondition: the carried writes' files are unsketched"
    );

    // The rewrite has started its epoch and re-encoded the live rows; the
    // sketch starts now, reads the unsketched files, and waits to record
    // until the rewrite has recorded.
    let (reached_tx, reached_rx) = tokio::sync::oneshot::channel::<()>();
    let (release_tx, release_rx) = tokio::sync::oneshot::channel::<()>();
    *provider.test_pre_unsketched_persist_hook.lock() = Some(Box::new(move || {
        Box::pin(async move {
            reached_tx.send(()).expect("the test waits for the sketch");
            release_rx.await.expect("the test releases the sketch");
        })
    }));
    let sketch = Arc::new(std::sync::Mutex::new(None));
    {
        let in_hook = provider.clone_for_write();
        let sketch = Arc::clone(&sketch);
        *provider.test_pre_rewrite_commit_hook.lock() = Some(Box::new(move || {
            Box::pin(async move {
                let handle = tokio::spawn(async move { in_hook.sketch_unsketched_files().await });
                *sketch.lock().expect("sketch handle") = Some(handle);
                reached_rx.await.expect("the sketch read its files");
            })
        }));
    }
    assert!(
        provider.force_full_compaction().await.expect("compact"),
        "the full compaction commits"
    );
    provider.flush_pending_maintenance().await.expect("flush");
    let rewritten = recorded_ndv(&catalog, &table_id).await;
    let value_bounds = |provider: &CayenneTableProvider| {
        let stats = provider
            .optimizer_table_statistics()
            .expect("the table serves statistics");
        let value = &stats.column_statistics[1];
        (
            value.min_value.get_value().cloned(),
            value.max_value.get_value().cloned(),
        )
    };
    let rewritten_bounds = value_bounds(&provider);
    assert_ne!(
        rewritten_bounds.0,
        Some(ScalarValue::Int64(Some(HIDDEN))),
        "precondition: the rewrite's bounds exclude the hidden value"
    );

    release_tx.send(()).expect("the sketch waits");
    let handle = sketch
        .lock()
        .expect("sketch handle")
        .take()
        .expect("the rewrite started the sketch");
    let recorded = handle
        .await
        .expect("the sketch task")
        .expect("the sketch runs");
    assert_eq!(recorded, 0, "the sketch records nothing over the rewrite");
    assert_eq!(
        value_bounds(&provider),
        rewritten_bounds,
        "the rewrite's bounds stand"
    );
    assert_eq!(
        recorded_ndv(&catalog, &table_id).await,
        rewritten,
        "the rewrite's distinct counts stand"
    );
}

/// An overwrite whose input repeats a key folds the copies, rewriting the
/// files that hold them, and its statistics record names every file it leaves
/// live, the fold's rewrites among them: none stays unsketched.
#[tokio::test]
async fn an_overwrite_that_folds_repeated_keys_names_every_file_it_writes() {
    let ctx = SessionContext::new();
    let (provider, catalog, _store) = create_object_native_upsert_table(
        "ndv_overwrite_fold",
        &ctx,
        VortexConfig {
            inline_max_rows: 0,
            ..VortexConfig::default()
        },
    )
    .await;
    let table_id = provider.table_metadata.table_id.clone();
    let schema = provider.table_schema();
    let source = MemorySourceConfig::try_new_exec(
        &[vec![
            id_value_batch(Arc::clone(&schema), &[1, 2], &[10, 20]),
            id_value_batch(Arc::clone(&schema), &[1, 3], &[11, 30]),
        ]],
        schema,
        None,
    )
    .expect("overwrite source");
    let plan = provider
        .insert_into(&ctx.state(), source, InsertOp::Overwrite)
        .await
        .expect("overwrite plan");
    collect(plan, ctx.task_ctx()).await.expect("overwrite");
    provider.flush_pending_maintenance().await.expect("flush");

    assert_eq!(
        catalog
            .get_table_statistics(&table_id)
            .await
            .expect("read the record")
            .map(|stats| (stats.num_rows, stats.num_rows_exact)),
        Some((3, true)),
        "precondition: the repeat of id 1 is folded"
    );
    assert_eq!(
        catalog
            .unsketched_files(&table_id)
            .await
            .expect("read the unsketched files"),
        Vec::<String>::new(),
        "the overwrite's record names every file it wrote"
    );
}

/// A count this instance distrusts stays distrusted through a reload that
/// cannot read the statistics record, and through the next one, which reads
/// the record still claiming the count exact: only a record read as not
/// exact settles the distrust.
#[tokio::test]
async fn an_unreadable_record_on_reload_keeps_a_distrusted_count_distrusted() {
    use futures::TryStreamExt as _;
    use object_store::ObjectStore as _;
    use object_store::path::Path;

    let ctx = SessionContext::new();
    let (provider, catalog, store) = create_object_native_upsert_table(
        "ndv_distrust_reload",
        &ctx,
        VortexConfig {
            inline_max_rows: 0,
            ..VortexConfig::default()
        },
    )
    .await;
    let table_id = provider.table_metadata.table_id.clone();
    let schema = provider.table_schema();
    let source = MemorySourceConfig::try_new_exec(
        &[vec![id_value_batch_for_range(Arc::clone(&schema), 0, 100)]],
        schema,
        None,
    )
    .expect("overwrite source");
    let plan = provider
        .insert_into(&ctx.state(), source, InsertOp::Overwrite)
        .await
        .expect("overwrite plan");
    collect(plan, ctx.task_ctx()).await.expect("overwrite");
    provider.flush_pending_maintenance().await.expect("flush");
    let recorded = || async {
        catalog
            .get_table_statistics(&table_id)
            .await
            .map(|stats| stats.map(|stats| (stats.num_rows, stats.num_rows_exact)))
    };
    assert_eq!(
        recorded().await.expect("read the record"),
        Some((100, true)),
        "precondition: the overwrite's count is recorded exact"
    );
    let served_exact = |provider: &CayenneTableProvider| {
        matches!(
            provider.optimizer_table_statistics().map(|s| s.num_rows),
            Some(DFPrecision::Exact(_))
        )
    };

    provider.arm_row_count_taint_retry();
    let store = Arc::clone(&store.store);
    let blobs: Vec<(Path, bytes::Bytes)> = {
        let paths: Vec<Path> = store
            .list(None)
            .map_ok(|meta| meta.location)
            .try_filter(|path| futures::future::ready(path.as_ref().contains("/blobs/")))
            .try_collect()
            .await
            .expect("list the blobs");
        let mut blobs = Vec::with_capacity(paths.len());
        for path in paths {
            let bytes = store
                .get(&path)
                .await
                .expect("get a blob")
                .bytes()
                .await
                .expect("read a blob");
            store.delete(&path).await.expect("delete a blob");
            blobs.push((path, bytes));
        }
        blobs
    };
    assert!(
        recorded().await.is_err(),
        "precondition: the record cannot be read"
    );
    provider
        .reload_cached_statistics_and_inline_state()
        .await
        .expect("reload with the record unreadable");
    assert!(!served_exact(&provider), "no exact count is served");

    for (path, bytes) in blobs {
        store
            .put(&path, bytes.into())
            .await
            .expect("restore a blob");
    }
    assert_eq!(
        recorded().await.expect("read the record"),
        Some((100, true)),
        "precondition: the record reads exact again"
    );
    provider
        .reload_cached_statistics_and_inline_state()
        .await
        .expect("reload with the record readable");
    assert!(
        !served_exact(&provider),
        "the distrusted count is not served exact: {:?}",
        provider.optimizer_table_statistics().map(|s| s.num_rows)
    );
}

/// An append-only table in the object-native location whose `value` column
/// is nullable, writing every row to a data file.
async fn nullable_value_table(name: &str, ctx: &SessionContext) -> CayenneTableProvider {
    use crate::metastore::object_native::{ObjectNativeCatalog, new_dataset_folder};
    use arrow::datatypes::{DataType, Field, Schema};

    let bucket: Arc<dyn object_store::ObjectStore> =
        Arc::new(object_store::memory::InMemory::new());
    let catalog = ObjectNativeCatalog::open_or_create_at(
        Arc::clone(&bucket),
        object_store::path::Path::from("state/cayenne/v1/catalog"),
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
    ctx.runtime_env().register_object_store(
        &url::Url::parse("s3://bucket").expect("bucket url"),
        Arc::clone(&bucket),
    );
    let provider = CayenneTableProviderBuilder::new(Arc::new(catalog), ctx.runtime_env())
        .with_object_store(crate::metadata::ObjectStoreConfig {
            url: url::Url::parse(&data_url).expect("data url"),
            store: bucket,
        })
        .create(CreateTableOptions {
            table_name: name.to_string(),
            schema: Arc::new(Schema::new(vec![
                Field::new("id", DataType::Int64, false),
                Field::new("value", DataType::Int64, true),
            ])),
            primary_key: Vec::new(),
            on_conflict: None,
            base_path: data_url,
            partition_column: None,
            vortex_config: VortexConfig {
                inline_max_rows: 0,
                ..VortexConfig::default()
            },
        })
        .await
        .expect("create the object-native table");
    assert!(provider.data_in_object_native_location());
    provider
}

/// Ids `start..start + rows`, each with `value` `id * 10`, or NULL where
/// `id` is a multiple of 4.
fn ids_with_nulls(schema: SchemaRef, start: i64, rows: i64) -> RecordBatch {
    use arrow::array::Int64Array;
    let ids: Vec<i64> = (start..start + rows).collect();
    let values: Vec<Option<i64>> = ids
        .iter()
        .map(|id| (id % 4 != 0).then_some(id * 10))
        .collect();
    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int64Array::from(ids)),
            Arc::new(Int64Array::from(values)),
        ],
    )
    .expect("id/value batch is valid")
}

/// Stage [`ids_with_nulls`]`(start, rows)` on `provider`, drop the batch's
/// sketches as a sender that could not serialize them would, commit it, and
/// record its statistics.
async fn commit_staged_without_sketches(provider: &CayenneTableProvider, start: i64, rows: i64) {
    use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
    let schema = provider.table_schema();
    let stream: SendableRecordBatchStream = Box::pin(RecordBatchStreamAdapter::new(
        Arc::clone(&schema),
        futures::stream::iter(vec![Ok(ids_with_nulls(Arc::clone(&schema), start, rows))]),
    ));
    let mut batch = provider
        .stage_append_files(
            stream,
            crate::provider::StagedBatchId {
                slice: format!("nulls-{start}"),
                number: 1,
            },
        )
        .await
        .expect("stage the batch");
    batch.ndv_sketches = None;
    let rows = batch.rows;
    assert_eq!(
        provider
            .commit_staged_files(batch)
            .await
            .expect("commit the batch"),
        crate::provider::StagedCommit::Committed { rows },
        "the batch commits"
    );
    provider
        .flush_pending_maintenance()
        .await
        .expect("record the batch's statistics");
}

/// The row count and the `value` column's null count the table's statistics
/// record holds.
async fn recorded_rows_and_value_nulls(provider: &CayenneTableProvider) -> (i64, Option<usize>) {
    let record = provider
        .catalog
        .get_table_statistics(&provider.table_metadata.table_id)
        .await
        .expect("statistics record reads")
        .expect("the table has a statistics record");
    let schema = provider.table_schema();
    let columns = crate::stats::file_statistics_to_df(
        &crate::stats::deserialize_file_statistics(&record.statistics_blob, &schema)
            .expect("the statistics blob reads"),
        &schema,
        record.num_rows,
    )
    .column_statistics;
    (record.num_rows, columns[1].null_count.get_value().copied())
}

/// Sketching a table's unsketched files adds their rows' sketches, not their
/// rows' counts: the write that added the files already recorded those. The
/// open sketches the files of a write whose sketches were carried, and the
/// background pass the files of a staged batch that arrived without
/// sketches; after either, the record counts each row once, and each null
/// once.
#[tokio::test]
async fn sketching_unsketched_files_counts_their_nulls_once() {
    // 10_600 rows, one in four of them NULL in `value`.
    const ROWS: i64 = 10_600;
    const NULLS: usize = 2_650;
    for pass in [ResketchPass::Open, ResketchPass::Background] {
        let ctx = SessionContext::new();
        let provider = nullable_value_table(&format!("ndv_nulls_once_{pass:?}"), &ctx).await;
        let table_id = provider.table_metadata.table_id.clone();
        let schema = provider.table_schema();
        insert_batch(&provider, ids_with_nulls(Arc::clone(&schema), 0, 10_000)).await;
        provider
            .flush_pending_maintenance()
            .await
            .expect("persist the first write's statistics");
        match pass {
            // A 6% move: carried, so its files stay unsketched.
            ResketchPass::Open => {
                insert_batch(&provider, ids_with_nulls(Arc::clone(&schema), 10_000, 600)).await;
                provider
                    .flush_pending_maintenance()
                    .await
                    .expect("persist the second write's statistics");
            }
            ResketchPass::Background => {
                commit_staged_without_sketches(&provider, 10_000, 600).await;
            }
        }
        let unsketched = provider
            .catalog
            .unsketched_files(&table_id)
            .await
            .expect("read the unsketched files");
        assert!(
            !unsketched.is_empty(),
            "{pass:?}: precondition: the second write's files are unsketched"
        );
        assert_eq!(
            recorded_rows_and_value_nulls(&provider).await,
            (ROWS, Some(NULLS)),
            "{pass:?}: precondition: the writes recorded every row and null"
        );

        match pass {
            ResketchPass::Open => {
                assert_eq!(
                    provider
                        .sketch_unsketched_files()
                        .await
                        .expect("the sketch runs"),
                    unsketched.len(),
                    "the open sketches every unsketched file"
                );
            }
            ResketchPass::Background => {
                provider
                    .backfill_ndv_statistics(std::time::Instant::now())
                    .await;
            }
        }

        assert_eq!(
            provider
                .catalog
                .unsketched_files(&table_id)
                .await
                .expect("read the unsketched files"),
            Vec::<String>::new(),
            "{pass:?}: every file is sketched"
        );
        assert_eq!(
            recorded_rows_and_value_nulls(&provider).await,
            (ROWS, Some(NULLS)),
            "{pass:?}: the record counts each row and each null once"
        );
        let expected = accumulator_of_nullable(&schema, 0, ROWS).to_ndv_sketches();
        assert_eq!(
            NdvSketches::deserialize(&recorded_ndv(&provider.catalog, &table_id).await)
                .expect("reads"),
            expected,
            "{pass:?}: the published sketches hold every row"
        );
    }
}

/// Statistics of [`ids_with_nulls`]`(schema, start, rows)`.
fn accumulator_of_nullable(schema: &SchemaRef, start: i64, rows: i64) -> ColumnStatsAccumulator {
    let accumulator = ColumnStatsAccumulator::new(schema).expect("supported schema");
    accumulator.update(&ids_with_nulls(Arc::clone(schema), start, rows));
    accumulator
}

/// The background pass waits for no statistics record another task is
/// writing: it leaves the files unsketched and returns, and a later pass,
/// with the record written, sketches them.
#[tokio::test]
async fn the_background_pass_does_not_wait_for_another_statistics_record() {
    let ctx = SessionContext::new();
    let provider = nullable_value_table("ndv_backfill_busy", &ctx).await;
    let catalog = Arc::clone(&provider.catalog);
    let table_id = provider.table_metadata.table_id.clone();
    let schema = provider.table_schema();
    insert_batch(&provider, ids_with_nulls(Arc::clone(&schema), 0, 10_000)).await;
    provider
        .flush_pending_maintenance()
        .await
        .expect("persist the first write's statistics");
    commit_staged_without_sketches(&provider, 10_000, 100).await;
    let unsketched = catalog
        .unsketched_files(&table_id)
        .await
        .expect("read the unsketched files");
    assert!(!unsketched.is_empty(), "precondition: files are unsketched");

    {
        let _other_record = provider.table_statistics_persistence_lock.lock().await;
        tokio::time::timeout(
            std::time::Duration::from_secs(10),
            provider.backfill_ndv_statistics(std::time::Instant::now()),
        )
        .await
        .expect("the background pass returns while another record is written");
        assert_eq!(
            catalog
                .unsketched_files(&table_id)
                .await
                .expect("read the unsketched files"),
            unsketched,
            "the busy pass leaves the files for the next one"
        );
    }

    provider
        .backfill_ndv_statistics(std::time::Instant::now())
        .await;
    assert_eq!(
        catalog
            .unsketched_files(&table_id)
            .await
            .expect("read the unsketched files"),
        Vec::<String>::new(),
        "the next pass sketches them"
    );
}

/// The background pass sketches only files a statistics record this instance
/// wrote counts: unsketched files whose count it does not know (here a
/// write's files whose carried sketches were dropped) stay unsketched for the
/// next open, which distrusts the count before it sketches them.
#[tokio::test]
async fn the_background_pass_leaves_files_no_record_it_wrote_counts() {
    let ctx = SessionContext::new();
    let provider = nullable_value_table("ndv_backfill_uncounted", &ctx).await;
    let catalog = Arc::clone(&provider.catalog);
    let table_id = provider.table_metadata.table_id.clone();
    let schema = provider.table_schema();
    insert_batch(&provider, ids_with_nulls(Arc::clone(&schema), 0, 10_000)).await;
    provider
        .flush_pending_maintenance()
        .await
        .expect("persist the first write's statistics");
    // A 1% move: carried, so its files stay unsketched.
    insert_batch(&provider, ids_with_nulls(Arc::clone(&schema), 10_000, 100)).await;
    provider
        .flush_pending_maintenance()
        .await
        .expect("persist the second write's statistics");
    provider.drop_carried_statistics();
    let unsketched = catalog
        .unsketched_files(&table_id)
        .await
        .expect("read the unsketched files");
    assert!(!unsketched.is_empty(), "precondition: files are unsketched");

    provider
        .backfill_ndv_statistics(std::time::Instant::now())
        .await;
    assert_eq!(
        catalog
            .unsketched_files(&table_id)
            .await
            .expect("read the unsketched files"),
        unsketched,
        "the files stay unsketched"
    );
}

/// A background pass selects the unsketched files a record this instance
/// wrote counts, and prunes only keys it knew before reading the unsketched
/// files: a key recorded while the read ran is kept for the next pass, even
/// though the read did not list it.
#[test]
fn the_background_selection_keeps_a_key_recorded_after_its_read() {
    let set = |keys: &[&str]| -> std::collections::HashSet<String> {
        keys.iter().map(ToString::to_string).collect()
    };
    // Before the read: "sketched" (since named by a record) and "pending".
    let counted_before = set(&["sketched", "pending"]);
    // While the read ran, a record counted "late".
    let mut counted = set(&["sketched", "pending", "late"]);
    // The read lists "pending" and "uncounted" (a file no record of this
    // instance counts); "late" committed after it.
    let selected = select_counted_unsketched(
        &mut counted,
        &counted_before,
        vec!["pending".to_string(), "uncounted".to_string()],
    );
    assert_eq!(
        selected,
        vec!["pending".to_string()],
        "only counted files are selected"
    );
    assert_eq!(
        counted,
        set(&["pending", "late"]),
        "the named file is pruned; the file recorded after the read is kept"
    );
}
