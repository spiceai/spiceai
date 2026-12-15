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
    CayenneTableProvider::prepare_ndv(write, Vec::new(), carried, published, now, |e| {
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
    let second = prepare(
        sketches(0, 10_200..12_000),
        Some(carried),
        Some(&published),
    );
    assert!(second.carried.is_none());
    let record = second.record.expect("new sketches are published");
    assert_ne!(record, published);
    assert_eq!(
        NdvSketches::deserialize(&record).expect("reads"),
        sketches(0, 0..12_000),
        "the published sketches hold every write since the last publish"
    );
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

    let almost = start + crate::hll::NDV_PUBLISH_MAX_AGE - std::time::Duration::from_secs(1);
    let young = prepare_at(
        sketches(0, 10_100..10_150),
        Some(carried.clone()),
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
            at,
            |e| panic!("the published sketches read: {e}"),
        )
    };

    let first = prepare_files(sketches(0, 10_000..10_200), &["a"], None);
    assert!(first.sketched.is_empty(), "a carrying record names no file");
    let carried = first.carried.expect("carried");
    assert_eq!(carried.files, ["a"]);

    let repeat = prepare_files(sketches(0, 0..10), &["b"], Some(carried.clone()));
    let carried = repeat.carried.expect("still carried");
    assert_eq!(carried.files, ["b", "a"], "a file whose rows add nothing new rides along");

    let second = prepare_files(sketches(0, 10_200..12_000), &["c"], Some(carried));
    assert!(second.carried.is_none());
    let mut named = second.sketched;
    named.sort();
    assert_eq!(named, ["a", "b", "c"]);

    let nothing_new = prepare_files(sketches(0, 0..10), &["d"], None);
    assert_eq!(nothing_new.record.as_deref(), Some(published.as_slice()));
    assert_eq!(nothing_new.sketched, ["d"], "the published sketches hold its rows");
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

/// Statistics of the parity rows `start..start + rows`.
fn accumulator_of(schema: &SchemaRef, start: i64, rows: usize) -> ColumnStatsAccumulator {
    let accumulator = ColumnStatsAccumulator::new(schema).expect("supported schema");
    accumulator.update(&make_listing_parity_batch(Arc::clone(schema), start, rows));
    accumulator
}

/// A table whose record publishes sketches of rows `0..10_000`, and a write of
/// rows `10_000..10_600` (6%) left unpublished.
async fn table_with_carried_sketches(
    name: &str,
) -> (
    CayenneTableProvider,
    Arc<dyn MetadataCatalog>,
    tempfile::TempDir,
    SchemaRef,
    Vec<u8>,
) {
    let runtime_env = SessionContext::new().runtime_env();
    let schema = listing_parity_schema();
    let (provider, catalog, temp_dir) =
        create_reopenable_append_table(name, Arc::clone(&schema), false, runtime_env).await;
    let table_id = provider.table_metadata.table_id.clone();
    insert_batch_with_context(
        &SessionContext::new(),
        &provider,
        make_listing_parity_batch(Arc::clone(&schema), 0, 10_000),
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
    (provider, catalog, temp_dir, schema, baseline)
}

/// The sketches carried past a publish survive a reset of the cached record
/// that leaves the published sketches as they are: a staged append's publish
/// clears the cache. The next write's 6% alone stays below the threshold, and
/// with the carried 6% it reaches it, so the record publishes only if the
/// carried write was kept.
#[tokio::test]
async fn carried_sketches_survive_a_cache_reset() {
    let (provider, catalog, _dir, schema, baseline) =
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

/// Quiescing a table, as a graceful shutdown does, publishes the sketches it
/// carries, so a restart does not lose them.
#[tokio::test]
async fn quiesce_publishes_carried_sketches() {
    let (provider, catalog, _dir, schema, baseline) =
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
