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

#![expect(
    clippy::single_range_in_vec_init,
    reason = "a list of one range is what is tested"
)]

use super::*;
use datafusion::execution::memory_pool::{GreedyMemoryPool, UnboundedMemoryPool};
use datafusion::logical_expr::{col, lit, not};
use datafusion::physical_expr::planner::logical2physical;

fn schema() -> Schema {
    Schema::new(vec![
        Field::new("body", DataType::Utf8, true),
        Field::new("Service", DataType::Utf8, true),
        Field::new("size", DataType::Int64, true),
    ])
}

fn condition(expr: &Expr) -> Option<Condition> {
    Condition::of(&logical2physical(expr, &schema()), &schema())
}

fn term(column: &str, needle: &str) -> Term {
    Term {
        column: Arc::from(column),
        needle: Arc::from(needle),
    }
}

fn rows(rows: &[u64]) -> Arc<RoaringTreemap> {
    Arc::new(rows.iter().copied().collect())
}

fn service() -> Expr {
    Expr::Column(datafusion_common::Column::from_name("Service"))
}

#[test]
fn a_conjunct_of_searches_is_a_condition() {
    let found = condition(
        &col("body").like(lit("%timeout%")).or(service()
            .like(lit("%Cart%"))
            .and(col("body").like(lit("%retry%")))),
    )
    .expect("a condition");
    assert_eq!(
        found.terms,
        [
            term("body", "timeout"),
            term("Service", "Cart"),
            term("body", "retry"),
        ]
    );
    // timeout OR (Cart AND retry)
    assert_eq!(
        Condition::rows(
            &found.shape,
            &[rows(&[1, 7]), rows(&[2, 3, 4]), rows(&[3, 4, 5])]
        ),
        *rows(&[1, 3, 4, 7])
    );
}

#[test]
fn anything_else_is_left_to_the_scan() {
    let search = || col("body").like(lit("%timeout%"));
    for expr in [
        // A search that is not `LIKE '%word%'`.
        col("body").not_like(lit("%timeout%")),
        col("body").ilike(lit("%timeout%")),
        col("body").like(lit("%out%")),
        col("body").like(lit("timeout%")),
        col("body").like(lit("%time_out%")),
        col("body").like(lit("%time\\_out%")),
        col("body").like(lit("%time out%")),
        col("body").like(service()),
        // A search the index would answer, under what it does not.
        not(search()),
        search().or(col("size").gt(lit(5_i64))),
        search().and(col("body").like(lit("%out%"))),
        search().or(not(search())),
        search().is_null(),
        search().is_not_true(),
    ] {
        assert_eq!(condition(&expr), None, "{expr}");
    }
    // A column the file schema has no text for: a partition column, or one of
    // another type.
    let physical = logical2physical(&search(), &schema());
    for fields in [
        vec![Field::new("other", DataType::Utf8, true)],
        vec![Field::new("body", DataType::Binary, true)],
    ] {
        assert_eq!(Condition::of(&physical, &Schema::new(fields)), None);
    }
}

#[test]
fn a_condition_has_a_bounded_number_of_terms() {
    let any_of = |count: usize| {
        (1..count).fold(col("body").like(lit("%word0000%")), |expr, word| {
            expr.or(col("body").like(lit(format!("%word{word:04}%"))))
        })
    };
    assert_eq!(
        condition(&any_of(MAX_TERMS)).map(|found| found.terms.len()),
        Some(MAX_TERMS)
    );
    assert_eq!(condition(&any_of(MAX_TERMS + 1)), None);
}

#[test]
fn only_a_supported_search_asks_for_the_index() {
    let search = col("body").like(lit("%timeout%"));
    assert!(may_answer(&[
        col("size").gt(lit(5_i64)),
        search.clone().or(search)
    ]));
    assert!(!may_answer(&[]));
    assert!(!may_answer(&[
        col("size").gt(lit(5_i64)),
        col("body").like(lit("%out%")),
        col("body").not_like(lit("%timeout%")),
        col("body").ilike(lit("%timeout%")),
        col("body").like(service()),
    ]));
}

#[test]
fn a_column_is_admitted_by_repeated_recent_searches() {
    let index = LikeIndex::default();
    let column = |number: usize| -> Arc<str> { Arc::from(format!("column{number}")) };
    index.observe([&column(0)]);
    assert_eq!(index.admitted_columns(), Vec::<Arc<str>>::new());
    index.observe([&column(0)]);
    assert_eq!(index.admitted_columns(), [column(0)]);

    // The most recently searched columns are the ones indexed.
    for number in 1..=MAX_INDEXED_COLUMNS {
        std::thread::sleep(Duration::from_millis(2));
        index.observe([&column(number)]);
        index.observe([&column(number)]);
    }
    let expected: Vec<_> = (1..=MAX_INDEXED_COLUMNS).rev().map(column).collect();
    assert_eq!(index.admitted_columns(), expected);

    // A column that searches left is no longer indexed.
    let idle = Instant::now()
        .checked_sub(COLUMN_IDLE + Duration::from_secs(1))
        .expect("the clock is past an hour");
    for seen in index.columns.lock().values_mut() {
        seen.last_used = idle;
    }
    assert_eq!(index.admitted_columns(), Vec::<Arc<str>>::new());
    index.observe([&column(1)]);
    assert_eq!(index.admitted_columns(), [column(1)]);

    // However many columns are searched, a bounded number is remembered.
    for number in 0..MAX_TRACKED_COLUMNS * 2 {
        index.observe([&column(number)]);
    }
    assert_eq!(index.columns.lock().len(), MAX_TRACKED_COLUMNS);
}

#[test]
fn a_pass_waits_for_small_files_to_settle() {
    let builds = LikeIndexBuilds::default();
    assert!(builds.due());
    let small = ("small.vortex".to_string(), LARGE_FILE_BYTES - 1);
    let large = ("large.vortex".to_string(), LARGE_FILE_BYTES);
    let files = || vec![small.clone(), large.clone()];
    let settle = Duration::from_hours(1);
    assert_eq!(
        builds.start_pass(files(), settle),
        std::slice::from_ref(&large)
    );
    assert!(!builds.due(), "a pass just started");
    assert_eq!(
        builds.start_pass(files(), settle),
        std::slice::from_ref(&large)
    );
    assert_eq!(builds.start_pass(files(), Duration::ZERO), files());

    // It ages from when it was first found, and is forgotten with its file.
    let long_ago = Instant::now()
        .checked_sub(settle)
        .expect("the clock is past an hour");
    builds.state.lock().found.insert(small.0.clone(), long_ago);
    assert_eq!(builds.start_pass(files(), settle), files());
    assert_eq!(
        builds.start_pass(vec![large.clone()], settle),
        std::slice::from_ref(&large)
    );
    assert_eq!(
        builds.start_pass(files(), settle),
        std::slice::from_ref(&large)
    );

    builds.decline("body-key", &large.0);
    builds.start_pass(files(), settle);
    assert!(builds.is_declined("body-key", &large.0));
    assert!(!builds.is_declined("other-key", &large.0));
    assert!(!builds.is_declined("body-key", &small.0));
    builds.start_pass(vec![small], settle);
    assert!(!builds.is_declined("body-key", &large.0));
}

#[test]
fn close_postings_are_read_together() {
    let far = POSTING_GAP_BYTES + 1;
    assert_eq!(
        coalesce(&[10..20, 20..25, 30..40, 40 + far..50 + far]),
        Some((vec![10..40, 40 + far..50 + far], 40))
    );
    assert_eq!(coalesce(&[]), Some((vec![], 0)));
    assert!(coalesce(&[0..MAX_POSTING_BYTES]).is_some());
    assert_eq!(coalesce(&[0..MAX_POSTING_BYTES + 1]), None);
    let apart = |count: usize| -> Vec<Range<u64>> {
        (0..count as u64)
            .map(|posting| posting * 2 * far..posting * 2 * far + 1)
            .collect()
    };
    assert_eq!(
        coalesce(&apart(MAX_POSTING_RANGES)).map(|(ranges, _)| ranges.len()),
        Some(MAX_POSTING_RANGES)
    );
    assert_eq!(coalesce(&apart(MAX_POSTING_RANGES + 1)), None);
}

#[test]
fn postings_missing_from_what_was_read_are_an_error() {
    let read = Bytes::from_static(&[0; 10]);
    for (postings, parts) in [
        (vec![5_u64..12], vec![read.clone()]),
        (vec![0..10, 20..30], vec![read.clone()]),
        (vec![0..10], vec![read.slice(..5)]),
        (vec![0..10], vec![]),
    ] {
        assert!(
            union(&postings, &[0..10], &parts, 100).is_err(),
            "{postings:?}"
        );
    }
}

fn entry_key() -> EntryKey {
    EntryKey {
        index: 0,
        file: Arc::from("file.vortex"),
        column: Arc::from("body"),
        needle: None,
    }
}

#[tokio::test]
async fn concurrent_reads_of_a_file_share_one() {
    let in_flight = InFlight::<u32>::default();
    let reads = AtomicU64::new(0);
    let key = entry_key();
    let read = || {
        shared(&in_flight, &key, async {
            tokio::task::yield_now().await;
            reads.fetch_add(1, Ordering::Relaxed);
            7
        })
    };
    assert_eq!(tokio::join!(read(), read(), read()), (7, 7, 7));
    assert_eq!(reads.load(Ordering::Relaxed), 1);
    assert!(in_flight.lock().is_empty());
    // A finished read is not remembered: the store does that.
    assert_eq!(read().await, 7);
    assert_eq!(reads.load(Ordering::Relaxed), 2);
}

#[tokio::test]
async fn a_cancelled_read_passes_to_the_next_caller() {
    let in_flight = InFlight::<u32>::default();
    let key = entry_key();
    let mut stuck = Box::pin(shared(&in_flight, &key, std::future::pending::<u32>()));
    assert!(futures::poll!(&mut stuck).is_pending());
    let mut waiting = Box::pin(shared(&in_flight, &key, async { 3 }));
    assert!(futures::poll!(&mut waiting).is_pending());
    assert_eq!(in_flight.lock().len(), 1);
    drop(stuck);
    assert_eq!(waiting.await, 3);
    assert!(in_flight.lock().is_empty());

    let mut stuck = Box::pin(shared(&in_flight, &key, std::future::pending::<u32>()));
    assert!(futures::poll!(&mut stuck).is_pending());
    drop(stuck);
    assert!(in_flight.lock().is_empty(), "a lone cancelled read is gone");
}

/// Writes `texts` as the column `body` of a Vortex file in `store`.
async fn write_file(store: &Arc<dyn ObjectStore>, texts: Vec<Option<&str>>) -> BuildInput {
    use vortex::array::stream::ArrayStreamAdapter;
    use vortex::file::WriteOptionsSessionExt;

    let schema = Arc::new(Schema::new(vec![Field::new("body", DataType::Utf8, true)]));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![Arc::new(arrow::array::StringArray::from(texts))],
    )
    .expect("batch");
    let session = VortexSession::default();
    let (dtype, chunk) = {
        let arrow = session.arrow();
        (
            arrow.from_arrow_schema(&schema).expect("dtype"),
            arrow.from_arrow_record_batch(batch, &schema),
        )
    };
    let mut bytes = Vec::new();
    session
        .write_options()
        .write(
            &mut bytes,
            ArrayStreamAdapter::new(dtype, futures::stream::iter([chunk])),
        )
        .await
        .expect("write the file");
    let path = Path::from("table/file.vortex");
    let size = bytes.len() as u64;
    store
        .put(&path, bytes.into())
        .await
        .expect("store the file");
    BuildInput {
        store: Arc::clone(store),
        path,
        name: "file.vortex".to_string(),
        bytes: size,
        column: Arc::from("body"),
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_build_stops_for_the_pool_the_column_and_a_closing_table() {
    let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
    let input = || write_file(&store, vec![Some("connection timeout"), None, Some("")]);
    let unbounded: Arc<dyn MemoryPool> = Arc::new(UnboundedMemoryPool::default());
    let open = || Arc::new(AtomicBool::new(false));

    let (run, row_count) = build_run(input().await, &unbounded, open())
        .await
        .expect("build a run");
    assert_eq!(row_count, 3);
    assert_ne!(run, Vec::<u8>::new());

    let full: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(1));
    assert!(matches!(
        build_run(input().await, &full, open()).await,
        Err(NoRun::Failed(_))
    ));
    assert_eq!(full.reserved(), 0, "a failed build returns its memory");
    assert!(matches!(
        build_run(input().await, &unbounded, Arc::new(AtomicBool::new(true))).await,
        Err(NoRun::Failed(_))
    ));
    let missing = BuildInput {
        column: Arc::from("absent"),
        ..input().await
    };
    assert!(matches!(
        build_run(missing, &unbounded, open()).await,
        Err(NoRun::Ineligible(_))
    ));
}
