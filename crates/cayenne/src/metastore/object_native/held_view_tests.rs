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

//! A one-change scope's task is served its held change through the dataset's
//! state lease, and no other task ever is: not through the lease, not through
//! the published states a read takes without it, buffered or committed. The
//! scope tasks hold the lease across a yield and are cancelled at seeded
//! random points, so a cancellation regularly lands while the lease is held
//! and its drop has to put the state back.

use super::ObjectNativeCatalog;
use super::new_dataset_folder;
use crate::catalog::MetadataCatalog;
use crate::metadata::{CreateTableOptions, InlinedData, VortexConfig};
use object_store::{ObjectStore, memory::InMemory, path::Path};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

const TABLE: &str = "held";

fn inline_row(table_id: &str) -> InlinedData {
    InlinedData {
        inlined_id: String::new(),
        table_id: table_id.to_string(),
        partition_key: None,
        data_ipc: vec![1, 2, 3],
        encoding: crate::inline_payload::Encoding::ArrowIpc,
        record_count: 1,
        sequence_number: 0,
        created_at: String::new(),
    }
}

/// Seeded `splitmix64`.
fn next_random(state: &mut u64) -> u64 {
    *state = state.wrapping_add(0x9E37_79B9_7F4A_7C15);
    let mut z = *state;
    z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    z ^ (z >> 31)
}

/// The inline rows of `table_id` in the state the dataset's lease serves the
/// current task.
async fn leased_inline_rows(catalog: &ObjectNativeCatalog, table_id: &str) -> usize {
    let domain = catalog.for_table(table_id);
    let lease = domain.inner.take().await;
    lease
        .reader
        .state
        .tables
        .get(table_id)
        .map_or(0, |table| table.inlined_data.len())
}

/// A catalog whose one table holds one committed inline row.
async fn catalog_with_one_row() -> (Arc<ObjectNativeCatalog>, String) {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let catalog = Arc::new(
        ObjectNativeCatalog::create(store, Path::from("state/cayenne/v1/catalog"))
            .await
            .expect("create the catalog"),
    );
    let data_url = format!(
        "s3://bucket/{}/{}/data",
        catalog.datasets_prefix(),
        new_dataset_folder(TABLE)
    );
    let table_id = catalog
        .create_table(CreateTableOptions {
            table_name: TABLE.to_string(),
            schema: Arc::new(arrow_schema::Schema::new(vec![arrow_schema::Field::new(
                "id",
                arrow_schema::DataType::Int64,
                false,
            )])),
            primary_key: vec![],
            on_conflict: None,
            base_path: data_url,
            partition_column: None,
            vortex_config: VortexConfig::default(),
        })
        .await
        .expect("create the table");
    catalog
        .commit_inlined_mutation(
            &table_id,
            vec![],
            vec![],
            vec![inline_row(&table_id)],
            1,
            vec![],
        )
        .await
        .expect("commit the first row");
    catalog
        .commit_pending_for(&table_id)
        .await
        .expect("commit the first row");
    assert_eq!(leased_inline_rows(&catalog, &table_id).await, 1);
    (catalog, table_id)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn no_task_outside_a_scope_is_served_its_held_change() {
    let seed: u64 = std::env::var("HELD_VIEW_SEED")
        .ok()
        .and_then(|seed| seed.parse().ok())
        .unwrap_or_else(|| {
            u64::try_from(
                std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .expect("clock after epoch")
                    .as_nanos()
                    % u128::from(u64::MAX),
            )
            .expect("fits")
        });
    let iterations: u64 = std::env::var("HELD_VIEW_ITERATIONS")
        .ok()
        .and_then(|n| n.parse().ok())
        .unwrap_or(300);
    eprintln!("HELD_VIEW_SEED={seed} HELD_VIEW_ITERATIONS={iterations}");

    let (catalog, table_id) = catalog_with_one_row().await;

    let stop = Arc::new(AtomicBool::new(false));
    let observed = Arc::new(AtomicU64::new(0));
    let observers: Vec<_> = (0..4)
        .map(|_| {
            let catalog = Arc::clone(&catalog);
            let table_id = table_id.clone();
            let stop = Arc::clone(&stop);
            let observed = Arc::clone(&observed);
            tokio::spawn(async move {
                let mut held_rows = Vec::new();
                while !stop.load(Ordering::Acquire) {
                    let leased = leased_inline_rows(&catalog, &table_id).await;
                    let buffered =
                        crate::catalog::read_buffered(catalog.get_inlined_data_stats(&table_id))
                            .await
                            .expect("buffered read")
                            .record_count;
                    let committed = catalog
                        .get_inlined_data_stats(&table_id)
                        .await
                        .expect("committed read")
                        .record_count;
                    let published = catalog
                        .for_table(&table_id)
                        .inner
                        .published_buffered()
                        .map_or(1, |state| {
                            state
                                .state
                                .tables
                                .get(&table_id)
                                .map_or(0, |table| table.inlined_data.len())
                        });
                    observed.fetch_add(1, Ordering::Relaxed);
                    if (leased, buffered, committed, published) != (1, 1, 1, 1) {
                        held_rows.push((leased, buffered, committed, published));
                    }
                    tokio::task::yield_now().await;
                }
                held_rows
            })
        })
        .collect();

    let mut random = seed;
    let served_to_scope = Arc::new(AtomicU64::new(0));
    let holding = Arc::new(AtomicBool::new(false));
    let mut cancelled_holding = 0_u64;
    for _ in 0..iterations {
        let scope = tokio::spawn({
            let catalog = Arc::clone(&catalog);
            let table_id = table_id.clone();
            let served = Arc::clone(&served_to_scope);
            let holding = Arc::clone(&holding);
            async move {
                let (result, _after, _held) = crate::catalog::with_one_change_commits(async {
                    catalog
                        .commit_inlined_mutation(
                            &table_id,
                            vec![],
                            vec![],
                            vec![inline_row(&table_id)],
                            2,
                            vec![],
                        )
                        .await
                        .expect("hold the second row");
                    loop {
                        let domain = catalog.for_table(&table_id);
                        let lease = domain.inner.take().await;
                        let rows = lease
                            .reader
                            .state
                            .tables
                            .get(&table_id)
                            .map_or(0, |table| table.inlined_data.len());
                        assert_eq!(rows, 2, "the scope reads its own held row");
                        served.fetch_add(1, Ordering::Relaxed);
                        holding.store(true, Ordering::Release);
                        tokio::task::yield_now().await;
                        holding.store(false, Ordering::Release);
                        drop(lease);
                        tokio::task::yield_now().await;
                    }
                })
                .await;
                result
            }
        });
        let delay = next_random(&mut random) % 2_000;
        tokio::time::sleep(std::time::Duration::from_micros(delay)).await;
        if holding.load(Ordering::Acquire) {
            cancelled_holding += 1;
        }
        scope.abort();
        let ended = scope.await;
        assert!(
            ended
                .as_ref()
                .is_err_and(tokio::task::JoinError::is_cancelled),
            "the scope task ends only by its cancellation: {ended:?} (seed {seed})"
        );
        holding.store(false, Ordering::Release);
    }
    stop.store(true, Ordering::Release);
    let mut held_rows = Vec::new();
    for observer in observers {
        held_rows.extend(observer.await.expect("observer task"));
    }
    let observed = observed.load(Ordering::Relaxed);
    let served = served_to_scope.load(Ordering::Relaxed);
    eprintln!(
        "seed {seed}: {iterations} scopes, {cancelled_holding} cancelled while holding the lease, {served} scope reads of the held row, {observed} observer reads, {} saw a held row: {:?}",
        held_rows.len(),
        held_rows.iter().take(10).collect::<Vec<_>>()
    );
    assert!(
        held_rows.is_empty(),
        "observers saw a held row (leased, buffered, committed, published): {held_rows:?} (seed {seed})"
    );
    assert!(
        served > 0 && observed > 0 && cancelled_holding > 0,
        "the run cancelled scopes holding the lease while observers read (seed {seed})"
    );
    assert_eq!(
        leased_inline_rows(&catalog, &table_id).await,
        1,
        "no held row reached the log"
    );
    // The log still takes a change once the scopes are gone.
    catalog
        .commit_inlined_mutation(
            &table_id,
            vec![],
            vec![],
            vec![inline_row(&table_id)],
            3,
            vec![],
        )
        .await
        .expect("commit after the cancellations");
    catalog
        .commit_pending_for(&table_id)
        .await
        .expect("commit after the cancellations");
    assert_eq!(leased_inline_rows(&catalog, &table_id).await, 2);
}

/// Hold a second row in a one-change scope, run `between` outside it, then
/// hand the held row over against the revision read before it was held.
async fn hold_then_commit<F: std::future::Future<Output = ()>>(
    catalog: &Arc<ObjectNativeCatalog>,
    table_id: &str,
    between: F,
) -> crate::catalog::CatalogResult<bool> {
    let base = catalog
        .table_change_revision(table_id)
        .await
        .expect("the object-native catalog holds changes back");
    let ((), after, held) = crate::catalog::with_one_change_commits(async {
        catalog
            .commit_inlined_mutation(
                table_id,
                vec![],
                vec![],
                vec![inline_row(table_id)],
                2,
                vec![],
            )
            .await
            .expect("hold the second row");
        assert_eq!(
            leased_inline_rows(catalog, table_id).await,
            2,
            "the scope reads its held row"
        );
        assert_eq!(
            crate::catalog::read_buffered(catalog.get_inlined_data_stats(table_id))
                .await
                .expect("the scope's buffered read")
                .record_count,
            2,
            "the scope's catalog reads see its held row"
        );
    })
    .await;
    between.await;
    after
        .commit_held(catalog.as_ref(), table_id, base, &held)
        .await
}

/// A sequence reservation between the hold and the commit moves the state
/// the scope's view was built on but changes no row: the view is made again
/// and the held row commits.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_held_change_commits_over_a_sequence_reservation() {
    let (catalog, table_id) = catalog_with_one_row().await;
    let committed = hold_then_commit(&catalog, &table_id, async {
        catalog
            .reserve_sequence_numbers(&table_id, 1_000)
            .await
            .expect("reserve sequence numbers");
    })
    .await;
    assert!(matches!(committed, Ok(true)), "{committed:?}");
    assert_eq!(leased_inline_rows(&catalog, &table_id).await, 2);
    assert_eq!(
        catalog
            .get_inlined_data_stats(&table_id)
            .await
            .expect("committed read")
            .record_count,
        2
    );
}

/// A change to the table's rows between the hold and the commit makes the
/// held change stale: nothing of it is applied or committed, the caller is
/// told (`Ok(false)`, which an UPDATE reports as a write conflict), and the
/// log goes on taking changes.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_held_change_over_a_changed_table_commits_nothing() {
    let (catalog, table_id) = catalog_with_one_row().await;
    let committed = hold_then_commit(&catalog, &table_id, async {
        catalog
            .commit_inlined_mutation(
                &table_id,
                vec![],
                vec![],
                vec![inline_row(&table_id)],
                3,
                vec![],
            )
            .await
            .expect("another writer's row");
        catalog
            .commit_pending_for(&table_id)
            .await
            .expect("commit another writer's row");
    })
    .await;
    assert!(matches!(committed, Ok(false)), "{committed:?}");
    assert_eq!(
        leased_inline_rows(&catalog, &table_id).await,
        2,
        "the first row and the other writer's"
    );
    catalog
        .commit_inlined_mutation(
            &table_id,
            vec![],
            vec![],
            vec![inline_row(&table_id)],
            4,
            vec![],
        )
        .await
        .expect("a later row");
    catalog
        .commit_pending_for(&table_id)
        .await
        .expect("commit a later row");
    assert_eq!(leased_inline_rows(&catalog, &table_id).await, 3);
}

/// Two writes of one scope that rewrite the same inline row: the second is
/// refused, since it was built on the state its scope's first rewrite
/// replaces, and nothing of either reaches the log.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_scope_that_rewrites_one_inline_row_twice_is_refused() {
    let (catalog, table_id) = catalog_with_one_row().await;
    let stored = catalog
        .get_inlined_data(&table_id)
        .await
        .expect("read the stored row");
    assert_eq!(stored.len(), 1);
    let rewrite = || {
        let mut row = stored[0].clone();
        row.data_ipc = vec![4, 5, 6];
        row
    };
    let (second, _after, held) = crate::catalog::with_one_change_commits(async {
        catalog
            .commit_inlined_mutation(&table_id, vec![rewrite()], vec![], vec![], 0, vec![])
            .await
            .expect("hold the first rewrite");
        catalog
            .commit_inlined_mutation(&table_id, vec![rewrite()], vec![], vec![], 0, vec![])
            .await
    })
    .await;
    let error = second.expect_err("the second rewrite of the row is refused");
    assert!(
        error.to_string().contains(&format!(
            "two writes of one statement rewrote inline row {}",
            stored[0].inlined_id
        )),
        "{error}"
    );
    drop(held);
    assert_eq!(
        catalog
            .get_inlined_data(&table_id)
            .await
            .expect("read the stored row")[0]
            .data_ipc,
        stored[0].data_ipc,
        "nothing reached the log"
    );
}
