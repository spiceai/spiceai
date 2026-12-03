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

//! Integration tests for `object_store_occ` using AWS S3.
//!
//! These tests simulate distributed access by using multiple `ObjectState` instances
//! pointing to the same S3 bucket/prefix.
//!
//! Required environment variables:
//! - `AWS_S3_BUCKET`: S3 bucket name
//! - `AWS_S3_PREFIX`: Prefix within the bucket for test data
//!
//! AWS credentials are picked up from environment, profile, or instance metadata.
//! Point the tests at an S3-compatible store (for example rustfs or `MinIO`) with
//! `AWS_ENDPOINT` and `AWS_ALLOW_HTTP=true`.
//!
//! Without `AWS_S3_BUCKET` every test returns immediately, so the crate's unit tests can
//! run in CI without S3 credentials.

#![allow(clippy::expect_used)]

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use object_store::ObjectStore;
use object_store::ObjectStoreExt;
use object_store::UpdateVersion;
use object_store::aws::AmazonS3Builder;
use object_store_occ::{
    Attempt, Change, ConditionalWriteError, ConflictRetry, Expected, InsertResult, ObjectState,
    UpdateResult, conditional_put, probe_conditional_writes, retry_on_conflict,
};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
struct TestRecord {
    id: String,
    version: u64,
    data: String,
}

/// The store under test, or `None` when `AWS_S3_BUCKET` is unset and the test should skip.
fn create_store() -> Option<Arc<dyn ObjectStore>> {
    let Ok(bucket) = std::env::var("AWS_S3_BUCKET") else {
        eprintln!("AWS_S3_BUCKET is not set; skipping the S3 integration test");
        return None;
    };

    let store = AmazonS3Builder::from_env()
        .with_bucket_name(&bucket)
        .build()
        .expect("failed to build S3 store from environment");

    Some(Arc::new(store))
}

fn get_test_prefix() -> String {
    let base_prefix = std::env::var("AWS_S3_PREFIX").unwrap_or_default();
    // The tests run in parallel, and several can start within one millisecond.
    // A v7 UUID keeps the prefixes in time order and makes each one unique.
    let id = uuid::Uuid::now_v7();

    if base_prefix.is_empty() {
        format!("object_store_occ_test/{id}/")
    } else {
        let base = base_prefix.trim_end_matches('/');
        format!("{base}/object_store_occ_test/{id}/")
    }
}

#[tokio::test]
async fn test_concurrent_insert_conflict() {
    let Some(store) = create_store() else {
        return;
    };
    let prefix = get_test_prefix();

    // Two separate ObjectState instances simulating distributed writers
    let state1: ObjectState<TestRecord> =
        ObjectState::new(Arc::clone(&store)).with_prefix(format!("{prefix}records/"));
    let state2: ObjectState<TestRecord> =
        ObjectState::new(Arc::clone(&store)).with_prefix(format!("{prefix}records/"));

    let record = TestRecord {
        id: "item1".to_string(),
        version: 1,
        data: "initial".to_string(),
    };

    // First writer inserts successfully
    let result1 = state1
        .insert("item1", &record)
        .await
        .expect("insert failed");
    assert_eq!(result1, InsertResult::Ok);

    // Second writer tries to insert the same key - should get AlreadyExists
    let result2 = state2
        .insert("item1", &record)
        .await
        .expect("insert failed");
    assert_eq!(result2, InsertResult::AlreadyExists);
}

#[tokio::test]
async fn test_concurrent_update_conflict() {
    let Some(store) = create_store() else {
        return;
    };
    let prefix = get_test_prefix();

    let state1: ObjectState<TestRecord> =
        ObjectState::new(Arc::clone(&store)).with_prefix(format!("{prefix}records/"));
    let state2: ObjectState<TestRecord> =
        ObjectState::new(Arc::clone(&store)).with_prefix(format!("{prefix}records/"));

    let initial = TestRecord {
        id: "item1".to_string(),
        version: 1,
        data: "initial".to_string(),
    };

    // Insert initial record
    state1
        .insert("item1", &initial)
        .await
        .expect("insert failed");

    // Both writers read the same version
    let (_, version1) = state1
        .get_with_version("item1")
        .await
        .expect("get failed")
        .expect("item1 exists");
    let (_, version2) = state2
        .get_with_version("item1")
        .await
        .expect("get failed")
        .expect("item1 exists");

    // First writer updates successfully
    let update1 = TestRecord {
        id: "item1".to_string(),
        version: 2,
        data: "updated by writer 1".to_string(),
    };
    let result1 = state1
        .update_with_version("item1", &update1, version1)
        .await
        .expect("update failed");
    assert_eq!(result1, UpdateResult::Ok);

    // Second writer tries to update with stale ETag - should get Conflict
    let update2 = TestRecord {
        id: "item1".to_string(),
        version: 2,
        data: "updated by writer 2".to_string(),
    };
    let result2 = state2
        .update_with_version("item1", &update2, version2)
        .await
        .expect("update failed");

    match result2 {
        UpdateResult::Conflict { current } => {
            // Should see writer 1's update
            assert_eq!(current.version, 2);
            assert_eq!(current.data, "updated by writer 1");
        }
        other => panic!("expected Conflict, got {other:?}"),
    }
}

fn retry_policy() -> ConflictRetry {
    ConflictRetry {
        max_attempts: 64,
        ..ConflictRetry::default()
    }
}

/// Writes `data` through `modify`, creating the record or bumping its version.
async fn modify_record(state: &ObjectState<TestRecord>, key: &str, data: &str) -> u64 {
    state
        .modify(key, &retry_policy(), |current| {
            let version = current.map_or(0, |r| r.version) + 1;
            Ok::<_, std::convert::Infallible>(Change::Write(
                TestRecord {
                    id: key.to_string(),
                    version,
                    data: data.to_string(),
                },
                version,
            ))
        })
        .await
        .expect("modify failed")
}

#[tokio::test]
async fn test_modify_distributed() {
    let Some(store) = create_store() else {
        return;
    };
    let prefix = get_test_prefix();

    let state1: ObjectState<TestRecord> =
        ObjectState::new(Arc::clone(&store)).with_prefix(format!("{prefix}records/"));
    let state2: ObjectState<TestRecord> =
        ObjectState::new(Arc::clone(&store)).with_prefix(format!("{prefix}records/"));

    // First writer creates the record, the second updates it
    assert_eq!(modify_record(&state1, "item1", "from writer 1").await, 1);
    assert_eq!(modify_record(&state2, "item1", "from writer 2").await, 2);

    // Verify final state
    let final_record = state1.get("item1").await.expect("get failed");
    assert_eq!(
        final_record.map(|r| r.data),
        Some("from writer 2".to_string())
    );
}

#[tokio::test]
async fn test_refresh_sees_external_changes() {
    let Some(store) = create_store() else {
        return;
    };
    let prefix = get_test_prefix();

    let state1: ObjectState<TestRecord> =
        ObjectState::new(Arc::clone(&store)).with_prefix(format!("{prefix}records/"));
    let state2: ObjectState<TestRecord> =
        ObjectState::new(Arc::clone(&store)).with_prefix(format!("{prefix}records/"));

    // Writer 1 creates some records
    for i in 0..3 {
        let record = TestRecord {
            id: format!("item{i}"),
            version: 1,
            data: format!("data {i}"),
        };
        state1
            .insert(&format!("item{i}"), &record)
            .await
            .expect("insert failed");
    }

    // Writer 2 has empty cache
    assert!(state2.get_cached("item0").is_none());
    assert!(state2.get_cached("item1").is_none());
    assert!(state2.get_cached("item2").is_none());

    // After refresh, writer 2 sees all records
    state2.refresh().await.expect("refresh failed");

    assert!(state2.get_cached("item0").is_some());
    assert!(state2.get_cached("item1").is_some());
    assert!(state2.get_cached("item2").is_some());
}

#[tokio::test]
async fn test_list_keys_distributed() {
    let Some(store) = create_store() else {
        return;
    };
    let prefix = get_test_prefix();

    let state1: ObjectState<TestRecord> =
        ObjectState::new(Arc::clone(&store)).with_prefix(format!("{prefix}records/"));
    let state2: ObjectState<TestRecord> =
        ObjectState::new(Arc::clone(&store)).with_prefix(format!("{prefix}records/"));

    // Writer 1 creates some records
    for i in 0..3 {
        let record = TestRecord {
            id: format!("item{i}"),
            version: 1,
            data: format!("data {i}"),
        };
        state1
            .insert(&format!("key{i}"), &record)
            .await
            .expect("insert failed");
    }

    // Writer 2 can list all keys even without refresh
    let mut keys = state2.list_keys().await.expect("list_keys failed");
    keys.sort();
    assert_eq!(keys, vec!["key0", "key1", "key2"]);
}

#[tokio::test]
async fn test_sequential_updates_same_writer() {
    let Some(store) = create_store() else {
        return;
    };
    let prefix = get_test_prefix();

    let state: ObjectState<TestRecord> =
        ObjectState::new(Arc::clone(&store)).with_prefix(format!("{prefix}records/"));

    let mut record = TestRecord {
        id: "counter".to_string(),
        version: 0,
        data: "initial".to_string(),
    };

    // Insert initial
    state
        .insert("counter", &record)
        .await
        .expect("insert failed");

    // Sequential updates should all succeed
    for i in 1..=5 {
        let (_, version) = state
            .get_with_version("counter")
            .await
            .expect("get failed")
            .expect("counter exists");
        record.version = i;
        record.data = format!("update {i}");

        let result = state
            .update_with_version("counter", &record, version)
            .await
            .expect("update failed");
        assert_eq!(result, UpdateResult::Ok, "update {i} failed");
    }

    // Verify final state
    let final_record = state.get("counter").await.expect("get failed");
    assert_eq!(final_record.map(|r| r.version), Some(5));
}

#[tokio::test]
async fn test_update_after_external_modification() {
    let Some(store) = create_store() else {
        return;
    };
    let prefix = get_test_prefix();

    let state1: ObjectState<TestRecord> =
        ObjectState::new(Arc::clone(&store)).with_prefix(format!("{prefix}records/"));
    let state2: ObjectState<TestRecord> =
        ObjectState::new(Arc::clone(&store)).with_prefix(format!("{prefix}records/"));

    let initial = TestRecord {
        id: "item1".to_string(),
        version: 1,
        data: "initial".to_string(),
    };

    // Writer 1 creates the record and reads its version
    state1
        .insert("item1", &initial)
        .await
        .expect("insert failed");
    let (_, stale_version) = state1
        .get_with_version("item1")
        .await
        .expect("get failed")
        .expect("item1 exists");

    // Writer 2 modifies it
    assert_eq!(modify_record(&state2, "item1", "external update").await, 2);

    // Writer 1 tries to update with stale cache
    let stale_update = TestRecord {
        id: "item1".to_string(),
        version: 2,
        data: "stale update".to_string(),
    };
    let result = state1
        .update_with_version("item1", &stale_update, stale_version)
        .await
        .expect("update failed");

    // Should get conflict with the external update
    match result {
        UpdateResult::Conflict { current } => {
            assert_eq!(current.data, "external update");
        }
        other => panic!("expected Conflict, got {other:?}"),
    }

    // A change computed from a fresh read lands
    assert_eq!(
        modify_record(&state1, "item1", "retry after conflict").await,
        3
    );
}

#[tokio::test]
async fn test_concurrent_async_writers() {
    let Some(store) = create_store() else {
        return;
    };
    let prefix = get_test_prefix();

    // Create initial record
    let state: ObjectState<TestRecord> =
        ObjectState::new(Arc::clone(&store)).with_prefix(format!("{prefix}concurrent/"));

    let initial = TestRecord {
        id: "counter".to_string(),
        version: 0,
        data: "initial".to_string(),
    };
    state
        .insert("counter", &initial)
        .await
        .expect("insert failed");

    // Spawn two async writers that will race to update the same key
    let store1 = Arc::clone(&store);
    let store2 = Arc::clone(&store);
    let prefix1 = prefix.clone();
    let prefix2 = prefix.clone();

    let writer1 = tokio::spawn(async move {
        let state: ObjectState<TestRecord> =
            ObjectState::new(store1).with_prefix(format!("{prefix1}concurrent/"));

        let mut successes = 0;
        let mut conflicts = 0;

        for i in 1..=10 {
            // Fetch current state
            let (current, version) = state
                .get_with_version("counter")
                .await
                .expect("get failed")
                .expect("counter exists");

            let update = TestRecord {
                id: "counter".to_string(),
                version: current.version + 1,
                data: format!("writer1 update {i}"),
            };

            match state
                .update_with_version("counter", &update, version)
                .await
                .expect("update call failed")
            {
                UpdateResult::Ok => successes += 1,
                UpdateResult::Conflict { .. } => conflicts += 1,
                UpdateResult::NotFound => panic!("unexpected NotFound"),
            }

            // Small delay to interleave with other writer
            tokio::time::sleep(tokio::time::Duration::from_millis(10)).await;
        }

        (successes, conflicts)
    });

    let writer2 = tokio::spawn(async move {
        let state: ObjectState<TestRecord> =
            ObjectState::new(store2).with_prefix(format!("{prefix2}concurrent/"));

        let mut successes = 0;
        let mut conflicts = 0;

        for i in 1..=10 {
            // Fetch current state
            let (current, version) = state
                .get_with_version("counter")
                .await
                .expect("get failed")
                .expect("counter exists");

            let update = TestRecord {
                id: "counter".to_string(),
                version: current.version + 1,
                data: format!("writer2 update {i}"),
            };

            match state
                .update_with_version("counter", &update, version)
                .await
                .expect("update call failed")
            {
                UpdateResult::Ok => successes += 1,
                UpdateResult::Conflict { .. } => conflicts += 1,
                UpdateResult::NotFound => panic!("unexpected NotFound"),
            }

            // Small delay to interleave with other writer
            tokio::time::sleep(tokio::time::Duration::from_millis(10)).await;
        }

        (successes, conflicts)
    });

    let (result1, result2) = tokio::join!(writer1, writer2);
    let (successes1, conflicts1) = result1.expect("writer1 panicked");
    let (successes2, conflicts2) = result2.expect("writer2 panicked");

    // Both writers attempted 10 updates each
    assert_eq!(successes1 + conflicts1, 10);
    assert_eq!(successes2 + conflicts2, 10);

    // At least some updates should have succeeded from each writer
    // (unless extremely unlucky timing)
    println!("Writer1: {successes1} successes, {conflicts1} conflicts");
    println!("Writer2: {successes2} successes, {conflicts2} conflicts");

    // Total successful updates should equal final version
    let final_state = state.get("counter").await.expect("final get failed");
    let final_version = final_state.map_or(0, |r| r.version);

    // The final version should equal total successful updates
    assert_eq!(
        final_version,
        u64::try_from(successes1 + successes2).expect("overflow")
    );

    // We should have seen at least some conflicts (concurrent access)
    // This isn't guaranteed but is highly likely with the timing
    println!("Final version: {final_version}");
    println!("Total conflicts: {}", conflicts1 + conflicts2);
}

async fn write_with_retry(
    store: Arc<dyn ObjectStore>,
    prefix: String,
    writer_name: &str,
    target_increments: u32,
) -> u32 {
    let state: ObjectState<TestRecord> =
        ObjectState::new(store).with_prefix(format!("{prefix}retry/"));

    let total_attempts = std::sync::atomic::AtomicU32::new(0);
    for increment in 1..=target_increments {
        state
            .modify("counter", &retry_policy(), |current| {
                total_attempts.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                let current = current.expect("counter exists");
                Ok::<_, std::convert::Infallible>(Change::Write(
                    TestRecord {
                        id: "counter".to_string(),
                        version: current.version + 1,
                        data: format!("{writer_name} increment {increment}"),
                    },
                    (),
                ))
            })
            .await
            .expect("increment lands within the retry budget");
    }

    let total_attempts = total_attempts.into_inner();
    println!("{writer_name}: {target_increments} increments in {total_attempts} attempts");
    total_attempts
}

#[tokio::test]
async fn test_concurrent_async_writers_with_retry() {
    let Some(store) = create_store() else {
        return;
    };
    let prefix = get_test_prefix();

    // Create initial record
    let state: ObjectState<TestRecord> =
        ObjectState::new(Arc::clone(&store)).with_prefix(format!("{prefix}retry/"));

    let initial = TestRecord {
        id: "counter".to_string(),
        version: 0,
        data: "initial".to_string(),
    };
    state
        .insert("counter", &initial)
        .await
        .expect("insert failed");

    let store1 = Arc::clone(&store);
    let store2 = Arc::clone(&store);
    let prefix1 = prefix.clone();
    let prefix2 = prefix.clone();

    let writer1 =
        tokio::spawn(async move { write_with_retry(store1, prefix1, "Writer1", 5).await });

    let writer2 =
        tokio::spawn(async move { write_with_retry(store2, prefix2, "Writer2", 5).await });

    let (attempts1, attempts2) = tokio::join!(writer1, writer2);
    let attempts1 = attempts1.expect("writer1 panicked");
    let attempts2 = attempts2.expect("writer2 panicked");

    // Each writer successfully incremented 5 times
    // Final version should be 10 (5 + 5)
    let final_state = state.get("counter").await.expect("final get failed");
    let final_version = final_state.map_or(0, |r| r.version);

    assert_eq!(final_version, 10, "Expected 10 total increments");

    // Total attempts should be >= 10 (at least 10 successes needed)
    // and likely > 10 due to conflicts
    println!("Total attempts: {}", attempts1 + attempts2);
    assert!(
        attempts1 + attempts2 >= 10,
        "Should have at least 10 total attempts"
    );
}

/// Tests that an update fails with `Conflict` when an external process modifies the object
/// between our `get_with_version()` and `update_with_version()` calls.
/// This verifies S3's conditional write mechanism (If-Match headers) at the protocol level.
#[tokio::test]
async fn test_update_races_with_external_write() {
    let Some(store) = create_store() else {
        return;
    };
    let prefix = get_test_prefix();

    let state: ObjectState<TestRecord> =
        ObjectState::new(Arc::clone(&store)).with_prefix(format!("{prefix}race/"));

    let initial = TestRecord {
        id: "item".to_string(),
        version: 1,
        data: "initial".to_string(),
    };

    // Insert and read its version
    state.insert("item", &initial).await.expect("insert failed");
    let (_, version) = state
        .get_with_version("item")
        .await
        .expect("get failed")
        .expect("item exists");

    // External write directly to S3 (simulates another process bypassing ObjectState)
    let path = object_store::path::Path::from(format!("{prefix}race/item.json"));
    let external_record = TestRecord {
        id: "item".to_string(),
        version: 99,
        data: "external modification".to_string(),
    };
    let payload = serde_json::to_vec(&external_record).expect("serialize failed");
    store
        .put(&path, payload.into())
        .await
        .expect("external put failed");

    // Our update should fail with Conflict (ETag mismatch from external write)
    let our_update = TestRecord {
        id: "item".to_string(),
        version: 2,
        data: "our update".to_string(),
    };
    let result = state
        .update_with_version("item", &our_update, version)
        .await
        .expect("update call failed");

    match result {
        UpdateResult::Conflict { current } => {
            assert_eq!(current.version, 99, "Should see external modification");
            assert_eq!(current.data, "external modification");
        }
        other => panic!("Expected Conflict due to external write, got {other:?}"),
    }
}

/// The store must enforce both kinds of conditional write; state stored on it relies on that.
#[tokio::test]
async fn test_probe_reports_conditional_writes_enforced() {
    let Some(store) = create_store() else {
        return;
    };
    let prefix = object_store::path::Path::from(get_test_prefix());

    let support = probe_conditional_writes(store.as_ref(), &prefix).await;
    assert!(
        support.is_enforced(),
        "the store under test must enforce If-None-Match and If-Match: {support:?}"
    );
}

/// `conditional_put` refuses a duplicate create and an update at a stale version, and never
/// overwrites the winner.
#[tokio::test]
async fn test_conditional_put_conflicts_on_the_wire() {
    let Some(store) = create_store() else {
        return;
    };
    let path = object_store::path::Path::from(format!("{}conditional/doc.json", get_test_prefix()));

    let first = conditional_put(store.as_ref(), &path, "v1".into(), &Expected::Absent)
        .await
        .expect("first create lands");
    let duplicate = conditional_put(store.as_ref(), &path, "dup".into(), &Expected::Absent)
        .await
        .expect_err("duplicate create must conflict");
    assert!(
        matches!(duplicate, ConditionalWriteError::Conflict { .. }),
        "{duplicate:?}"
    );

    let v1 = Expected::at_version(UpdateVersion::from(first)).expect("S3 returns an ETag");
    conditional_put(store.as_ref(), &path, "v2".into(), &v1)
        .await
        .expect("update at the current version lands");
    let stale = conditional_put(store.as_ref(), &path, "stale".into(), &v1)
        .await
        .expect_err("update at a stale version must conflict");
    assert!(
        matches!(stale, ConditionalWriteError::Conflict { .. }),
        "{stale:?}"
    );

    let body = store
        .get(&path)
        .await
        .expect("get")
        .bytes()
        .await
        .expect("body");
    assert_eq!(&body[..], b"v2", "the losing writes must not have landed");
}

/// The counter [`concurrent_increments`] writes.
/// `applied[w]` counts writer `w`'s increments that have landed, so a writer
/// whose response was lost can tell from its next read whether its write applied.
#[derive(Debug, Default, Serialize, Deserialize)]
struct Counter {
    value: u64,
    applied: Vec<u64>,
}

/// Concurrent writers incrementing one counter through `retry_on_conflict` lose
/// no increment and apply none twice against a real S3-compatible store.
/// `fault::concurrent_increments_resolve_lost_and_retried_writes` drives the same
/// writers through injected lost responses and retried conflicts.
#[tokio::test]
async fn test_retry_on_conflict_loses_no_concurrent_increment() {
    let Some(store) = create_store() else {
        return;
    };
    let path = object_store::path::Path::from(format!("{}counter/doc.json", get_test_prefix()));
    let outcomes = concurrent_increments(store, &path, INCREMENT_WRITERS).await;
    eprintln!("{outcomes:?}");
}

/// Concurrent writers the real-store test runs.
pub(crate) const INCREMENT_WRITERS: usize = 8;
/// Increments each writer makes.
pub(crate) const INCREMENTS_PER_WRITER: u64 = 5;
/// Writes per increment whose outcome may be unknown before an increment gives
/// up and reports the store's error.
pub(crate) const UNCERTAIN_BUDGET: usize = 3;

/// What [`concurrent_increments`] saw on its way to the exact counter.
#[derive(Debug, Default, PartialEq, Eq)]
pub(crate) struct IncrementOutcomes {
    /// Writes that failed with an unknown outcome ([`ConditionalWriteError::Store`]).
    pub(crate) uncertain: usize,
    /// Increments found already applied after their write had an unknown outcome.
    pub(crate) own_after_unknown: usize,
    /// Increments found already applied after their write was reported as a conflict.
    pub(crate) own_after_conflict: usize,
}

/// Runs `writers` concurrent writers, each making [`INCREMENTS_PER_WRITER`]
/// increments of the counter at `path` through `retry_on_conflict`, then
/// asserts that every increment landed exactly once.
///
/// A conditional write whose connection drops after the request went out may or
/// may not have landed, and the object store client does not retry it. One the
/// store applied but answered with a 5xx is retried, and the retry reports a
/// conflict. Re-reading the object resolves either only because the counter
/// records each writer's applied increments: each attempt reads it first and
/// stops when its own increment is already there, the way a `CommitReceipt`
/// resolves an uncertain WAL commit. Only then does it write again.
pub(crate) async fn concurrent_increments(
    store: Arc<dyn ObjectStore>,
    path: &object_store::path::Path,
    writers: usize,
) -> IncrementOutcomes {
    let increments_per_writer = INCREMENTS_PER_WRITER;
    let uncertain_budget = UNCERTAIN_BUDGET;
    let policy = ConflictRetry {
        max_attempts: 64,
        ..ConflictRetry::default()
    };
    let uncertain_total = Arc::new(AtomicUsize::new(0));
    let own_after_unknown = Arc::new(AtomicUsize::new(0));
    let own_after_conflict = Arc::new(AtomicUsize::new(0));

    let mut tasks = Vec::new();
    for writer in 0..writers {
        let store = Arc::clone(&store);
        let path = path.clone();
        let policy = policy.clone();
        let uncertain_total = Arc::clone(&uncertain_total);
        let own_after_unknown = Arc::clone(&own_after_unknown);
        let own_after_conflict = Arc::clone(&own_after_conflict);
        tasks.push(tokio::spawn(async move {
            for increment in 1..=increments_per_writer {
                let uncertain = AtomicUsize::new(0);
                // How this increment's previous write ended: 0 none, 1 conflict,
                // 2 unknown outcome.
                let previous = AtomicUsize::new(0);
                retry_on_conflict(&policy, || async {
                    let (mut counter, expected) = match store.get(&path).await {
                        Ok(result) => {
                            let version = UpdateVersion {
                                e_tag: result.meta.e_tag.clone(),
                                version: result.meta.version.clone(),
                            };
                            let bytes = result.bytes().await.map_err(|e| e.to_string())?;
                            let counter: Counter =
                                serde_json::from_slice(&bytes).map_err(|e| e.to_string())?;
                            let expected = Expected::at_version(version)
                                .ok_or_else(|| "no ETag".to_string())?;
                            (counter, expected)
                        }
                        Err(object_store::Error::NotFound { .. }) => {
                            (Counter::default(), Expected::Absent)
                        }
                        Err(e) => return Err(e.to_string()),
                    };
                    counter.applied.resize(writers, 0);
                    if counter.applied[writer] >= increment {
                        // An earlier attempt landed although it looked lost.
                        match previous.load(Ordering::Relaxed) {
                            1 => own_after_conflict.fetch_add(1, Ordering::Relaxed),
                            _ => own_after_unknown.fetch_add(1, Ordering::Relaxed),
                        };
                        return Ok(Attempt::Done(()));
                    }
                    counter.value += 1;
                    counter.applied[writer] = increment;
                    let payload = serde_json::to_vec(&counter).map_err(|e| e.to_string())?;
                    match conditional_put(store.as_ref(), &path, payload.into(), &expected).await
                    {
                        Ok(_) => Ok(Attempt::Done(())),
                        Err(err) if err.is_conflict() => {
                            previous.store(1, Ordering::Relaxed);
                            Ok(Attempt::Conflict)
                        }
                        // Whether a write that failed this way landed is unknown;
                        // the next attempt's read settles it.
                        Err(err @ ConditionalWriteError::Store { .. })
                            if uncertain.fetch_add(1, Ordering::Relaxed) < uncertain_budget =>
                        {
                            uncertain_total.fetch_add(1, Ordering::Relaxed);
                            previous.store(2, Ordering::Relaxed);
                            eprintln!("writer {writer} increment {increment}: outcome unknown, re-reading: {err}");
                            Ok(Attempt::Conflict)
                        }
                        Err(err) => Err(err.to_string()),
                    }
                })
                .await
                .expect("increment lands within the retry budget");
            }
        }));
    }
    for task in tasks {
        task.await.expect("writer task");
    }

    let body = store
        .get(path)
        .await
        .expect("get")
        .bytes()
        .await
        .expect("body");
    let counter: Counter = serde_json::from_slice(&body).expect("counter");
    assert_eq!(
        counter.applied,
        vec![increments_per_writer; writers],
        "every writer's increments must all land"
    );
    assert_eq!(
        counter.value,
        increments_per_writer * u64::try_from(writers).expect("fits"),
        "every increment must survive concurrent writers, and none may apply twice"
    );
    IncrementOutcomes {
        uncertain: uncertain_total.load(Ordering::Relaxed),
        own_after_unknown: own_after_unknown.load(Ordering::Relaxed),
        own_after_conflict: own_after_conflict.load(Ordering::Relaxed),
    }
}
