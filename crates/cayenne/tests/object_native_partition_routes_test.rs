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

//! Which partition logs and child tables an instance finds by name. An
//! instance opens a partition log another instance writes as soon as its head
//! exists, and the instance creating the partition commits the child table
//! only after it creates that head. An instance that opened the log in
//! between finds the child table once it is committed: as a replica, and when
//! the partition is assigned to it.

use std::sync::Arc;

use cayenne::MetadataCatalog;
use object_store::ObjectStoreExt;
use object_store::path::Path;
use object_store_sim::Op;
use object_store_sim::fault::Fault;

use crate::object_native_partition_writers_test::{
    DATASET, EAST, Instance, LEASE, LONG_LEASE, Location, WAIT, WEST, position_key, served, values,
    wait_for,
};

fn is_partition_head(path: &Path) -> bool {
    path.as_ref().contains("/partitions/") && path.as_ref().ends_with("/head")
}

/// Resolve partition `value`'s child table on `catalog` the way the
/// partitioned table discovers it: by its current name, then its legacy one.
async fn child_by_name(
    catalog: &cayenne::metastore::object_native::ObjectNativeCatalog,
    value: &str,
) -> cayenne::CatalogResult<String> {
    let [current, legacy] =
        cayenne::partition_naming::partition_child_candidate_names(DATASET, &values(value));
    match catalog.get_table(&current).await {
        Ok(table) => Ok(table.table_id),
        Err(cayenne::CatalogError::TableNotFound { .. }) => {
            catalog.get_table(&legacy).await.map(|table| table.table_id)
        }
        Err(error) => Err(error),
    }
}

/// The objects A and B share, and A, which opened `east`'s log before B
/// committed its child table. B creates `east`: its registration commits, then
/// its log's head, and B's next write of that head (which takes the log and
/// then commits its child table) is held in flight. A, assigned `west`, opens
/// `east`'s log in that window, so it holds the log with no child table. Then
/// B finishes and commits rows 1, 2 and 3 to `east`.
async fn a_opens_east_before_its_child_table(local: bool) -> (Location, Instance) {
    let location = Location::new(local);
    let a = Instance::start(&location, "a", LONG_LEASE).await;
    a.create_empty().await;
    let b = Arc::new(Instance::start(&location, "b", LONG_LEASE).await);
    b.hold(&[EAST]).await.expect("B holds east");

    b.requests.arm(Op::Cas, is_partition_head, Fault::Hold);
    let register = tokio::spawn({
        let b = Arc::clone(&b);
        async move { b.register(EAST).await }
    });
    let held = tokio::time::timeout(WAIT, b.requests.wait_held(None))
        .await
        .expect("B writes east's head after creating it");
    let east_log = location.partition_log(EAST).await;
    location
        .objects
        .head(&east_log.join("head"))
        .await
        .expect("east's head exists while B's write is held");

    // A opens every registered partition's log as it takes `west`.
    a.hold(&[WEST]).await.expect("A holds west");
    a.register(WEST).await.expect("A registers west");
    assert!(
        a.catalog
            .partition_writer_watch(DATASET, &values(EAST))
            .is_some(),
        "local={local}: A opened east's log while B's write was held"
    );

    b.release(held).await;
    register.await.expect("B's task").expect("B registers east");
    b.commit(EAST, &[1, 2, 3], None)
        .await
        .expect("B writes east");
    (location, a)
}

/// A, which opened `east`'s log before its child table was committed, finds
/// the child table by name as a replica, and serves its rows.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_replica_finds_a_child_table_committed_after_it_opened_the_partition_log() {
    for local in [false, true] {
        let (_location, a) = a_opens_east_before_its_child_table(local).await;
        let found = child_by_name(&a.catalog, EAST).await;
        assert!(
            found.is_ok(),
            "local={local}: A finds east's child table as a replica: {found:?}"
        );
        assert_eq!(
            served(&a.catalog, EAST).await.0,
            vec![1, 2, 3],
            "local={local}: A serves east's rows"
        );
    }
}

/// `east`, whose log A opened before its child table was committed, is
/// assigned to A, which takes it over. Before anything looks the child table up,
/// A records `east`'s source position, which goes to the log that holds the
/// child table by its name. Then A finds the child table by name, as the
/// partitioned table discovers the partitions it holds, its write to `east` is
/// accepted, and `east`'s log holds every row and the position.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_partition_taken_over_after_its_log_opened_without_its_child_table_is_written() {
    for local in [false, true] {
        let (location, a) = a_opens_east_before_its_child_table(local).await;
        a.hold(&[EAST, WEST]).await.expect("A takes east over");
        assert!(a.writes(EAST), "local={local}: A writes east");
        a.catalog
            .set_sidecar_value(&position_key(EAST), Some(b"lsn-a".to_vec()))
            .await
            .expect("A records east's position");
        let found = child_by_name(&a.catalog, EAST).await;
        assert!(
            found.is_ok(),
            "local={local}: A finds east's child table once it holds east: {found:?}"
        );
        a.commit(EAST, &[4], None)
            .await
            .expect("A's write to east is accepted");
        assert_eq!(
            served(&a.catalog, EAST).await,
            (vec![1, 2, 3, 4], Some("lsn-a".to_string())),
            "local={local}: A serves every row of east, and its position"
        );
        assert_eq!(
            served(&location.committed().await, EAST).await,
            (vec![1, 2, 3, 4], Some("lsn-a".to_string())),
            "local={local}: east's log holds every row, and its position"
        );
    }
}

/// B stops after creating `east`'s log's head and before committing its child
/// table: its write of the head never lands. A opened `east`'s log in between,
/// and `east` is then assigned to A, which takes it over and creates the child
/// table the log lacks; A's write to `east` is accepted, and `east`'s log holds
/// exactly A's rows.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_partition_whose_creator_stopped_before_its_child_table_is_completed_by_its_new_owner() {
    for local in [false, true] {
        let location = Location::new(local);
        let a = Instance::start(&location, "a", LONG_LEASE).await;
        a.create_empty().await;
        let b = Arc::new(Instance::start(&location, "b", LONG_LEASE).await);
        b.hold(&[EAST]).await.expect("B holds east");
        b.requests.arm(Op::Cas, is_partition_head, Fault::Hold);
        let register = tokio::spawn({
            let b = Arc::clone(&b);
            async move { b.register(EAST).await }
        });
        tokio::time::timeout(WAIT, b.requests.wait_held(None))
            .await
            .expect("B writes east's head after creating it");
        a.hold(&[WEST]).await.expect("A holds west");
        assert!(
            a.catalog
                .partition_writer_watch(DATASET, &values(EAST))
                .is_some(),
            "local={local}: A opened east's log while B's write was held"
        );
        // B stops: its held write is never sent.
        register.abort();

        a.hold(&[EAST, WEST]).await.expect("A takes east over");
        assert!(a.writes(EAST), "local={local}: A writes east");
        let found = child_by_name(&a.catalog, EAST).await;
        assert!(
            found.is_ok(),
            "local={local}: A has east's child table once it holds east: {found:?}"
        );
        a.commit(EAST, &[4], None)
            .await
            .expect("A's write to east is accepted");
        assert_eq!(
            served(&location.committed().await, EAST).await.0,
            vec![4],
            "local={local}: east's log holds A's rows"
        );
    }
}

/// As above, B stops between `east`'s head and its child table, after A opened
/// the log. `east` is assigned to A, whose takeover at the assignment fails
/// (its read of the partition's lease fails once), so the assignment leaves
/// `east` held but written by no one here. A later renewal of `east`'s lease
/// takes it over. The first lookup of `east`'s child table then finds it,
/// created by A, and A's write to `east` lands.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_partition_taken_over_at_a_renewal_gets_the_child_table_its_creator_never_committed() {
    for local in [false, true] {
        let location = Location::new(local);
        let a = Instance::start(&location, "a", LEASE).await;
        a.create_empty().await;
        let b = Arc::new(Instance::start(&location, "b", LONG_LEASE).await);
        b.hold(&[EAST]).await.expect("B holds east");
        b.requests.arm(Op::Cas, is_partition_head, Fault::Hold);
        let register = tokio::spawn({
            let b = Arc::clone(&b);
            async move { b.register(EAST).await }
        });
        tokio::time::timeout(WAIT, b.requests.wait_held(None))
            .await
            .expect("B writes east's head after creating it");
        a.hold(&[WEST]).await.expect("A holds west");
        // B stops: its held write is never sent.
        register.abort();

        let east_lease = location.partition_log(EAST).await.join("leases");
        a.requests.arm(
            Op::Get,
            move |path: &Path| path.as_ref().starts_with(east_lease.as_ref()),
            Fault::Fail,
        );
        a.hold(&[EAST, WEST])
            .await
            .expect("an assignment whose takeover fails is no error");
        assert!(
            !a.writes(EAST),
            "local={local}: A's takeover of east at the assignment failed"
        );
        wait_for(WAIT, "a renewal takes east over", || a.writes(EAST)).await;
        let found = child_by_name(&a.catalog, EAST).await;
        assert!(
            found.is_ok(),
            "local={local}: A has east's child table once a renewal took east over: {found:?}"
        );
        a.commit(EAST, &[4], None)
            .await
            .expect("A's write to east is accepted");
        assert_eq!(
            served(&location.committed().await, EAST).await.0,
            vec![4],
            "local={local}: east's log holds A's rows"
        );
    }
}
