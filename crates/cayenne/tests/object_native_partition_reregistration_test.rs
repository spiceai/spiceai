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

//! A partition this instance already writes, registered again (as a refresh
//! does when it opens a table for a held partition through the create path),
//! keeps its writer: the tables opened on it keep accepting writes through
//! later renewals of its lease.

use std::time::{Duration, Instant};

use cayenne::MetadataCatalog;

use crate::object_native_partition_writers_test::{EAST, Instance, LEASE, Location, served};

/// A writes `east`; a table opens on it (binding the write gate); A registers
/// `east` again. Through several renewals of `east`'s lease, the table's gate
/// still allows writes, A still writes `east`, and A's next write lands.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn registering_a_held_partition_again_keeps_its_open_tables_writable() {
    for local in [false, true] {
        let location = Location::new(local);
        let a = Instance::start(&location, "a", LEASE).await;
        a.create(&[EAST]).await;
        a.commit(EAST, &[1], None).await.expect("A writes east");
        let child = a.child(EAST).await;
        let table_gate = a.catalog.data_write_gate(&child).for_table();
        assert!(
            table_gate.allows(),
            "local={local}: the table opens writable"
        );

        a.register(EAST).await.expect("A registers east again");

        // A renewal comes every 200 ms; watch five of them.
        let deadline = Instant::now() + LEASE * 2;
        while Instant::now() < deadline {
            assert!(
                table_gate.allows(),
                "local={local}: a table opened before the registration stopped accepting writes"
            );
            assert!(a.writes(EAST), "local={local}: A stopped writing east");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        a.commit(EAST, &[2], None)
            .await
            .expect("A writes east again");
        assert_eq!(
            served(&location.committed().await, EAST).await.0,
            vec![1, 2],
            "local={local}: east holds both writes"
        );
    }
}
