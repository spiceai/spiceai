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

//! The protocol model's `partition-logs*` traces replayed through the
//! object-native catalog: several instances (each its own catalog, with its
//! requests through its own `FaultStore`) writing one dataset in the
//! partition-log shape under a writer lease per partition, as cluster
//! executors do. Each submodule replays one of the family's state machines and
//! states, at its top, which model actions map to which real operations, which
//! are collapsed into one, and which are not replayed and why. The trace files
//! are under `tests/traces/` (see its README for how they were generated).
//!
//! A trace of a positive run must replay with the code doing what the model
//! does after every action. A control trace (a run that removes a safeguard or
//! models the code before a fix) replays as the code refusing the step the
//! broken model allows: the replay checks, from storage alone, the guarantee
//! the control breaks, and the code must keep it.

use std::time::{Duration, Instant};

use crate::object_native_partition_writers_test::{
    DATASET, Instance, LOCATION, Location, WAIT, values,
};
use cayenne::metastore::object_native::{
    Access, LeaseSettings, NativeCatalogConfig, ObjectNativeCatalog,
};
use object_store::{ObjectStore, path::Path};
use object_store_sim::fault::FaultStore;
use std::sync::Arc;

mod creation;
mod registrations;
mod takeover_txn;

/// One line of a model driver's `TRACE_JSON` output.
#[derive(Debug, serde::Deserialize)]
pub(crate) struct Trace {
    pub(crate) run: String,
    #[serde(default)]
    pub(crate) kind: String,
    #[serde(default)]
    pub(crate) status: String,
    #[serde(default)]
    pub(crate) property: String,
    pub(crate) actions: Vec<String>,
}

impl Trace {
    /// What the replay reports a divergence under.
    pub(crate) fn label(&self) -> String {
        if self.kind == "walk" {
            format!("{} walk", self.run)
        } else {
            format!("{} {} '{}'", self.run, self.status, self.property)
        }
    }
}

pub(crate) fn traces(text: &str) -> Vec<Trace> {
    text.lines()
        .filter(|line| !line.trim().is_empty())
        .map(|line| serde_json::from_str(line).expect("driver JSON"))
        .collect()
}

/// The two partitions of the model, P (0) and Q (1), as partition values.
pub(crate) const PARTITIONS: [&str; 2] = [
    crate::object_native_partition_writers_test::EAST,
    crate::object_native_partition_writers_test::WEST,
];

/// Start instance `identity` with `config`'s log settings and checkpoint
/// cadence under a long writer lease, so no lease lapses or renewal acts
/// within a replay: every takeover is one the trace asks for.
pub(crate) async fn start(
    location: &Location,
    identity: &'static str,
    config: NativeCatalogConfig,
) -> Instance {
    let requests = Arc::new(FaultStore::new(Arc::clone(&location.objects)));
    let catalog = ObjectNativeCatalog::open_or_create_at_with_config(
        Arc::clone(&requests) as Arc<dyn ObjectStore>,
        Path::from(crate::common::LOCATION_CATALOG),
        LOCATION,
        NativeCatalogConfig {
            access: Access::Leased(LeaseSettings {
                duration: crate::object_native_partition_writers_test::LONG_LEASE,
                identity: Some(identity),
            }),
            ..config
        },
    )
    .await
    .expect("open the object-native catalog");
    cayenne::MetadataCatalog::init(&catalog)
        .await
        .expect("init");
    Instance { requests, catalog }
}

/// The partition key of model partition `p`.
pub(crate) fn partition(p: usize) -> Vec<String> {
    values(PARTITIONS[p])
}

/// Wait until `instance` holds a new request matching its armed rule, or
/// `task` finished: `Some(id)` for a held request.
pub(crate) async fn held_or_done<T>(
    instance: &Instance,
    after: Option<u64>,
    task: &tokio::task::JoinHandle<T>,
) -> Option<u64> {
    let deadline = Instant::now() + WAIT;
    loop {
        if let Some(id) = instance
            .requests
            .held_ids()
            .into_iter()
            .find(|id| after.is_none_or(|a| *id > a))
        {
            return Some(id);
        }
        if task.is_finished() {
            return None;
        }
        assert!(
            Instant::now() < deadline,
            "a request is held or the task finishes within {WAIT:?}"
        );
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
}

/// The dataset's parent table id, read from the location.
pub(crate) async fn parent(location: &Location) -> String {
    cayenne::MetadataCatalog::get_table(&location.committed().await, DATASET)
        .await
        .expect("the dataset")
        .table_id
}

/// The generation of the one partition writer lease under the dataset log
/// `log` that `identity` holds, read before the partition is registered.
pub(crate) async fn lease_held_by(location: &Location, log: &Path, identity: &str) -> u64 {
    use futures::TryStreamExt;
    use object_store::ObjectStoreExt;
    let leases: Vec<_> = location
        .objects
        .list(Some(&log.clone().join("partitions")))
        .try_collect::<Vec<_>>()
        .await
        .expect("list")
        .into_iter()
        .filter(|meta| meta.location.as_ref().ends_with("/leases/writer.json"))
        .collect();
    let mut held = Vec::new();
    for lease in leases {
        let bytes = location
            .objects
            .get(&lease.location)
            .await
            .expect("lease")
            .bytes()
            .await
            .expect("read lease");
        let record = object_store_occ::lease::LeaseRecord::parse(&bytes).expect("a lease record");
        if record.holder_identity == identity {
            held.push(record.generation);
        }
    }
    assert_eq!(
        held.len(),
        1,
        "{identity} holds one partition lease: {held:?}"
    );
    held[0]
}
