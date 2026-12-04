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

//! Several instances writing one dataset, one partition log each, under a
//! writer lease per partition: the instance a partition is assigned to
//! ([`ObjectNativeCatalog::hold_partitions`]) takes it over at once, the
//! previous writer is fenced at its next commit and steps down at its next
//! renewal, and every other partition keeps its writer undisturbed. Each test
//! runs on an in-memory store and on a local directory.

use std::sync::Arc;
use std::time::{Duration, Instant};

use arrow::array::Int64Array;
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use cayenne::MetadataCatalog;
use cayenne::metadata::{CreateTableOptions, InlinedData, PartitionMetadata, VortexConfig};
use cayenne::metastore::object_native::{
    Access, LeaseSettings, NativeCatalogConfig, ObjectNativeCatalog, OverwriteCommit,
};
use cayenne_metastore_actions::proto::LogShape;
use futures::TryStreamExt;
use object_store::memory::InMemory;
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt};
use object_store_sim::Op;
use object_store_sim::fault::{Fault, FaultStore};
use tracing::instrument::WithSubscriber;

pub(crate) const LOCATION: &str = "s3://bucket/state/cayenne/v1";
pub(crate) const DATASET: &str = "orders";
pub(crate) const DATA: &str = "s3://bucket/state/cayenne/v1/datasets/orders/data";
/// Short, so a renewal comes every 200ms.
pub(crate) const LEASE: Duration = Duration::from_millis(600);
/// Long, so a test that passes within it waited for no lapse.
pub(crate) const LONG_LEASE: Duration = Duration::from_secs(60);
pub(crate) const EAST: &str = "east";
pub(crate) const WEST: &str = "west";
pub(crate) const WAIT: Duration = Duration::from_secs(30);

pub(crate) fn options(name: &str, partitioned: bool) -> CreateTableOptions {
    CreateTableOptions {
        table_name: name.into(),
        schema: Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)])),
        primary_key: vec![],
        on_conflict: None,
        base_path: DATA.into(),
        partition_column: partitioned.then(|| "region".into()),
        vortex_config: VortexConfig::default(),
    }
}

pub(crate) fn values(value: &str) -> Vec<String> {
    vec![value.to_string()]
}

pub(crate) fn child_name(value: &str) -> String {
    cayenne::partition_naming::partition_child_candidate_names(DATASET, &values(value))[0].clone()
}

/// The source position key of a partition's child table.
pub(crate) fn position_key(value: &str) -> String {
    format!("pg/{}", child_name(value))
}

/// The objects every instance shares: in memory, or in a local directory.
pub(crate) struct Location {
    _directory: tempfile::TempDir,
    pub(crate) objects: Arc<dyn ObjectStore>,
}

impl Location {
    pub(crate) fn new(local: bool) -> Self {
        let directory = tempfile::tempdir().expect("directory");
        let objects: Arc<dyn ObjectStore> = if local {
            Arc::new(
                object_store_occ::LocalConditionalPut::new_durable(directory.path())
                    .expect("local store"),
            )
        } else {
            Arc::new(InMemory::new())
        };
        Self {
            _directory: directory,
            objects,
        }
    }

    /// A catalog that reads every log without taking anything over, for
    /// what is committed, read straight from the location.
    pub(crate) async fn committed(&self) -> ObjectNativeCatalog {
        ObjectNativeCatalog::open_or_create_at_with_config(
            Arc::clone(&self.objects),
            Path::from(crate::common::LOCATION_CATALOG),
            LOCATION,
            NativeCatalogConfig {
                access: Access::Replica,
                ..NativeCatalogConfig::default()
            },
        )
        .await
        .expect("open a replica")
    }

    /// The prefix of partition `value`'s log.
    pub(crate) async fn partition_log(&self, value: &str) -> Path {
        self.committed()
            .await
            .partition_log(DATASET, &values(value))
            .expect("the partition is registered")
    }

    pub(crate) async fn lease(&self, value: &str) -> object_store_occ::lease::LeaseRecord {
        let path = self
            .partition_log(value)
            .await
            .join("leases")
            .join("writer.json");
        let bytes = self
            .objects
            .get(&path)
            .await
            .expect("lease stored")
            .bytes()
            .await
            .expect("read lease");
        object_store_occ::lease::LeaseRecord::parse(&bytes).expect("a lease record")
    }
}

/// One instance: its own identity, and its requests through its own
/// `FaultStore`, whose log shows what it sent.
pub(crate) struct Instance {
    pub(crate) requests: Arc<FaultStore>,
    pub(crate) catalog: Arc<ObjectNativeCatalog>,
}

impl Instance {
    pub(crate) async fn start(
        location: &Location,
        identity: &'static str,
        lease: Duration,
    ) -> Self {
        Self::start_with_log(
            location,
            identity,
            lease,
            object_store_occ::headlog::HeadLogConfig::default(),
        )
        .await
    }

    pub(crate) async fn start_with_log(
        location: &Location,
        identity: &'static str,
        lease: Duration,
        log: object_store_occ::headlog::HeadLogConfig,
    ) -> Self {
        let requests = Arc::new(FaultStore::new(Arc::clone(&location.objects)));
        let catalog = ObjectNativeCatalog::open_or_create_at_with_config(
            Arc::clone(&requests) as Arc<dyn ObjectStore>,
            Path::from(crate::common::LOCATION_CATALOG),
            LOCATION,
            NativeCatalogConfig {
                log,
                access: Access::Leased(LeaseSettings {
                    duration: lease,
                    identity: Some(identity),
                }),
                ..NativeCatalogConfig::default()
            },
        )
        .await
        .expect("open the object-native catalog");
        catalog.init().await.expect("init");
        Self {
            requests,
            catalog: Arc::new(catalog),
        }
    }

    /// Create the dataset in the partition-log shape and register `east` and
    /// `west`; this instance holds the partitions `held`.
    pub(crate) async fn create(&self, held: &[&str]) {
        let parent = self
            .catalog
            .create_table_with_log_shape(options(DATASET, true), LogShape::Partition)
            .await
            .expect("create the dataset");
        self.hold(held).await.expect("hold before registration");
        for value in [EAST, WEST] {
            self.catalog
                .add_partition(PartitionMetadata::new_composite(
                    parent.clone(),
                    vec!["region".into()],
                    values(value),
                    DATA.into(),
                    false,
                ))
                .await
                .expect("register the partition");
        }
    }

    /// Create the dataset in the partition-log shape with no partition.
    pub(crate) async fn create_empty(&self) {
        self.catalog
            .create_table_with_log_shape(options(DATASET, true), LogShape::Partition)
            .await
            .expect("create the dataset");
    }

    /// Register partition `value`, as the write that first adds a row to it
    /// does on the instance it is assigned to.
    pub(crate) async fn register(&self, value: &str) -> cayenne::CatalogResult<String> {
        let parent = self.catalog.get_table(DATASET).await?.table_id;
        self.catalog
            .add_partition(PartitionMetadata::new_composite(
                parent,
                vec!["region".into()],
                values(value),
                DATA.into(),
                false,
            ))
            .await
    }

    /// Hold this instance's next conditional write of the dataset log's head
    /// in flight, and return its request once it is sent by `sending`.
    pub(crate) async fn hold_dataset_head_write<F>(
        &self,
        head: &Path,
        sending: F,
    ) -> (u64, tokio::task::JoinHandle<F::Output>)
    where
        F: std::future::Future + Send + 'static,
        F::Output: Send + 'static,
    {
        let head = head.clone();
        self.requests
            .arm(Op::Cas, move |path: &Path| path == &head, Fault::Hold);
        let task = tokio::spawn(sending);
        let id = tokio::time::timeout(Duration::from_secs(30), self.requests.wait_held(None))
            .await
            .expect("the dataset log head write is sent");
        (id, task)
    }

    /// Send the held request `id` now and give its sender the answer.
    pub(crate) async fn release(&self, id: u64) {
        self.requests.clear_rules();
        let _ = self.requests.deliver(id).await;
        self.requests.respond(id).expect("release the response");
    }

    pub(crate) async fn hold(&self, held: &[&str]) -> cayenne::CatalogResult<()> {
        let held: Vec<Vec<String>> = held.iter().map(|value| values(value)).collect();
        self.catalog.hold_partitions(DATASET, &held).await
    }

    pub(crate) async fn child(&self, value: &str) -> String {
        self.catalog
            .get_table(&child_name(value))
            .await
            .expect("the partition's child table")
            .table_id
    }

    /// Commit rows `ids` to partition `value`, with source position
    /// `position` in the same record when given.
    pub(crate) async fn commit(
        &self,
        value: &str,
        ids: &[i64],
        position: Option<&str>,
    ) -> cayenne::CatalogResult<()> {
        let child = self.child(value).await;
        cayenne::catalog::with_deferred_commits(async {
            self.stage(&child, value, ids, position).await?;
            self.catalog.commit_pending_for(&child).await
        })
        .await
    }

    /// Stage rows and a position without committing them.
    pub(crate) async fn stage(
        &self,
        child: &str,
        value: &str,
        ids: &[i64],
        position: Option<&str>,
    ) -> cayenne::CatalogResult<()> {
        let sequence = self.catalog.reserve_sequence_numbers(child, 1).await?;
        self.catalog
            .add_inlined_data(data(child, ids, sequence))
            .await?;
        if let Some(position) = position {
            self.catalog
                .set_sidecar_value(&position_key(value), Some(position.as_bytes().to_vec()))
                .await?;
        }
        Ok(())
    }

    /// Replace `east`'s rows with `east` and `west`'s with `west` in one
    /// write across both partition logs, which commits through a transaction.
    pub(crate) async fn overwrite(&self, east: &[i64], west: &[i64]) -> cayenne::CatalogResult<()> {
        let (east_id, west_id) = (self.child(EAST).await, self.child(WEST).await);
        let east_seq = self.catalog.reserve_sequence_numbers(&east_id, 1).await?;
        let west_seq = self.catalog.reserve_sequence_numbers(&west_id, 1).await?;
        let east_rows = data(&east_id, east, east_seq);
        let west_rows = data(&west_id, west, west_seq);
        let east_snapshot = uuid::Uuid::now_v7().to_string();
        let west_snapshot = uuid::Uuid::now_v7().to_string();
        self.catalog
            .commit_overwrites(&[
                OverwriteCommit {
                    table_id: &east_id,
                    new_snapshot_id: &east_snapshot,
                    inlined: Some(&east_rows),
                    delete_files: &[],
                    files: None,
                },
                OverwriteCommit {
                    table_id: &west_id,
                    new_snapshot_id: &west_snapshot,
                    inlined: Some(&west_rows),
                    delete_files: &[],
                    files: None,
                },
            ])
            .await
    }

    /// Start an overwrite of both partitions with its decision held in
    /// flight: it returns once both partitions hold the write prepared.
    pub(crate) async fn overwrite_until_decision(
        self: &Arc<Self>,
        east: &'static [i64],
        west: &'static [i64],
    ) -> (u64, tokio::task::JoinHandle<cayenne::CatalogResult<()>>) {
        self.requests.arm(Op::Create, is_decision, Fault::Hold);
        let write = tokio::spawn(
            {
                let instance = Arc::clone(self);
                async move { instance.overwrite(east, west).await }
            }
            .with_current_subscriber(),
        );
        let decision = tokio::time::timeout(WAIT, self.requests.wait_held(None))
            .await
            .expect("the decision is sent");
        (decision, write)
    }

    pub(crate) fn writes(&self, value: &str) -> bool {
        self.catalog
            .partition_writer_watch(DATASET, &values(value))
            .is_some_and(|watch| *watch.borrow())
    }

    /// Conditional writes of the head at `head`: `(accepted, refused)`.
    pub(crate) fn head_writes(&self, head: &Path) -> (usize, usize) {
        let log = self.requests.log();
        let cas = log
            .iter()
            .filter(|request| request.op == Op::Cas && &request.path == head);
        let refused = cas
            .clone()
            .filter(|request| request.result.is_err())
            .count();
        (cas.count() - refused, refused)
    }
}

pub(crate) fn data(table: &str, ids: &[i64], sequence: i64) -> InlinedData {
    let schema = options("unused", false).schema;
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![Arc::new(Int64Array::from(ids.to_vec()))],
    )
    .expect("batch");
    let mut ipc = Vec::new();
    {
        let mut writer =
            arrow::ipc::writer::StreamWriter::try_new(&mut ipc, &schema).expect("writer");
        writer.write(&batch).expect("write IPC");
        writer.finish().expect("finish IPC");
    }
    InlinedData {
        inlined_id: uuid::Uuid::now_v7().to_string(),
        table_id: table.into(),
        partition_key: None,
        data_ipc: ipc,
        record_count: i64::try_from(ids.len()).expect("row count"),
        sequence_number: sequence,
        created_at: String::new(),
    }
}

/// The rows of partition `value` and its source position, as `catalog` serves
/// them, sorted.
pub(crate) async fn served(
    catalog: &ObjectNativeCatalog,
    value: &str,
) -> (Vec<i64>, Option<String>) {
    let child = catalog
        .get_table(&child_name(value))
        .await
        .expect("the partition's child table")
        .table_id;
    catalog.follow_commits(&child, 0).await.expect("follow");
    let mut rows = Vec::new();
    for entry in catalog.get_inlined_data(&child).await.expect("rows") {
        for batch in
            arrow::ipc::reader::StreamReader::try_new(std::io::Cursor::new(entry.data_ipc), None)
                .expect("IPC")
        {
            rows.extend(
                batch
                    .expect("batch")
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .expect("id")
                    .values()
                    .iter()
                    .copied(),
            );
        }
    }
    rows.sort_unstable();
    let position = catalog
        .sidecar_value(&position_key(value))
        .await
        .expect("position")
        .map(|bytes| String::from_utf8(bytes).expect("text position"));
    (rows, position)
}

pub(crate) async fn wait_for(limit: Duration, what: &str, mut condition: impl FnMut() -> bool) {
    let deadline = Instant::now() + limit;
    while !condition() {
        assert!(Instant::now() < deadline, "{what} within {limit:?}");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

pub(crate) fn is_decision(path: &Path) -> bool {
    path.as_ref().ends_with("/decision")
}

/// The transactions partition `value`'s log holds prepared and unresolved.
pub(crate) async fn prepared(location: &Location, value: &str) -> usize {
    log_state(location, location.partition_log(value).await)
        .await
        .prepared
        .len()
}

pub(crate) fn fenced(error: &cayenne::CatalogError) -> bool {
    let text = error.to_string();
    text.contains("is now written by another instance") && text.contains("Fenced")
}

/// A holds `east` and B `west`; C is assigned `east` and takes it over at
/// once while A's lease is live. A's next commit to `east` is refused at
/// publication and changes nothing; B commits `west` throughout without one
/// conditional write of its head refused; each partition ends with exactly
/// the rows its writers were told were saved.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn two_instances_write_different_partitions_and_a_takeover_fences_only_its_former_writer() {
    for local in [false, true] {
        let location = Location::new(local);
        let a = Instance::start(&location, "a", LONG_LEASE).await;
        a.create(&[EAST]).await;
        let b = Arc::new(Instance::start(&location, "b", LONG_LEASE).await);
        b.hold(&[WEST]).await.expect("B holds west");
        assert!(a.writes(EAST) && !a.writes(WEST), "A writes east only");
        assert!(b.writes(WEST) && !b.writes(EAST), "B writes west only");
        a.commit(EAST, &[1, 2], None).await.expect("A writes east");
        b.commit(WEST, &[100], None).await.expect("B writes west");

        // B keeps committing west while C takes east over.
        let west_head = location.partition_log(WEST).await.join("head");
        let (go, ready) = tokio::sync::oneshot::channel::<()>();
        let writer = tokio::spawn({
            let b = Arc::clone(&b);
            async move {
                let mut acknowledged = vec![100];
                let mut go = Some(ready);
                for id in 101..=130 {
                    b.commit(WEST, &[id], None)
                        .await
                        .expect("B keeps writing west");
                    acknowledged.push(id);
                    if id == 105
                        && let Some(go) = go.take()
                    {
                        go.await.expect("C starts");
                    }
                }
                acknowledged
            }
        });
        let c = Instance::start(&location, "c", LONG_LEASE).await;
        go.send(()).expect("B waits");
        let started = Instant::now();
        c.hold(&[EAST]).await.expect("C takes east over");
        assert!(
            started.elapsed() < LONG_LEASE / 4,
            "C waited for no lapse: {:?}",
            started.elapsed()
        );
        let refused = a
            .commit(EAST, &[3], None)
            .await
            .expect_err("A's next commit to east is fenced");
        assert!(fenced(&refused), "{refused}");
        assert!(c.writes(EAST), "C writes east");
        assert_eq!(
            served(&a.catalog, EAST).await.0,
            vec![1, 2],
            "A shows no change"
        );
        c.commit(EAST, &[4], None).await.expect("C writes east");
        let acknowledged = writer.await.expect("B's writer");

        let (accepted, lost) = b.head_writes(&west_head);
        assert_eq!(lost, 0, "B lost no conditional write of west's head");
        assert!(accepted >= acknowledged.len(), "{accepted} head commits");
        let committed = location.committed().await;
        assert_eq!(served(&committed, EAST).await.0, vec![1, 2, 4]);
        assert_eq!(served(&committed, WEST).await.0, acknowledged);
        let lease = location.lease(EAST).await;
        assert_eq!(lease.holder_identity, "c");
        let head = object_store_occ::headlog::head_generation(
            location.objects.as_ref(),
            &location.partition_log(EAST).await,
        )
        .await
        .expect("read the head")
        .expect("a head");
        assert_eq!(
            lease.generation, head,
            "the head is at the lease's generation"
        );
    }
}

/// A writer whose partition another instance took over stops sending data
/// writes at its next renewal, without trying to commit first.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_fenced_partition_writer_closes_its_gate_at_its_next_renewal() {
    for local in [false, true] {
        let location = Location::new(local);
        let a = Instance::start(&location, "a", LEASE).await;
        a.create(&[EAST]).await;
        a.commit(EAST, &[1], None).await.expect("A writes east");
        let c = Instance::start(&location, "c", LEASE).await;
        // Several renewals pass with A writing east and C not assigned it.
        tokio::time::sleep(LEASE).await;
        assert!(a.writes(EAST) && !c.writes(EAST));
        c.hold(&[EAST]).await.expect("C takes east over");
        assert!(c.writes(EAST));
        wait_for(LEASE, "A stops writing east", || !a.writes(EAST)).await;
        // It stays stopped, and C writes on.
        tokio::time::sleep(LEASE).await;
        assert!(!a.writes(EAST) && c.writes(EAST));
        c.commit(EAST, &[2], None).await.expect("C writes east");
        assert_eq!(served(&a.catalog, EAST).await.0, vec![1, 2], "A follows C");
    }
}

/// The instance a partition is reassigned to resumes it from exactly what
/// the previous writer committed: its rows and the source position in its
/// log. What the previous writer accepted but had not committed never appears.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_reassigned_partition_resumes_its_committed_state() {
    for local in [false, true] {
        let location = Location::new(local);
        let a = Instance::start(&location, "a", LONG_LEASE).await;
        a.create(&[EAST]).await;
        // C opens before A commits, so its view of east is behind.
        let c = Instance::start(&location, "c", LONG_LEASE).await;
        a.commit(EAST, &[1, 2], Some("lsn-2"))
            .await
            .expect("A writes east");
        a.commit(EAST, &[3], Some("lsn-3"))
            .await
            .expect("A writes east");
        // Accepted and not committed: never acknowledged to the source.
        let child = a.child(EAST).await;
        cayenne::catalog::with_deferred_commits(a.stage(&child, EAST, &[4], Some("lsn-4")))
            .await
            .expect("A stages east");

        c.hold(&[EAST]).await.expect("C takes east over");
        assert_eq!(
            served(&c.catalog, EAST).await,
            (vec![1, 2, 3], Some("lsn-3".to_string()))
        );
        let refused = a
            .catalog
            .commit_pending_for(&child)
            .await
            .expect_err("A's staged change is fenced");
        assert!(fenced(&refused), "{refused}");
        // The position is the partition log's own.
        let log = location.partition_log(EAST).await;
        let state = log_state(&location, log).await;
        assert_eq!(
            state
                .positions
                .get(&(position_key(EAST), String::new()))
                .map(Vec::as_slice),
            Some(b"lsn-3".as_slice())
        );
        c.commit(EAST, &[5], Some("lsn-5"))
            .await
            .expect("C writes east");
        assert_eq!(
            served(&location.committed().await, EAST).await,
            (vec![1, 2, 3, 5], Some("lsn-5".to_string()))
        );
    }
}

/// An instance no longer assigned a partition hands it back at a commit
/// boundary: what it accepted commits, its lease is released, and it stops
/// writing. The instance assigned it next takes it over at once, with a lease
/// that would take a minute to lapse.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn handing_back_a_partition_releases_its_lease_and_another_instance_takes_it_without_waiting_for_lapse()
 {
    for local in [false, true] {
        let location = Location::new(local);
        let a = Instance::start(&location, "a", LONG_LEASE).await;
        a.create(&[EAST]).await;
        a.commit(EAST, &[1], None).await.expect("A writes east");
        let child = a.child(EAST).await;
        cayenne::catalog::with_deferred_commits(a.stage(&child, EAST, &[2], None))
            .await
            .expect("A stages east");

        a.hold(&[]).await.expect("A hands east back");
        assert!(!a.writes(EAST), "A stops writing east");
        let released = location.lease(EAST).await;
        assert_eq!(
            (
                released.holder_identity.as_str(),
                released.lease_duration_ms
            ),
            ("a", 0),
            "A released its lease"
        );
        assert_eq!(
            served(&location.committed().await, EAST).await.0,
            vec![1, 2],
            "what A accepted committed"
        );

        let c = Instance::start(&location, "c", LONG_LEASE).await;
        let started = Instant::now();
        c.hold(&[EAST]).await.expect("C takes east");
        c.commit(EAST, &[3], None).await.expect("C writes east");
        assert!(
            started.elapsed() < LONG_LEASE / 4,
            "C waited {:?}",
            started.elapsed()
        );
        let refused = a
            .commit(EAST, &[9], None)
            .await
            .expect_err("A no longer writes east");
        assert!(
            refused
                .to_string()
                .contains("written by another Spice instance"),
            "{refused}"
        );
        assert_eq!(
            served(&location.committed().await, EAST).await.0,
            vec![1, 2, 3]
        );
    }
}

/// An instance never takes a partition it is not assigned, even once the
/// lease of the instance writing it lapses, and balancing never moves one.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_unassigned_instance_never_takes_a_partition_over() {
    for local in [false, true] {
        let location = Location::new(local);
        let a = Instance::start(&location, "a", LEASE).await;
        a.create(&[EAST, WEST]).await;
        let b = Instance::start(&location, "b", LEASE).await;
        // B writes nothing while A, writing both, would be over its share.
        tokio::time::sleep(LEASE * 4).await;
        assert!(a.writes(EAST) && a.writes(WEST), "A keeps both");
        assert!(!b.writes(EAST) && !b.writes(WEST), "B takes neither");
        // A stops; its leases lapse; B still takes neither.
        drop(a);
        tokio::time::sleep(LEASE * 4).await;
        assert!(!b.writes(EAST) && !b.writes(WEST), "B takes neither");
        let partition_writes: Vec<String> = b
            .requests
            .log()
            .into_iter()
            .filter(|request| {
                request.path.as_ref().contains("/partitions/")
                    && !matches!(
                        request.op,
                        Op::Get | Op::GetConditional | Op::Head | Op::List
                    )
            })
            .map(|request| format!("{:?} {}", request.op, request.path))
            .collect();
        assert_eq!(partition_writes, Vec::<String>::new());
        assert_eq!(location.lease(EAST).await.holder_identity, "a");
    }
}

/// A partition registered while no instance was assigned it has no log yet.
/// An instance it is not assigned to, or a replica, leaves it so; the
/// instance it is assigned to creates it, empty, and writes it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_registered_partition_without_a_log_is_created_by_the_instance_it_is_assigned_to() {
    for local in [false, true] {
        let location = Location::new(local);
        let a = Instance::start(&location, "a", LONG_LEASE).await;
        a.create(&[]).await;
        let b = Instance::start(&location, "b", LONG_LEASE).await;
        let committed = location.committed().await;
        let log = committed
            .partition_log(DATASET, &values(WEST))
            .expect("registered");
        let heads = || async {
            location
                .objects
                .list(Some(&log))
                .try_collect::<Vec<_>>()
                .await
                .expect("list")
                .into_iter()
                .filter(|meta| meta.location.as_ref().ends_with("/head"))
                .count()
        };
        assert_eq!(heads().await, 0, "no instance created west's log");
        let refused = a
            .catalog
            .create_table(options(&child_name(WEST), false))
            .await
            .expect_err("A is not assigned west");
        assert_eq!(
            refused.to_string(),
            "Invalid operation: Dataset 'orders' (cayenne) partition region='west' is not assigned to this executor, so this executor does not write it; the executor it is assigned to creates and writes it."
        );
        assert_eq!(heads().await, 0, "the refusal created nothing");

        b.hold(&[WEST]).await.expect("B holds west");
        assert_eq!(heads().await, 1, "B created west's log");
        assert!(b.writes(WEST));
        assert_eq!(served(&b.catalog, WEST).await.0, Vec::<i64>::new());
        b.commit(WEST, &[7], Some("lsn-7"))
            .await
            .expect("B writes west");
        assert_eq!(
            served(&location.committed().await, WEST).await,
            (vec![7], Some("lsn-7".to_string()))
        );
    }
}

/// A dataset one of whose partitions takes a table name another dataset in
/// the location already has cannot load; every other dataset still opens.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_dataset_whose_partition_name_is_taken_fails_alone() {
    for local in [false, true] {
        let location = Location::new(local);
        let taken = child_name(EAST);
        // The location holds a dataset named as `east`'s child table would be.
        let standalone_id = {
            let catalog = Instance::start(&location, "a", LONG_LEASE).await.catalog;
            let id = catalog
                .create_table(options(&taken, false))
                .await
                .expect("standalone");
            let sequence = catalog
                .reserve_sequence_numbers(&id, 1)
                .await
                .expect("sequence");
            catalog
                .add_inlined_data(data(&id, &[99], sequence))
                .await
                .expect("standalone rows");
            catalog.release_writer_leases().await;
            id
        };
        // A partitioned `orders` written elsewhere, whose folder is then
        // registered in this location.
        let elsewhere = Location::new(false);
        let writer = Instance::start(&elsewhere, "a", LONG_LEASE).await;
        writer.create(&[EAST]).await;
        let folder = elsewhere
            .committed()
            .await
            .dataset_log(DATASET)
            .expect("dataset log");
        for meta in elsewhere
            .objects
            .list(Some(&folder))
            .try_collect::<Vec<_>>()
            .await
            .expect("list")
        {
            let bytes = elsewhere
                .objects
                .get(&meta.location)
                .await
                .expect("get")
                .bytes()
                .await
                .expect("bytes");
            location
                .objects
                .put(&meta.location, bytes.into())
                .await
                .expect("copy");
        }
        register(&location, &folder).await;

        let catalog = Instance::start(&location, "a", LONG_LEASE).await.catalog;
        let refused = catalog
            .create_table_with_log_shape(options(DATASET, true), LogShape::Partition)
            .await
            .expect_err("orders cannot load");
        assert_eq!(
            refused.to_string(),
            format!(
                "Invalid operation: Dataset 'orders' (cayenne) cannot load, because the table name '{taken}' of one of its partitions is already used by another dataset in the same state location, so its partitions would not be found. Drop the dataset '{taken}', then restart Spice."
            )
        );
        assert_eq!(
            catalog
                .create_table(options(&taken, false))
                .await
                .expect("the standalone dataset opens"),
            standalone_id
        );
        let rows = catalog
            .get_inlined_data(&standalone_id)
            .await
            .expect("standalone rows");
        assert_eq!(rows.iter().map(|r| r.record_count).sum::<i64>(), 1);
    }
}

/// Name `folder` (`…/datasets/<folder>`) as dataset `orders` in the
/// location's registry, as its writer does when it creates the dataset.
async fn register(location: &Location, folder: &Path) {
    // A registry entry: a marker byte, then the dataset's copies. This mirrors
    // the registry's persistent contract rather than the crate's own encoder.
    #[derive(Clone, PartialEq, prost::Message)]
    struct RegisteredDataset {
        #[prost(message, repeated, tag = "1")]
        copies: Vec<RegisteredCopy>,
    }
    #[derive(Clone, PartialEq, prost::Message)]
    struct RegisteredCopy {
        #[prost(string, tag = "1")]
        folder: String,
        #[prost(bytes = "vec", tag = "2")]
        definition: Vec<u8>,
    }
    use cayenne_metastore_actions::{Action, Kind, Record, proto};
    use object_store_occ::headlog::{HeadLogConfig, Outcome, Reader, Writer};
    use prost::Message;
    let folder = folder
        .as_ref()
        .rsplit_once("/datasets/")
        .expect("a dataset folder")
        .1
        .to_string();
    let prefix = Path::from(crate::common::LOCATION_CATALOG);
    let (reader, _) = Reader::open(Arc::clone(&location.objects), prefix.clone())
        .await
        .expect("registry head");
    let before = reader.state().head.commit;
    let mut writer = Writer::take_over(
        Arc::clone(&location.objects),
        prefix,
        HeadLogConfig::default(),
        reader.state().head.lease + 1,
    )
    .await
    .expect("take the registry over");
    let mut entry = vec![0xFF_u8];
    entry.extend(
        RegisteredDataset {
            copies: vec![RegisteredCopy {
                folder,
                definition: Vec::new(),
            }],
        }
        .encode_to_vec(),
    );
    let record = Record {
        committed_unix_ms: 0,
        actions: vec![Action::new(Kind::AdvanceSourcePosition(
            proto::AdvanceSourcePosition {
                source: "cayenne:datasets".into(),
                partition: DATASET.into(),
                position: entry,
                clear: false,
            },
        ))],
    };
    let attempt = writer
        .prepare_group(vec![record.encode_to_vec().into()])
        .await
        .expect("prepare");
    assert_eq!(
        writer.commit(&attempt).await.expect("register"),
        Outcome::Accepted { commit: before + 1 }
    );
}

/// The state of the log at `prefix`, replayed from storage alone.
pub(crate) async fn log_state(
    location: &Location,
    prefix: Path,
) -> cayenne_metastore_actions::DatasetState {
    use prost::Message;
    let (_, opened) =
        object_store_occ::headlog::Reader::open(Arc::clone(&location.objects), prefix)
            .await
            .expect("read log");
    let mut state = cayenne_metastore_actions::DatasetState::default();
    if let Some(root) = opened.checkpoint_root {
        state
            .apply(&cayenne_metastore_actions::Record::decode(root.as_ref()).expect("checkpoint"))
            .expect("apply checkpoint");
    }
    for record in opened.records {
        for payload in object_store_occ::headlog::Group::decode(record.record.payload)
            .expect("group")
            .payloads
        {
            state
                .apply(&cayenne_metastore_actions::Record::decode(payload).expect("record"))
                .expect("apply record");
        }
    }
    state
}

/// The dataset log's prefix.
pub(crate) async fn dataset_log(location: &Location) -> Path {
    location
        .committed()
        .await
        .dataset_log(DATASET)
        .expect("the dataset has a log")
}

/// The generation of the writer lease of partition `value`, read before the
/// partition is registered: from its folder, the only partition one of the
/// dataset log's folder holds a lease in.
pub(crate) async fn partition_lease_generation(location: &Location, log: &Path) -> u64 {
    let leases: Vec<_> = location
        .objects
        .list(Some(&log.clone().join("partitions")))
        .try_collect::<Vec<_>>()
        .await
        .expect("list")
        .into_iter()
        .filter(|meta| meta.location.as_ref().ends_with("/leases/writer.json"))
        .collect();
    assert_eq!(leases.len(), 1, "one partition lease: {leases:?}");
    let bytes = location
        .objects
        .get(&leases[0].location)
        .await
        .expect("lease")
        .bytes()
        .await
        .expect("read lease");
    object_store_occ::lease::LeaseRecord::parse(&bytes)
        .expect("a lease record")
        .generation
}

/// Every `AddPartition` the dataset log holds after its floor, in commit order.
pub(crate) async fn registrations(
    location: &Location,
    log: &Path,
) -> (u64, Vec<cayenne_metastore_actions::proto::AddPartition>) {
    use cayenne_metastore_actions::{Kind, Record};
    use prost::Message;
    let (_, opened) =
        object_store_occ::headlog::Reader::open(Arc::clone(&location.objects), log.clone())
            .await
            .expect("read the dataset log");
    let mut found = Vec::new();
    for record in opened.records {
        for payload in object_store_occ::headlog::Group::decode(record.record.payload)
            .expect("group")
            .payloads
        {
            for action in Record::decode(payload).expect("record").actions {
                if let Some(Kind::AddPartition(registration)) = action.kind {
                    found.push(registration);
                }
            }
        }
    }
    (opened.floor, found)
}

/// A holds the dataset log's writer lease and commits to it throughout; B and
/// C write only partitions, and register each new one in the dataset log
/// themselves. A's commit held in flight while B and C register loses its
/// base to their registrations and commits on top of them, unfenced; B's
/// registration held in flight while C registers loses to C's and lands on
/// the next attempt. Then all three commit at once. After a reopen every
/// partition is registered, A still writes the dataset, and every row and
/// position each instance was told was saved is there.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn partitions_registered_by_different_instances_all_land() {
    const NEW: usize = 4;
    for local in [false, true] {
        let location = Location::new(local);
        let a = Arc::new(Instance::start(&location, "a", LONG_LEASE).await);
        a.create_empty().await;
        a.hold(&[EAST]).await.expect("A holds east");
        a.register(EAST).await.expect("A registers east");
        let head = dataset_log(&location).await.join("head");
        let b = Arc::new(Instance::start(&location, "b", LONG_LEASE).await);
        let c = Arc::new(Instance::start(&location, "c", LONG_LEASE).await);
        let b_values: Vec<String> = (0..NEW).map(|i| format!("b{i}")).collect();
        let c_values: Vec<String> = (0..NEW).map(|i| format!("c{i}")).collect();
        let assigned =
            |values: &[String]| values.iter().map(|v| vec![v.clone()]).collect::<Vec<_>>();
        b.catalog
            .hold_partitions(DATASET, &assigned(&b_values))
            .await
            .expect("B holds its partitions");
        c.catalog
            .hold_partitions(DATASET, &assigned(&c_values))
            .await
            .expect("C holds its partitions");

        // A's commit in flight while B and C register; B's in flight while C
        // registers.
        let (a_request, a_commit) = a
            .hold_dataset_head_write(&head, {
                let a = Arc::clone(&a);
                async move {
                    a.catalog
                        .set_sidecar_value("pg/orders", Some(b"lsn-0".to_vec()))
                        .await
                }
            })
            .await;
        let (b_request, b_register) = b
            .hold_dataset_head_write(&head, {
                let b = Arc::clone(&b);
                let value = b_values[0].clone();
                async move { b.register(&value).await }
            })
            .await;
        c.register(&c_values[0]).await.expect("C registers c0");
        b.release(b_request).await;
        b_register
            .await
            .expect("B's task")
            .expect("B's registration lands after losing to C's");
        a.release(a_request).await;
        a_commit
            .await
            .expect("A's task")
            .expect("A's commit lands on top of the registrations");
        let (_, lost) = a.head_writes(&head);
        assert!(lost >= 1, "A lost its base to a registration: {lost}");
        let (_, lost) = b.head_writes(&head);
        assert!(lost >= 1, "B lost its base to C's registration: {lost}");

        // All three at once: A commits positions to the dataset log and rows
        // to east, while B and C register and write their partitions.
        let writer = tokio::spawn({
            let a = Arc::clone(&a);
            async move {
                for i in 1..=20 {
                    a.catalog
                        .set_sidecar_value("pg/orders", Some(format!("lsn-{i}").into_bytes()))
                        .await
                        .expect("A commits to the dataset log, never fenced");
                    a.commit(EAST, &[i], None).await.expect("A writes east");
                }
            }
        });
        let partition_writer = |instance: Arc<Instance>, values: Vec<String>, first: bool| {
            tokio::spawn(async move {
                for (i, value) in values.iter().enumerate() {
                    if i > 0 || !first {
                        instance.register(value).await.expect("register");
                    }
                    let id = i64::try_from(i).expect("id");
                    instance
                        .commit(value, &[id, id + 100], None)
                        .await
                        .expect("write the partition");
                }
            })
        };
        let b_writer = partition_writer(Arc::clone(&b), b_values.clone(), true);
        let c_writer = partition_writer(Arc::clone(&c), c_values.clone(), true);
        writer.await.expect("A");
        b_writer.await.expect("B");
        c_writer.await.expect("C");
        assert!(
            a.catalog
                .writer_watch(DATASET)
                .is_some_and(|watch| *watch.borrow()),
            "A still writes the dataset"
        );

        let committed = location.committed().await;
        for value in b_values.iter().chain(&c_values) {
            assert!(
                committed.partition_log(DATASET, &values(value)).is_some(),
                "{value} is registered"
            );
            let i = value[1..].parse::<i64>().expect("index");
            assert_eq!(
                served(&committed, value).await.0,
                vec![i, i + 100],
                "{value}"
            );
        }
        assert_eq!(
            served(&committed, EAST).await.0,
            (1..=20).collect::<Vec<_>>()
        );
        assert_eq!(
            committed
                .sidecar_value("pg/orders")
                .await
                .expect("position"),
            Some(b"lsn-20".to_vec())
        );
        let (_, found) = registrations(&location, &dataset_log(&location).await).await;
        let mut registered: Vec<&str> = found.iter().map(|r| r.values[0].as_str()).collect();
        registered.sort_unstable();
        let mut expected: Vec<&str> = std::iter::once(EAST)
            .chain(b_values.iter().map(String::as_str))
            .chain(c_values.iter().map(String::as_str))
            .collect();
        expected.sort_unstable();
        assert_eq!(registered, expected, "each partition registered once");
    }
}

/// B is assigned `east` and takes its lease, and its registration is held in
/// flight; C is assigned `east` meanwhile, takes it over and registers it at
/// its newer generation. B's registration, sent again on the newer state, is
/// refused by the partition's writer generation; once B is no longer
/// assigned `east`, it finds it registered and sends nothing. B never writes `east`, and the dataset log
/// keeps C's registration alone.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_stale_partition_owner_cannot_register_or_reregister() {
    for local in [false, true] {
        let location = Location::new(local);
        let a = Instance::start(&location, "a", LONG_LEASE).await;
        a.create_empty().await;
        let log = dataset_log(&location).await;
        let head = log.clone().join("head");
        let b = Arc::new(Instance::start(&location, "b", LONG_LEASE).await);
        b.hold(&[EAST]).await.expect("B holds east");
        let (b_request, b_register) = b
            .hold_dataset_head_write(&head, {
                let b = Arc::clone(&b);
                async move { b.register(EAST).await }
            })
            .await;
        let stale = partition_lease_generation(&location, &log).await;

        let c = Instance::start(&location, "c", LONG_LEASE).await;
        c.hold(&[EAST]).await.expect("C holds east");
        c.register(EAST).await.expect("C registers east");
        let current = location.lease(EAST).await.generation;
        assert!(current > stale, "C took east over: {stale} -> {current}");
        let partition = location
            .partition_log(EAST)
            .await
            .as_ref()
            .rsplit('/')
            .next()
            .expect("partition id")
            .to_string();
        let parent = c.catalog.get_table(DATASET).await.expect("parent").table_id;

        b.release(b_request).await;
        let refused = b_register
            .await
            .expect("B's task")
            .expect_err("B's registration is refused");
        assert_eq!(
            refused.to_string(),
            format!(
                "Invalid operation: Dataset 'orders' (cayenne) partition region='east' was not registered, so this executor does not write it: another executor was assigned the partition and registered it since, or it is registered with another log. Cause: action AddPartition on table {parent}: guard failed: partition {partition} is registered at writer generation {current}, above the record's {stale}"
            )
        );
        // Once `east` is no longer assigned to B, a write to it on B finds it
        // registered, by C, and B sends no registration of its own.
        b.hold(&[]).await.expect("B no longer holds east");
        let sent = b.head_writes(&head);
        let again = b.register(EAST).await.expect("east is registered");
        assert_eq!(again, partition);
        assert_eq!(b.head_writes(&head), sent, "B sent no registration");

        let (floor, found) = registrations(&location, &log).await;
        assert_eq!(floor, 0, "every record is still in the log");
        assert_eq!(found.len(), 1, "C's registration alone: {found:?}");
        assert_eq!(found[0].writer_generation, Some(current));
        assert!(!b.writes(EAST), "B does not write east");
        assert!(c.writes(EAST), "C writes east");
        c.commit(EAST, &[1], None).await.expect("C writes east");
        assert_eq!(served(&location.committed().await, EAST).await.0, vec![1]);
    }
}

/// B and C are both assigned `east` in turn, and both registrations are in
/// flight at once; B's lands first. C's, sent again on the newer state, finds
/// `east` registered with the same log and is done: the dataset log holds one
/// registration, with one log folder, and C writes `east`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_registration_that_loses_a_race_to_the_same_registration_is_done() {
    for local in [false, true] {
        let location = Location::new(local);
        let a = Instance::start(&location, "a", LONG_LEASE).await;
        a.create_empty().await;
        let log = dataset_log(&location).await;
        let head = log.clone().join("head");
        let b = Arc::new(Instance::start(&location, "b", LONG_LEASE).await);
        let c = Arc::new(Instance::start(&location, "c", LONG_LEASE).await);
        b.hold(&[EAST]).await.expect("B holds east");
        let (b_request, b_register) = b
            .hold_dataset_head_write(&head, {
                let b = Arc::clone(&b);
                async move { b.register(EAST).await }
            })
            .await;
        c.hold(&[EAST]).await.expect("C holds east");
        let (c_request, c_register) = c
            .hold_dataset_head_write(&head, {
                let c = Arc::clone(&c);
                async move { c.register(EAST).await }
            })
            .await;
        b.release(b_request).await;
        let b_id = b_register
            .await
            .expect("B's task")
            .expect("B's registration lands");
        c.release(c_request).await;
        let c_id = c_register
            .await
            .expect("C's task")
            .expect("C's registration is done");
        assert_eq!(b_id, c_id);
        let (_, lost) = c.head_writes(&head);
        assert_eq!(lost, 1, "C's registration lost its race once");

        let (floor, found) = registrations(&location, &log).await;
        assert_eq!(floor, 0, "every record is still in the log");
        assert_eq!(found.len(), 1, "one registration: {found:?}");
        let folder = location.partition_log(EAST).await;
        assert_eq!(
            Path::from(format!(
                "{}/datasets/{}",
                log.as_ref().rsplit_once("/datasets/").expect("datasets").0,
                found[0].log_folder.as_deref().expect("a log folder")
            )),
            folder
        );
        let state = log_state(&location, log.clone()).await;
        let parent = c.catalog.get_table(DATASET).await.expect("parent").table_id;
        assert_eq!(state.tables[&parent].partitions.len(), 1);
        c.commit(EAST, &[5], None).await.expect("C writes east");
        assert_eq!(served(&location.committed().await, EAST).await.0, vec![5]);
    }
}

/// A writes the dataset's log and then stays idle: it commits nothing more
/// to it. B registers a new partition in that log and writes rows to the
/// partition. A's next follow of the dataset shows the partition and serves
/// its rows, with no conditional write of the dataset's head of its own.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_idle_dataset_writer_follows_the_partitions_other_executors_register() {
    for local in [false, true] {
        let location = Location::new(local);
        let a = Instance::start(&location, "a", LONG_LEASE).await;
        a.create_empty().await;
        let parent = a
            .catalog
            .get_table(DATASET)
            .await
            .expect("the dataset")
            .table_id;
        let head = dataset_log(&location).await.join("head");
        let b = Instance::start(&location, "b", LONG_LEASE).await;
        b.hold(&["b0"]).await.expect("B holds b0");
        b.register("b0").await.expect("B registers b0");
        b.commit("b0", &[7, 8], Some("lsn-b0"))
            .await
            .expect("B writes b0");
        assert!(
            a.catalog
                .writer_watch(DATASET)
                .is_some_and(|watch| *watch.borrow()),
            "local={local}: A still writes the dataset"
        );
        let writes_before = a.head_writes(&head);

        a.catalog
            .follow_commits(&parent, 0)
            .await
            .expect("A follows the dataset");
        let partitions: Vec<Vec<String>> = a
            .catalog
            .get_partitions(&parent)
            .await
            .expect("A's partitions")
            .into_iter()
            .map(|partition| partition.partition_values)
            .collect();
        assert_eq!(
            partitions,
            vec![values("b0")],
            "local={local}: A's dataset shows the partition B registered"
        );
        assert_eq!(
            served(&a.catalog, "b0").await,
            (vec![7, 8], Some("lsn-b0".to_string())),
            "local={local}: A serves the rows B wrote"
        );
        assert_eq!(
            a.head_writes(&head),
            writes_before,
            "local={local}: following sent no write of the dataset's head"
        );
    }
}

/// An accepted write with a lost response must also replay registrations that
/// overtake it, including when those registrations are checkpointed away.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_accepted_overtaken_write_preserves_registrations_through_checkpoint() {
    for local in [false, true] {
        let location = Location::new(local);
        let config = object_store_occ::headlog::HeadLogConfig {
            batch_max_records: 1,
            ..object_store_occ::headlog::HeadLogConfig::default()
        };
        let a = Arc::new(Instance::start_with_log(&location, "a", LONG_LEASE, config).await);
        a.create_empty().await;
        let log = dataset_log(&location).await;
        let head = log.clone().join("head");
        let b = Instance::start_with_log(&location, "b", LONG_LEASE, config).await;
        b.hold(&[EAST]).await.expect("B holds east");
        let (request, task) = a
            .hold_dataset_head_write(&head, {
                let a = Arc::clone(&a);
                async move {
                    a.catalog
                        .set_sidecar_value("pg/orders", Some(b"1".to_vec()))
                        .await
                }
            })
            .await;
        a.requests.deliver(request).await.expect("A's write lands");
        b.register(EAST)
            .await
            .expect("B registers east after A's commit");
        b.commit(EAST, &[7, 8], None)
            .await
            .expect("B acknowledges rows");
        let registration_commit =
            object_store_occ::headlog::Reader::open(Arc::clone(&location.objects), log.clone())
                .await
                .expect("head")
                .0
                .state()
                .head
                .commit;
        a.requests.clear_rules();
        a.requests
            .drop_response(request)
            .expect("lose A's response");
        task.await.expect("A task").expect("A resolves accepted");
        let parent = a.catalog.get_table(DATASET).await.expect("parent").table_id;
        assert_eq!(
            a.catalog
                .get_partitions(&parent)
                .await
                .expect("partitions")
                .into_iter()
                .map(|p| p.partition_values)
                .collect::<Vec<_>>(),
            vec![values(EAST)],
            "local={local}: overtaking registration applied"
        );
        assert_eq!(
            served(&location.committed().await, EAST).await.0,
            vec![7, 8],
            "rows before checkpoint"
        );
        for i in 0..4 {
            a.catalog
                .set_sidecar_value("pg/orders", Some(vec![i]))
                .await
                .expect("advance checkpoint");
        }
        let (reader, _) =
            object_store_occ::headlog::Reader::open(Arc::clone(&location.objects), log)
                .await
                .expect("checkpointed head");
        assert!(
            reader.state().head.floor >= registration_commit,
            "checkpoint covers registration"
        );
        let reopened = location.committed().await;
        assert_eq!(
            reopened
                .get_partitions(&parent)
                .await
                .expect("reopened partitions")
                .into_iter()
                .map(|p| p.partition_values)
                .collect::<Vec<_>>(),
            vec![values(EAST)]
        );
        assert_eq!(served(&reopened, EAST).await.0, vec![7, 8]);
    }
}

/// An unchanged assignment retries a partition whose first head creation
/// failed before it could join a lease renewal unit.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_identical_assignment_retries_a_partition_without_a_joined_writer() {
    for local in [false, true] {
        let location = Location::new(local);
        let a = Instance::start(&location, "a", LONG_LEASE).await;
        a.create(&[]).await;
        let b = Instance::start(&location, "b", LONG_LEASE).await;
        let head = location.partition_log(WEST).await.join("head");
        b.requests.arm(
            Op::Create,
            {
                let head = head.clone();
                move |path| path == &head
            },
            Fault::Fail,
        );
        let error = b
            .hold(&[WEST])
            .await
            .expect_err("initial head creation fails");
        assert!(
            matches!(
                error,
                cayenne::CatalogError::InvalidOperationNoSource { .. }
            ),
            "{error}"
        );
        assert_eq!(
            b.requests
                .blocked()
                .iter()
                .map(|(path, _, _)| path.clone())
                .collect::<Vec<_>>(),
            vec![head.clone()]
        );
        assert_eq!(
            b.catalog
                .partition_writer_watch(DATASET, &values(WEST))
                .map(|watch| *watch.borrow()),
            None,
            "no joined domain"
        );
        b.requests.clear_rules();
        b.hold(&[WEST])
            .await
            .expect("retry the identical assignment");
        assert_eq!(
            b.catalog
                .partition_writer_watch(DATASET, &values(WEST))
                .map(|watch| *watch.borrow()),
            Some(true),
            "local={local}: repeated assignment must create and join writer"
        );
        b.commit(WEST, &[7, 8], Some("lsn-8"))
            .await
            .expect("write after retry");
        assert_eq!(
            served(&location.committed().await, WEST).await,
            (vec![7, 8], Some("lsn-8".into()))
        );
    }
}

/// An unreadable partition belongs to its dataset, while an unreadable registry
/// prevents opening the location. Healthy datasets retain their exact rows.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_dataset_with_an_unreadable_partition_fails_alone() {
    for local in [false, true] {
        for damage in ["read", "decode", "missing"] {
            for access in [Access::Replica, Access::Writer] {
                let location = Location::new(local);
                let config = object_store_occ::headlog::HeadLogConfig {
                    batch_max_records: 1,
                    ..object_store_occ::headlog::HeadLogConfig::default()
                };
                let a = Instance::start_with_log(&location, "a", LONG_LEASE, config).await;
                a.create(&[EAST, WEST]).await;
                a.commit(EAST, &[7, 8], None)
                    .await
                    .expect("acknowledged partition rows");
                a.commit(EAST, &[9], None)
                    .await
                    .expect("publish checkpoint floor");
                let healthy = a
                    .catalog
                    .create_table(options("healthy", false))
                    .await
                    .expect("healthy dataset");
                let sequence = a
                    .catalog
                    .reserve_sequence_numbers(&healthy, 1)
                    .await
                    .expect("sequence");
                let inline = data(&healthy, &[99, 100], sequence);
                let expected = inline.data_ipc.clone();
                a.catalog
                    .add_inlined_data(inline)
                    .await
                    .expect("acknowledged healthy rows");
                a.catalog.release_writer_leases().await;
                let log = location.partition_log(EAST).await;
                let head = log.clone().join("head");
                let faults = Arc::new(FaultStore::new(Arc::clone(&location.objects)));
                match damage {
                    "read" => faults.fail_while(Op::Get, {
                        let head = head.clone();
                        move |path| path == &head
                    }),
                    "decode" => {
                        location
                            .objects
                            .put(&head, vec![255].into())
                            .await
                            .expect("corrupt partition head");
                    }
                    "missing" => {
                        let (reader, _) = object_store_occ::headlog::Reader::open(
                            Arc::clone(&location.objects),
                            log.clone(),
                        )
                        .await
                        .expect("committed log");
                        let floor = reader.state().head.floor;
                        assert!(floor > 0, "the log references a checkpoint");
                        let checkpoint = location
                            .objects
                            .list(Some(&log))
                            .try_collect::<Vec<_>>()
                            .await
                            .expect("objects")
                            .into_iter()
                            .find(|meta| {
                                meta.location.as_ref().contains("/checkpoints/")
                                    && meta.location.as_ref().ends_with(&format!("{floor:020}"))
                            })
                            .expect("referenced checkpoint");
                        location
                            .objects
                            .delete(&checkpoint.location)
                            .await
                            .expect("remove referenced checkpoint");
                    }
                    _ => unreachable!(),
                }
                let cause = object_store_occ::headlog::Reader::open(
                    Arc::clone(&faults) as Arc<dyn ObjectStore>,
                    log,
                )
                .await
                .expect_err("targeted partition read fails")
                .to_string();
                let result = ObjectNativeCatalog::open_or_create_at_with_config(
                    Arc::clone(&faults) as Arc<dyn ObjectStore>,
                    Path::from(crate::common::LOCATION_CATALOG),
                    LOCATION,
                    NativeCatalogConfig {
                        access,
                        log: config,
                        ..NativeCatalogConfig::default()
                    },
                )
                .await;
                let catalog = result.unwrap_or_else(|error| {
                    panic!("local={local}, damage={damage}: healthy dataset must open: {error}")
                });
                let error = catalog
                    .create_table_with_log_shape(options(DATASET, true), LogShape::Partition)
                    .await
                    .expect_err("damaged dataset refused");
                let message = match error {
                    cayenne::CatalogError::InvalidOperationNoSource { message } => message,
                    other => panic!("unexpected dataset error: {other}"),
                };
                assert_eq!(
                    message,
                    format!(
                        "Dataset 'orders' (cayenne) failed to read its partition data, so this dataset cannot load; other datasets in this state location remain available. Check access to the dataset's storage and restore any missing or damaged files, then restart Spice. See: https://spiceai.org/docs/components/data-accelerators/cayenne. Cause: Invalid operation: {cause}"
                    )
                );
                assert_eq!(
                    catalog
                        .create_table(options("healthy", false))
                        .await
                        .expect("healthy opens"),
                    healthy
                );
                assert_eq!(
                    catalog
                        .get_inlined_data(&healthy)
                        .await
                        .expect("healthy rows")
                        .into_iter()
                        .map(|row| row.data_ipc)
                        .collect::<Vec<_>>(),
                    vec![expected]
                );

                // Unlike a partition, the registry identifies every dataset.
                faults.clear_rules();
                let registry_head = Path::from(crate::common::LOCATION_CATALOG).join("head");
                faults.fail_while(Op::Get, move |path| path == &registry_head);
                let error = ObjectNativeCatalog::open_or_create_at_with_config(
                    faults as Arc<dyn ObjectStore>,
                    Path::from(crate::common::LOCATION_CATALOG),
                    LOCATION,
                    NativeCatalogConfig {
                        access,
                        ..NativeCatalogConfig::default()
                    },
                )
                .await
                .err()
                .expect("unreadable registry fails location");
                assert!(
                    matches!(
                        error,
                        cayenne::CatalogError::InvalidOperationNoSource { .. }
                    ),
                    "{error}"
                );
            }
        }
    }
}

/// regression test: a partition taken over while a write across partitions is
/// prepared and undecided is settled by its new writer. A writes `east` and
/// `west` and overwrites both in one transaction; with both prepared and the
/// decision not yet recorded, B is assigned `west` and takes it over. Every
/// executor then shows all of the write or none of it, as A reports it, and
/// each partition's writer commits to it again: neither stays reserved by a
/// transaction nobody resolves.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_partition_taken_over_mid_transaction_is_settled_by_its_new_writer() {
    #[derive(Clone)]
    struct Capture(Arc<std::sync::Mutex<Vec<u8>>>);
    impl std::io::Write for Capture {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            self.0
                .lock()
                .map_err(|error| std::io::Error::other(error.to_string()))?
                .extend_from_slice(bytes);
            Ok(bytes.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    let captured = Arc::new(std::sync::Mutex::new(Vec::new()));
    let writer = Capture(Arc::clone(&captured));
    let subscriber = tracing_subscriber::fmt()
        .with_ansi(false)
        .without_time()
        .with_max_level(tracing::Level::INFO)
        .with_writer(move || writer.clone())
        .finish();
    // A second dispatcher, so callsite interest is read per subscriber rather
    // than cached from whichever registered first.
    let _callsite_dispatch = tracing::Dispatch::new(tracing_subscriber::fmt().finish());
    let _logs = tracing::subscriber::set_default(subscriber);
    for local in [false, true] {
        let location = Location::new(local);
        let a = Arc::new(Instance::start(&location, "a", LONG_LEASE).await);
        a.create(&[EAST, WEST]).await;
        a.commit(EAST, &[1], None).await.expect("A writes east");
        a.commit(WEST, &[2], None).await.expect("A writes west");
        let b = Instance::start(&location, "b", LONG_LEASE).await;

        let (decision, write) = a.overwrite_until_decision(&[10, 11], &[20]).await;
        assert_eq!(prepared(&location, EAST).await, 1, "east holds the Prepare");
        assert_eq!(prepared(&location, WEST).await, 1, "west holds the Prepare");
        b.hold(&[WEST]).await.expect("B takes west over");
        a.release(decision).await;
        let outcome = tokio::time::timeout(WAIT, write)
            .await
            .expect("the write finishes")
            .expect("the write's task");
        // B recorded the abort when it took west over, before A's decision.
        assert!(
            outcome
                .as_ref()
                .is_err_and(|error| error.to_string().contains("was aborted")),
            "local={local}: A reports the abort: {outcome:?}"
        );

        let expected = if outcome.is_ok() {
            (vec![10, 11], vec![20])
        } else {
            (vec![1], vec![2])
        };
        assert_eq!(
            (
                served(&a.catalog, EAST).await.0,
                served(&b.catalog, WEST).await.0
            ),
            expected,
            "local={local}: A's east and B's west both show the outcome A reported ({outcome:?})"
        );
        assert_eq!(prepared(&location, WEST).await, 0, "west resolved");
        // Every participant is resolved, west by B: A removes the
        // transaction's records rather than leaving them to the next open.
        let objects = Arc::clone(&location.objects);
        let deadline = Instant::now() + WAIT;
        loop {
            let records: Vec<_> = objects
                .list(None)
                .try_collect::<Vec<_>>()
                .await
                .expect("list the location")
                .into_iter()
                .map(|object| object.location.to_string())
                .filter(|path| path.contains("/transactions/"))
                .collect();
            if records.is_empty() {
                break;
            }
            assert!(
                Instant::now() < deadline,
                "local={local}: the transaction's records are removed: {records:?}"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        b.commit(WEST, &[30], None)
            .await
            .expect("B writes west after taking it over");
        a.commit(EAST, &[40], None)
            .await
            .expect("A keeps writing east");
        let committed = location.committed().await;
        assert_eq!(served(&committed, EAST).await.0, {
            let mut east = expected.0.clone();
            east.push(40);
            east
        });
        assert_eq!(served(&committed, WEST).await.0, {
            let mut west = expected.1.clone();
            west.push(30);
            west
        });
    }
    let logs = String::from_utf8(captured.lock().expect("captured log").clone()).expect("UTF-8");
    let reported: Vec<&str> = logs
        .lines()
        .filter(|line| line.contains("recorded the outcome of transaction"))
        .collect();
    eprintln!("coordinator log lines: {reported:#?}");
    assert_eq!(
        reported.len(),
        2,
        "one report per location, of the taken-over participant: {reported:#?}"
    );
    for line in reported {
        assert!(
            line.contains(" INFO ")
                && line.contains("across datasets (aborted), and another instance took over writing one of its datasets before this one applied it there; that instance applies the outcome when it takes the dataset over, so no restart is needed"),
            "{line}"
        );
    }
}

/// regression test: a coordinator that stops with a write across partitions
/// prepared and undecided leaves it to the partitions' next writer. A stops
/// once both partitions hold its overwrite prepared and before it records a
/// decision; B, assigned both, takes them over while A's leases are still live,
/// aborts the transaction, serves neither partition's new rows, and commits to
/// both.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_transaction_whose_coordinator_stopped_after_prepare_is_aborted_by_the_next_writer() {
    for local in [false, true] {
        let location = Location::new(local);
        let a = Arc::new(Instance::start(&location, "a", LONG_LEASE).await);
        a.create(&[EAST, WEST]).await;
        a.commit(EAST, &[1], None).await.expect("A writes east");
        a.commit(WEST, &[2], None).await.expect("A writes west");

        let (_decision, write) = a.overwrite_until_decision(&[10, 11], &[20]).await;
        // A stops here: nothing it sends lands any more.
        for op in [Op::Create, Op::Cas, Op::Put, Op::Delete] {
            a.requests.fail_while(op, |_| true);
        }
        write.abort();
        assert!(write.await.expect_err("stopped").is_cancelled());
        drop(a);

        let b = Instance::start(&location, "b", LONG_LEASE).await;
        b.hold(&[EAST, WEST]).await.expect("B takes both over");
        assert_eq!(
            (
                served(&b.catalog, EAST).await.0,
                served(&b.catalog, WEST).await.0
            ),
            (vec![1], vec![2]),
            "local={local}: B serves neither partition's new rows"
        );
        assert_eq!(prepared(&location, EAST).await, 0, "east resolved");
        assert_eq!(prepared(&location, WEST).await, 0, "west resolved");
        b.commit(EAST, &[3], None).await.expect("B writes east");
        b.commit(WEST, &[4], None).await.expect("B writes west");
        let committed = location.committed().await;
        assert_eq!(
            (
                served(&committed, EAST).await.0,
                served(&committed, WEST).await.0
            ),
            (vec![1, 3], vec![2, 4]),
            "local={local}"
        );
    }
}

/// regression test: two executors that start together on a location no
/// instance has written both open it. B finds no metastore and creates it,
/// while A creates it first; B's create is refused, and B opens the metastore
/// A created instead of failing.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn two_instances_creating_a_fresh_location_at_once_both_open_it() {
    for local in [false, true] {
        let location = Location::new(local);
        let head = Path::from(crate::common::LOCATION_CATALOG).join("head");
        let b_requests = Arc::new(FaultStore::new(Arc::clone(&location.objects)));
        b_requests.arm(Op::Create, move |path| path == &head, Fault::Hold);
        let b = tokio::spawn({
            let store = Arc::clone(&b_requests) as Arc<dyn ObjectStore>;
            async move {
                ObjectNativeCatalog::open_or_create_at_with_config(
                    store,
                    Path::from(crate::common::LOCATION_CATALOG),
                    LOCATION,
                    NativeCatalogConfig {
                        access: Access::Leased(LeaseSettings {
                            duration: LONG_LEASE,
                            identity: Some("b"),
                        }),
                        ..NativeCatalogConfig::default()
                    },
                )
                .await
            }
        });
        let create = tokio::time::timeout(WAIT, b_requests.wait_held(None))
            .await
            .expect("B creates the metastore's head");
        let a = Instance::start(&location, "a", LONG_LEASE).await;
        a.create(&[EAST]).await;
        b_requests.clear_rules();
        let refused = b_requests.deliver(create).await;
        assert!(
            matches!(refused, Err(object_store::Error::AlreadyExists { .. })),
            "local={local}: B's create is refused: {refused:?}"
        );
        b_requests.respond(create).expect("answer B's create");
        let b = tokio::time::timeout(WAIT, b)
            .await
            .expect("B's open finishes")
            .expect("B's task")
            .expect("B opens the metastore A created");
        b.get_table(DATASET)
            .await
            .expect("B serves the dataset A created");
    }
}

/// A recreate (`mode: file_create`) empties a partition and removes its load
/// state (here its source position) in one record of its log: one accepted
/// write of the head, after which its writer and every reader of the location
/// serve neither the old rows nor the old position, while the other partition
/// keeps both. An overwrite of a table on another log is refused.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_recreate_empties_a_partition_and_its_load_state_in_one_record() {
    for local in [false, true] {
        let location = Location::new(local);
        let a = Instance::start(&location, "a", LONG_LEASE).await;
        a.create(&[EAST, WEST]).await;
        a.commit(EAST, &[1, 2], Some("lsn-east"))
            .await
            .expect("A writes east");
        a.commit(WEST, &[3], Some("lsn-west"))
            .await
            .expect("A writes west");
        let east_id = a.child(EAST).await;
        let west_id = a.child(WEST).await;
        let snapshot = uuid::Uuid::now_v7().to_string();
        let refused = a
            .catalog
            .commit_overwrites_clearing_sidecars(
                &child_name(EAST),
                &[OverwriteCommit {
                    table_id: &west_id,
                    new_snapshot_id: &snapshot,
                    inlined: None,
                    delete_files: &[],
                    files: Some(&[]),
                }],
            )
            .await
            .expect_err("west's table is on another log")
            .to_string();
        assert!(refused.contains("is not on the log of"), "{refused}");

        let head = location.partition_log(EAST).await.join("head");
        let before = a.head_writes(&head);
        a.catalog
            .commit_overwrites_clearing_sidecars(
                &child_name(EAST),
                &[OverwriteCommit {
                    table_id: &east_id,
                    new_snapshot_id: &snapshot,
                    inlined: None,
                    delete_files: &[],
                    files: Some(&[]),
                }],
            )
            .await
            .expect("recreate east");
        let after = a.head_writes(&head);
        assert_eq!(
            (after.0 - before.0, after.1 - before.1),
            (1, 0),
            "local={local}: one accepted write of east's head"
        );
        let committed = location.committed().await;
        for catalog in [&a.catalog, &committed] {
            assert_eq!(served(catalog, EAST).await, (vec![], None), "local={local}");
            assert_eq!(
                served(catalog, WEST).await,
                (vec![3], Some("lsn-west".to_string())),
                "local={local}"
            );
        }
    }
}

/// The rows of each of `east` and `west` as a scan of the partitioned table
/// on `catalog` reads them: the dataset's snapshot number, then each
/// partition followed and read in turn, then the number again, planned again
/// while it moved (as `PartitionTableProvider` does). `between` runs once,
/// after the first partition is read.
async fn scan_at_one_snapshot<F>(
    catalog: &ObjectNativeCatalog,
    order: [&str; 2],
    between: F,
) -> (Vec<i64>, Vec<i64>)
where
    F: std::future::Future<Output = ()>,
{
    let parent = catalog
        .get_table(DATASET)
        .await
        .expect("the dataset")
        .table_id;
    // The partitions other executors registered, as the scan's partition
    // inference follows them.
    catalog
        .follow_commits(&parent, 0)
        .await
        .expect("follow the dataset log");
    let mut between = Some(between);
    for _ in 0..16 {
        let before = catalog
            .partition_snapshot(&parent)
            .await
            .expect("read the snapshot");
        assert!(before.is_some(), "the dataset is numbered");
        let mut east = Vec::new();
        let mut west = Vec::new();
        for (index, value) in order.iter().enumerate() {
            let rows = served(catalog, value).await.0;
            if *value == EAST {
                east = rows;
            } else {
                west = rows;
            }
            if index == 0
                && let Some(step) = between.take()
            {
                step.await;
            }
        }
        let after = catalog
            .partition_snapshot(&parent)
            .await
            .expect("read the snapshot");
        if after == before {
            return (east, west);
        }
    }
    panic!("the snapshot kept moving");
}

/// A writes `east` (row 1) and `west` (row 2), then is assigned `east` alone
/// and hands `west` back; C is assigned `west` and takes it. A has both
/// partitions' logs open: it writes `east` and serves `west` as a replica.
/// C's lease is long, so it never lapses within a test.
async fn a_writes_east_and_c_west(location: &Location, a_lease: Duration) -> (Instance, Instance) {
    let a = Instance::start(location, "a", a_lease).await;
    a.create(&[EAST, WEST]).await;
    a.commit(EAST, &[1], None).await.expect("A writes east");
    a.commit(WEST, &[2], None).await.expect("A writes west");
    a.hold(&[EAST]).await.expect("A hands west back");
    let c = Instance::start(location, "c", LONG_LEASE).await;
    c.hold(&[WEST]).await.expect("C takes west");
    // A short lease's gate may close for a moment on a loaded machine until
    // its renewal lands.
    wait_for(WAIT, "A writes east only", || {
        a.writes(EAST) && !a.writes(WEST)
    })
    .await;
    wait_for(WAIT, "C writes west only", || {
        c.writes(WEST) && !c.writes(EAST)
    })
    .await;
    (a, c)
}

/// Executor A writes `east` and serves `west`, which C writes. C is then
/// assigned `east` and takes it over at once, while A's lease is live and its
/// data-write gate open, and commits a write replacing both partitions' rows.
/// A, before its next renewal, serves C's write in both partitions: through
/// the catalog, through a scan of the partitioned table (never `east` from
/// before the write with `west` from after it), and through `east`'s table.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_partition_writer_taken_over_before_its_next_renewal_serves_the_new_writers_commits() {
    for local in [false, true] {
        let location = Location::new(local);
        let (a, c) = a_writes_east_and_c_west(&location, LONG_LEASE).await;
        assert_eq!(
            scan_at_one_snapshot(&a.catalog, [EAST, WEST], async {}).await,
            (vec![1], vec![2]),
            "local={local}: before"
        );
        let started = Instant::now();
        c.hold(&[EAST, WEST]).await.expect("C takes east over");
        c.overwrite(&[10, 11], &[20])
            .await
            .expect("C replaces both partitions' rows");
        assert!(
            started.elapsed() < LONG_LEASE / 4,
            "local={local}: no lease lapsed"
        );
        assert!(
            a.writes(EAST),
            "local={local}: A has not renewed since, so its gate is open"
        );
        let step = format!("local={local}: after C's write");
        assert_eq!(
            scan_at_one_snapshot(&a.catalog, [EAST, WEST], async {}).await,
            (vec![10, 11], vec![20]),
            "{step}: a scan of the partitioned table"
        );
        assert_eq!(served(&a.catalog, EAST).await.0, [10, 11], "{step}");
        assert!(!a.writes(EAST), "{step}: A stopped writing east");
    }
}

/// The same takeover read through `east`'s own table on A, as a query of the
/// partition does: A serves C's commit, not its own earlier rows.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_partition_table_taken_over_before_its_next_renewal_serves_the_new_writers_commits() {
    for local in [false, true] {
        let location = Location::new(local);
        let a = Instance::start(&location, "a", LONG_LEASE).await;
        a.create(&[EAST]).await;
        a.commit(EAST, &[1], None).await.expect("A writes east");
        let ctx = datafusion::prelude::SessionContext::new();
        let table = crate::common::table_builder_on_store(
            Arc::clone(&a.catalog) as Arc<dyn MetadataCatalog>,
            ctx.runtime_env(),
            cayenne::metadata::ObjectStoreConfig {
                url: url::Url::parse(DATA).expect("data url"),
                store: Arc::clone(&a.requests) as Arc<dyn ObjectStore>,
            },
        )
        .open(&child_name(EAST))
        .await
        .expect("open east's table on A");
        ctx.register_table(EAST, Arc::new(table))
            .expect("register east");
        assert_eq!(table_ids(&ctx).await, [1], "local={local}: before");

        let c = Instance::start(&location, "c", LONG_LEASE).await;
        c.hold(&[EAST]).await.expect("C takes east over");
        c.commit(EAST, &[2], None).await.expect("C writes east");
        assert!(
            a.writes(EAST),
            "local={local}: A has not renewed since, so its gate is open"
        );
        assert_eq!(
            table_ids(&ctx).await,
            [1, 2],
            "local={local}: a query of east's table on A"
        );
    }
}

async fn table_ids(ctx: &datafusion::prelude::SessionContext) -> Vec<i64> {
    let mut ids: Vec<i64> = ctx
        .sql(&format!("SELECT id FROM {EAST}"))
        .await
        .expect("plan")
        .collect()
        .await
        .expect("execute")
        .iter()
        .flat_map(|batch| {
            batch
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("id")
                .values()
                .to_vec()
        })
        .collect();
    ids.sort_unstable();
    ids
}

/// Executor A writes `east` and serves `west`, which C writes. A's renewal of
/// `east` is held in flight past its lease's deadline, so its writes close
/// while it still holds `east` as its writer; C then takes `east` over. A scan
/// on A reads `west`, then C commits a write replacing both partitions' rows,
/// then the scan follows `east`, which finds C's head and reads it as a
/// replica. The scan returns the write in both partitions or in neither.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_partition_writer_that_finds_a_takeover_mid_scan_shows_a_write_across_partitions_whole() {
    for local in [false, true] {
        let location = Location::new(local);
        // Long enough that A renews on a loaded machine, short enough that a
        // held renewal lets its writes close within the test.
        let (a, c) = a_writes_east_and_c_west(&location, Duration::from_secs(3)).await;
        // A follows what C's taking `west` wrote to its log, so the scan below
        // starts from a settled snapshot.
        assert_eq!(
            scan_at_one_snapshot(&a.catalog, [WEST, EAST], async {}).await,
            (vec![1], vec![2]),
            "local={local}: before"
        );

        let east_log = location.partition_log(EAST).await;
        let lease = east_log.join("leases").join("writer.json");
        a.requests
            .arm(Op::Cas, move |path: &Path| path == &lease, Fault::Hold);
        tokio::time::timeout(WAIT, a.requests.wait_held(None))
            .await
            .expect("A's renewal of east is sent");
        wait_for(WAIT, "A's writes to east close at its deadline", || {
            !a.writes(EAST)
        })
        .await;
        c.hold(&[EAST, WEST]).await.expect("C takes east over");

        let step = format!("local={local}: C's write between the two partitions' reads");
        let scanned = scan_at_one_snapshot(&a.catalog, [WEST, EAST], async {
            c.overwrite(&[10, 11], &[20])
                .await
                .expect("C replaces both partitions' rows");
        })
        .await;
        assert_eq!(scanned, (vec![10, 11], vec![20]), "{step}");
        a.requests.clear_rules();
    }
}

#[cfg(feature = "partition-table-provider")]
mod parent {
    //! Queries of the partitioned table itself on a taken-over partition's
    //! former writer, as the accelerator serves it: the union of its
    //! partitions' tables, planned at one snapshot of the dataset. A query
    //! plans one partition, then its read of the other partition's head is held
    //! at the instance's store while another instance takes the first over and
    //! writes across both.

    use super::*;
    use arrow::array::StringArray;
    use arrow::datatypes::SchemaRef;
    use cayenne::CayennePartitionCreator;
    use datafusion::prelude::{SessionContext, col};
    use datafusion_table_providers::UnsupportedTypeAction;
    use runtime_table_partition::expression::PartitionedBy;
    use runtime_table_partition::provider::PartitionTableProvider;

    /// The partition column is stored in each row, as the accelerator writes it.
    fn schema() -> SchemaRef {
        Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("region", DataType::Utf8, false),
        ]))
    }

    fn rows(table: &str, region: &str, ids: &[i64], sequence: i64) -> InlinedData {
        let batch = RecordBatch::try_new(
            schema(),
            vec![
                Arc::new(Int64Array::from(ids.to_vec())),
                Arc::new(StringArray::from(vec![region; ids.len()])),
            ],
        )
        .expect("batch");
        let mut ipc = Vec::new();
        {
            let mut writer =
                arrow::ipc::writer::StreamWriter::try_new(&mut ipc, &schema()).expect("writer");
            writer.write(&batch).expect("write IPC");
            writer.finish().expect("finish IPC");
        }
        InlinedData {
            inlined_id: uuid::Uuid::now_v7().to_string(),
            table_id: table.into(),
            partition_key: None,
            data_ipc: ipc,
            record_count: i64::try_from(ids.len()).expect("row count"),
            sequence_number: sequence,
            created_at: String::new(),
        }
    }

    async fn commit(instance: &Instance, value: &str, ids: &[i64]) -> cayenne::CatalogResult<()> {
        let child = instance.child(value).await;
        cayenne::catalog::with_deferred_commits(async {
            let sequence = instance.catalog.reserve_sequence_numbers(&child, 1).await?;
            instance
                .catalog
                .add_inlined_data(rows(&child, value, ids, sequence))
                .await?;
            instance.catalog.commit_pending_for(&child).await
        })
        .await
    }

    /// Replace both partitions' rows in one write across their logs.
    async fn overwrite(
        instance: &Instance,
        east: &[i64],
        west: &[i64],
    ) -> cayenne::CatalogResult<()> {
        let (east_id, west_id) = (instance.child(EAST).await, instance.child(WEST).await);
        let east_seq = instance
            .catalog
            .reserve_sequence_numbers(&east_id, 1)
            .await?;
        let west_seq = instance
            .catalog
            .reserve_sequence_numbers(&west_id, 1)
            .await?;
        let east_rows = rows(&east_id, EAST, east, east_seq);
        let west_rows = rows(&west_id, WEST, west, west_seq);
        let east_snapshot = uuid::Uuid::now_v7().to_string();
        let west_snapshot = uuid::Uuid::now_v7().to_string();
        instance
            .catalog
            .commit_overwrites(&[
                OverwriteCommit {
                    table_id: &east_id,
                    new_snapshot_id: &east_snapshot,
                    inlined: Some(&east_rows),
                    delete_files: &[],
                    files: None,
                },
                OverwriteCommit {
                    table_id: &west_id,
                    new_snapshot_id: &west_snapshot,
                    inlined: Some(&west_rows),
                    delete_files: &[],
                    files: None,
                },
            ])
            .await
    }

    /// A writes `east` (row 1) and `west` (row 2), then is assigned `east`
    /// alone and hands `west` back; C is assigned `west` and takes it. Both
    /// leases are long, so neither lapses within a test.
    async fn a_writes_east_and_c_west(location: &Location) -> (Instance, Arc<Instance>) {
        let a = Instance::start(location, "a", LONG_LEASE).await;
        let parent = a
            .catalog
            .create_table_with_log_shape(
                CreateTableOptions {
                    schema: schema(),
                    ..options(DATASET, true)
                },
                LogShape::Partition,
            )
            .await
            .expect("create the dataset");
        a.hold(&[EAST, WEST])
            .await
            .expect("hold before registration");
        for value in [EAST, WEST] {
            a.catalog
                .add_partition(PartitionMetadata::new_composite(
                    parent.clone(),
                    vec!["region".into()],
                    values(value),
                    DATA.into(),
                    false,
                ))
                .await
                .expect("register the partition");
        }
        commit(&a, EAST, &[1]).await.expect("A writes east");
        commit(&a, WEST, &[2]).await.expect("A writes west");
        a.hold(&[EAST]).await.expect("A hands west back");
        let c = Arc::new(Instance::start(location, "c", LONG_LEASE).await);
        c.hold(&[WEST]).await.expect("C takes west");
        wait_for(WAIT, "A writes east only", || {
            a.writes(EAST) && !a.writes(WEST)
        })
        .await;
        wait_for(WAIT, "C writes west only", || {
            c.writes(WEST) && !c.writes(EAST)
        })
        .await;
        (a, c)
    }

    /// The partitioned table `orders` on `a`'s catalog, for `ctx`.
    async fn partitioned_table(a: &Instance, ctx: &SessionContext) -> PartitionTableProvider {
        let parent = a
            .catalog
            .get_table(DATASET)
            .await
            .expect("the dataset")
            .table_id;
        let partition_by = vec![PartitionedBy {
            name: "region".into(),
            expression: col("region"),
        }];
        let creator = CayennePartitionCreator::new(
            DATASET.into(),
            std::path::PathBuf::from(DATA),
            partition_by.clone(),
            schema(),
            Arc::clone(&a.catalog) as Arc<dyn MetadataCatalog>,
            parent,
            UnsupportedTypeAction::Error,
            Vec::new(),
            None,
            VortexConfig::default(),
            Some(cayenne::metadata::ObjectStoreConfig {
                url: url::Url::parse(DATA).expect("data url"),
                store: Arc::clone(&a.requests) as Arc<dyn ObjectStore>,
            }),
            Vec::new(),
            None,
            ctx.runtime_env(),
        );
        PartitionTableProvider::new(Arc::new(creator), partition_by, schema())
            .await
            .expect("the partitioned table")
    }

    /// The ids a query of the partitioned table returns, sorted.
    async fn dataset_ids(ctx: &SessionContext) -> Vec<i64> {
        let mut ids: Vec<i64> = ctx
            .sql(&format!("SELECT id FROM {DATASET}"))
            .await
            .expect("plan")
            .collect()
            .await
            .expect("execute")
            .iter()
            .flat_map(|batch| {
                batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .expect("id")
                    .values()
                    .to_vec()
            })
            .collect();
        ids.sort_unstable();
        ids
    }

    /// The reads of `heads` that `instance` sent from its `since`th request on.
    fn head_reads_since(instance: &Instance, since: usize, heads: &[Path; 2]) -> Vec<Path> {
        instance.requests.log()[since..]
            .iter()
            .filter(|request| {
                matches!(request.op, Op::Get | Op::GetConditional) && heads.contains(&request.path)
            })
            .map(|request| request.path.clone())
            .collect()
    }

    /// The partitioned table on A, registered in a session whose queries plan
    /// partition `first` before the other, and the two partitions' heads in
    /// that order. A query plans its partitions in the order of its table's
    /// map of them, which [`PartitionTableProvider::partition_table_providers`]
    /// lists, so the table is registered again until that order starts with
    /// `first`. A query of it returns rows 1 and 2.
    async fn parent_planning_first(
        a: &Instance,
        location: &Location,
        first: &str,
    ) -> (SessionContext, [Path; 2]) {
        let second = if first == EAST { WEST } else { EAST };
        let heads = [
            location.partition_log(first).await.join("head"),
            location.partition_log(second).await.join("head"),
        ];
        for _ in 0..64 {
            let ctx = SessionContext::new();
            let provider = Arc::new(partitioned_table(a, &ctx).await);
            let order: Vec<String> = provider
                .partition_table_providers()
                .await
                .iter()
                .map(|child| {
                    child
                        .downcast_ref::<cayenne::CayenneTableProvider>()
                        .expect("a partition's Cayenne table")
                        .table_name()
                        .to_string()
                })
                .collect();
            assert_eq!(order.len(), 2, "both partitions: {order:?}");
            if order[0] == child_name(first) {
                ctx.register_table(DATASET, provider)
                    .expect("register the partitioned table");
                assert_eq!(dataset_ids(&ctx).await, [1, 2], "before");
                return (ctx, heads);
            }
        }
        panic!("no registration planned {first} first");
    }

    /// Run a query of the partitioned table on A with its read of the second
    /// partition's head held at A's store, so after it planned the first,
    /// until `step` finishes; the query's ids and `step`'s output.
    async fn query_around<T>(
        a: &Instance,
        ctx: &SessionContext,
        heads: &[Path; 2],
        step: impl std::future::Future<Output = T>,
    ) -> (Vec<i64>, T) {
        let since = a.requests.log().len();
        let second = heads[1].clone();
        a.requests.gate_polls(move |path: &Path| path == &second);
        let mut query = tokio::spawn({
            let ctx = ctx.clone();
            async move { dataset_ids(&ctx).await }
        });
        tokio::select! {
            () = a.requests.wait_gated(1) => {}
            finished = &mut query => panic!(
                "the query planned its second partition without reading its head: {finished:?}"
            ),
            () = tokio::time::sleep(WAIT) => panic!(
                "the query reads its second partition's head within {WAIT:?}"
            ),
        }
        let reads = head_reads_since(a, since, heads);
        assert!(
            reads.iter().all(|head| head == &heads[0]),
            "the query read no other head before its second partition's: {reads:?}"
        );
        assert!(
            !query.is_finished(),
            "the query waits at its second partition"
        );
        let stepped = step.await;
        a.requests.open_reads();
        let ids = tokio::time::timeout(WAIT, query)
            .await
            .expect("the query finishes")
            .expect("the query's task");
        (ids, stepped)
    }

    /// The leases the one transaction intent under `transactions/` names.
    async fn intent_leases(location: &Location) -> std::collections::BTreeSet<u64> {
        use prost::Message;
        let objects: Vec<object_store::ObjectMeta> = location
            .objects
            .list(Some(&Path::from("state/cayenne/v1/transactions")))
            .try_collect()
            .await
            .expect("list transactions");
        let intents: Vec<&object_store::ObjectMeta> = objects
            .iter()
            .filter(|meta| meta.location.filename() == Some("intent"))
            .collect();
        assert_eq!(intents.len(), 1, "one intent: {objects:?}");
        let bytes = location
            .objects
            .get(&intents[0].location)
            .await
            .expect("read the intent")
            .bytes()
            .await
            .expect("the intent's bytes");
        cayenne_metastore_actions::proto::Intent::decode(bytes)
            .expect("decode the intent")
            .participants
            .into_iter()
            .map(|participant| participant.lease)
            .collect()
    }

    /// The lease in partition `value`'s log head.
    async fn head_lease(location: &Location, value: &str) -> u64 {
        let (reader, _) = object_store_occ::headlog::Reader::open(
            Arc::clone(&location.objects),
            location.partition_log(value).await,
        )
        .await
        .expect("read the partition's log");
        reader.state().head.lease
    }

    /// regression test: C opens its catalog while A writes `east`, then takes
    /// `west` and later `east` over, so each partition's log is at a newer lease
    /// than C opened it at. C overwrites both partitions; with its decision in
    /// flight, Z opens its catalog, which recovers the transactions a stopped
    /// process left behind. C still writes both participants, so Z leaves C's
    /// transaction to C: C's write commits, and both partitions serve its rows.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_catalog_open_leaves_a_live_coordinator_its_transaction_across_partitions_taken_over_after_its_open()
     {
        for local in [false, true] {
            let location = Location::new(local);
            let (a, c) = a_writes_east_and_c_west(&location).await;
            a.hold(&[]).await.expect("A hands east back");
            c.hold(&[EAST, WEST]).await.expect("C takes east over");
            wait_for(WAIT, "C writes both partitions", || {
                c.writes(EAST) && c.writes(WEST)
            })
            .await;
            c.requests.arm(Op::Create, is_decision, Fault::Hold);
            let write = tokio::spawn({
                let c = Arc::clone(&c);
                async move { overwrite(&c, &[10, 11], &[20]).await }
            });
            let decision = tokio::time::timeout(WAIT, c.requests.wait_held(None))
                .await
                .expect("C sends its decision");
            assert_eq!(
                prepared(&location, EAST).await,
                1,
                "local={local}: east prepared"
            );
            assert_eq!(
                prepared(&location, WEST).await,
                1,
                "local={local}: west prepared"
            );
            // As the model's intent does, C's names the lease it writes each
            // partition's log under: each log's head lease now.
            assert_eq!(
                intent_leases(&location).await,
                [
                    head_lease(&location, EAST).await,
                    head_lease(&location, WEST).await
                ]
                .into_iter()
                .collect::<std::collections::BTreeSet<_>>(),
                "local={local}: the intent's leases"
            );
            let z = Instance::start(&location, "z", LONG_LEASE).await;
            c.requests.clear_rules();
            c.requests
                .deliver(decision)
                .await
                .expect("C's decision is delivered");
            c.requests.respond(decision).expect("answer C's decision");
            let written = tokio::time::timeout(WAIT, write)
                .await
                .expect("C's write finishes")
                .expect("C's write task");
            assert!(
                written.is_ok(),
                "local={local}: C's write commits: {written:?}"
            );
            assert_eq!(
                served(&z.catalog, EAST).await.0,
                [10, 11],
                "local={local}: east"
            );
            assert_eq!(
                served(&z.catalog, WEST).await.0,
                [20],
                "local={local}: west"
            );
        }
    }

    /// A writes `east` and serves `west`, which C writes, so each query of the
    /// partitioned table on A reads `west`'s state as a replica under its write
    /// lock. Many such queries at once, with nothing written meanwhile, are
    /// each answered with every row.
    #[tokio::test(flavor = "multi_thread", worker_threads = 8)]
    async fn many_concurrent_queries_of_a_partition_served_as_a_replica_are_answered() {
        for local in [false, true] {
            let location = Location::new(local);
            let (a, _c) = a_writes_east_and_c_west(&location).await;
            let ctx = SessionContext::new();
            ctx.register_table(DATASET, Arc::new(partitioned_table(&a, &ctx).await))
                .expect("register the partitioned table");
            let queries: Vec<_> = (0..32)
                .map(|_| {
                    let ctx = ctx.clone();
                    tokio::spawn(async move {
                        let result = async {
                            ctx.sql(&format!("SELECT id FROM {DATASET}"))
                                .await?
                                .collect()
                                .await
                        }
                        .await;
                        result.map(|batches| {
                            let mut ids: Vec<i64> = batches
                                .iter()
                                .flat_map(|batch| {
                                    batch
                                        .column(0)
                                        .as_any()
                                        .downcast_ref::<Int64Array>()
                                        .expect("id")
                                        .values()
                                        .to_vec()
                                })
                                .collect();
                            ids.sort_unstable();
                            ids
                        })
                    })
                })
                .collect();
            let mut failures = Vec::new();
            for query in queries {
                match query.await.expect("query task") {
                    Ok(ids) => assert_eq!(ids, [1, 2], "local={local}"),
                    Err(error) => failures.push(error.to_string()),
                }
            }
            assert!(
                failures.is_empty(),
                "local={local}: {} of 32 queries failed, first: {:?}",
                failures.len(),
                failures.first()
            );
        }
    }

    /// As [`many_concurrent_queries_of_a_partition_served_as_a_replica_are_answered`],
    /// with A's reads of `west`'s head held for 1.5 seconds at a time, so each
    /// query that confirms the head holds `west`'s write lock longer than a
    /// query planning the partitioned table waits for it. Every query is still
    /// answered with every row, within a bound.
    #[tokio::test(flavor = "multi_thread", worker_threads = 8)]
    async fn many_concurrent_queries_with_slow_replica_head_reads_are_answered() {
        let location = Location::new(false);
        let (a, _c) = a_writes_east_and_c_west(&location).await;
        let west_head = location.partition_log(WEST).await.join("head");
        let ctx = SessionContext::new();
        ctx.register_table(DATASET, Arc::new(partitioned_table(&a, &ctx).await))
            .expect("register the partitioned table");
        let done = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let slow_reads = tokio::spawn({
            let requests = Arc::clone(&a.requests);
            let done = Arc::clone(&done);
            async move {
                while !done.load(std::sync::atomic::Ordering::Acquire) {
                    let held = west_head.clone();
                    requests.gate_polls(move |path: &Path| path == &held);
                    tokio::time::sleep(Duration::from_millis(1_500)).await;
                    requests.open_reads();
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            }
        });
        let queries: Vec<_> = (0..32)
            .map(|_| {
                let ctx = ctx.clone();
                tokio::spawn(async move {
                    async {
                        ctx.sql(&format!("SELECT id FROM {DATASET}"))
                            .await?
                            .collect()
                            .await
                    }
                    .await
                    .map(|batches| {
                        let mut ids: Vec<i64> = batches
                            .iter()
                            .flat_map(|batch| {
                                batch
                                    .column(0)
                                    .as_any()
                                    .downcast_ref::<Int64Array>()
                                    .expect("id")
                                    .values()
                                    .to_vec()
                            })
                            .collect();
                        ids.sort_unstable();
                        ids
                    })
                })
            })
            .collect();
        let started = std::time::Instant::now();
        let results = tokio::time::timeout(Duration::from_secs(120), async {
            let mut results = Vec::new();
            for query in queries {
                results.push(query.await.expect("query task"));
            }
            results
        })
        .await;
        done.store(true, std::sync::atomic::Ordering::Release);
        slow_reads.await.expect("slow reads task");
        a.requests.open_reads();
        let results = results.expect("every query finishes within 120s");
        let failures: Vec<String> = results
            .iter()
            .filter_map(|result| result.as_ref().err().map(ToString::to_string))
            .collect();
        eprintln!(
            "slow head reads: {} of 32 failed in {:?}, first: {:?}",
            failures.len(),
            started.elapsed(),
            failures.first()
        );
        assert!(
            failures.is_empty(),
            "{} of 32 queries failed",
            failures.len()
        );
        for result in results {
            assert_eq!(result.expect("answered"), [1, 2]);
        }
    }

    /// regression test: A writes `east` and serves `west`, which C writes. A
    /// query of the partitioned table on A plans one partition; then C, while
    /// A's lease on `east` is live and its data-write gate open, takes `east`
    /// over and commits a write replacing both partitions' rows; then the
    /// query plans the other partition. It returns the write in both
    /// partitions, exactly, never one partition from before it and the other
    /// from after; in each plan order.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_query_of_the_partitioned_table_spanning_a_takeover_and_write_shows_the_write_whole()
    {
        for local in [false, true] {
            for first in [EAST, WEST] {
                let step = format!("local={local}, {first} planned first");
                let location = Location::new(local);
                let (a, c) = a_writes_east_and_c_west(&location).await;
                let (ctx, heads) = parent_planning_first(&a, &location, first).await;
                let (ids, ()) = query_around(&a, &ctx, &heads, async {
                    c.hold(&[EAST, WEST]).await.expect("C takes east over");
                    overwrite(&c, &[10, 11], &[20])
                        .await
                        .expect("C replaces both partitions' rows");
                    assert!(
                        a.writes(EAST),
                        "{step}: A has not renewed since, so its gate is open"
                    );
                })
                .await;
                assert_eq!(ids, [10, 11, 20], "{step}: the query");
                assert!(!a.writes(EAST), "{step}: A stopped writing east");
                assert_eq!(
                    dataset_ids(&ctx).await,
                    [10, 11, 20],
                    "{step}: the next query"
                );
            }
        }
    }

    /// A writes `east` and serves `west`, which C writes. A query of the
    /// partitioned table on A plans one partition; then C takes `east` over
    /// and commits a write replacing both partitions' rows through a
    /// transaction whose decision lands while its `Resolve` in `east`'s log is
    /// held in flight; then the query plans the other partition. A, its gate on
    /// `east` still open, finds C's head there, so it stops writing `east` and
    /// reads it as a replica, with the write prepared and unresolved: the
    /// query returns the write in both partitions, exactly, while `east`'s
    /// `Resolve` is still held; in each plan order.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_query_that_turns_a_writer_into_a_replica_shows_a_decided_write_whose_resolve_is_held()
     {
        for local in [false, true] {
            for first in [EAST, WEST] {
                let step = format!("local={local}, {first} planned first");
                let location = Location::new(local);
                let (a, c) = a_writes_east_and_c_west(&location).await;
                let (ctx, heads) = parent_planning_first(&a, &location, first).await;
                let east_head = location.partition_log(EAST).await.join("head");
                let (ids, (write, resolve)) = query_around(&a, &ctx, &heads, async {
                    c.hold(&[EAST, WEST]).await.expect("C takes east over");
                    c.requests.arm(Op::Create, is_decision, Fault::Hold);
                    let write = tokio::spawn({
                        let c = Arc::clone(&c);
                        async move { overwrite(&c, &[10, 11], &[20]).await }
                    });
                    let decision = tokio::time::timeout(WAIT, c.requests.wait_held(None))
                        .await
                        .expect("C sends the decision");
                    assert_eq!(prepared(&location, EAST).await, 1, "{step}: east prepared");
                    assert_eq!(prepared(&location, WEST).await, 1, "{step}: west prepared");
                    let held = east_head.clone();
                    c.requests
                        .arm(Op::Cas, move |path: &Path| path == &held, Fault::Hold);
                    c.requests
                        .deliver(decision)
                        .await
                        .expect("the decision lands");
                    c.requests.respond(decision).expect("answer the decision");
                    let resolve = tokio::time::timeout(WAIT, c.requests.wait_held(Some(decision)))
                        .await
                        .expect("C sends east's Resolve");
                    assert!(
                        a.writes(EAST),
                        "{step}: A has not renewed since, so its gate is open"
                    );
                    (write, resolve)
                })
                .await;
                assert_eq!(
                    prepared(&location, EAST).await,
                    1,
                    "{step}: east's Resolve is still held"
                );
                assert_eq!(ids, [10, 11, 20], "{step}: the query");
                assert!(!a.writes(EAST), "{step}: A stopped writing east");
                assert_eq!(
                    dataset_ids(&ctx).await,
                    [10, 11, 20],
                    "{step}: the next query, east's Resolve still held"
                );
                c.release(resolve).await;
                tokio::time::timeout(WAIT, write)
                    .await
                    .expect("the write finishes")
                    .expect("the write's task")
                    .expect("the write commits");
                assert_eq!(prepared(&location, EAST).await, 0, "{step}: east resolved");
                assert_eq!(
                    dataset_ids(&ctx).await,
                    [10, 11, 20],
                    "{step}: once resolved"
                );
            }
        }
    }
}
