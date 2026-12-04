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

//! What a replica serves of a write across the partitions of a dataset in the
//! partition-log shape, while the write's transaction is in each of its
//! states: every read shows all of the write or none of it. The writer and the
//! replica each send their requests through their own `FaultStore`, which
//! holds the writer's decision and `Resolve`s mid-protocol and catches the
//! replica's reads in flight. Each test runs on an in-memory store and on a
//! local directory.

use std::sync::Arc;
use std::time::Duration;

use arrow::array::{Int64Array, StringArray};
use arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use arrow::record_batch::RecordBatch;
use cayenne::MetadataCatalog;
use cayenne::metadata::{
    CreateTableOptions, InlinedData, ObjectStoreConfig, PartitionMetadata, VortexConfig,
};
use cayenne::metastore::object_native::{
    Access, NativeCatalogConfig, ObjectNativeCatalog, OverwriteCommit,
};
use cayenne_metastore_actions::{DatasetState, proto::LogShape};
use datafusion::prelude::SessionContext;
use futures::TryStreamExt;
use object_store::ObjectStore;
use object_store::memory::InMemory;
use object_store::path::Path;
use object_store_sim::Op;
use object_store_sim::fault::{Fault, FaultStore};
use prost::Message;

const DATA: &str = "s3://bucket/v1/datasets/orders/data";
const DATASET: &str = "orders";
const EAST: &str = "east";
const WEST: &str = "west";
const WAIT: Duration = Duration::from_secs(30);

fn schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("region", DataType::Utf8, false),
    ]))
}

fn options(name: &str, partitioned: bool) -> CreateTableOptions {
    CreateTableOptions {
        table_name: name.into(),
        schema: schema(),
        primary_key: vec![],
        on_conflict: None,
        base_path: DATA.into(),
        partition_column: partitioned.then(|| "region".into()),
        vortex_config: VortexConfig::default(),
    }
}

fn child_name(value: &str) -> String {
    cayenne::partition_naming::partition_child_candidate_names(DATASET, &[value.to_string()])[0]
        .clone()
}

fn data(table: &str, region: &str, ids: &[i64], sequence: i64) -> InlinedData {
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

fn config(access: Access) -> NativeCatalogConfig {
    NativeCatalogConfig {
        access,
        retry_delay: Duration::from_millis(1),
        ..NativeCatalogConfig::default()
    }
}

/// The objects the writer and the replica share.
struct Location {
    _directory: tempfile::TempDir,
    objects: Arc<dyn ObjectStore>,
}

impl Location {
    fn new(local: bool) -> Self {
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

    /// The prefix of partition `value`'s log.
    async fn partition_log(&self, value: &str) -> Path {
        ObjectNativeCatalog::open_with_config(
            Arc::clone(&self.objects),
            Path::from("catalog"),
            config(Access::Replica),
        )
        .await
        .expect("open a replica")
        .partition_log(DATASET, &[value.to_string()])
        .expect("the partition is registered")
    }

    /// The transactions partition `value`'s log holds prepared and
    /// unresolved, read straight from its log.
    async fn prepared(&self, value: &str) -> usize {
        let (_, opened) = object_store_occ::headlog::Reader::open(
            Arc::clone(&self.objects),
            self.partition_log(value).await,
        )
        .await
        .expect("read the partition log");
        let mut state = DatasetState::default();
        if let Some(root) = opened.checkpoint_root {
            state
                .apply(&cayenne_metastore_actions::Record::decode(root.as_ref()).expect("root"))
                .expect("apply the checkpoint");
        }
        for record in opened.records {
            for payload in object_store_occ::headlog::Group::decode(record.record.payload)
                .expect("group")
                .payloads
            {
                state
                    .apply(&cayenne_metastore_actions::Record::decode(payload).expect("record"))
                    .expect("apply a record");
            }
        }
        state.prepared.len()
    }

    /// The names of the objects under `transactions/`.
    async fn transaction_records(&self) -> Vec<String> {
        let mut keys: Vec<String> = self
            .objects
            .list(Some(&Path::from("transactions")))
            .map_ok(|meta| meta.location.to_string())
            .try_collect()
            .await
            .expect("list transactions");
        keys.sort();
        keys
    }
}

/// The instance that writes the dataset: it creates `orders` with partitions
/// `east` (row 1) and `west` (row 2), each in a log of its own.
struct Writer {
    faults: Arc<FaultStore>,
    catalog: Arc<ObjectNativeCatalog>,
    east: String,
    west: String,
}

impl Writer {
    async fn create(location: &Location) -> Self {
        let faults = Arc::new(FaultStore::new(Arc::clone(&location.objects)));
        let catalog = Arc::new(
            ObjectNativeCatalog::create_with_config(
                Arc::clone(&faults) as Arc<dyn ObjectStore>,
                Path::from("catalog"),
                config(Access::Writer),
            )
            .await
            .expect("create the catalog"),
        );
        let parent = catalog
            .create_table_with_log_shape(options(DATASET, true), LogShape::Partition)
            .await
            .expect("create the dataset");
        let mut children = Vec::new();
        for (value, id) in [(EAST, 1), (WEST, 2)] {
            catalog
                .add_partition(PartitionMetadata::new_composite(
                    parent.clone(),
                    vec!["region".into()],
                    vec![value.into()],
                    DATA.into(),
                    false,
                ))
                .await
                .expect("register the partition");
            let child = catalog
                .create_table(options(&child_name(value), false))
                .await
                .expect("create the partition's table");
            let sequence = catalog
                .reserve_sequence_numbers(&child, 1)
                .await
                .expect("a sequence");
            catalog
                .add_inlined_data(data(&child, value, &[id], sequence))
                .await
                .expect("the partition's first row");
            children.push(child);
        }
        let west = children.pop().expect("west");
        let east = children.pop().expect("east");
        Self {
            faults,
            catalog,
            east,
            west,
        }
    }

    /// Replace both partitions' rows in one write across them, which commits
    /// through a transaction across their logs.
    fn overwrite(
        &self,
        east: &'static [i64],
        west: &'static [i64],
    ) -> tokio::task::JoinHandle<cayenne::CatalogResult<()>> {
        let catalog = Arc::clone(&self.catalog);
        let (east_id, west_id) = (self.east.clone(), self.west.clone());
        tokio::spawn(async move {
            let east_seq = catalog.reserve_sequence_numbers(&east_id, 1).await?;
            let west_seq = catalog.reserve_sequence_numbers(&west_id, 1).await?;
            let east_rows = data(&east_id, EAST, east, east_seq);
            let west_rows = data(&west_id, WEST, west, west_seq);
            let east_snapshot = uuid::Uuid::now_v7().to_string();
            let west_snapshot = uuid::Uuid::now_v7().to_string();
            catalog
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
        })
    }

    /// Hold the writer's next conditional write matching `op` and `path`, and
    /// return its request once it is sent.
    fn arm(&self, op: Op, matches: impl Fn(&Path) -> bool + Send + Sync + 'static) {
        self.faults.arm(op, matches, Fault::Hold);
    }

    async fn held(&self, after: Option<u64>) -> u64 {
        tokio::time::timeout(WAIT, self.faults.wait_held(after))
            .await
            .expect("the writer sends the held request")
    }
}

fn is_decision(path: &Path) -> bool {
    path.as_ref().ends_with("/decision")
}

/// A replica of the location: its own catalog, session and requests.
struct Replica {
    faults: Arc<FaultStore>,
    catalog: Arc<ObjectNativeCatalog>,
    ctx: SessionContext,
}

impl Replica {
    async fn open(location: &Location) -> Self {
        let faults = Arc::new(FaultStore::new(Arc::clone(&location.objects)));
        let catalog = Arc::new(
            ObjectNativeCatalog::open_with_config(
                Arc::clone(&faults) as Arc<dyn ObjectStore>,
                Path::from("catalog"),
                config(Access::Replica),
            )
            .await
            .expect("open a replica"),
        );
        Self {
            faults,
            catalog,
            ctx: SessionContext::new(),
        }
    }

    fn data_store(&self) -> ObjectStoreConfig {
        ObjectStoreConfig {
            url: url::Url::parse(DATA).expect("data url"),
            store: Arc::clone(&self.faults) as Arc<dyn ObjectStore>,
        }
    }

    /// Register each partition's table on its own, as `east` and `west`.
    async fn register_partitions(&self) {
        for value in [EAST, WEST] {
            let table = crate::common::table_builder_on_store(
                Arc::clone(&self.catalog) as Arc<dyn MetadataCatalog>,
                self.ctx.runtime_env(),
                self.data_store(),
            )
            .open(&child_name(value))
            .await
            .expect("open the partition's table");
            self.ctx
                .register_table(value, Arc::new(table))
                .expect("register the partition");
        }
    }

    /// The ids `sql` returns, sorted.
    async fn ids(&self, sql: &str) -> Vec<i64> {
        let mut ids: Vec<i64> = self
            .ctx
            .sql(sql)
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

    /// Each partition's ids, each read by a query of its own table.
    async fn partitions(&self) -> (Vec<i64>, Vec<i64>) {
        (
            self.ids(&format!("SELECT id FROM {EAST}")).await,
            self.ids(&format!("SELECT id FROM {WEST}")).await,
        )
    }

    /// Each partition's ids as the catalog holds them, without following.
    async fn held_rows(&self) -> (Vec<i64>, Vec<i64>) {
        let mut rows = Vec::new();
        for value in [EAST, WEST] {
            let child = self
                .catalog
                .get_table(&child_name(value))
                .await
                .expect("the partition's table")
                .table_id;
            let mut ids = Vec::new();
            for entry in self.catalog.get_inlined_data(&child).await.expect("rows") {
                for batch in arrow::ipc::reader::StreamReader::try_new(
                    std::io::Cursor::new(entry.data_ipc),
                    None,
                )
                .expect("IPC")
                {
                    ids.extend(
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
            ids.sort_unstable();
            rows.push(ids);
        }
        let west = rows.pop().expect("west");
        (rows.pop().expect("east"), west)
    }
}

/// A crash after the decision commits and before any `Resolve` lands: a
/// replica opened afterwards serves the write in both partitions, from its
/// first read and through each partition's table, and the writer, reopened,
/// writes the `Resolve`s and removes the transaction's records.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_reopened_catalog_shows_a_committed_transaction_whose_resolve_never_landed() {
    for local in [false, true] {
        let location = Location::new(local);
        let writer = Writer::create(&location).await;
        let east_head = location.partition_log(EAST).await.join("head");
        let west_head = location.partition_log(WEST).await.join("head");
        writer.arm(Op::Create, is_decision);
        let write = writer.overwrite(&[10, 11], &[20]);
        let decision = writer.held(None).await;
        writer.arm(Op::Cas, move |path| path == &east_head);
        writer.arm(Op::Cas, move |path| path == &west_head);
        writer
            .faults
            .deliver(decision)
            .await
            .expect("the decision lands");
        writer
            .faults
            .respond(decision)
            .expect("answer the decision");
        let first = writer.held(Some(decision)).await;
        writer.held(Some(first)).await;
        // The process stops here: nothing it sends lands any more, so neither
        // `Resolve` nor the background recovery of the logs it left unresolved.
        for op in [Op::Create, Op::Cas, Op::Put, Op::Delete] {
            writer.faults.fail_while(op, |_| true);
        }
        write.abort();
        assert!(write.await.expect_err("stopped").is_cancelled());
        drop(writer);
        assert_eq!(location.prepared(EAST).await, 1, "east holds the Prepare");
        assert_eq!(location.prepared(WEST).await, 1, "west holds the Prepare");

        let replica = Replica::open(&location).await;
        assert_eq!(
            replica.held_rows().await,
            (vec![10, 11], vec![20]),
            "local={local}: a replica opened after the crash serves the write from its first read"
        );
        replica.register_partitions().await;
        assert_eq!(
            replica.partitions().await,
            (vec![10, 11], vec![20]),
            "local={local}: each partition's table serves the write"
        );
        assert_eq!(location.prepared(EAST).await, 1, "a replica writes nothing");
        assert_eq!(location.prepared(WEST).await, 1, "a replica writes nothing");

        let reopened = ObjectNativeCatalog::open_with_config(
            Arc::clone(&location.objects),
            Path::from("catalog"),
            config(Access::Writer),
        )
        .await
        .expect("reopen the writer");
        assert_eq!(location.prepared(EAST).await, 0, "the writer resolved east");
        assert_eq!(location.prepared(WEST).await, 0, "the writer resolved west");
        assert_eq!(
            location.transaction_records().await,
            Vec::<String>::new(),
            "the transaction's records are removed"
        );
        drop(reopened);
        assert_eq!(
            replica.partitions().await,
            (vec![10, 11], vec![20]),
            "local={local}: the replica follows the Resolves to the same rows"
        );
    }
}

/// While a write across partitions has no decision, and once its decision
/// aborts, a replica serves neither partition's new rows: not one that was
/// following the logs, and not one opened then.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_aborted_or_undecided_transaction_is_hidden_from_readers() {
    for local in [false, true] {
        let location = Location::new(local);
        let writer = Writer::create(&location).await;
        let replica = Replica::open(&location).await;
        replica.register_partitions().await;
        assert_eq!(replica.partitions().await, (vec![1], vec![2]));

        writer.arm(Op::Create, is_decision);
        let write = writer.overwrite(&[10, 11], &[20]);
        let decision = writer.held(None).await;
        assert_eq!(location.prepared(EAST).await, 1, "east holds the Prepare");
        assert_eq!(location.prepared(WEST).await, 1, "west holds the Prepare");
        assert_eq!(
            replica.partitions().await,
            (vec![1], vec![2]),
            "local={local}: undecided, a following replica serves neither partition's new rows"
        );
        let opened = Replica::open(&location).await;
        assert_eq!(
            opened.held_rows().await,
            (vec![1], vec![2]),
            "local={local}: undecided, a replica opened now serves neither"
        );

        // Another process records the abort first, as one past the
        // transaction's deadline does.
        let records = location.transaction_records().await;
        let intent = records
            .iter()
            .find(|key| key.ends_with("/intent"))
            .expect("the intent");
        let decision_path = Path::from(format!(
            "{}/decision",
            intent
                .strip_suffix("/intent")
                .expect("the transaction folder")
        ));
        location
            .objects
            .put_opts(
                &decision_path,
                cayenne_metastore_actions::proto::Decision {
                    outcome: cayenne_metastore_actions::proto::Outcome::Abort as i32,
                }
                .encode_to_vec()
                .into(),
                object_store::PutMode::Create.into(),
            )
            .await
            .expect("record the abort");
        assert_eq!(
            replica.partitions().await,
            (vec![1], vec![2]),
            "local={local}: aborted and unresolved, a following replica serves neither"
        );
        let opened = Replica::open(&location).await;
        assert_eq!(
            opened.held_rows().await,
            (vec![1], vec![2]),
            "local={local}: aborted and unresolved, a replica opened now serves neither"
        );

        writer.faults.clear_rules();
        let _ = writer.faults.deliver(decision).await;
        writer
            .faults
            .respond(decision)
            .expect("answer the decision");
        let error = tokio::time::timeout(WAIT, write)
            .await
            .expect("the write finishes")
            .expect("the write's task")
            .expect_err("the write was aborted");
        assert!(
            error.to_string().contains("was aborted"),
            "the writer reports the abort: {error}"
        );
        assert_eq!(location.prepared(EAST).await, 0, "east resolved the abort");
        assert_eq!(location.prepared(WEST).await, 0, "west resolved the abort");
        assert_eq!(
            replica.partitions().await,
            (vec![1], vec![2]),
            "local={local}: resolved as aborted, the replica serves neither"
        );
    }
}

/// How many requests a replica's follow of each partition sends, by what
/// they read, with no transaction prepared and with one prepared and
/// undecided: `(partition heads, transaction records, other)`.
async fn follow_requests(replica: &Replica, children: &[String]) -> (usize, usize, usize) {
    let before = replica.faults.log().len();
    for child in children {
        replica
            .catalog
            .follow_commits(child, 0)
            .await
            .expect("follow the partition");
    }
    let log = replica.faults.log();
    let mut counts = (0, 0, 0);
    for request in &log[before..] {
        let path = request.path.as_ref();
        if path.contains("/partitions/") && path.ends_with("/head") {
            counts.0 += 1;
        } else if path.starts_with("transactions/") {
            counts.1 += 1;
        } else {
            counts.2 += 1;
        }
    }
    counts
}

/// The requests a replica's follow of a dataset's partitions sends: with no
/// transaction prepared, one conditional read of each partition's head and
/// nothing else; with one prepared and undecided in both partitions, also
/// one read of its decision and one of its intent for each partition that
/// holds it, on every follow until it is decided.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_replica_reads_a_transaction_record_only_while_a_partition_holds_it_prepared() {
    for local in [false, true] {
        let location = Location::new(local);
        let writer = Writer::create(&location).await;
        let replica = Replica::open(&location).await;
        let children = [writer.east.clone(), writer.west.clone()];
        let idle = follow_requests(&replica, &children).await;
        assert_eq!(idle, (2, 0, 0), "local={local}: idle follows");

        writer.arm(Op::Create, is_decision);
        let write = writer.overwrite(&[10, 11], &[20]);
        let decision = writer.held(None).await;
        let first = follow_requests(&replica, &children).await;
        let again = follow_requests(&replica, &children).await;
        eprintln!(
            "local={local}: requests per follow of both partitions (heads, transaction records, other): idle {idle:?}, prepared and undecided {first:?} then {again:?}"
        );
        assert_eq!(
            first.1, 4,
            "local={local}: a decision and an intent read per partition"
        );
        assert_eq!(
            again,
            (2, 4, 0),
            "local={local}: an unchanged head, and the records read again"
        );

        writer.faults.clear_rules();
        writer
            .faults
            .deliver(decision)
            .await
            .expect("the decision lands");
        writer
            .faults
            .respond(decision)
            .expect("answer the decision");
        tokio::time::timeout(WAIT, write)
            .await
            .expect("the write finishes")
            .expect("the write's task")
            .expect("the write commits");
        let resolved = follow_requests(&replica, &children).await;
        let settled = follow_requests(&replica, &children).await;
        eprintln!("local={local}: after the commit {resolved:?}, then idle again {settled:?}");
        assert_eq!(settled, (2, 0, 0), "local={local}: idle again");
    }
}

#[cfg(feature = "partition-table-provider")]
mod parent {
    //! Scans of the partitioned table itself, as the accelerator serves it:
    //! the union of its partitions' tables.

    use super::*;
    use cayenne::CayennePartitionCreator;
    use datafusion::prelude::col;
    use datafusion_table_providers::UnsupportedTypeAction;
    use runtime_table_partition::expression::PartitionedBy;
    use runtime_table_partition::provider::PartitionTableProvider;

    impl Replica {
        /// Register the partitioned table `orders` over its partitions.
        async fn register_parent(&self) {
            let parent = self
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
                Arc::clone(&self.catalog) as Arc<dyn MetadataCatalog>,
                parent,
                UnsupportedTypeAction::Error,
                Vec::new(),
                None,
                VortexConfig::default(),
                Some(self.data_store()),
                Vec::new(),
                None,
                self.ctx.runtime_env(),
            );
            let provider = PartitionTableProvider::new(Arc::new(creator), partition_by, schema())
                .await
                .expect("the partitioned table");
            self.ctx
                .register_table(DATASET, Arc::new(provider))
                .expect("register the partitioned table");
        }

        async fn parent_ids(&self) -> Vec<i64> {
            self.ids(&format!("SELECT id FROM {DATASET}")).await
        }
    }

    /// Which partition heads the replica's reads may fetch: the first one
    /// read, until the gate opens.
    #[derive(Default)]
    struct Gate {
        first: Option<Path>,
        open: bool,
    }

    fn is_partition_head(path: &Path) -> bool {
        path.as_ref().contains("/partitions/") && path.as_ref().ends_with("/head")
    }

    /// The ids a query over the partitioned table returns, checked to be
    /// all of a write's rows (`after`) or none of them (`before`), exactly.
    async fn all_or_none(replica: &Replica, before: &[i64], after: &[i64], step: &str) -> Vec<i64> {
        let ids = replica.parent_ids().await;
        assert!(
            ids == before || ids == after,
            "{step}: a torn read, {ids:?} is neither {before:?} (none of the write) nor {after:?} (all of it)"
        );
        ids
    }

    /// One query over the partitioned table at each state of a write across
    /// both partitions; each returns all of the write's rows or none, exactly.
    /// Then a write that commits entirely while a query has read one partition
    /// and not yet the other: that query returns the newer write whole.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_replica_shows_a_cross_partition_transaction_in_every_partition_or_none() {
        for local in [false, true] {
            let location = Location::new(local);
            let writer = Writer::create(&location).await;
            let replica = Arc::new(Replica::open(&location).await);
            replica.register_parent().await;
            let west_head = location.partition_log(WEST).await.join("head");
            assert_eq!(replica.parent_ids().await, [1, 2], "local={local}: before");

            // Prepared in both partitions, the decision held in flight.
            writer.arm(Op::Create, is_decision);
            let write = writer.overwrite(&[10, 11], &[20]);
            let decision = writer.held(None).await;
            assert_eq!(location.prepared(EAST).await, 1);
            assert_eq!(location.prepared(WEST).await, 1);
            let step = format!("local={local}: prepared, no decision");
            let ids = all_or_none(&replica, &[1, 2], &[10, 11, 20], &step).await;
            assert_eq!(ids, [1, 2], "{step}");

            // Decided: east's `Resolve` lands, west's is held.
            let held_west = west_head.clone();
            writer.arm(Op::Cas, move |path| path == &held_west);
            writer
                .faults
                .deliver(decision)
                .await
                .expect("the decision lands");
            writer
                .faults
                .respond(decision)
                .expect("answer the decision");
            let west_resolve = writer.held(Some(decision)).await;
            tokio::time::timeout(WAIT, async {
                while location.prepared(EAST).await != 0 {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            })
            .await
            .expect("east's Resolve lands");
            assert_eq!(location.prepared(WEST).await, 1);
            let step = format!("local={local}: east resolved, west prepared");
            let ids = all_or_none(&replica, &[1, 2], &[10, 11, 20], &step).await;
            assert_eq!(ids, [10, 11, 20], "{step}");
            writer.faults.clear_rules();
            writer
                .faults
                .deliver(west_resolve)
                .await
                .expect("west's Resolve lands");
            writer
                .faults
                .respond(west_resolve)
                .expect("answer west's Resolve");
            tokio::time::timeout(WAIT, write)
                .await
                .expect("the write finishes")
                .expect("the write's task")
                .expect("the write commits");
            let step = format!("local={local}: resolved");
            let ids = all_or_none(&replica, &[1, 2], &[10, 11, 20], &step).await;
            assert_eq!(ids, [10, 11, 20], "{step}");

            // The next write's decision recorded, its answer held: no
            // `Resolve` lands in either partition.
            writer.arm(Op::Create, is_decision);
            let write = writer.overwrite(&[30], &[40]);
            // Held requests stay listed once answered: wait for a newer one.
            let decision = writer.held(Some(west_resolve)).await;
            writer
                .faults
                .deliver(decision)
                .await
                .expect("the decision lands");
            assert_eq!(location.prepared(EAST).await, 1);
            assert_eq!(location.prepared(WEST).await, 1);
            let step = format!("local={local}: decided, no Resolve");
            let ids = all_or_none(&replica, &[10, 11, 20], &[30, 40], &step).await;
            assert_eq!(ids, [30, 40], "{step}");
            writer.faults.clear_rules();
            writer
                .faults
                .respond(decision)
                .expect("answer the decision");
            tokio::time::timeout(WAIT, write)
                .await
                .expect("the write finishes")
                .expect("the write's task")
                .expect("the write commits");

            // A query reads its first partition, and its read of the second is
            // held while the next write commits entirely.
            let gate = Arc::new(parking_lot::Mutex::new(Gate::default()));
            replica.faults.gate_polls({
                let gate = Arc::clone(&gate);
                move |path: &Path| {
                    if !is_partition_head(path) {
                        return false;
                    }
                    let mut gate = gate.lock();
                    if gate.open {
                        return false;
                    }
                    match &gate.first {
                        None => {
                            gate.first = Some(path.clone());
                            false
                        }
                        Some(first) => path != first,
                    }
                }
            });
            let query = tokio::spawn({
                let replica = Arc::clone(&replica);
                async move {
                    all_or_none(
                        &replica,
                        &[30, 40],
                        &[50, 60],
                        "a query across the next write",
                    )
                    .await
                }
            });
            tokio::time::timeout(WAIT, replica.faults.wait_gated(1))
                .await
                .expect("the query reads its second partition");
            writer
                .overwrite(&[50], &[60])
                .await
                .expect("the write's task")
                .expect("the next write commits");
            gate.lock().open = true;
            replica.faults.open_reads();
            assert_eq!(
                tokio::time::timeout(WAIT, query)
                    .await
                    .expect("the query finishes")
                    .expect("the query's task"),
                [50, 60],
                "local={local}: the query that read one partition before the write serves it whole"
            );
            assert_eq!(replica.parent_ids().await, [50, 60]);
        }
    }
}
