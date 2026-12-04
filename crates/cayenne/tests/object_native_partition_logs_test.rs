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

//! Storage-shape, crash-order and cross-partition transaction integration checks.
use arrow::{
    array::Int64Array,
    datatypes::{DataType, Field, Schema},
    record_batch::RecordBatch,
};
use cayenne::{
    MetadataCatalog,
    metadata::{CreateTableOptions, InlinedData, PartitionMetadata, VortexConfig},
    metastore::object_native::{ObjectNativeCatalog, OverwriteCommit},
};
use cayenne_metastore_actions::{DatasetState, proto::LogShape};
use futures::TryStreamExt;
use object_store::{ObjectStore, ObjectStoreExt, memory::InMemory, path::Path};
use object_store_sim::{
    Op,
    fault::{Fault, FaultStore},
};
use prost::Message;
use std::{sync::Arc, time::Duration};

struct Fixture {
    _directory: tempfile::TempDir,
    faults: Arc<FaultStore>,
    store: Arc<dyn ObjectStore>,
    catalog: Arc<ObjectNativeCatalog>,
    parent: String,
}

fn options(name: &str, partitioned: bool) -> CreateTableOptions {
    CreateTableOptions {
        table_name: name.into(),
        schema: Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)])),
        primary_key: vec![],
        on_conflict: None,
        base_path: "s3://bucket/v1/datasets/orders/data".into(),
        partition_column: partitioned.then(|| "region".into()),
        vortex_config: VortexConfig::default(),
    }
}

impl Fixture {
    async fn new(local: bool, shape: LogShape) -> Self {
        let directory = tempfile::tempdir().expect("directory");
        let backend: Arc<dyn ObjectStore> = if local {
            Arc::new(
                object_store_occ::LocalConditionalPut::new_durable(directory.path())
                    .expect("local store"),
            )
        } else {
            Arc::new(InMemory::new())
        };
        let faults = Arc::new(FaultStore::new(backend));
        let store: Arc<dyn ObjectStore> = Arc::clone(&faults) as Arc<dyn ObjectStore>;
        let catalog = Arc::new(
            ObjectNativeCatalog::create_with_config(
                Arc::clone(&store),
                Path::from("catalog"),
                cayenne::metastore::object_native::NativeCatalogConfig {
                    log: object_store_occ::headlog::HeadLogConfig {
                        batch_max_records: 2,
                        ..Default::default()
                    },
                    checkpoint_after_batches: 1,
                    publish_attempts: 0,
                    retry_delay: Duration::from_millis(1),
                    ..Default::default()
                },
            )
            .await
            .expect("catalog"),
        );
        let parent = catalog
            .create_table_with_log_shape(options("orders", true), shape)
            .await
            .expect("parent");
        Self {
            _directory: directory,
            faults,
            store,
            catalog,
            parent,
        }
    }

    async fn register(&self, value: &str) -> String {
        self.catalog
            .add_partition(PartitionMetadata::new_composite(
                self.parent.clone(),
                vec!["region".into()],
                vec![value.into()],
                "s3://bucket/v1/datasets/orders/data".into(),
                false,
            ))
            .await
            .expect("register partition");
        cayenne::partition_naming::partition_child_candidate_names("orders", &[value.into()])[0]
            .clone()
    }

    async fn child(&self, value: &str) -> String {
        let name = self.register(value).await;
        let child = self
            .catalog
            .create_table(options(&name, false))
            .await
            .expect("child");
        self.catalog
            .reserve_sequence_numbers(&child, 1)
            .await
            .expect("allocate data sequence");
        child
    }

    async fn reopen(&self) -> ObjectNativeCatalog {
        ObjectNativeCatalog::open(Arc::clone(&self.store), Path::from("catalog"))
            .await
            .expect("reopen")
    }
}

fn data(table: &str, values: &[i64]) -> InlinedData {
    let schema = options("unused", false).schema;
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![Arc::new(Int64Array::from(values.to_vec()))],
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
        record_count: i64::try_from(values.len()).expect("row count"),
        sequence_number: 1,
        created_at: String::new(),
    }
}

async fn rows(catalog: ObjectNativeCatalog, children: &[String]) -> Vec<i64> {
    let store = catalog.store();
    let catalog: Arc<dyn MetadataCatalog> = Arc::new(catalog);
    let ctx = datafusion::prelude::SessionContext::new();
    let mut rows = Vec::new();
    let mut seen = Vec::new();
    for name in catalog.list_table_names().await.expect("table names") {
        let metadata = catalog.get_table(&name).await.expect("table metadata");
        if !children.contains(&metadata.table_id) {
            continue;
        }
        seen.push(metadata.table_id);
        let table = crate::common::table_builder_on_store(
            Arc::clone(&catalog),
            ctx.runtime_env(),
            cayenne::metadata::ObjectStoreConfig {
                url: url::Url::parse(&metadata.path).expect("data url"),
                store: Arc::clone(&store),
            },
        )
        .open(&name)
        .await
        .expect("open child provider");
        for batch in ctx
            .read_table(Arc::new(table))
            .expect("scan")
            .collect()
            .await
            .expect("execute scan")
        {
            rows.extend(
                batch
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
    seen.sort();
    let mut expected = children.to_vec();
    expected.sort();
    assert_eq!(seen, expected, "every requested child was scanned");
    rows.sort_unstable();
    rows
}

async fn objects(store: &Arc<dyn ObjectStore>, prefix: &str) -> Vec<String> {
    let mut keys: Vec<_> = store
        .list(Some(&Path::from(prefix)))
        .map_ok(|meta| meta.location.to_string())
        .try_collect()
        .await
        .expect("list");
    keys.sort();
    keys
}

async fn state(store: &Arc<dyn ObjectStore>, prefix: Path) -> DatasetState {
    let (_, opened) = object_store_occ::headlog::Reader::open(Arc::clone(store), prefix)
        .await
        .expect("read log");
    // The public action replay is independent of catalog routing.
    let mut state = DatasetState::default();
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

#[tokio::test]
async fn each_partition_commits_to_its_own_log() {
    for local in [false, true] {
        let f = Fixture::new(local, LogShape::Partition).await;
        let a = f.child("east").await;
        let b = f.child("west").await;
        f.catalog
            .add_inlined_data(data(&a, &[1, 1, 3]))
            .await
            .expect("east data");
        f.catalog
            .add_inlined_data(data(&b, &[2, 4]))
            .await
            .expect("west data");
        for value in ["east", "west"] {
            let prefix = f
                .catalog
                .partition_log("orders", &[value.into()])
                .expect("partition route");
            assert_eq!(
                objects(&f.store, prefix.as_ref())
                    .await
                    .iter()
                    .filter(|key| key.ends_with("/head"))
                    .count(),
                1
            );
        }
        let parent = state(
            &f.store,
            f.catalog.dataset_log("orders").expect("dataset log"),
        )
        .await;
        assert_eq!(parent.tables.keys().collect::<Vec<_>>(), vec![&f.parent]);
        assert_eq!(parent.tables[&f.parent].inlined_data.len(), 0);
        assert_eq!(parent.tables[&f.parent].files.len(), 0);
        assert_eq!(rows(f.reopen().await, &[a, b]).await, vec![1, 1, 2, 3, 4]);
    }
}

#[tokio::test]
async fn a_write_across_partitions_commits_through_an_intent() {
    for local in [false, true] {
        let f = Fixture::new(local, LogShape::Partition).await;
        let a = f.child("east").await;
        let b = f.child("west").await;
        f.faults.arm(
            Op::Create,
            |p| p.as_ref().ends_with("/decision"),
            Fault::Hold,
        );
        let task = tokio::spawn({
            let catalog = Arc::clone(&f.catalog);
            let a = a.clone();
            let b = b.clone();
            async move {
                let da = data(&a, &[1, 1, 3]);
                let db = data(&b, &[2, 4]);
                catalog
                    .commit_overwrites(&[
                        OverwriteCommit {
                            table_id: &a,
                            new_snapshot_id: &uuid::Uuid::now_v7().to_string(),
                            inlined: Some(&da),
                            delete_files: &[],
                            files: None,
                        },
                        OverwriteCommit {
                            table_id: &b,
                            new_snapshot_id: &uuid::Uuid::now_v7().to_string(),
                            inlined: Some(&db),
                            delete_files: &[],
                            files: None,
                        },
                    ])
                    .await
            }
        });
        let held = tokio::time::timeout(Duration::from_secs(10), f.faults.wait_held(None))
            .await
            .expect("write used the intent protocol");
        assert_eq!(
            objects(&f.store, "transactions")
                .await
                .iter()
                .map(|key| key.rsplit('/').next().expect("name"))
                .collect::<Vec<_>>(),
            vec!["intent"]
        );
        let intent_key = objects(&f.store, "transactions").await[0].clone();
        let intent_bytes = f
            .store
            .get(&Path::from(intent_key))
            .await
            .expect("intent")
            .bytes()
            .await
            .expect("intent bytes");
        let intent =
            cayenne_metastore_actions::proto::Intent::decode(intent_bytes).expect("decode intent");
        let mut participants: Vec<_> = intent.participants.into_iter().map(|p| p.folder).collect();
        participants.sort();
        let mut expected: Vec<_> = ["east", "west"]
            .iter()
            .map(|value| {
                f.catalog
                    .partition_log("orders", &[(*value).into()])
                    .expect("partition log")
                    .as_ref()
                    .strip_prefix("datasets/")
                    .expect("dataset folder")
                    .to_string()
            })
            .collect();
        expected.sort();
        assert_eq!(participants, expected);
        f.faults.clear_rules();
        f.faults.deliver(held).await.expect("decision");
        f.faults.respond(held).expect("response");
        task.await.expect("task").expect("commit");
        assert_eq!(
            objects(&f.store, "transactions").await,
            Vec::<String>::new()
        );
        assert_eq!(rows(f.reopen().await, &[a, b]).await, vec![1, 1, 2, 3, 4]);
    }
}

#[tokio::test]
async fn a_partition_log_is_registered_before_its_data_is_acknowledged() {
    for local in [false, true] {
        let f = Fixture::new(local, LogShape::Partition).await;
        f.faults.arm(
            Op::Create,
            |p| p.as_ref().contains("/partitions/") && p.as_ref().ends_with("/head"),
            Fault::Hold,
        );
        let task = tokio::spawn({
            let catalog = Arc::clone(&f.catalog);
            let parent = f.parent.clone();
            async move {
                cayenne::catalog::with_deferred_commits(async {
                    catalog
                        .add_partition(PartitionMetadata::new_composite(
                            parent,
                            vec!["region".into()],
                            vec!["east".into()],
                            "s3://bucket/v1/datasets/orders/data".into(),
                            false,
                        ))
                        .await
                        .expect("register");
                    let name = cayenne::partition_naming::partition_child_candidate_names(
                        "orders",
                        &["east".into()],
                    )[0]
                    .clone();
                    let child = catalog.create_table(options(&name, false)).await?;
                    catalog.reserve_sequence_numbers(&child, 1).await?;
                    catalog.add_inlined_data(data(&child, &[1, 1, 3])).await
                })
                .await
            }
        });
        tokio::time::timeout(Duration::from_secs(10), f.faults.wait_held(None))
            .await
            .expect("child head creation held");
        task.abort();
        assert!(task.await.expect_err("crashed task").is_cancelled());
        f.faults.clear_rules();
        // Crash after registration, before the head is created: the durable
        // registry names an empty partition, with no child data acknowledged.
        let reopened = f.reopen().await;
        assert_eq!(
            reopened
                .get_partitions(&f.parent)
                .await
                .expect("registry")
                .iter()
                .map(|p| p.partition_values.clone())
                .collect::<Vec<_>>(),
            vec![vec!["east".to_string()]]
        );
        let prefix = reopened
            .partition_log("orders", &["east".into()])
            .expect("recovered registration");
        assert_eq!(
            objects(&f.store, prefix.as_ref())
                .await
                .iter()
                .filter(|key| key.ends_with("/head"))
                .count(),
            1
        );
        let name =
            cayenne::partition_naming::partition_child_candidate_names("orders", &["east".into()])
                [0]
            .clone();
        let child = reopened
            .create_table(options(&name, false))
            .await
            .expect("retry creates registered log");
        assert_eq!(rows(reopened, &[child]).await, Vec::<i64>::new());
    }
}

#[tokio::test]
async fn opening_a_dataset_in_the_other_shape_is_refused() {
    for local in [false, true] {
        for legacy in [false, true] {
            for (stored, requested, expected) in [
                (
                    LogShape::Dataset,
                    LogShape::Partition,
                    "Dataset 'orders' (cayenne) was written by a single Spice instance, which keeps every partition in one log, so a cluster's executors cannot each write their partitions. Run it outside the cluster, or start it once with `acceleration.mode: file_create` to reload it from its source.",
                ),
                (
                    LogShape::Partition,
                    LogShape::Dataset,
                    "Dataset 'orders' (cayenne) was written by a Spice cluster, which keeps one log per partition, so a single Spice instance cannot open it. Run it in the cluster, or start it once with `acceleration.mode: file_create` to reload it from its source.",
                ),
            ] {
                if legacy && stored != LogShape::Dataset {
                    continue;
                }
                let f = Fixture::new(local, stored).await;
                let catalog = if legacy {
                    catalog_with_legacy_registry_entry(&f).await
                } else {
                    f.reopen().await
                };
                let error = catalog
                    .create_table_with_log_shape(options("orders", true), requested)
                    .await
                    .expect_err("shape mismatch");
                assert!(matches!(
                    error,
                    cayenne::catalog::CatalogError::LogShapeMismatch { .. }
                ));
                assert_eq!(error.to_string(), expected);
            }
        }
    }
}

#[tokio::test]
async fn dataset_log_shape_keeps_children_in_one_log() {
    for local in [false, true] {
        let f = Fixture::new(local, LogShape::Dataset).await;
        let a = f.child("east").await;
        let b = f.child("west").await;
        f.catalog
            .add_inlined_data(data(&a, &[1, 1, 3]))
            .await
            .expect("east");
        f.catalog
            .add_inlined_data(data(&b, &[2, 4]))
            .await
            .expect("west");
        assert_eq!(
            objects(&f.store, "datasets")
                .await
                .into_iter()
                .filter(|key| key.contains("/partitions/"))
                .collect::<Vec<_>>(),
            Vec::<String>::new()
        );
        let parent = state(
            &f.store,
            f.catalog.dataset_log("orders").expect("dataset log"),
        )
        .await;
        let mut ids = parent.tables.keys().cloned().collect::<Vec<_>>();
        ids.sort();
        let mut expected = vec![f.parent.clone(), a.clone(), b.clone()];
        expected.sort();
        assert_eq!(ids, expected);
        assert_eq!(rows(f.reopen().await, &[a, b]).await, vec![1, 1, 2, 3, 4]);
    }
}

/// An interrupted Resolve leaves a prepared record on a partition log. Its
/// automatic recovery must read the catalog-level decision before accepting a
/// later write, without requiring a catalog restart.
#[tokio::test]
async fn an_unresolved_partition_reads_the_catalog_level_decision() {
    for local in [false, true] {
        let f = Fixture::new(local, LogShape::Partition).await;
        let a = f.child("east").await;
        let b = f.child("west").await;
        f.faults.arm(
            Op::Create,
            |p| p.as_ref().ends_with("/decision"),
            Fault::Hold,
        );
        let task = tokio::spawn({
            let catalog = Arc::clone(&f.catalog);
            let a = a.clone();
            let b = b.clone();
            async move {
                let da = data(&a, &[1, 1, 3]);
                let db = data(&b, &[2, 4]);
                catalog
                    .commit_overwrites(&[
                        OverwriteCommit {
                            table_id: &a,
                            new_snapshot_id: &uuid::Uuid::now_v7().to_string(),
                            inlined: Some(&da),
                            delete_files: &[],
                            files: None,
                        },
                        OverwriteCommit {
                            table_id: &b,
                            new_snapshot_id: &uuid::Uuid::now_v7().to_string(),
                            inlined: Some(&db),
                            delete_files: &[],
                            files: None,
                        },
                    ])
                    .await
            }
        });
        let held = tokio::time::timeout(Duration::from_secs(10), f.faults.wait_held(None))
            .await
            .expect("decision held");
        let east_head = f
            .catalog
            .partition_log("orders", &["east".into()])
            .expect("partition")
            .join("head");
        let fail = east_head.clone();
        f.faults
            .arm(Op::Cas, move |path| path == &fail, Fault::Fail);
        f.faults.fail_while(Op::Get, move |path| path == &east_head);
        f.faults.deliver(held).await.expect("commit decision lands");
        f.faults.respond(held).expect("decision response");
        tokio::time::timeout(Duration::from_secs(10), task)
            .await
            .expect("commit reports durable decision")
            .expect("task")
            .expect("committed");
        f.faults.clear_rules();
        // Wait on the actual ability to allocate a sequence, since the state
        // slot's automatic recovery runs in a background task.
        let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
        let next = tokio::time::timeout(Duration::from_secs(11), async {
            loop {
                match f.catalog.reserve_sequence_numbers(&a, 1).await {
                    Ok(sequence) => break sequence,
                    Err(error) => {
                        assert!(
                            tokio::time::Instant::now() < deadline,
                            "partition did not recover: {error}"
                        );
                        tokio::time::sleep(Duration::from_millis(10)).await;
                    }
                }
            }
        })
        .await
        .expect("partition accepts writes after resolving the catalog-level decision");
        assert_eq!(next, 2);
        let mut later = data(&a, &[9]);
        later.sequence_number = next;
        f.catalog
            .add_inlined_data(later)
            .await
            .expect("later write");
        let entries = f.catalog.get_inlined_data(&a).await.expect("resolved rows");
        let mut actual = Vec::new();
        for entry in entries {
            for batch in arrow::ipc::reader::StreamReader::try_new(
                std::io::Cursor::new(entry.data_ipc),
                None,
            )
            .expect("IPC")
            {
                actual.extend(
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
        actual.sort_unstable();
        assert_eq!(actual, vec![1, 1, 3, 9]);
        assert_eq!(
            rows(f.reopen().await, &[a, b]).await,
            vec![1, 1, 2, 3, 4, 9]
        );
    }
}

#[tokio::test]
async fn a_legacy_child_name_remains_a_standalone_dataset() {
    for local in [false, true] {
        let f = Fixture::new(local, LogShape::Partition).await;
        let standalone = f
            .catalog
            .create_table(options("orders_east", false))
            .await
            .expect("standalone");
        f.catalog
            .reserve_sequence_numbers(&standalone, 1)
            .await
            .expect("sequence");
        f.catalog
            .add_inlined_data(data(&standalone, &[99]))
            .await
            .expect("sentinel");
        f.child("east").await;
        assert_eq!(
            f.catalog
                .create_table(options("orders_east", false))
                .await
                .expect("reopen standalone"),
            standalone
        );
        // Created after its partition is registered, the legacy name is still a
        // dataset of its own, never a table on the partitioned parent's log.
        f.child("west").await;
        let later = f
            .catalog
            .create_table(options("orders_west", false))
            .await
            .expect("standalone created after the partition");
        assert!(
            f.catalog.dataset_log("orders_west").is_some(),
            "'orders_west' has its own dataset log"
        );
        let parent = state(
            &f.store,
            f.catalog.dataset_log("orders").expect("dataset log"),
        )
        .await;
        assert!(
            !parent.tables.contains_key(&later),
            "'orders_west' is not on the parent's log"
        );
        let reopened = f.reopen().await;
        assert_eq!(
            reopened
                .create_table(options("orders_east", false))
                .await
                .expect("reopen standalone after restart"),
            standalone
        );
        assert_eq!(rows(reopened, &[standalone]).await, vec![99]);
    }
}

/// Seed the former registry layout with the real table's checkpoint actions and
/// schema blobs. Its zero-valued shape field is absent from the wire record.
async fn catalog_with_legacy_registry_entry(fixture: &Fixture) -> ObjectNativeCatalog {
    use cayenne_metastore_actions::{Action, Kind, proto};
    use object_store_occ::headlog::{HeadLogConfig, Outcome, Reader, Writer};
    let dataset = fixture.catalog.dataset_log("orders").expect("dataset log");
    let parent = state(&fixture.store, dataset.clone()).await;
    let mut record = cayenne_metastore_actions::state_as_record(
        &parent.tables[&fixture.parent],
        &fixture.parent,
    );
    record.actions.push(Action::new(Kind::AdvanceSourcePosition(
        proto::AdvanceSourcePosition {
            source: "cayenne:datasets".into(),
            partition: "orders".into(),
            position: vec![],
            clear: true,
        },
    )));
    for object in objects(&fixture.store, &format!("{dataset}/objects")).await {
        let bytes = fixture
            .store
            .get(&Path::from(object.clone()))
            .await
            .expect("schema blob")
            .bytes()
            .await
            .expect("blob bytes");
        let relative = object
            .strip_prefix(&format!("{dataset}/"))
            .expect("dataset-relative blob");
        fixture
            .store
            .put(&Path::from(format!("catalog/{relative}")), bytes.into())
            .await
            .expect("copy legacy schema blob");
    }
    let prefix = Path::from("catalog");
    let (reader, _) = Reader::open(Arc::clone(&fixture.store), prefix.clone())
        .await
        .expect("registry head");
    let before = reader.state().head.commit;
    let mut writer = Writer::take_over(
        Arc::clone(&fixture.store),
        prefix,
        HeadLogConfig::default(),
        reader.state().head.lease + 1,
    )
    .await
    .expect("seed legacy layout");
    let attempt = writer
        .prepare_group(vec![record.encode_to_vec().into()])
        .await
        .expect("prepare legacy record");
    assert_eq!(
        writer.commit(&attempt).await.expect("legacy record"),
        Outcome::Accepted { commit: before + 1 }
    );
    fixture.reopen().await
}

/// A crash while a partition publication is in flight cannot leave its parent
/// source position durable. Exercise both acknowledgement entry points.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_parent_position_never_precedes_its_partition_data() {
    for local in [false, true] {
        for all in [false, true] {
            let fixture = Fixture::new(local, LogShape::Partition).await;
            let child = fixture.child("east").await;
            let head = fixture
                .catalog
                .partition_log("orders", &["east".into()])
                .expect("partition log")
                .join("head");
            fixture
                .faults
                .arm(Op::Cas, move |path| path == &head, Fault::Hold);
            let task = tokio::spawn({
                let catalog = Arc::clone(&fixture.catalog);
                let child = child.clone();
                let parent = fixture.parent.clone();
                async move {
                    cayenne::catalog::with_deferred_commits(async {
                        catalog
                            .add_inlined_data(data(&child, &[7, 8]))
                            .await
                            .expect("stage rows");
                        catalog
                            .set_sidecar_value("pg/orders", Some(b"lsn-8".to_vec()))
                            .await
                            .expect("stage parent position");
                        if all {
                            catalog.commit_pending().await
                        } else {
                            catalog.commit_pending_for(&parent).await
                        }
                    })
                    .await
                }
            });
            let request =
                tokio::time::timeout(Duration::from_secs(30), fixture.faults.wait_held(None))
                    .await
                    .expect("partition publication sent");
            task.abort();
            assert!(
                task.await
                    .expect_err("simulated process loss")
                    .is_cancelled()
            );
            fixture.faults.clear_rules();
            fixture
                .faults
                .drop_response(request)
                .expect("discard response to stopped process");
            // Registration flushes the parent independently of the failed child.
            // It must not publish a position left behind by the cancelled call.
            fixture.register("west").await;
            let reopened = fixture.reopen().await;
            let position = reopened
                .sidecar_value("pg/orders")
                .await
                .expect("durable position");
            assert_eq!(
                rows(reopened, std::slice::from_ref(&child)).await,
                Vec::<i64>::new(),
                "local={local}, all={all}: unpublished partition rows"
            );
            assert_eq!(
                position, None,
                "local={local}, all={all}: source position must not precede rows"
            );
            let writer = fixture.reopen().await;
            cayenne::catalog::with_deferred_commits(async {
                writer
                    .add_inlined_data(data(&child, &[7, 8]))
                    .await
                    .expect("restage rows");
                writer
                    .set_sidecar_value_and_counters(
                        "pg/orders",
                        Some(Some(b"lsn-8".to_vec())),
                        &[("epoch".into(), 8)],
                    )
                    .await
                    .expect("stage position after data");
                writer
                    .advance_sidecar_counters("pg/orders", &[("epoch".into(), 9)])
                    .await
                    .expect("advance counter after data");
                if all {
                    writer.commit_pending().await
                } else {
                    writer.commit_pending_for(&fixture.parent).await
                }
            })
            .await
            .expect("acknowledge rows and position");
            let reopened = fixture.reopen().await;
            assert_eq!(
                reopened
                    .sidecar_value("pg/orders")
                    .await
                    .expect("saved position"),
                Some(b"lsn-8".to_vec())
            );
            assert_eq!(
                reopened
                    .sidecar_counters("pg/orders")
                    .await
                    .expect("saved counter"),
                vec![("epoch".into(), 9)]
            );
            assert_eq!(
                rows(reopened, std::slice::from_ref(&child)).await,
                vec![7, 8]
            );
        }
    }
}
