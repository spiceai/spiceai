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

use super::*;
use arrow::{
    array::{Array, AsArray, Int64Array, StringArray},
    datatypes::{DataType, Field, Schema},
    record_batch::RecordBatch,
};
use cayenne::{
    CayenneCatalog, CayenneTableProviderBuilder, MetadataCatalog, RebuildableWrite,
    metadata::{CdcDurability, CreateTableOptions, DeletionMode, VortexConfig},
};
use datafusion::logical_expr::{col, lit};
use datafusion::{
    common::TableReference, datasource::memory::MemorySourceConfig, logical_expr::dml::InsertOp,
    physical_plan::collect,
};
use datafusion_table_providers::util::{
    column_reference::ColumnReference, on_conflict::OnConflict,
};
use runtime_acceleration::change_sink::batching::{AppendIngress, CoalescingLimits};
use runtime_acceleration::change_sink::{ChangeBatch, ChangeSink, ScopedRows, SetKey};
use std::collections::BTreeMap;
use std::time::Duration;
use tokio::runtime::Handle;

async fn table(
    ctx: &SessionContext,
    shards: usize,
) -> (Arc<CayenneTableProvider>, tempfile::TempDir) {
    let dir = tempfile::tempdir().expect("table directory");
    let catalog: Arc<dyn MetadataCatalog> = Arc::new(
        CayenneCatalog::new(format!(
            "sqlite://{}",
            dir.path().join("catalog.db").display()
        ))
        .expect("catalog"),
    );
    catalog.init().await.expect("initialize catalog");
    let provider = CayenneTableProviderBuilder::new(catalog, ctx.runtime_env())
        .create(CreateTableOptions {
            table_name: "rebuildable".into(),
            schema: Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)])),
            primary_key: vec!["id".into()],
            on_conflict: Some(OnConflict::Upsert(ColumnReference::new(vec!["id".into()]))),
            base_path: dir.path().join("data").to_string_lossy().into_owned(),
            partition_column: None,
            vortex_config: VortexConfig {
                cdc_durability: CdcDurability::Memory,
                deletion_mode: DeletionMode::Key,
                cdc_mem_tier_shards: shards,
                cdc_mem_tier_checkpoint_interval_ms: 0,
                compaction_background_interval_ms: 0,
                ..VortexConfig::default()
            },
        })
        .await
        .expect("create native table");
    (Arc::new(provider), dir)
}

fn batch(table: &CayenneTableProvider, ids: Vec<i64>) -> RecordBatch {
    RecordBatch::try_new(table.schema(), vec![Arc::new(Int64Array::from(ids))]).expect("rows")
}

async fn write(
    sink: &ChangeSink,
    table: &CayenneTableProvider,
    ids: Vec<i64>,
    recovery: Recovery,
) -> StorageDurability {
    let receipt = sink
        .reserve()
        .await
        .expect("capacity")
        .submit(
            ChangeBatch::append(table.schema(), vec![batch(table, ids)]).expect("append"),
            WriteOptions {
                recovery,
                ..WriteOptions::default()
            },
        )
        .expect("admission")
        .wait()
        .await
        .expect("write receipt");
    receipt.published().await.expect("published rows");
    receipt.durability
}

#[tokio::test]
async fn rebuildable_composed_rows_append_durably_without_source_callback() {
    for shards in [1, 4] {
        let ctx = SessionContext::new();
        let (table, _dir) = table(&ctx, shards).await;
        let target = spice_table::SpiceTable::over(
            Arc::new(spice_table::IndexLayer::new()),
            Arc::clone(&table) as Arc<dyn TableProvider>,
        ) as Arc<dyn TableProvider>;
        assert!(!target.is::<CayenneTableProvider>());
        let backend = CayenneChangeSinkBackend::try_new(ChangeSinkContext::new(
            TableReference::bare("rebuildable"),
            target,
        ))
        .expect("native binding through a write-transparent layer");
        let sink = ChangeSink::new(backend, ctx.clone(), &Handle::current(), 2);
        assert_eq!(
            write(&sink, &table, vec![1, 2], Recovery::Rebuildable).await,
            StorageDurability::NotPromised
        );
        assert!(
            !table.has_slot_advancer(),
            "cache writes must not invent source callbacks"
        );
        assert_eq!(
            ctx.read_table(Arc::clone(&table) as Arc<dyn TableProvider>)
                .expect("scan")
                .count()
                .await
                .expect("visible rows"),
            2
        );
        assert_eq!(
            table.checkpoint_mem_tier().await.expect("empty RAM tier"),
            0,
            "cache rows take the normal append path, not the RAM tier"
        );
        assert_eq!(
            write(&sink, &table, vec![2, 3], Recovery::Rebuildable).await,
            StorageDurability::NotPromised
        );
        assert_eq!(
            write(&sink, &table, vec![4], Recovery::Durable).await,
            StorageDurability::Durable
        );
        assert_eq!(
            ctx.read_table(Arc::clone(&table) as Arc<dyn TableProvider>)
                .expect("scan")
                .count()
                .await
                .expect("upsert plus durable transition"),
            4
        );
        sink.begin_close().wait().await.expect("drain");
    }
}

#[tokio::test]
async fn write_opaque_metadata_preserves_provider_fallback() {
    let ctx = SessionContext::new();
    let (table, _dir) = table(&ctx, 1).await;
    let target = data_components::metadata_enriched_table_provider(
        Arc::clone(&table) as Arc<dyn TableProvider>,
        std::collections::HashMap::from([("test_marker".into(), "wrapped".into())]),
        std::collections::HashMap::default(),
    );
    assert!(!target.is::<CayenneTableProvider>());
    assert_eq!(target.schema().metadata()["test_marker"], "wrapped");
    let context = ChangeSinkContext::new(TableReference::bare("rebuildable"), target);
    assert!(CayenneChangeSinkBackend::try_new(context.clone()).is_none());
    let sink = ChangeSink::new(
        Arc::new(ProviderChangeSinkBackend::new(context)),
        ctx.clone(),
        &Handle::current(),
        2,
    );
    assert_eq!(
        write(&sink, &table, vec![7], Recovery::Rebuildable).await,
        StorageDurability::NotPromised
    );
    assert!(!table.has_slot_advancer());
    assert_eq!(
        table.checkpoint_mem_tier().await.expect("empty RAM tier"),
        0
    );
    assert_eq!(
        ctx.read_table(table as Arc<dyn TableProvider>)
            .expect("scan")
            .count()
            .await
            .expect("provider-backed row"),
        1
    );
    sink.begin_close().wait().await.expect("drain fallback");
}

#[tokio::test]
async fn rebuildable_transition_preserves_replayable_cdc_durability_fence() {
    use arrow::{
        array::{ListArray, StringArray, StructArray},
        buffer::OffsetBuffer,
    };
    use std::sync::atomic::{AtomicU64, Ordering};

    struct ObservedFence(AtomicU64);
    #[async_trait]
    impl DurabilityObserver for ObservedFence {
        async fn on_durable(&self, epoch: u64) {
            self.0.store(epoch, Ordering::SeqCst);
        }

        async fn record_position(
            &self,
            _fence: u64,
        ) -> std::result::Result<(), Box<dyn std::error::Error + Send + Sync>> {
            Ok(())
        }
    }
    let ctx = SessionContext::new();
    let (table, _dir) = table(&ctx, 1).await;
    let backend = CayenneChangeSinkBackend::try_new(ChangeSinkContext::new(
        TableReference::bare("rebuildable"),
        Arc::clone(&table) as Arc<dyn TableProvider>,
    ))
    .expect("native backend");
    let sink = ChangeSink::new(backend, ctx, &Handle::current(), 2);
    let observer = Arc::new(ObservedFence(AtomicU64::new(0)));
    sink.set_durability_observer(Arc::clone(&observer) as Arc<dyn DurabilityObserver>);
    let keys = ListArray::try_new(
        Arc::new(Field::new("item", DataType::Utf8, false)),
        OffsetBuffer::new(vec![0_i32, 1].into()),
        Arc::new(StringArray::from(vec!["id"])),
        None,
    )
    .expect("keys");
    let record = RecordBatch::try_new(
        Arc::new(data_components::cdc::changes_schema(&table.schema())),
        vec![
            Arc::new(StringArray::from(vec!["u"])),
            Arc::new(keys),
            Arc::new(StructArray::from(batch(&table, vec![1]))),
        ],
    )
    .expect("source change");
    let receipt = sink
        .reserve()
        .await
        .expect("capacity")
        .submit(
            ChangeBatch::cdc(CdcBatch::try_new(record).expect("CDC batch")),
            WriteOptions {
                recovery: Recovery::Replayable,
                ..WriteOptions::default()
            },
        )
        .expect("admit CDC")
        .wait()
        .await
        .expect("CDC receipt");
    receipt.published().await.expect("CDC publication");
    let StorageDurability::Deferred(epoch) = receipt.durability else {
        panic!("CDC must report its pending storage epoch");
    };
    assert!(table.has_slot_advancer());
    assert_eq!(
        observer.0.load(Ordering::SeqCst),
        0,
        "publication cannot acknowledge a volatile write"
    );
    assert_eq!(
        write(&sink, &table, vec![2], Recovery::Rebuildable).await,
        StorageDurability::NotPromised
    );
    assert!(
        observer.0.load(Ordering::SeqCst) >= epoch,
        "transition must checkpoint the CDC prefix"
    );
    assert!(
        !table.has_slot_advancer(),
        "cache work has no source callback"
    );
    sink.begin_close().wait().await.expect("drain cache work");
}

#[tokio::test]
async fn rebuildable_permission_does_not_affect_unmarked_or_other_table_writes() {
    let ctx = SessionContext::new();
    let (first, _first_dir) = table(&ctx, 1).await;
    let (other, _other_dir) = table(&ctx, 1).await;
    let mut state = ctx.state();
    state
        .config_mut()
        .set_extension(Arc::new(RebuildableWrite::new(&first)));
    let marked = SessionContext::new_with_state(state);
    for (session, table) in [(&ctx, &first), (&marked, &other)] {
        let row = batch(table, vec![7]);
        let input =
            MemorySourceConfig::try_new_exec(&[vec![row]], table.schema(), None).expect("input");
        let plan = table
            .insert_into(&session.state(), input, InsertOp::Append)
            .await
            .expect("composed insert");
        collect(plan, session.task_ctx())
            .await
            .expect("insert execution");
        assert!(!table.has_slot_advancer());
        assert_eq!(
            table.checkpoint_mem_tier().await.expect("empty RAM tier"),
            0
        );
        assert_eq!(
            session
                .read_table(Arc::clone(table) as Arc<dyn TableProvider>)
                .expect("scan")
                .count()
                .await
                .expect("durable row"),
            1
        );
    }
}

/// Columns of a cached HTTP response: the request that produced it and its
/// payload. Like a cache dataset's, the primary key leaves out the body.
fn cache_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("request_path", DataType::Utf8, false),
        Field::new("request_query", DataType::Utf8, false),
        Field::new("request_body", DataType::Utf8, true),
        Field::new("content", DataType::Utf8, false),
    ]))
}

async fn cache_table(ctx: &SessionContext) -> (Arc<CayenneTableProvider>, tempfile::TempDir) {
    let dir = tempfile::tempdir().expect("table directory");
    let catalog: Arc<dyn MetadataCatalog> = Arc::new(
        CayenneCatalog::new(format!(
            "sqlite://{}",
            dir.path().join("catalog.db").display()
        ))
        .expect("catalog"),
    );
    catalog.init().await.expect("initialize catalog");
    let provider = CayenneTableProviderBuilder::new(catalog, ctx.runtime_env())
        .create(CreateTableOptions {
            table_name: "responses".into(),
            schema: cache_schema(),
            primary_key: vec!["request_query".into(), "request_path".into()],
            on_conflict: None,
            base_path: dir.path().join("data").to_string_lossy().into_owned(),
            partition_column: None,
            vortex_config: VortexConfig {
                cdc_durability: CdcDurability::Memory,
                deletion_mode: DeletionMode::Key,
                cdc_mem_tier_checkpoint_interval_ms: 0,
                compaction_background_interval_ms: 0,
                ..VortexConfig::default()
            },
        })
        .await
        .expect("create cache table");
    (Arc::new(provider), dir)
}

fn cache_lane() -> Arc<AppendIngress> {
    Arc::new(AppendIngress::new(
        &TableReference::bare("responses"),
        CoalescingLimits {
            max_inputs: 64,
            max_bytes: usize::MAX,
            max_age: Duration::from_millis(50),
        },
    ))
}

/// One cached response, written as the cache writer writes it: the scope is the
/// whole request, so it carries the body as well as the key.
fn cache_write(
    schema: &SchemaRef,
    lane: &Arc<AppendIngress>,
    (path, query, body): (&str, &str, Option<&str>),
    content: Option<&str>,
    replaces: bool,
) -> ChangeBatch {
    let body_filter = match body {
        Some(body) => col("request_body").eq(lit(body)),
        None => col("request_body").is_null(),
    };
    let scope = SetKey::from_filters(
        Arc::clone(schema),
        &[
            col("request_path").eq(lit(path)),
            col("request_query").eq(lit(query)),
            body_filter,
        ],
    )
    .expect("request scope");
    let rows = content
        .map(|content| {
            RecordBatch::try_new(
                Arc::clone(schema),
                vec![
                    Arc::new(StringArray::from(vec![path])),
                    Arc::new(StringArray::from(vec![query])),
                    Arc::new(StringArray::from(vec![body])),
                    Arc::new(StringArray::from(vec![content])),
                ],
            )
            .expect("response row")
        })
        .into_iter()
        .collect();
    let rows = ScopedRows::try_new(scope, Arc::clone(schema), rows).expect("cache write");
    let lane = Some(Arc::clone(lane));
    if replaces {
        ChangeBatch::Replace { rows, lane }
    } else {
        ChangeBatch::AppendScoped { rows, lane }
    }
}

type StoredResponse = (String, String, Option<String>, String);

async fn stored_responses(
    ctx: &SessionContext,
    table: &Arc<CayenneTableProvider>,
) -> Vec<StoredResponse> {
    let batches = ctx
        .read_table(Arc::clone(table) as Arc<dyn TableProvider>)
        .expect("scan")
        .collect()
        .await
        .expect("stored responses");
    let mut rows = Vec::new();
    for batch in &batches {
        let columns = (0..4)
            .map(|index| {
                arrow::compute::cast(batch.column(index), &DataType::Utf8).expect("text column")
            })
            .collect::<Vec<_>>();
        let [path, query, body, content] =
            [0, 1, 2, 3].map(|index| columns[index].as_string::<i32>());
        for row in 0..batch.num_rows() {
            rows.push((
                path.value(row).to_string(),
                query.value(row).to_string(),
                (!body.is_null(row)).then(|| body.value(row).to_string()),
                content.value(row).to_string(),
            ));
        }
    }
    rows.sort();
    rows
}

struct Xorshift(u64);

impl Xorshift {
    fn below(&mut self, bound: usize) -> usize {
        let mut state = self.0;
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        self.0 = state;
        usize::try_from(state % u64::try_from(bound).expect("bound fits u64"))
            .expect("remainder fits usize")
    }
}

/// Replaced cache scopes delete by primary key, without reading stored rows,
/// and must leave exactly what the scope delete leaves. Each seeded history is
/// applied in coalesced bursts to one Cayenne table through this backend and to
/// another through the provider backend, whose `DELETE` matches each scope's
/// full predicate. Both must match an in-memory model of the cache: one
/// response per key, a write refused while a response with another body holds
/// its key, and an empty replacement deleting only a response stored under its
/// own body.
#[tokio::test]
async fn cache_replacements_by_key_match_the_scope_delete() {
    const PATHS: [&str; 3] = ["/v1/devices", "/v1/sites", "/v1/users"];
    const QUERIES: [&str; 6] = ["a=1", "a=2", "a=3", "a=4", "a=5", "a=6"];
    const BODIES: [Option<&str>; 2] = [None, Some("{\"page\":2}")];
    const WRITES: usize = 200;
    // Replaced a stored key, replaced an absent key, refused, empty kept, empty deleted.
    let mut seen = [0_usize; 5];
    for seed in 1..=4_u64 {
        let ctx = SessionContext::new();
        let schema = cache_schema();
        let (keyed, _keyed_dir) = cache_table(&ctx).await;
        let (scoped, _scoped_dir) = cache_table(&ctx).await;
        let keyed_sink = ChangeSink::new(
            CayenneChangeSinkBackend::try_new(ChangeSinkContext::new(
                TableReference::bare("responses"),
                Arc::clone(&keyed) as Arc<dyn TableProvider>,
            ))
            .expect("native binding"),
            ctx.clone(),
            &Handle::current(),
            1024,
        );
        let scoped_sink = ChangeSink::new(
            Arc::new(
                ProviderChangeSinkBackend::new(ChangeSinkContext::new(
                    TableReference::bare("responses"),
                    Arc::clone(&scoped) as Arc<dyn TableProvider>,
                ))
                .with_ordered_replacement(),
            ),
            ctx.clone(),
            &Handle::current(),
            1024,
        );
        let lanes = [cache_lane(), cache_lane()];
        let mut random = Xorshift(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1);
        let mut model: BTreeMap<(&str, &str), (Option<&str>, String)> = BTreeMap::new();
        let mut expected_outcomes = Vec::with_capacity(WRITES);
        let (done, mut completions) = tokio::sync::mpsc::unbounded_channel();
        for index in 0..WRITES {
            let key = (
                PATHS[random.below(PATHS.len())],
                QUERIES[random.below(QUERIES.len())],
            );
            let body = BODIES[usize::from(random.below(5) == 0)];
            let held = model.get(&key).cloned();
            let content = format!("{seed}:{index}");
            let empty = random.below(8) == 0;
            // A fill appends only while nothing holds its key, as a proven-fresh fill does.
            let replaces = empty || held.is_some() || random.below(2) == 0;
            let refused = !empty && held.as_ref().is_some_and(|(stored, _)| *stored != body);
            let kind = match (&held, empty) {
                _ if refused => Some(2),
                (Some(_), false) => Some(0),
                (None, false) if replaces => Some(1),
                (Some((stored, _)), true) if *stored != body => Some(3),
                (Some(_), true) => Some(4),
                _ => None,
            };
            if let Some(kind) = kind {
                seen[kind] += 1;
            }
            expected_outcomes.push(!refused);
            if !refused {
                if !empty {
                    model.insert(key, (body, content.clone()));
                } else if held.is_some_and(|(stored, _)| stored == body) {
                    model.remove(&key);
                }
            }
            let rows = (!empty).then_some(content.as_str());
            for (sink_index, (sink, lane)) in [(&keyed_sink, &lanes[0]), (&scoped_sink, &lanes[1])]
                .into_iter()
                .enumerate()
            {
                let done = done.clone();
                sink.enqueue(
                    cache_write(&schema, lane, (key.0, key.1, body), rows, replaces),
                    WriteOptions {
                        recovery: Recovery::Rebuildable,
                        ..WriteOptions::default()
                    },
                    Box::new(move |result| {
                        let _ = done.send((
                            sink_index,
                            index,
                            result.map_err(|error| error.to_string()),
                        ));
                    }),
                )
                .await
                .expect("admitted");
            }
        }
        keyed_sink.flush().await.expect("flush key-delete sink");
        scoped_sink.flush().await.expect("flush scope-delete sink");
        let mut outcomes = [vec![None; WRITES], vec![None; WRITES]];
        for _ in 0..2 * WRITES {
            let (sink_index, index, result) =
                tokio::time::timeout(Duration::from_secs(30), completions.recv())
                    .await
                    .expect("every write completes")
                    .expect("completion delivered");
            if let Err(error) = &result {
                assert!(
                    error.contains("conflicts with a row outside the declared scope")
                        || error.contains("Unique key conflicts between scoped appends"),
                    "seed {seed}: write {index} failed for another reason: {error}"
                );
            }
            outcomes[sink_index][index] = Some(result.is_ok());
        }
        for (name, outcomes) in ["key delete", "scope delete"].into_iter().zip(outcomes) {
            let outcomes = outcomes
                .into_iter()
                .map(|outcome| outcome.expect("each write completes once"))
                .collect::<Vec<_>>();
            assert_eq!(
                outcomes, expected_outcomes,
                "seed {seed}: {name} per-write outcomes"
            );
        }
        let mut expected = model
            .iter()
            .map(|(&(path, query), (body, content))| {
                (
                    path.to_string(),
                    query.to_string(),
                    body.map(str::to_string),
                    content.clone(),
                )
            })
            .collect::<Vec<_>>();
        expected.sort();
        assert_eq!(
            stored_responses(&ctx, &keyed).await,
            expected,
            "seed {seed}: key delete"
        );
        assert_eq!(
            stored_responses(&ctx, &scoped).await,
            expected,
            "seed {seed}: scope delete"
        );
        // Only a key delete tombstones a key whose replacement found nothing stored.
        assert!(
            keyed.deletion_index_len() > scoped.deletion_index_len(),
            "seed {seed}: replacements did not delete by key ({} vs {} tombstones)",
            keyed.deletion_index_len(),
            scoped.deletion_index_len()
        );
        keyed_sink
            .begin_close()
            .wait()
            .await
            .expect("drain key-delete sink");
        scoped_sink
            .begin_close()
            .wait()
            .await
            .expect("drain scope-delete sink");
    }
    assert!(
        seen.iter().all(|&count| count > 0),
        "a kind of write never occurred: {seen:?}"
    );
}

/// The prefix of `dataset`'s object-native log in the catalog at
/// `state/cayenne/v1/catalog/`.
async fn object_native_log(
    store: &Arc<dyn object_store::ObjectStore>,
    dataset: &str,
) -> object_store::path::Path {
    cayenne::metastore::object_native::dataset_log_at(
        Arc::clone(store),
        &object_store::path::Path::from("state/cayenne/v1/catalog"),
        dataset,
    )
    .await
    .expect("read the registry")
    .expect("the dataset has a log")
}

/// The action names of each commit to `dataset`'s object-native log after
/// `after`, oldest first.
async fn object_native_records_after(
    store: &Arc<dyn object_store::ObjectStore>,
    dataset: &str,
    after: u64,
) -> Vec<Vec<&'static str>> {
    use prost::Message;
    let (_, opened) = object_store_occ::headlog::Reader::open(
        Arc::clone(store),
        object_native_log(store, dataset).await,
    )
    .await
    .expect("open head log");
    opened
        .records
        .into_iter()
        .filter(|entry| entry.commit > after)
        .map(|entry| {
            object_store_occ::headlog::Group::decode(entry.record.payload)
                .expect("group")
                .payloads
                .into_iter()
                .flat_map(|payload| {
                    cayenne_metastore_actions::Record::decode(payload)
                        .expect("record")
                        .actions
                        .iter()
                        .map(cayenne_metastore_actions::Action::name)
                        .collect::<Vec<_>>()
                })
                .collect()
        })
        .collect()
}

/// With the object-native metastore, a durable CDC write and its input's source
/// position commit as one record, so no record holds a position without the
/// data it covers, and the position is never saved before the data.
#[tokio::test]
async fn an_object_native_durable_cdc_write_commits_its_position_with_its_data() {
    use arrow::{
        array::{ListArray, StructArray},
        buffer::OffsetBuffer,
    };
    use cayenne::metastore::object_native::{ObjectNativeCatalog, new_dataset_folder};

    let ctx = SessionContext::new();
    let store: Arc<dyn object_store::ObjectStore> = Arc::new(object_store::memory::InMemory::new());
    let catalog = Arc::new(
        ObjectNativeCatalog::open_or_create_at(
            Arc::clone(&store),
            object_store::path::Path::from("state/cayenne/v1/catalog"),
            "s3://bucket/state/cayenne/v1",
        )
        .await
        .expect("object-native catalog"),
    );
    // A placed table: its data path is its dataset folder in the location.
    let data_url = format!(
        "s3://bucket/{}/{}/data",
        catalog.datasets_prefix(),
        new_dataset_folder("positions")
    );
    let table = Arc::new(
        CayenneTableProviderBuilder::new(
            Arc::clone(&catalog) as Arc<dyn MetadataCatalog>,
            ctx.runtime_env(),
        )
        .with_object_store(cayenne::metadata::ObjectStoreConfig {
            url: url::Url::parse(&data_url).expect("data url"),
            store: Arc::clone(&store),
        })
        .create(CreateTableOptions {
            table_name: "positions".into(),
            schema: Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)])),
            primary_key: vec!["id".into()],
            on_conflict: Some(OnConflict::Upsert(ColumnReference::new(vec!["id".into()]))),
            base_path: data_url.clone(),
            partition_column: None,
            vortex_config: VortexConfig {
                cdc_durability: CdcDurability::File,
                deletion_mode: DeletionMode::Key,
                compaction_background_interval_ms: 0,
                ..VortexConfig::default()
            },
        })
        .await
        .expect("create table"),
    );
    let backend = CayenneChangeSinkBackend::try_new(ChangeSinkContext::new(
        TableReference::bare("positions"),
        Arc::clone(&table) as Arc<dyn TableProvider>,
    ))
    .expect("native backend");
    let sink = ChangeSink::new(backend, ctx, &Handle::current(), 2);
    let keys = ListArray::try_new(
        Arc::new(Field::new("item", DataType::Utf8, false)),
        OffsetBuffer::new(vec![0_i32, 1, 2].into()),
        Arc::new(StringArray::from(vec!["id", "id"])),
        None,
    )
    .expect("keys");
    let record = RecordBatch::try_new(
        Arc::new(data_components::cdc::changes_schema(&table.schema())),
        vec![
            Arc::new(StringArray::from(vec!["c", "c"])),
            Arc::new(keys),
            Arc::new(StructArray::from(batch(&table, vec![1, 2]))),
        ],
    )
    .expect("source changes");
    let (reader, _) = object_store_occ::headlog::Reader::open(
        Arc::clone(&store),
        object_native_log(&store, "positions").await,
    )
    .await
    .expect("open head log");
    let before = reader.state().head.commit;

    let saver = Arc::clone(&catalog);
    let position: runtime_acceleration::change_sink::PositionWrite = Box::pin(async move {
        saver
            .set_sidecar_value("spice_sys_applied_lsn/positions", Some(b"lsn 7".to_vec()))
            .await
            .map_err(|error| Box::new(error) as Box<dyn std::error::Error + Send + Sync>)
    });
    let receipt = sink
        .reserve()
        .await
        .expect("capacity")
        .submit_with_position(
            ChangeBatch::cdc(CdcBatch::try_new(record).expect("CDC batch")),
            WriteOptions {
                recovery: Recovery::Durable,
                ..WriteOptions::default()
            },
            Some(position),
        )
        .expect("admit CDC")
        .wait()
        .await
        .expect("CDC receipt");
    receipt.published().await.expect("CDC publication");
    assert_eq!(receipt.durability, StorageDurability::Durable);

    let records = object_native_records_after(&store, "positions", before).await;
    let with_position: Vec<_> = records
        .iter()
        .filter(|kinds| kinds.contains(&"AdvanceSourcePosition"))
        .collect();
    assert_eq!(with_position.len(), 1, "records: {records:?}");
    assert!(
        with_position[0]
            .iter()
            .any(|kind| *kind != "AdvanceSourcePosition" && *kind != "AdvanceSeq"),
        "the position must commit with the data it covers, records: {records:?}"
    );
    assert_eq!(
        catalog
            .sidecar_value("spice_sys_applied_lsn/positions")
            .await
            .expect("read"),
        Some(b"lsn 7".to_vec())
    );
}

/// A CDC batch of `changes` (`(op, id, region)`, `op` one of `c`, `u`, `d`) for
/// a table of `schema`, keyed by `id`.
fn partitioned_changes(schema: &SchemaRef, changes: &[(&str, i64, &str)]) -> ChangeBatch {
    use arrow::{
        array::{ListArray, StructArray},
        buffer::OffsetBuffer,
    };
    let count = i32::try_from(changes.len()).expect("few changes");
    let keys = ListArray::try_new(
        Arc::new(Field::new("item", DataType::Utf8, false)),
        OffsetBuffer::new((0..=count).collect::<Vec<_>>().into()),
        Arc::new(StringArray::from(vec!["id"; changes.len()])),
        None,
    )
    .expect("keys");
    let rows = RecordBatch::try_new(
        Arc::clone(schema),
        vec![
            Arc::new(Int64Array::from(
                changes.iter().map(|(_, id, _)| *id).collect::<Vec<_>>(),
            )),
            Arc::new(StringArray::from(
                changes
                    .iter()
                    .map(|(_, _, region)| *region)
                    .collect::<Vec<_>>(),
            )),
        ],
    )
    .expect("rows");
    let record = RecordBatch::try_new(
        Arc::new(data_components::cdc::changes_schema(schema)),
        vec![
            Arc::new(StringArray::from(
                changes.iter().map(|(op, _, _)| *op).collect::<Vec<_>>(),
            )),
            Arc::new(keys),
            Arc::new(StructArray::from(rows)),
        ],
    )
    .expect("source changes");
    ChangeBatch::cdc(CdcBatch::try_new(record).expect("CDC batch"))
}

/// A table partitioned by `region` in the object-native metastore, on an
/// in-memory store, with the insert strategy the accelerator gives it.
struct ObjectNativePartitioned {
    store: Arc<dyn object_store::ObjectStore>,
    catalog: Arc<cayenne::metastore::object_native::ObjectNativeCatalog>,
    parent_id: String,
    schema: SchemaRef,
    table: Arc<dyn TableProvider>,
}

/// [`ObjectNativePartitioned`] named `regions`, of `id` and `region`, keyed by
/// `id` (upsert).
async fn object_native_partitioned(ctx: &SessionContext) -> ObjectNativePartitioned {
    object_native_partitioned_on(
        ctx,
        Arc::new(object_store::memory::InMemory::new()),
        cayenne_metastore_actions::proto::LogShape::Dataset,
        cayenne::metastore::object_native::NativeCatalogConfig::default(),
    )
    .await
}

async fn object_native_partitioned_on(
    ctx: &SessionContext,
    store: Arc<dyn object_store::ObjectStore>,
    shape: cayenne_metastore_actions::proto::LogShape,
    config: cayenne::metastore::object_native::NativeCatalogConfig,
) -> ObjectNativePartitioned {
    use cayenne::metastore::object_native::{ObjectNativeCatalog, new_dataset_folder};
    use runtime_table_partition::expression::PartitionedBy;

    let catalog = Arc::new(
        ObjectNativeCatalog::open_or_create_at_with_config(
            Arc::clone(&store),
            object_store::path::Path::from("state/cayenne/v1/catalog"),
            "s3://bucket/state/cayenne/v1",
            config,
        )
        .await
        .expect("object-native catalog"),
    );
    let data_url = format!(
        "s3://bucket/{}/{}/data",
        catalog.datasets_prefix(),
        new_dataset_folder("regions")
    );
    let object_store = cayenne::metadata::ObjectStoreConfig {
        url: url::Url::parse(&data_url).expect("data url"),
        store: Arc::clone(&store),
    };
    let schema: SchemaRef = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("region", DataType::Utf8, false),
    ]));
    let on_conflict = Some(OnConflict::Upsert(ColumnReference::new(vec!["id".into()])));
    let vortex_config = VortexConfig {
        cdc_durability: CdcDurability::File,
        deletion_mode: DeletionMode::Key,
        compaction_background_interval_ms: 0,
        ..VortexConfig::default()
    };
    let parent_options = CreateTableOptions {
        table_name: "regions".into(),
        schema: Arc::clone(&schema),
        primary_key: vec!["id".into()],
        on_conflict: on_conflict.clone(),
        base_path: data_url.clone(),
        partition_column: None,
        vortex_config: vortex_config.clone(),
    };
    // The provider's create path chooses the dataset-log shape; the
    // partition-log shape is chosen only through the catalog's internal API.
    let parent_id = match shape {
        cayenne_metastore_actions::proto::LogShape::Dataset => CayenneTableProviderBuilder::new(
            Arc::clone(&catalog) as Arc<dyn MetadataCatalog>,
            ctx.runtime_env(),
        )
        .with_object_store(object_store.clone())
        .create(parent_options)
        .await
        .expect("create the partitioned table")
        .table_id()
        .to_string(),
        cayenne_metastore_actions::proto::LogShape::Partition => catalog
            .create_table_with_log_shape(parent_options, shape)
            .await
            .expect("create the partitioned table in the partition-log shape"),
    };
    let partition_by = vec![PartitionedBy {
        name: "region".into(),
        expression: col("region"),
    }];
    let creator = Arc::new(
        cayenne::CayennePartitionCreator::new(
            "regions".into(),
            std::path::PathBuf::from(&data_url),
            partition_by.clone(),
            Arc::clone(&schema),
            Arc::clone(&catalog) as Arc<dyn MetadataCatalog>,
            parent_id.clone(),
            datafusion_table_providers::UnsupportedTypeAction::Error,
            Vec::new(),
            None,
            vortex_config,
            Some(object_store),
            vec!["id".into()],
            on_conflict,
            ctx.runtime_env(),
        )
        .with_direct_partition_writes(),
    );
    let partitioned = PartitionTableProvider::new(creator, partition_by, Arc::clone(&schema))
        .await
        .expect("partitioned table");
    let strategy = Arc::new(
        crate::partitioned_insert_strategy::CayennePartitionedInsertStrategy::new(
            crate::partitioned_insert_strategy::PartitionCommits::ObjectNative {
                catalog: Arc::clone(&catalog) as Arc<dyn MetadataCatalog>,
                table_id: parent_id.clone(),
            },
            std::path::PathBuf::from(&data_url),
            partitioned.write_coordinator(),
        ),
    );
    let table: Arc<dyn TableProvider> = Arc::new(partitioned.with_insert_strategy(strategy));
    ObjectNativePartitioned {
        store,
        catalog,
        parent_id,
        schema,
        table,
    }
}

/// With the object-native metastore, a CDC batch into a partitioned table whose
/// rows land in several partitions commits its last change, across every
/// partition it reaches, in one record of the dataset's log with the batch's
/// source position, and the partitions' child tables are on that one log. No
/// record holds the position without data, and every row is there afterwards.
#[tokio::test]
async fn an_object_native_partitioned_cdc_write_commits_its_position_with_its_data() {
    let ctx = SessionContext::new();
    let ObjectNativePartitioned {
        store,
        catalog,
        schema,
        table,
        ..
    } = object_native_partitioned(&ctx).await;
    let backend = CayennePartitionedChangeSinkBackend::try_new(&ChangeSinkContext::new(
        TableReference::bare("regions"),
        Arc::clone(&table),
    ))
    .expect("partitioned object-native backend");
    let sink = ChangeSink::new(backend, ctx.clone(), &Handle::current(), 2);

    let (reader, _) = object_store_occ::headlog::Reader::open(
        Arc::clone(&store),
        object_native_log(&store, "regions").await,
    )
    .await
    .expect("open head log");
    let before = reader.state().head.commit;

    // An insert-only batch across three partitions, then a batch that upserts
    // into two partitions and deletes from a third.
    let batches = [
        (
            vec![
                ("c", 1, "eu"),
                ("c", 2, "us"),
                ("c", 3, "ap"),
                ("c", 4, "eu"),
            ],
            "lsn 7",
        ),
        (
            vec![("u", 1, "us"), ("c", 5, "us"), ("d", 3, "ap")],
            "lsn 8",
        ),
    ];
    for (changes, lsn) in batches {
        // Warm just the old partition before moving its key, so independently
        // aged child scan views cannot conceal a duplicate in the full scan.
        if lsn == "lsn 8" {
            ctx.read_table(Arc::clone(&table))
                .expect("read old partition")
                .filter(col("region").eq(lit("eu")))
                .expect("old partition filter")
                .collect()
                .await
                .expect("warm old partition");
        }
        let saver = Arc::clone(&catalog);
        let position: runtime_acceleration::change_sink::PositionWrite = Box::pin(async move {
            saver
                .set_sidecar_value(
                    "spice_sys_applied_lsn/regions",
                    Some(lsn.as_bytes().to_vec()),
                )
                .await
                .map_err(|error| Box::new(error) as Box<dyn std::error::Error + Send + Sync>)
        });
        let receipt = sink
            .reserve()
            .await
            .expect("capacity")
            .submit_with_position(
                partitioned_changes(&schema, &changes),
                WriteOptions {
                    recovery: Recovery::Durable,
                    ..WriteOptions::default()
                },
                Some(position),
            )
            .expect("admit CDC")
            .wait()
            .await
            .expect("CDC receipt");
        receipt.published().await.expect("CDC publication");
    }

    let records = object_native_records_after(&store, "regions", before).await;
    let with_position: Vec<_> = records
        .iter()
        .filter(|kinds| kinds.contains(&"AdvanceSourcePosition"))
        .collect();
    assert_eq!(with_position.len(), 2, "records: {records:?}");
    for record in &with_position {
        assert!(
            record.iter().any(|kind| *kind != "AdvanceSourcePosition"
                && *kind != "AdvanceSeq"
                && *kind != "CreateTable"
                && *kind != "AddPartition"),
            "the position must commit with the data it covers, records: {records:?}"
        );
    }
    // The first batch's one change reached three partitions: one record holds
    // all of them with its position.
    assert!(
        with_position[0]
            .iter()
            .filter(|kind| **kind != "AdvanceSourcePosition" && **kind != "AdvanceSeq")
            .count()
            >= 3,
        "the first batch's record must hold every partition's write, records: {records:?}"
    );
    assert_eq!(
        catalog
            .sidecar_value("spice_sys_applied_lsn/regions")
            .await
            .expect("read"),
        Some(b"lsn 8".to_vec())
    );
    // The three partitions' child tables are on the dataset's one log.
    assert!(
        records
            .iter()
            .flatten()
            .filter(|kind| **kind == "CreateTable")
            .count()
            == 3,
        "records: {records:?}"
    );
    let rows = collect(
        ctx.read_table(Arc::clone(&table))
            .expect("read")
            .sort(vec![col("id").sort(true, false)])
            .expect("sort")
            .create_physical_plan()
            .await
            .expect("plan"),
        ctx.task_ctx(),
    )
    .await
    .expect("rows");
    let ids: Vec<i64> = rows
        .iter()
        .flat_map(|batch| {
            batch
                .column(0)
                .as_primitive::<arrow::datatypes::Int64Type>()
                .values()
                .to_vec()
        })
        .collect();
    assert_eq!(ids, vec![1, 2, 4, 5]);
}

/// Rows `(id, region)` for a table of `schema`.
fn region_rows(schema: &SchemaRef, rows: &[(i64, &str)]) -> RecordBatch {
    RecordBatch::try_new(
        Arc::clone(schema),
        vec![
            Arc::new(Int64Array::from(
                rows.iter().map(|(id, _)| *id).collect::<Vec<_>>(),
            )),
            Arc::new(StringArray::from(
                rows.iter().map(|(_, region)| *region).collect::<Vec<_>>(),
            )),
        ],
    )
    .expect("rows")
}

/// Write `rows` into `table` with `op` and wait for the write to finish.
async fn write_regions(
    ctx: &SessionContext,
    table: &Arc<dyn TableProvider>,
    schema: &SchemaRef,
    rows: &[(i64, &str)],
    op: InsertOp,
) {
    let input = MemorySourceConfig::try_new_exec(
        &[vec![region_rows(schema, rows)]],
        Arc::clone(schema),
        None,
    )
    .expect("input");
    let plan = table
        .insert_into(&ctx.state(), input, op)
        .await
        .expect("insert plan");
    collect(plan, ctx.task_ctx()).await.expect("write");
}

/// The ids `table` answers with, in order.
async fn region_ids(ctx: &SessionContext, table: &Arc<dyn TableProvider>) -> Vec<i64> {
    let rows = collect(
        ctx.read_table(Arc::clone(table))
            .expect("read")
            .sort(vec![col("id").sort(true, false)])
            .expect("sort")
            .create_physical_plan()
            .await
            .expect("plan"),
        ctx.task_ctx(),
    )
    .await
    .expect("rows");
    rows.iter()
        .flat_map(|batch| {
            batch
                .column(0)
                .as_primitive::<arrow::datatypes::Int64Type>()
                .values()
                .to_vec()
        })
        .collect()
}

/// With the object-native metastore, an overwrite of a partitioned table
/// commits every partition's overwrite in one record of the dataset's log,
/// even when another task commits a change to one of the dataset's tables
/// (here a statistics write, as the background maintenance after a write
/// makes) while the overwrite is recording its partitions: no record holds
/// some partitions' overwrite without the others, so a crash never leaves the
/// partitions at different generations.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_object_native_partitioned_overwrite_commits_every_partition_in_one_record() {
    let ctx = SessionContext::new();
    let ObjectNativePartitioned {
        store,
        catalog,
        parent_id,
        schema,
        table,
    } = object_native_partitioned(&ctx).await;
    write_regions(
        &ctx,
        &table,
        &schema,
        &[(1, "eu"), (2, "us"), (3, "eu"), (4, "us")],
        InsertOp::Append,
    )
    .await;
    let partitions = catalog
        .get_partitions(&parent_id)
        .await
        .expect("the partitions");
    assert_eq!(partitions.len(), 2, "partitions: {partitions:?}");
    let child = catalog
        .get_table(&cayenne::partition_naming::partition_child_table_name(
            "regions",
            &partitions[0].composite_key(),
        ))
        .await
        .expect("a partition's table");

    let (reader, _) = object_store_occ::headlog::Reader::open(
        Arc::clone(&store),
        object_native_log(&store, "regions").await,
    )
    .await
    .expect("open head log");
    let before = reader.state().head.commit;

    // Between the partitions' overwrites, a task outside the write commits
    // statistics for one of the partitions.
    let writer = Arc::clone(&catalog);
    let (ran_tx, ran_rx) = tokio::sync::oneshot::channel();
    crate::partitioned_insert_strategy::DURING_PARTITION_OVERWRITE_COMMIT
        .lock()
        .push((
            parent_id.clone(),
            Box::pin(async move {
                tokio::spawn(async move {
                    writer
                        .upsert_table_statistics(&cayenne::metadata::TableStatistics {
                            table_id: child.table_id,
                            statistics_blob: vec![1, 2, 3],
                            num_rows: 2,
                            num_rows_exact: true,
                            ndv_sketches: None,
                        })
                        .await
                        .expect("statistics write");
                })
                .await
                .expect("statistics task");
                let _ = ran_tx.send(());
            }),
        ));

    write_regions(
        &ctx,
        &table,
        &schema,
        &[(10, "eu"), (11, "us")],
        InsertOp::Overwrite,
    )
    .await;
    ran_rx
        .await
        .expect("the statistics write ran between the partitions' overwrites");

    let records = object_native_records_after(&store, "regions", before).await;
    let overwrites: Vec<usize> = records
        .iter()
        .map(|kinds| {
            kinds
                .iter()
                .filter(|kind| **kind == "SetCurrentSnapshot")
                .count()
        })
        .filter(|count| *count > 0)
        .collect();
    assert_eq!(
        overwrites,
        vec![2],
        "both partitions' overwrites must be in one record, records: {records:?}"
    );
    assert!(
        records
            .iter()
            .flatten()
            .any(|kind| *kind == "SetTableStats"),
        "the statistics write committed, records: {records:?}"
    );
    assert_eq!(region_ids(&ctx, &table).await, vec![10, 11]);
    // The dataset-log shape keeps every partition on the dataset's log.
    let partition_logs: Vec<String> =
        futures::TryStreamExt::try_collect::<Vec<_>>(futures::TryStreamExt::map_ok(
            store.list(Some(&object_store::path::Path::from(
                "state/cayenne/v1/datasets",
            ))),
            |meta| meta.location.to_string(),
        ))
        .await
        .expect("list the location")
        .into_iter()
        .filter(|key| key.contains("/partitions/"))
        .collect();
    assert_eq!(partition_logs, Vec::<String>::new());
}

/// A decision reaches storage but cannot be acknowledged. The real overwrite
/// sink must retain its files so reopening can serve the committed replacement.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_partition_log_overwrite_retains_files_after_an_unknown_decision() {
    use cayenne::metastore::object_native::{NativeCatalogConfig, ObjectNativeCatalog};
    use object_store_sim::{
        Op,
        fault::{Fault, FaultStore},
    };
    let ctx = SessionContext::new();
    let faults = Arc::new(FaultStore::new(Arc::new(
        object_store::memory::InMemory::new(),
    )));
    let store: Arc<dyn object_store::ObjectStore> =
        Arc::clone(&faults) as Arc<dyn object_store::ObjectStore>;
    let setup = tokio::time::timeout(
        Duration::from_secs(10),
        object_native_partitioned_on(
            &ctx,
            Arc::clone(&store),
            cayenne_metastore_actions::proto::LogShape::Partition,
            NativeCatalogConfig {
                transaction_deadline: std::time::Duration::from_millis(300),
                ..NativeCatalogConfig::default()
            },
        ),
    )
    .await
    .expect("partitioned setup completed");
    tokio::time::timeout(
        Duration::from_secs(10),
        write_regions(
            &ctx,
            &setup.table,
            &setup.schema,
            &[(1, "eu"), (2, "us")],
            InsertOp::Append,
        ),
    )
    .await
    .expect("initial partitioned append completed");
    let replacement: Vec<_> = (10_000..13_000)
        .map(|id| (id, if id % 2 == 0 { "eu" } else { "us" }))
        .collect();
    faults.arm(
        Op::Create,
        |p| p.as_ref().ends_with("/decision"),
        Fault::DropResponse,
    );
    faults.fail_while(Op::Get, |p| p.as_ref().ends_with("/decision"));
    let input = MemorySourceConfig::try_new_exec(
        &[vec![region_rows(&setup.schema, &replacement)]],
        Arc::clone(&setup.schema),
        None,
    )
    .expect("input");
    let plan = setup
        .table
        .insert_into(&ctx.state(), input, InsertOp::Overwrite)
        .await
        .expect("overwrite plan");
    // The coordinator retries its decision until the 300 ms deadline, then
    // tries to record an abort three times with backoff before it reports the
    // outcome unknown: about 3 s on this store.
    let error = tokio::time::timeout(Duration::from_secs(15), collect(plan, ctx.task_ctx()))
        .await
        .expect("the unknown decision is reported without entering rollback")
        .expect_err("decision acknowledgement lost");
    assert!(error.to_string().contains("is unknown"), "{error}");
    faults.clear_rules();
    let catalog = Arc::new(
        ObjectNativeCatalog::open_or_create_at(
            Arc::clone(&store),
            object_store::path::Path::from("state/cayenne/v1/catalog"),
            "s3://bucket/state/cayenne/v1",
        )
        .await
        .expect("reopen"),
    );
    let recovered = tokio::time::timeout(
        Duration::from_secs(10),
        recovered_regions_after_parent_sweep(&ctx, &store, catalog, &setup.parent_id),
    )
    .await
    .expect("recovery scan completed");
    assert_eq!(
        recovered,
        replacement
            .iter()
            .map(|(id, region)| (*id, (*region).to_string()))
            .collect::<Vec<_>>()
    );
}

async fn recovered_regions_after_parent_sweep(
    ctx: &SessionContext,
    store: &Arc<dyn object_store::ObjectStore>,
    catalog: Arc<cayenne::metastore::object_native::ObjectNativeCatalog>,
    parent_id: &str,
) -> Vec<(i64, String)> {
    let parent_metadata = catalog.get_table("regions").await.expect("parent entry");
    let parent = CayenneTableProviderBuilder::new(
        Arc::clone(&catalog) as Arc<dyn MetadataCatalog>,
        ctx.runtime_env(),
    )
    .with_object_store(cayenne::metadata::ObjectStoreConfig {
        url: url::Url::parse(&parent_metadata.path).expect("parent URL"),
        store: Arc::clone(store),
    })
    .open("regions")
    .await
    .expect("parent provider");
    parent.set_orphan_age_floor(Duration::ZERO);
    let sweep = parent
        .sweep_orphan_files_now()
        .await
        .expect("parent orphan sweep");
    assert_eq!(
        (sweep.skipped, sweep.retired, sweep.retired_index_runs),
        (None, Vec::<String>::new(), Vec::<String>::new())
    );
    let mut recovered = Vec::new();
    for partition in catalog.get_partitions(parent_id).await.expect("partitions") {
        let name = cayenne::partition_naming::partition_child_table_name(
            "regions",
            &partition.composite_key(),
        );
        let metadata = catalog.get_table(&name).await.expect("child entry");
        let files = catalog
            .get_snapshot_files(&metadata.table_id, &metadata.current_snapshot_id)
            .await
            .expect("committed manifest");
        // The replacement is file-backed, so the scan below reads the files the
        // committed decision names, which the failed write must not delete.
        assert!(!files.is_empty(), "{name}'s replacement is in data files");
        assert_eq!(
            catalog
                .get_inlined_data(&metadata.table_id)
                .await
                .expect("inlined rows")
                .len(),
            0,
            "{name} holds no inlined rows"
        );
        let table = CayenneTableProviderBuilder::new(
            Arc::clone(&catalog) as Arc<dyn MetadataCatalog>,
            ctx.runtime_env(),
        )
        .with_object_store(cayenne::metadata::ObjectStoreConfig {
            url: url::Url::parse(&partition.path).expect("url"),
            store: Arc::clone(store),
        })
        .open(&name)
        .await
        .expect("open committed child");
        let batches = ctx
            .read_table(Arc::new(table))
            .expect("scan")
            .collect()
            .await
            .expect("committed files still exist");
        for batch in batches {
            let ids = batch
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("id");
            let regions = batch
                .column(1)
                .as_any()
                .downcast_ref::<StringArray>()
                .expect("region");
            for row in 0..batch.num_rows() {
                recovered.push((ids.value(row), regions.value(row).to_string()));
            }
        }
    }
    recovered.sort();
    recovered
}
